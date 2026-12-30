/*
Copyright 2024 The CloudPilot AI Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/
package reservation

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/api/compute/v1"
	"google.golang.org/api/option"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/reservation"
)

// fakeKubeClient serves the objects the controller reads and keeps what it patches.
type fakeKubeClient struct {
	client.Client
	nodeClaims []karpv1.NodeClaim
	node       *corev1.Node
	patched    map[string]client.Object
}

func (f *fakeKubeClient) List(_ context.Context, list client.ObjectList, opts ...client.ListOption) error {
	options := &client.ListOptions{}
	options.ApplyOptions(opts)
	out := list.(*karpv1.NodeClaimList)
	for _, nodeClaim := range f.nodeClaims {
		if options.LabelSelector == nil || options.LabelSelector.Matches(labelSet(nodeClaim.Labels)) {
			out.Items = append(out.Items, nodeClaim)
		}
	}
	return nil
}

type labelSet map[string]string

func (l labelSet) Has(key string) bool   { _, ok := l[key]; return ok }
func (l labelSet) Get(key string) string { return l[key] }
func (l labelSet) Lookup(key string) (string, bool) {
	value, ok := l[key]
	return value, ok
}

func (f *fakeKubeClient) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	out, ok := obj.(*corev1.Node)
	if !ok || f.node == nil || f.node.Name != key.Name {
		return apierrors.NewNotFound(schema.GroupResource{Resource: "nodes"}, key.Name)
	}
	*out = *f.node.DeepCopy()
	return nil
}

func (f *fakeKubeClient) Patch(_ context.Context, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
	if f.patched == nil {
		f.patched = map[string]client.Object{}
	}
	f.patched[obj.GetName()] = obj
	return nil
}

// computeReservations is a Compute Engine whose aggregated reservation list, per project, the
// test can change. It records the projects that were listed.
type computeReservations struct {
	lists  map[string]*compute.ReservationAggregatedList
	listed []string
}

func reservationIn(id uint64, name string) *compute.Reservation {
	return &compute.Reservation{
		Id: id, Name: name, Status: "READY", Zone: "zones/europe-west4-c",
		SpecificReservation: &compute.AllocationSpecificSKUReservation{Count: 2, InUseCount: 1,
			InstanceProperties: &compute.AllocationSpecificSKUAllocationReservedInstanceProperties{MachineType: "g2-standard-16"}},
	}
}

func zoneC(reservations ...*compute.Reservation) *compute.ReservationAggregatedList {
	return &compute.ReservationAggregatedList{Items: map[string]compute.ReservationsScopedList{
		"zones/europe-west4-c": {Reservations: reservations},
	}}
}

// newProvider returns a reservation provider that has listed nothing yet, as after a restart.
func (c *computeReservations) newProvider(t *testing.T) *reservation.DefaultProvider {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		project := strings.Split(strings.TrimPrefix(r.URL.Path, "/projects/"), "/")[0]
		c.listed = append(c.listed, project)
		list, ok := c.lists[project]
		if !ok {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		_ = json.NewEncoder(w).Encode(list)
	}))
	t.Cleanup(srv.Close)
	svc, err := compute.NewService(context.Background(), option.WithEndpoint(srv.URL+"/"), option.WithoutAuthentication())
	require.NoError(t, err)
	return reservation.NewDefaultProvider(svc, "p", "europe-west4")
}

func nodeClaimIn(name, capacityType, reservationID, owner string) karpv1.NodeClaim {
	labels := map[string]string{karpv1.CapacityTypeLabelKey: capacityType, karpv1.NodePoolLabelKey: "pool"}
	annotations := map[string]string{"example.com/keep": "true"}
	if reservationID != "" {
		labels[v1alpha1.LabelReservationID] = reservationID
	}
	if owner != "" {
		annotations[v1alpha1.AnnotationReservationProject] = owner
	}
	return karpv1.NodeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels, Annotations: annotations},
		Spec:       karpv1.NodeClaimSpec{NodeClassRef: &karpv1.NodeClassReference{Name: "default"}},
		Status:     karpv1.NodeClaimStatus{NodeName: "node-" + name},
	}
}

func TestDemotesNodeClaimWhoseReservationIsGone(t *testing.T) {
	gce := &computeReservations{lists: map[string]*compute.ReservationAggregatedList{
		"p":     zoneC(reservationIn(100, "selected"), reservationIn(200, "deselected")),
		"owner": zoneC(reservationIn(400, "shared")),
	}}
	kube := &fakeKubeClient{
		nodeClaims: []karpv1.NodeClaim{
			nodeClaimIn("selected", karpv1.CapacityTypeReserved, "100", "p"),
			nodeClaimIn("deselected", karpv1.CapacityTypeReserved, "200", "p"),
			nodeClaimIn("deleted", karpv1.CapacityTypeReserved, "300", "p"),
			nodeClaimIn("shared", karpv1.CapacityTypeReserved, "400", "owner"),
			nodeClaimIn("on-demand", karpv1.CapacityTypeOnDemand, "", ""),
		},
		node: &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-deleted",
			Labels: map[string]string{
				karpv1.CapacityTypeLabelKey: karpv1.CapacityTypeReserved, v1alpha1.LabelReservationID: "300", corev1.LabelTopologyZone: "europe-west4-c",
			},
			Annotations: map[string]string{v1alpha1.AnnotationReservationProject: "p"},
		}},
	}

	result, err := NewController(kube, gce.newProvider(t)).Reconcile(context.Background())
	require.NoError(t, err)
	require.Equal(t, reconcileInterval, result.RequeueAfter)

	// Only the NodeClaim whose reservation no longer exists is relabelled, with its Node.
	require.Len(t, kube.patched, 2)
	nodeClaim := kube.patched["deleted"]
	require.Equal(t, map[string]string{karpv1.CapacityTypeLabelKey: karpv1.CapacityTypeOnDemand, karpv1.NodePoolLabelKey: "pool"}, nodeClaim.GetLabels())
	require.Equal(t, map[string]string{"example.com/keep": "true"}, nodeClaim.GetAnnotations())
	node := kube.patched["node-deleted"]
	require.Equal(t, map[string]string{karpv1.CapacityTypeLabelKey: karpv1.CapacityTypeOnDemand, corev1.LabelTopologyZone: "europe-west4-c"}, node.GetLabels())
	require.Empty(t, node.GetAnnotations())
}

// Compute Engine answers 200 with part of the region missing. The reservation in the missing
// zone is not in the response, but it is not gone.
func TestPartialListingDemotesNothing(t *testing.T) {
	reservations := zoneC(reservationIn(100, "selected"))
	for name, partial := range map[string]*compute.ReservationAggregatedList{
		"unreachables": {Unreachables: []string{"zones/europe-west4-c"}},
		"unreachable scope": {Items: map[string]compute.ReservationsScopedList{
			"zones/europe-west4-c": {Warning: &compute.ReservationsScopedListWarning{Code: "UNREACHABLE"}},
		}},
	} {
		t.Run(name, func(t *testing.T) {
			gce := &computeReservations{lists: map[string]*compute.ReservationAggregatedList{"p": reservations}}
			kube := &fakeKubeClient{nodeClaims: []karpv1.NodeClaim{nodeClaimIn("running", karpv1.CapacityTypeReserved, "100", "p")}}
			provider := gce.newProvider(t)
			controller := NewController(kube, provider)

			_, err := controller.Reconcile(context.Background())
			require.NoError(t, err)
			require.Empty(t, kube.patched)

			// The zone becomes unreachable: the refresh fails, and so does the check.
			gce.lists["p"] = partial
			require.Error(t, provider.Refresh(context.Background()))
			_, err = controller.Reconcile(context.Background())
			require.ErrorContains(t, err, "partial listing")
			require.Empty(t, kube.patched, "a reservation missing from a partial listing is not gone")

			// Same after a restart, when there is no earlier listing to keep.
			_, err = NewController(kube, gce.newProvider(t)).Reconcile(context.Background())
			require.ErrorContains(t, err, "partial listing")
			require.Empty(t, kube.patched)

			// Once the zone is back and the reservation really is deleted, the node is demoted.
			gce.lists["p"] = zoneC()
			require.NoError(t, provider.Refresh(context.Background()))
			_, err = controller.Reconcile(context.Background())
			require.NoError(t, err)
			require.Contains(t, kube.patched, "running")
		})
	}
}

// After a restart nothing has been listed, and no node class names the project that shares
// the reservation any more. The owner recorded on the NodeClaim is listed all the same, the
// reservation is found, and the node is left to drift.
func TestSharedReservationDeselectedBeforeRestartIsNotDemoted(t *testing.T) {
	gce := &computeReservations{lists: map[string]*compute.ReservationAggregatedList{
		"p":     zoneC(),
		"owner": zoneC(reservationIn(400, "shared")),
	}}
	kube := &fakeKubeClient{nodeClaims: []karpv1.NodeClaim{nodeClaimIn("shared", karpv1.CapacityTypeReserved, "400", "owner")}}

	_, err := NewController(kube, gce.newProvider(t)).Reconcile(context.Background())
	require.NoError(t, err)
	require.Empty(t, kube.patched)
	require.Equal(t, []string{"owner"}, gce.listed)
}

func TestKeepsNodeClaimWhenOwnerCannotBeListed(t *testing.T) {
	gce := &computeReservations{lists: map[string]*compute.ReservationAggregatedList{"p": zoneC()}}
	kube := &fakeKubeClient{nodeClaims: []karpv1.NodeClaim{
		nodeClaimIn("denied", karpv1.CapacityTypeReserved, "400", "owner"),
		nodeClaimIn("deleted", karpv1.CapacityTypeReserved, "300", "p"),
	}}
	_, err := NewController(kube, gce.newProvider(t)).Reconcile(context.Background())
	require.ErrorContains(t, err, "denied")
	require.NotContains(t, kube.patched, "denied", "a failed listing proves nothing about the reservation")
	require.Contains(t, kube.patched, "deleted", "one unreachable owner does not hold up the others")
}

func TestKeepsNodeClaimWithUnknownOwner(t *testing.T) {
	gce := &computeReservations{lists: map[string]*compute.ReservationAggregatedList{"p": zoneC()}}
	kube := &fakeKubeClient{nodeClaims: []karpv1.NodeClaim{nodeClaimIn("unknown", karpv1.CapacityTypeReserved, "300", "")}}
	_, err := NewController(kube, gce.newProvider(t)).Reconcile(context.Background())
	require.NoError(t, err)
	require.Empty(t, kube.patched)
	require.Empty(t, gce.listed)
}
