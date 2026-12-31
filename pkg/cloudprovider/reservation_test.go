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
package cloudprovider

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/api/compute/v1"
	"google.golang.org/api/option"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	karpcloudprovider "sigs.k8s.io/karpenter/pkg/cloudprovider"
	karpopts "sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/instance"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/reservation"
)

// ownedReservations answers Exists from the reservation IDs each project owns. A project
// absent from the map cannot be listed.
type ownedReservations struct {
	reservation.Provider
	byProject map[string][]string
	asked     []string
}

func (o *ownedReservations) Exists(_ context.Context, project, id string) (bool, error) {
	o.asked = append(o.asked, project)
	ids, ok := o.byProject[project]
	if !ok {
		return false, errors.New("partial listing")
	}
	return slices.Contains(ids, id), nil
}

func reservedNodeClaim(id, owner string) *karpv1.NodeClaim {
	nc := &karpv1.NodeClaim{}
	nc.Labels = map[string]string{karpv1.CapacityTypeLabelKey: karpv1.CapacityTypeReserved, v1alpha1.LabelReservationID: id}
	if owner != "" {
		nc.Annotations = map[string]string{v1alpha1.AnnotationReservationProject: owner}
	}
	return nc
}

func reservedCapacityContext(enabled bool) context.Context {
	return karpopts.ToContext(context.Background(), &karpopts.Options{FeatureGates: karpopts.FeatureGates{ReservedCapacity: enabled}})
}

func TestIsReservationDrifted(t *testing.T) {
	t.Parallel()
	selecting := &v1alpha1.GCENodeClass{Status: v1alpha1.GCENodeClassStatus{Reservations: []v1alpha1.Reservation{{ID: "100"}}}}
	tests := map[string]struct {
		nodeClaim *karpv1.NodeClaim
		gateOff   bool
		want      karpcloudprovider.DriftReason
		wantErr   bool
		wantAsked []string
	}{
		"selected reservation":                        {nodeClaim: reservedNodeClaim("100", "p")},
		"deselected reservation keeps its slot":       {nodeClaim: reservedNodeClaim("200", "p"), want: ReservationDrift, wantAsked: []string{"p"}},
		"deleted reservation is demoted, not drifted": {nodeClaim: reservedNodeClaim("300", "p"), wantAsked: []string{"p"}},
		"deselected shared reservation":               {nodeClaim: reservedNodeClaim("400", "owner"), want: ReservationDrift, wantAsked: []string{"owner"}},
		"owner cannot be listed":                      {nodeClaim: reservedNodeClaim("500", "unreachable"), wantErr: true, wantAsked: []string{"unreachable"}},
		"unknown owner cannot be shown to be gone":    {nodeClaim: reservedNodeClaim("200", ""), want: ReservationDrift},
		"gate off asks nothing":                       {nodeClaim: reservedNodeClaim("200", "p"), gateOff: true},
		"on-demand":                                   {nodeClaim: &karpv1.NodeClaim{}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			reservations := &ownedReservations{byProject: map[string][]string{"p": {"100", "200"}, "owner": {"400"}}}
			cp := &CloudProvider{reservationProvider: reservations}
			got, err := cp.isReservationDrifted(reservedCapacityContext(!tt.gateOff), tt.nodeClaim, selecting)
			require.Equal(t, tt.wantErr, err != nil)
			require.Equal(t, tt.want, got)
			require.Equal(t, tt.wantAsked, reservations.asked)
		})
	}
}

// After a restart the provider has listed nothing, and the node class no longer names the
// project that shares the reservation. The reservation still exists, so the node is drifted.
func TestSharedReservationDeselectedBeforeRestartIsDrifted(t *testing.T) {
	t.Parallel()
	var listedProjects []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		project := strings.Split(strings.TrimPrefix(r.URL.Path, "/projects/"), "/")[0]
		listedProjects = append(listedProjects, project)
		list := &compute.ReservationAggregatedList{}
		if project == "owner" {
			list.Items = map[string]compute.ReservationsScopedList{"zones/us-central1-a": {Reservations: []*compute.Reservation{{
				Id: 400, Name: "shared", Status: "READY", Zone: "zones/us-central1-a",
				SpecificReservation: &compute.AllocationSpecificSKUReservation{Count: 1, InUseCount: 1,
					InstanceProperties: &compute.AllocationSpecificSKUAllocationReservedInstanceProperties{MachineType: "n2-standard-4"}},
			}}}}
		}
		_ = json.NewEncoder(w).Encode(list)
	}))
	t.Cleanup(srv.Close)
	svc, err := compute.NewService(context.Background(), option.WithEndpoint(srv.URL+"/"), option.WithoutAuthentication())
	require.NoError(t, err)
	freshProvider := reservation.NewDefaultProvider(svc, "p", "us-central1")

	nodeClass := &v1alpha1.GCENodeClass{ObjectMeta: metav1.ObjectMeta{Name: "default"}}
	nodeClass.Spec.ReservationSelectorTerms = []v1alpha1.ReservationSelectorTerm{{Name: "local"}}
	nodePool := &karpv1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "pool"}, Spec: karpv1.NodePoolSpec{Template: karpv1.NodeClaimTemplate{Spec: karpv1.NodeClaimTemplateSpec{
		NodeClassRef: &karpv1.NodeClassReference{Group: "karpenter.k8s.gcp", Kind: "GCENodeClass", Name: "default"},
	}}}}
	provider := New(reproClient{nodePool: nodePool, nodeClass: nodeClass}, reproEvents{}, reproTypes{}, nil, nil, freshProvider)
	nodeClaim := reservedNodeClaim("400", "owner")
	nodeClaim.Labels[karpv1.NodePoolLabelKey] = "pool"

	drifted, err := provider.IsDrifted(reservedCapacityContext(true), nodeClaim)
	require.NoError(t, err)
	require.Equal(t, ReservationDrift, drifted)
	require.Equal(t, []string{"owner"}, listedProjects)
}

// A reserved node is identified by what was read back from its VM, whichever reservation
// affinity it was launched with: one launched with ANY_RESERVATION into a selected
// reservation is not drifted, and nothing is asked of Compute Engine to tell.
func TestReservedNodeReadBackFromItsInstanceIsNotDrifted(t *testing.T) {
	t.Parallel()
	selecting := &v1alpha1.GCENodeClass{Status: v1alpha1.GCENodeClassStatus{Reservations: []v1alpha1.Reservation{{ID: "100"}}}}
	reservations := &ownedReservations{byProject: map[string][]string{"p": {"100"}}}
	cp := &CloudProvider{reservationProvider: reservations}
	it := &karpcloudprovider.InstanceType{Name: "g2-standard-8", Overhead: &karpcloudprovider.InstanceTypeOverhead{}, Requirements: scheduling.NewRequirements()}

	nodeClaim := cp.instanceToNodeClaim(&instance.Instance{Name: "vm", Type: it.Name, CapacityType: karpv1.CapacityTypeReserved, CapacityReservationID: "100", CapacityReservationProject: "p"}, it)
	drifted, err := cp.isReservationDrifted(reservedCapacityContext(true), nodeClaim, selecting)
	require.NoError(t, err)
	require.Empty(t, drifted)
	require.Empty(t, reservations.asked)

	// An on-demand node of the same node class (NO_RESERVATION) is not looked at.
	onDemand := cp.instanceToNodeClaim(&instance.Instance{Name: "vm", Type: it.Name, CapacityType: karpv1.CapacityTypeOnDemand}, it)
	drifted, err = cp.isReservationDrifted(reservedCapacityContext(true), onDemand, selecting)
	require.NoError(t, err)
	require.Empty(t, drifted)
}

func TestInstanceToNodeClaimLabelsReservation(t *testing.T) {
	t.Parallel()
	// With a single reservation the instance type requirement is single-valued, so the label
	// would leak onto every node of that type if it came from the instance type.
	it := &karpcloudprovider.InstanceType{Name: "g2-standard-16", Overhead: &karpcloudprovider.InstanceTypeOverhead{}, Requirements: scheduling.NewRequirements(
		scheduling.NewRequirement(v1alpha1.LabelReservationID, corev1.NodeSelectorOpIn, "100"),
	)}
	cp := &CloudProvider{}

	reserved := cp.instanceToNodeClaim(&instance.Instance{Name: "vm", Type: it.Name, CapacityType: karpv1.CapacityTypeReserved, CapacityReservationID: "100", CapacityReservationProject: "owner"}, it)
	require.Equal(t, karpv1.CapacityTypeReserved, reserved.Labels[karpv1.CapacityTypeLabelKey])
	require.Equal(t, "100", reserved.Labels[v1alpha1.LabelReservationID])
	require.Equal(t, "owner", reserved.Annotations[v1alpha1.AnnotationReservationProject])

	for _, capacityType := range []string{karpv1.CapacityTypeOnDemand, karpv1.CapacityTypeSpot} {
		other := cp.instanceToNodeClaim(&instance.Instance{Name: "vm", Type: it.Name, CapacityType: capacityType}, it)
		require.Equal(t, capacityType, other.Labels[karpv1.CapacityTypeLabelKey])
		require.NotContains(t, other.Labels, v1alpha1.LabelReservationID)
		require.NotContains(t, other.Annotations, v1alpha1.AnnotationReservationProject)
	}
}
