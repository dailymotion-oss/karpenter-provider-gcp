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
package instance

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/api/compute/v1"
	corev1 "k8s.io/api/core/v1"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	karpoptions "sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/offerings/unavailableofferings"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/reservation"
)

// recordingReservationProvider records what the instance provider reports about reservations.
type recordingReservationProvider struct {
	reservation.Provider
	launched    []string
	unavailable map[string]time.Duration
}

func (r *recordingReservationProvider) MarkLaunched(id string) { r.launched = append(r.launched, id) }

func (r *recordingReservationProvider) MarkUnavailable(_ context.Context, id, _ string, ttl time.Duration) {
	if r.unavailable == nil {
		r.unavailable = map[string]time.Duration{}
	}
	r.unavailable[id] = ttl
}

func reservedCapacityContext(enabled bool) context.Context {
	return karpoptions.ToContext(context.Background(), &karpoptions.Options{FeatureGates: karpoptions.FeatureGates{ReservedCapacity: enabled}})
}

func offering(capacityType, zone string, capacity int, extra ...*scheduling.Requirement) *cloudprovider.Offering {
	requirements := scheduling.NewRequirements(
		scheduling.NewRequirement(karpv1.CapacityTypeLabelKey, corev1.NodeSelectorOpIn, capacityType),
		scheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, zone),
	)
	requirements.Add(extra...)
	return &cloudprovider.Offering{Available: true, Requirements: requirements, ReservationCapacity: capacity}
}

func reservedOfferingFor(id, zone string, capacity int) *cloudprovider.Offering {
	return offering(karpv1.CapacityTypeReserved, zone, capacity,
		scheduling.NewRequirement(cloudprovider.ReservationIDLabel, corev1.NodeSelectorOpIn, id))
}

func unreservedOffering(capacityType, zone string) *cloudprovider.Offering {
	return offering(capacityType, zone, 0,
		scheduling.NewRequirement(cloudprovider.ReservationIDLabel, corev1.NodeSelectorOpDoesNotExist))
}

// reservedInstanceType is offered on demand, as spot, and through the given reserved offerings.
func reservedInstanceType(reserved ...*cloudprovider.Offering) *cloudprovider.InstanceType {
	it := makeNonGPUIT()
	it.Offerings = append(cloudprovider.Offerings{
		unreservedOffering(karpv1.CapacityTypeOnDemand, "us-central1-a"),
		unreservedOffering(karpv1.CapacityTypeSpot, "us-central1-a"),
	}, reserved...)
	return it
}

func nodeClaimAllowing(capacityTypes ...string) *karpv1.NodeClaim {
	return &karpv1.NodeClaim{Spec: karpv1.NodeClaimSpec{Requirements: []karpv1.NodeSelectorRequirementWithMinValues{
		{Key: karpv1.CapacityTypeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: capacityTypes},
	}}}
}

// pinnedNodeClaim is a NodeClaim as core creates it after reserving capacity in the reservations.
func pinnedNodeClaim(ids ...string) *karpv1.NodeClaim {
	nodeClaim := nodeClaimAllowing(karpv1.CapacityTypeReserved)
	nodeClaim.Spec.Requirements = append(nodeClaim.Spec.Requirements, karpv1.NodeSelectorRequirementWithMinValues{
		Key: cloudprovider.ReservationIDLabel, Operator: corev1.NodeSelectorOpIn, Values: ids,
	})
	return nodeClaim
}

func reservedNodeClass(reservations ...v1alpha1.Reservation) *v1alpha1.GCENodeClass {
	nodeClass := imagesReadyNodeClass()
	nodeClass.Spec.ReservationSelectorTerms = []v1alpha1.ReservationSelectorTerm{{Zone: "us-central1-a"}}
	nodeClass.Status.Reservations = reservations
	return nodeClass
}

// testReservation is a reservation that must be targeted by name.
func testReservation(id string) v1alpha1.Reservation {
	return v1alpha1.Reservation{ID: id, Name: "gpu-" + id, Project: "test-project", Zone: "us-central1-a", MachineType: "n2-standard-4", Status: reservation.StatusReady, SpecificReservationRequired: true}
}

// autoConsumedReservation is a reservation Compute Engine refuses to have targeted by name.
func autoConsumedReservation(id string) v1alpha1.Reservation {
	r := testReservation(id)
	r.SpecificReservationRequired = false
	return r
}

func TestGetCapacityTypePrefersReservationWithCapacity(t *testing.T) {
	t.Parallel()
	p := makeProvider()
	all := []string{karpv1.CapacityTypeReserved, karpv1.CapacityTypeSpot, karpv1.CapacityTypeOnDemand}
	withCapacity := []*cloudprovider.InstanceType{reservedInstanceType(reservedOfferingFor("100", "us-central1-a", 1))}
	full := []*cloudprovider.InstanceType{reservedInstanceType(reservedOfferingFor("100", "us-central1-a", 0))}

	require.Equal(t, karpv1.CapacityTypeReserved, p.getCapacityType(nodeClaimAllowing(all...), withCapacity))
	require.Equal(t, karpv1.CapacityTypeReserved, p.getCapacityType(pinnedNodeClaim("100"), withCapacity))
	require.Equal(t, karpv1.CapacityTypeSpot, p.getCapacityType(nodeClaimAllowing(all...), full), "a full reservation falls back to spot")
	require.Equal(t, karpv1.CapacityTypeOnDemand, p.getCapacityType(nodeClaimAllowing(karpv1.CapacityTypeReserved, karpv1.CapacityTypeOnDemand), full))
	require.Equal(t, karpv1.CapacityTypeSpot, p.getCapacityType(spotOrOnDemandNodeClaim(), withCapacity), "a NodeClaim that does not allow reserved never consumes a reservation")
	require.NotEqual(t, karpv1.CapacityTypeReserved, p.getCapacityType(pinnedNodeClaim("999"), withCapacity), "a NodeClaim pinned to another reservation does not take this one")
}

func TestReservedLaunchTargetsTheReservationOfTheNodeClaim(t *testing.T) {
	t.Parallel()
	it := reservedInstanceType(
		reservedOfferingFor("100", "us-central1-a", 1),
		reservedOfferingFor("200", "us-central1-b", 3),
		reservedOfferingFor("300", "us-central1-b", 0),
	)
	p := makeProvider()

	// The reservation with the most room wins, and decides the zone.
	zone, err := p.selectLaunchZone(context.Background(), nodeClaimAllowing(karpv1.CapacityTypeReserved), it, karpv1.CapacityTypeReserved)
	require.NoError(t, err)
	require.Equal(t, "us-central1-b", zone)

	// A NodeClaim core pinned to a reservation launches into that one only.
	zone, err = p.selectLaunchZone(context.Background(), pinnedNodeClaim("100"), it, karpv1.CapacityTypeReserved)
	require.NoError(t, err)
	require.Equal(t, "us-central1-a", zone)
	reserved, err := launchReservation(reservedNodeClass(testReservation("100"), testReservation("200")), pinnedNodeClaim("100"), it, zone)
	require.NoError(t, err)
	require.Equal(t, "gpu-100", reserved.Name)

	// A full reservation is not launched into; core hears it as insufficient capacity.
	_, err = p.selectLaunchZone(context.Background(), pinnedNodeClaim("300"), it, karpv1.CapacityTypeReserved)
	require.True(t, cloudprovider.IsInsufficientCapacityError(err))

	// Neither is a reservation the node class stopped selecting after the offering was built.
	_, err = launchReservation(reservedNodeClass(testReservation("200")), pinnedNodeClaim("100"), it, "us-central1-a")
	require.True(t, cloudprovider.IsInsufficientCapacityError(err))
}

func TestApplyReservationAffinity(t *testing.T) {
	t.Parallel()
	local := testReservation("100")
	shared := testReservation("200")
	shared.Project = "owner-project"
	auto := autoConsumedReservation("300")
	sharedAuto := autoConsumedReservation("400")
	sharedAuto.Project = "owner-project"
	selecting := reservedNodeClass(local)
	tests := map[string]struct {
		ctx          context.Context
		nodeClass    *v1alpha1.GCENodeClass
		capacityType string
		reserved     *v1alpha1.Reservation
		want         *compute.ReservationAffinity
		wantLabel    string
		wantPending  string
	}{
		"automatically consumed reservation is not targeted by name": {
			ctx: reservedCapacityContext(true), nodeClass: selecting, capacityType: karpv1.CapacityTypeReserved, reserved: &auto,
			want:        &compute.ReservationAffinity{ConsumeReservationType: "ANY_RESERVATION"},
			wantPending: "300",
		},
		"neither is a shared one": {
			ctx: reservedCapacityContext(true), nodeClass: selecting, capacityType: karpv1.CapacityTypeReserved, reserved: &sharedAuto,
			want:        &compute.ReservationAffinity{ConsumeReservationType: "ANY_RESERVATION"},
			wantPending: "400",
		},
		"reserved targets the reservation by name": {
			ctx: reservedCapacityContext(true), nodeClass: selecting, capacityType: karpv1.CapacityTypeReserved, reserved: &local,
			want:      &compute.ReservationAffinity{ConsumeReservationType: "SPECIFIC_RESERVATION", Key: "compute.googleapis.com/reservation-name", Values: []string{"gpu-100"}},
			wantLabel: "100",
		},
		"shared reservation is targeted by its project path": {
			ctx: reservedCapacityContext(true), nodeClass: selecting, capacityType: karpv1.CapacityTypeReserved, reserved: &shared,
			want:      &compute.ReservationAffinity{ConsumeReservationType: "SPECIFIC_RESERVATION", Key: "compute.googleapis.com/reservation-name", Values: []string{"projects/owner-project/reservations/gpu-200"}},
			wantLabel: "200",
		},
		"on-demand of a selecting node class consumes no reservation": {
			ctx: reservedCapacityContext(true), nodeClass: selecting, capacityType: karpv1.CapacityTypeOnDemand,
			want: &compute.ReservationAffinity{ConsumeReservationType: "NO_RESERVATION"},
		},
		"spot is left alone":                            {ctx: reservedCapacityContext(true), nodeClass: selecting, capacityType: karpv1.CapacityTypeSpot},
		"on-demand without selector terms is unchanged": {ctx: reservedCapacityContext(true), nodeClass: imagesReadyNodeClass(), capacityType: karpv1.CapacityTypeOnDemand},
		"on-demand with the gate off is unchanged":      {ctx: reservedCapacityContext(false), nodeClass: selecting, capacityType: karpv1.CapacityTypeOnDemand},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			instance := &compute.Instance{Labels: map[string]string{}}
			p := &DefaultProvider{projectID: "test-project"}
			p.applyReservationAffinity(tt.ctx, instance, tt.nodeClass, tt.capacityType, tt.reserved)
			require.Equal(t, tt.want, instance.ReservationAffinity)
			require.Equal(t, tt.wantLabel, instance.Labels[reservation.InstanceLabelKey])
			require.Equal(t, tt.wantPending, instance.Labels[reservation.PendingInstanceLabelKey])
			require.NotContains(t, instance.Labels, reservation.InstanceProjectLabelKey)
		})
	}
}

func TestResolveCapacityTypeReadsReservationBack(t *testing.T) {
	t.Parallel()
	specific := &compute.ReservationAffinity{ConsumeReservationType: "SPECIFIC_RESERVATION", Key: reservation.AffinityKey, Values: []string{"gpu-100"}}
	label := map[string]string{reservation.InstanceLabelKey: "100"}
	tests := map[string]struct {
		instance        *compute.Instance
		wantType        string
		wantReservation string
	}{
		"reserved":                       {instance: &compute.Instance{Labels: label, ReservationAffinity: specific, Scheduling: &compute.Scheduling{ProvisioningModel: "STANDARD"}}, wantType: karpv1.CapacityTypeReserved, wantReservation: "100"},
		"reserved without scheduling":    {instance: &compute.Instance{Labels: label, ReservationAffinity: specific}, wantType: karpv1.CapacityTypeReserved, wantReservation: "100"},
		"spot":                           {instance: &compute.Instance{Scheduling: &compute.Scheduling{ProvisioningModel: "SPOT"}}, wantType: karpv1.CapacityTypeSpot},
		"spot never reads as reserved":   {instance: &compute.Instance{Labels: label, ReservationAffinity: specific, Scheduling: &compute.Scheduling{ProvisioningModel: "SPOT"}}, wantType: karpv1.CapacityTypeSpot},
		"on-demand":                      {instance: &compute.Instance{}, wantType: karpv1.CapacityTypeOnDemand},
		"on-demand opting out":           {instance: &compute.Instance{ReservationAffinity: &compute.ReservationAffinity{ConsumeReservationType: "NO_RESERVATION"}}, wantType: karpv1.CapacityTypeOnDemand},
		"targeted by someone else":       {instance: &compute.Instance{ReservationAffinity: specific}, wantType: karpv1.CapacityTypeOnDemand},
		"confirmed in any reservation":   {instance: &compute.Instance{Labels: label, ReservationAffinity: &compute.ReservationAffinity{ConsumeReservationType: "ANY_RESERVATION"}}, wantType: karpv1.CapacityTypeReserved, wantReservation: "100"},
		"consumption not confirmed yet":  {instance: &compute.Instance{Labels: map[string]string{reservation.PendingInstanceLabelKey: "100"}, ReservationAffinity: &compute.ReservationAffinity{ConsumeReservationType: "ANY_RESERVATION"}}, wantType: karpv1.CapacityTypeOnDemand},
		"default affinity of other VMs":  {instance: &compute.Instance{ReservationAffinity: &compute.ReservationAffinity{ConsumeReservationType: "ANY_RESERVATION"}}, wantType: karpv1.CapacityTypeOnDemand},
		"label while opting out":         {instance: &compute.Instance{Labels: label, ReservationAffinity: &compute.ReservationAffinity{ConsumeReservationType: "NO_RESERVATION"}}, wantType: karpv1.CapacityTypeOnDemand},
		"label without any affinity set": {instance: &compute.Instance{Labels: label}, wantType: karpv1.CapacityTypeOnDemand},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			capacityType, reservationID := resolveCapacityType(tt.instance)
			require.Equal(t, tt.wantType, capacityType)
			require.Equal(t, tt.wantReservation, reservationID)
		})
	}

	// An adopted VM keeps what was read back from it, including the project that owns its
	// reservation: the cluster's for a reservation targeted by name, the one in the path for
	// a shared reservation.
	p := &DefaultProvider{projectID: "test-project"}
	adopted := p.adoptExistingInstance(context.Background(),
		&compute.Instance{Name: "karpenter-claim", Labels: label, ReservationAffinity: specific}, karpv1.CapacityTypeReserved, "100")
	require.Equal(t, karpv1.CapacityTypeReserved, adopted.CapacityType)
	require.Equal(t, "100", adopted.CapacityReservationID)
	require.Equal(t, "test-project", adopted.CapacityReservationProject)

	shared := &compute.Instance{Name: "karpenter-claim", Labels: label, ReservationAffinity: &compute.ReservationAffinity{
		ConsumeReservationType: "SPECIFIC_RESERVATION", Key: reservation.AffinityKey, Values: []string{"projects/owner-project/reservations/gpu-100"},
	}}
	capacityType, reservationID := resolveCapacityType(shared)
	require.Equal(t, "owner-project", p.adoptExistingInstance(context.Background(), shared, capacityType, reservationID).CapacityReservationProject)
	require.Empty(t, p.adoptExistingInstance(context.Background(), &compute.Instance{Name: "karpenter-claim"}, karpv1.CapacityTypeOnDemand, "").CapacityReservationProject)
}

// launchReserved runs a reserved launch of a NodeClaim pinned to reservation 100 against a
// Compute Engine that answers the insert with respond.
func launchReserved(t *testing.T, respond func(w http.ResponseWriter, inserted *compute.Instance)) (*compute.Instance, bool, error, *recordingReservationProvider, *unavailableofferings.UnavailableOfferings) {
	t.Helper()
	provider := newFakeComputeProvider(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			writeJSON(w, &compute.Operation{Name: "created", Status: "DONE"})
			return
		}
		var inserted compute.Instance
		if err := json.NewDecoder(r.Body).Decode(&inserted); err != nil {
			t.Errorf("decode Compute request: %v", err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		respond(w, &inserted)
	}))
	reservations := &recordingReservationProvider{}
	provider.reservationProvider = reservations
	provider.unavailableOfferings = unavailableofferings.NewUnavailableOfferings()
	provider.computeDefaultSA = "node@test-project.iam.gserviceaccount.com"
	nodeClass := reservedNodeClass(testReservation("100"))
	cluster := makeCluster("projects/p/global/networks/default", "regions/us-central1/subnetworks/target-subnet", "cluster-pods", false)

	instance, _, retryable, err := provider.createInstanceWithPodRanges(reservedCapacityContext(true), pinnedNodeClaim("100"), nodeClass,
		reservedInstanceType(reservedOfferingFor("100", "us-central1-a", 1)),
		makeSourceMetadata("cloud.google.com/gke-np-default-subnet=source-subnet,cloud.google.com/gke-np-default-pod-range=source-pods"),
		cluster, "us-central1-a", "test-node", karpv1.CapacityTypeReserved, nil, 0, nil, testLaunchImage(nodeClass))
	return instance, retryable, err, reservations, provider.unavailableOfferings
}

func TestReservedLaunchSetsSpecificReservationAffinity(t *testing.T) {
	t.Parallel()
	var inserted *compute.Instance
	instance, _, err, reservations, _ := launchReserved(t, func(w http.ResponseWriter, got *compute.Instance) {
		inserted = got
		writeJSON(w, &compute.Operation{Name: "created", Status: "DONE"})
	})
	require.NoError(t, err)

	require.NotNil(t, inserted.ReservationAffinity)
	require.Equal(t, "SPECIFIC_RESERVATION", inserted.ReservationAffinity.ConsumeReservationType)
	require.Equal(t, "compute.googleapis.com/reservation-name", inserted.ReservationAffinity.Key)
	require.Equal(t, []string{"gpu-100"}, inserted.ReservationAffinity.Values)
	require.Equal(t, "100", inserted.Labels[reservation.InstanceLabelKey])
	require.NotEqual(t, "SPOT", inserted.Scheduling.ProvisioningModel)
	require.False(t, inserted.Scheduling.Preemptible)

	// The slot is accounted for before the next listing, and the VM reads back as reserved.
	require.Equal(t, []string{"100"}, reservations.launched)
	capacityType, reservationID := resolveCapacityType(instance)
	require.Equal(t, karpv1.CapacityTypeReserved, capacityType)
	require.Equal(t, "100", reservationID)
}

func TestReservedLaunchWithoutCapacityMarksOnlyTheReservation(t *testing.T) {
	t.Parallel()
	tests := map[string]func(w http.ResponseWriter){
		"full reservation rejected on insert": func(w http.ResponseWriter) {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": map[string]any{
				"code":    400,
				"message": "Invalid value for field 'resource.reservationAffinity': '{  \"consumeReservationType\": \"SPECIFIC_RESERVATION\",  \"key\": \"compute.googleapis.com/reservation-name...'. No available resources in specified reservations [gpu-100].",
				"errors":  []map[string]string{{"reason": "invalid", "message": "Invalid value for field 'resource.reservationAffinity': No available resources in specified reservations [gpu-100]."}},
			}})
		},
		"deleted reservation": func(w http.ResponseWriter) {
			w.WriteHeader(http.StatusNotFound)
			writeJSON(w, map[string]any{"error": map[string]any{
				"code":    404,
				"message": "The resource 'projects/test-project/zones/us-central1-a/reservations/gpu-100' was not found",
				"errors":  []map[string]string{{"reason": "notFound", "message": "The resource 'projects/test-project/zones/us-central1-a/reservations/gpu-100' was not found"}},
			}})
		},
		"wording in another case": func(w http.ResponseWriter) {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": map[string]any{"code": 400, "message": "INVALID VALUE FOR FIELD 'RESOURCE.RESERVATIONAFFINITY': NO AVAILABLE RESOURCES IN SPECIFIED RESERVATIONS [GPU-100]."}})
		},
		"zone exhausted": func(w http.ResponseWriter) {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]any{"error": map[string]any{"errors": []map[string]string{{"reason": "ZONE_RESOURCE_POOL_EXHAUSTED"}}}})
		},
	}
	for name, respond := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			instance, retryable, err, reservations, unavailable := launchReserved(t, func(w http.ResponseWriter, _ *compute.Instance) { respond(w) })
			require.Nil(t, instance)
			require.Error(t, err)
			require.True(t, cloudprovider.IsInsufficientCapacityError(err), "core must delete the NodeClaim and schedule again: %v", err)
			require.True(t, retryable)

			require.Contains(t, reservations.unavailable, "100")
			require.Positive(t, reservations.unavailable["100"])
			require.Empty(t, reservations.launched)
			// The fallback capacity types of the same machine type and zone stay available.
			for _, capacityType := range []string{karpv1.CapacityTypeOnDemand, karpv1.CapacityTypeSpot, karpv1.CapacityTypeReserved} {
				require.False(t, unavailable.IsUnavailable("n2-standard-4", "us-central1-a", capacityType))
			}
		})
	}
}

func TestReservedLaunchKeepsUnrelatedFailures(t *testing.T) {
	t.Parallel()
	_, _, err, reservations, _ := launchReserved(t, func(w http.ResponseWriter, _ *compute.Instance) {
		w.WriteHeader(http.StatusForbidden)
		writeJSON(w, map[string]any{"error": map[string]any{"code": 403, "message": "Required 'compute.instances.create' permission", "errors": []map[string]string{{"reason": "forbidden"}}}})
	})
	require.Error(t, err)
	require.False(t, cloudprovider.IsInsufficientCapacityError(err))
	require.Empty(t, reservations.unavailable)
}

// A reserved VM counts against the same regional quota as an on-demand one, so the on-demand
// offerings are marked as an on-demand launch refused for quota would mark them.
func TestReservedLaunchOverQuotaAlsoMarksOnDemand(t *testing.T) {
	t.Parallel()
	provider := newFakeComputeProvider(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		writeJSON(w, map[string]any{"error": map[string]any{"code": 403, "message": "Quota 'NVIDIA_L4_GPUS' exceeded.", "errors": []map[string]string{{"reason": "quotaExceeded", "message": "Quota 'NVIDIA_L4_GPUS' exceeded."}}}})
	}))
	reservations := &recordingReservationProvider{}
	provider.reservationProvider = reservations
	provider.unavailableOfferings = unavailableofferings.NewUnavailableOfferings()
	provider.computeDefaultSA = "node@test-project.iam.gserviceaccount.com"
	nodeClass := reservedNodeClass(testReservation("100"))
	it := reservedInstanceType(reservedOfferingFor("100", "us-central1-a", 1))
	it.Offerings = append(it.Offerings, unreservedOffering(karpv1.CapacityTypeOnDemand, "us-central1-b"), unreservedOffering(karpv1.CapacityTypeSpot, "us-central1-b"))

	_, _, retryable, err := provider.createInstanceWithPodRanges(reservedCapacityContext(true), pinnedNodeClaim("100"), nodeClass, it,
		makeSourceMetadata("cloud.google.com/gke-np-default-subnet=source-subnet,cloud.google.com/gke-np-default-pod-range=source-pods"),
		makeCluster("projects/p/global/networks/default", "regions/us-central1/subnetworks/target-subnet", "cluster-pods", false),
		"us-central1-a", "test-node", karpv1.CapacityTypeReserved, nil, 0, nil, testLaunchImage(nodeClass))

	require.True(t, cloudprovider.IsInsufficientCapacityError(err))
	require.True(t, retryable)
	require.Contains(t, reservations.unavailable, "100")
	// Quotas are regional: on-demand is marked in every zone, as the on-demand path does.
	for _, zone := range []string{"us-central1-a", "us-central1-b"} {
		require.True(t, provider.unavailableOfferings.IsUnavailable("n2-standard-4", zone, karpv1.CapacityTypeOnDemand), zone)
		require.False(t, provider.unavailableOfferings.IsUnavailable("n2-standard-4", zone, karpv1.CapacityTypeSpot), zone)
	}
}

// reservedSpotAndOnDemandIT is spotAndOnDemandIT with a reserved offering for reservation 100.
func reservedSpotAndOnDemandIT(capacity int) *cloudprovider.InstanceType {
	it := spotAndOnDemandIT("n2-standard-4", 0.05, 0.2)
	for _, existing := range it.Offerings {
		existing.Requirements.Add(scheduling.NewRequirement(cloudprovider.ReservationIDLabel, corev1.NodeSelectorOpDoesNotExist))
	}
	reserved := reservedOfferingFor("100", "us-central1-a", capacity)
	reserved.Price = 0.2 / 10_000_000
	it.Offerings = append(it.Offerings, reserved)
	return it
}

// newReservedCreateProvider is newFakeCreateProvider with reservation support. Its fake
// Compute Engine refuses a reserved insert the way a full reservation is refused, a spot
// insert as a stockout when spotStockout is set, and accepts everything else.
func newReservedCreateProvider(t *testing.T, reservationFull, spotStockout bool) (*DefaultProvider, *recordingReservationProvider, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var inserts []string
	p := newFakeComputeProvider(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost:
			var inst compute.Instance
			if err := json.NewDecoder(r.Body).Decode(&inst); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			capacityType, reservationID := resolveCapacityType(&inst)
			mu.Lock()
			inserts = append(inserts, strings.TrimSuffix(capacityType+"/"+reservationID, "/"))
			mu.Unlock()
			switch {
			case capacityType == karpv1.CapacityTypeReserved && reservationFull:
				w.WriteHeader(http.StatusBadRequest)
				writeJSON(w, map[string]any{"error": map[string]any{"code": 400, "message": "Invalid value for field 'resource.reservationAffinity': No available resources in specified reservations [gpu-100]."}})
			case capacityType == karpv1.CapacityTypeSpot && spotStockout:
				w.WriteHeader(http.StatusBadRequest)
				writeJSON(w, map[string]any{"error": map[string]any{"errors": []map[string]string{{"reason": "ZONE_RESOURCE_POOL_EXHAUSTED"}}}})
			default:
				writeJSON(w, map[string]any{"name": "op-1", "status": "DONE"})
			}
		case strings.Contains(r.URL.Path, "/operations/"):
			writeJSON(w, map[string]any{"name": "op-1", "status": "DONE"})
		case strings.HasSuffix(r.URL.Path, "/aggregated/instances"):
			writeJSON(w, map[string]any{})
		default:
			http.NotFound(w, r)
		}
	}))
	useFakeCreateDependencies(p, "us-central1-a")
	reservations := &recordingReservationProvider{}
	p.reservationProvider = reservations
	return p, reservations, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(inserts)
	}
}

func TestCreate_LaunchesIntoReservationFirst(t *testing.T) {
	t.Parallel()
	p, reservations, inserts := newReservedCreateProvider(t, false, false)
	nodeClaim := nodeClaimAllowing(karpv1.CapacityTypeReserved, karpv1.CapacityTypeSpot, karpv1.CapacityTypeOnDemand)
	nodeClaim.Name = "reserved-first"

	instance, err := p.Create(reservedCapacityContext(true), reservedNodeClass(testReservation("100")), nodeClaim, []*cloudprovider.InstanceType{reservedSpotAndOnDemandIT(1)})

	require.NoError(t, err)
	require.Equal(t, karpv1.CapacityTypeReserved, instance.CapacityType)
	require.Equal(t, "100", instance.CapacityReservationID)
	require.Equal(t, "test-project", instance.CapacityReservationProject)
	require.Equal(t, []string{"reserved/100"}, inserts())
	require.Equal(t, []string{"100"}, reservations.launched)
}

func TestCreate_UnpinnedNodeClaimFallsBackFromReservationToSpotToOnDemand(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		spotStockout bool
		wantType     string
		wantInserts  []string
	}{
		"spot takes over":            {wantType: karpv1.CapacityTypeSpot, wantInserts: []string{"reserved/100", "spot"}},
		"on-demand when spot is out": {spotStockout: true, wantType: karpv1.CapacityTypeOnDemand, wantInserts: []string{"reserved/100", "spot", "on-demand"}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p, reservations, inserts := newReservedCreateProvider(t, true, tt.spotStockout)
			nodeClaim := nodeClaimAllowing(karpv1.CapacityTypeReserved, karpv1.CapacityTypeSpot, karpv1.CapacityTypeOnDemand)
			nodeClaim.Name = "fallback"

			instance, err := p.Create(reservedCapacityContext(true), reservedNodeClass(testReservation("100")), nodeClaim, []*cloudprovider.InstanceType{reservedSpotAndOnDemandIT(1)})

			require.NoError(t, err)
			require.Equal(t, tt.wantType, instance.CapacityType)
			require.Empty(t, instance.CapacityReservationID)
			require.Equal(t, tt.wantInserts, inserts())
			require.Contains(t, reservations.unavailable, "100")
			require.Empty(t, reservations.launched)
		})
	}
}

// Core pinned the NodeClaim to the reservation it reserved a slot in. When that launch fails
// the provider reports insufficient capacity and leaves the fallback to the scheduler.
func TestCreate_PinnedNodeClaimDoesNotFallBack(t *testing.T) {
	t.Parallel()
	p, reservations, inserts := newReservedCreateProvider(t, true, false)
	nodeClaim := pinnedNodeClaim("100")
	nodeClaim.Name = "pinned"

	instance, err := p.Create(reservedCapacityContext(true), reservedNodeClass(testReservation("100")), nodeClaim, []*cloudprovider.InstanceType{reservedSpotAndOnDemandIT(1)})

	require.Nil(t, instance)
	require.True(t, cloudprovider.IsInsufficientCapacityError(err), "%v", err)
	require.Equal(t, []string{"reserved/100"}, inserts())
	require.Contains(t, reservations.unavailable, "100")
}

// A reservation known to be full is not tried at all.
func TestCreate_FullReservationGoesStraightToSpot(t *testing.T) {
	t.Parallel()
	p, _, inserts := newReservedCreateProvider(t, true, false)
	nodeClaim := nodeClaimAllowing(karpv1.CapacityTypeReserved, karpv1.CapacityTypeSpot, karpv1.CapacityTypeOnDemand)
	nodeClaim.Name = "full"

	instance, err := p.Create(reservedCapacityContext(true), reservedNodeClass(testReservation("100")), nodeClaim, []*cloudprovider.InstanceType{reservedSpotAndOnDemandIT(0)})

	require.NoError(t, err)
	require.Equal(t, karpv1.CapacityTypeSpot, instance.CapacityType)
	require.Equal(t, []string{"spot"}, inserts())
}

// The on-demand fallback of a node class that selects reservations must not consume one.
func TestCreate_OnDemandFallbackOptsOutOfReservations(t *testing.T) {
	t.Parallel()
	var affinities []string
	p := newFakeComputeProvider(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost:
			var inst compute.Instance
			_ = json.NewDecoder(r.Body).Decode(&inst)
			affinity := ""
			if inst.ReservationAffinity != nil {
				affinity = inst.ReservationAffinity.ConsumeReservationType
			}
			affinities = append(affinities, affinity)
			writeJSON(w, map[string]any{"name": "op-1", "status": "DONE"})
		case strings.Contains(r.URL.Path, "/operations/"):
			writeJSON(w, map[string]any{"name": "op-1", "status": "DONE"})
		case strings.HasSuffix(r.URL.Path, "/aggregated/instances"):
			writeJSON(w, map[string]any{})
		default:
			http.NotFound(w, r)
		}
	}))
	useFakeCreateDependencies(p, "us-central1-a")
	p.reservationProvider = &recordingReservationProvider{}
	nodeClaim := nodeClaimAllowing(karpv1.CapacityTypeReserved, karpv1.CapacityTypeOnDemand)
	nodeClaim.Name = "opt-out"

	instance, err := p.Create(reservedCapacityContext(true), reservedNodeClass(testReservation("100")), nodeClaim, []*cloudprovider.InstanceType{reservedSpotAndOnDemandIT(0)})

	require.NoError(t, err)
	require.Equal(t, karpv1.CapacityTypeOnDemand, instance.CapacityType)
	require.Equal(t, []string{"NO_RESERVATION"}, affinities)
}
