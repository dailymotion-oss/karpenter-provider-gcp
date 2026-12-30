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
package instancetype

import (
	"context"
	"slices"
	"testing"

	"cloud.google.com/go/compute/apiv1/computepb"
	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	karpoptions "sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/operator/options"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/reservation"
)

// fakeReservationProvider reports a fixed number of free slots per reservation ID.
type fakeReservationProvider struct {
	reservation.Provider
	available map[string]int
}

func (f *fakeReservationProvider) Available(id string) int { return f.available[id] }

func reservedCapacityContext(enabled bool) context.Context {
	ctx := options.ToContext(context.Background(), &options.Options{VMMemoryOverheadPercent: 0.07})
	return karpoptions.ToContext(ctx, &karpoptions.Options{FeatureGates: karpoptions.FeatureGates{ReservedCapacity: enabled}})
}

// newReservedTestProvider offers n2-standard-4 and the GPU machine g2-standard-16 in us-central1-a.
func newReservedTestProvider(available map[string]int) *DefaultProvider {
	p := newTestProvider()
	p.instanceTypesByName["g2-standard-16"] = &computepb.MachineType{
		Name:      lo.ToPtr("g2-standard-16"),
		GuestCpus: lo.ToPtr[int32](16),
		MemoryMb:  lo.ToPtr[int32](65536),
		Accelerators: []*computepb.Accelerators{{
			GuestAcceleratorType:  lo.ToPtr("nvidia-l4"),
			GuestAcceleratorCount: lo.ToPtr[int32](1),
		}},
	}
	p.instanceTypesOfferings["g2-standard-16"] = sets.New("us-central1-a")
	p.reservationProvider = &fakeReservationProvider{available: available}
	return p
}

func l4Reservation(id string) v1alpha1.Reservation {
	return v1alpha1.Reservation{
		ID: id, Name: "gpu-" + id, Project: "p", Zone: "us-central1-a", MachineType: "g2-standard-16", Status: reservation.StatusReady,
		GuestAccelerators: []v1alpha1.ReservationAccelerator{{Type: "nvidia-l4", Count: 1}},
	}
}

func reservedNodeClass(reservations ...v1alpha1.Reservation) *v1alpha1.GCENodeClass {
	return &v1alpha1.GCENodeClass{Status: v1alpha1.GCENodeClassStatus{Reservations: reservations}}
}

func listInstanceType(t *testing.T, ctx context.Context, p *DefaultProvider, nodeClass *v1alpha1.GCENodeClass, name string) *cloudprovider.InstanceType {
	t.Helper()
	instanceTypes, err := p.List(ctx, nodeClass)
	require.NoError(t, err)
	it, ok := lo.Find(instanceTypes, func(it *cloudprovider.InstanceType) bool { return it.Name == name })
	require.True(t, ok, "instance type %s is not offered", name)
	return it
}

func reservedOfferings(it *cloudprovider.InstanceType) cloudprovider.Offerings {
	return lo.Filter(it.Offerings, func(o *cloudprovider.Offering, _ int) bool {
		return o.CapacityType() == karpv1.CapacityTypeReserved
	})
}

func TestReservedOfferingForMatchingReservation(t *testing.T) {
	p := newReservedTestProvider(map[string]int{"100": 2})
	it := listInstanceType(t, reservedCapacityContext(true), p, reservedNodeClass(l4Reservation("100")), "g2-standard-16")

	reserved := reservedOfferings(it)
	require.Len(t, reserved, 1)
	offering := reserved[0]
	require.Equal(t, "us-central1-a", offering.Zone())
	require.Equal(t, "100", offering.ReservationID())
	require.Equal(t, 2, offering.ReservationCapacity)
	require.True(t, offering.Launchable())

	// The reserved offering is the cheapest, so core picks it before spot and on-demand.
	require.Same(t, offering, it.Offerings.Cheapest())
	require.Positive(t, offering.Price)

	// Spot and on-demand stay offered, outside any reservation: a NodeClaim core pinned to
	// the reservation matches the reserved offering only.
	pinned := scheduling.NewRequirements(
		scheduling.NewRequirement(karpv1.CapacityTypeLabelKey, corev1.NodeSelectorOpIn, karpv1.CapacityTypeReserved),
		scheduling.NewRequirement(cloudprovider.ReservationIDLabel, corev1.NodeSelectorOpIn, "100"),
	)
	require.Equal(t, cloudprovider.Offerings{offering}, it.Offerings.Compatible(pinned))
	for _, capacityType := range []string{karpv1.CapacityTypeSpot, karpv1.CapacityTypeOnDemand} {
		others := lo.Filter(it.Offerings, func(o *cloudprovider.Offering, _ int) bool { return o.CapacityType() == capacityType })
		require.Len(t, others, 1)
		require.Equal(t, corev1.NodeSelectorOpDoesNotExist, others[0].Requirements.Get(cloudprovider.ReservationIDLabel).Operator())
	}

	// The instance type advertises the capacity type and the reservation.
	require.True(t, it.Requirements.Get(karpv1.CapacityTypeLabelKey).Has(karpv1.CapacityTypeReserved))
	require.Equal(t, []string{"100"}, it.Requirements.Get(cloudprovider.ReservationIDLabel).Values())
}

func offeringZones(offerings cloudprovider.Offerings) []string {
	zones := lo.Uniq(lo.Map(offerings, func(o *cloudprovider.Offering, _ int) string { return o.Zone() }))
	slices.Sort(zones)
	return zones
}

// The cluster's zones are those of its region; an instance type has offerings only in the
// zones Compute Engine offers its machine type in.
func TestNoOfferingInAZoneWithoutTheMachineType(t *testing.T) {
	p := newReservedTestProvider(nil)
	p.gkeProvider = &fakeGKEProvider{zones: []string{"us-central1-a", "us-central1-b", "us-central1-c"}}
	p.instanceTypesOfferings["n2-standard-4"] = sets.New("us-central1-a", "us-central1-c")

	ctx := reservedCapacityContext(false)
	require.Equal(t, []string{"us-central1-a", "us-central1-c"},
		offeringZones(listInstanceType(t, ctx, p, reservedNodeClass(), "n2-standard-4").Offerings))
	require.Equal(t, []string{"us-central1-a"},
		offeringZones(listInstanceType(t, ctx, p, reservedNodeClass(), "g2-standard-16").Offerings))
}

func TestReservedOfferingOnlyInAZoneWithTheMachineType(t *testing.T) {
	p := newReservedTestProvider(map[string]int{"100": 1, "200": 1})
	p.gkeProvider = &fakeGKEProvider{zones: []string{"us-central1-a", "us-central1-b", "us-central1-c"}}
	p.instanceTypesOfferings["g2-standard-16"] = sets.New("us-central1-a", "us-central1-c")

	inC, inB := l4Reservation("100"), l4Reservation("200")
	inC.Zone, inB.Zone = "us-central1-c", "us-central1-b"

	it := listInstanceType(t, reservedCapacityContext(true), p, reservedNodeClass(inC, inB), "g2-standard-16")
	reserved := reservedOfferings(it)
	require.Len(t, reserved, 1)
	require.Equal(t, "us-central1-c", reserved[0].Zone())
	require.Equal(t, "100", reserved[0].ReservationID())
}

func TestReservedOfferingPerReservation(t *testing.T) {
	p := newReservedTestProvider(map[string]int{"100": 1, "200": 3})
	it := listInstanceType(t, reservedCapacityContext(true), p, reservedNodeClass(l4Reservation("100"), l4Reservation("200")), "g2-standard-16")

	capacities := map[string]int{}
	for _, offering := range reservedOfferings(it) {
		capacities[offering.ReservationID()] = offering.ReservationCapacity
	}
	require.Equal(t, map[string]int{"100": 1, "200": 3}, capacities)
	require.ElementsMatch(t, []string{"100", "200"}, it.Requirements.Get(cloudprovider.ReservationIDLabel).Values())
}

func TestFullReservationKeepsAnUnlaunchableOffering(t *testing.T) {
	p := newReservedTestProvider(map[string]int{"100": 0})
	it := listInstanceType(t, reservedCapacityContext(true), p, reservedNodeClass(l4Reservation("100")), "g2-standard-16")

	reserved := reservedOfferings(it)
	require.Len(t, reserved, 1)
	require.True(t, reserved[0].Available, "a full reservation is healthy, only out of capacity")
	require.Zero(t, reserved[0].ReservationCapacity)
	require.False(t, reserved[0].Launchable())

	// The scheduler falls back to the capacity types that can still launch.
	launchable := lo.Map(it.Offerings.Launchable(), func(o *cloudprovider.Offering, _ int) string { return o.CapacityType() })
	require.ElementsMatch(t, []string{karpv1.CapacityTypeSpot, karpv1.CapacityTypeOnDemand}, launchable)
}

func TestNoReservedOfferingForMismatchedReservation(t *testing.T) {
	mutate := func(f func(*v1alpha1.Reservation)) v1alpha1.Reservation {
		r := l4Reservation("100")
		f(&r)
		return r
	}
	tests := map[string]struct {
		reservation    v1alpha1.Reservation
		minCPUPlatform string
	}{
		"machine type":             {reservation: mutate(func(r *v1alpha1.Reservation) { r.MachineType = "g2-standard-8" })},
		"zone outside the cluster": {reservation: mutate(func(r *v1alpha1.Reservation) { r.Zone = "us-central1-f" })},
		"accelerator type":         {reservation: mutate(func(r *v1alpha1.Reservation) { r.GuestAccelerators[0].Type = "nvidia-tesla-t4" })},
		"accelerator count":        {reservation: mutate(func(r *v1alpha1.Reservation) { r.GuestAccelerators[0].Count = 2 })},
		"no accelerator":           {reservation: mutate(func(r *v1alpha1.Reservation) { r.GuestAccelerators = nil })},
		"local SSDs":               {reservation: mutate(func(r *v1alpha1.Reservation) { r.LocalSSDCount = 1 })},
		"reservation CPU platform": {reservation: mutate(func(r *v1alpha1.Reservation) { r.MinCPUPlatform = "Intel Cascade Lake" })},
		"node class CPU platform":  {reservation: l4Reservation("100"), minCPUPlatform: "Intel Cascade Lake"},
		"not ready":                {reservation: mutate(func(r *v1alpha1.Reservation) { r.Status = "CREATING" })},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			p := newReservedTestProvider(map[string]int{"100": 2})
			nodeClass := reservedNodeClass(tt.reservation)
			nodeClass.Spec.MinCpuPlatform = tt.minCPUPlatform
			it := listInstanceType(t, reservedCapacityContext(true), p, nodeClass, "g2-standard-16")

			require.Empty(t, reservedOfferings(it))
			require.Equal(t, corev1.NodeSelectorOpDoesNotExist, it.Requirements.Get(cloudprovider.ReservationIDLabel).Operator())
			require.False(t, it.Requirements.Get(karpv1.CapacityTypeLabelKey).Has(karpv1.CapacityTypeReserved))
		})
	}
}

func TestReservedOfferingMatchesCPUPlatform(t *testing.T) {
	r := l4Reservation("100")
	r.MinCPUPlatform = "Intel Cascade Lake"
	nodeClass := reservedNodeClass(r)
	nodeClass.Spec.MinCpuPlatform = "Intel Cascade Lake"
	p := newReservedTestProvider(map[string]int{"100": 1})
	require.Len(t, reservedOfferings(listInstanceType(t, reservedCapacityContext(true), p, nodeClass, "g2-standard-16")), 1)

	// "Automatic" on either side means no minimum platform.
	automatic := l4Reservation("100")
	automatic.MinCPUPlatform = "Automatic"
	require.Len(t, reservedOfferings(listInstanceType(t, reservedCapacityContext(true), p, reservedNodeClass(automatic), "g2-standard-16")), 1)
}

func TestReservationNeverYieldsSpotOffering(t *testing.T) {
	p := newReservedTestProvider(map[string]int{"100": 2})
	it := listInstanceType(t, reservedCapacityContext(true), p, reservedNodeClass(l4Reservation("100")), "g2-standard-16")

	for _, offering := range it.Offerings {
		if offering.Requirements.Get(cloudprovider.ReservationIDLabel).Has("100") {
			require.Equal(t, karpv1.CapacityTypeReserved, offering.CapacityType())
		}
	}
	// A NodeClaim limited to spot cannot reach the reservation.
	for _, offering := range it.Offerings.Compatible(cloudprovider.SpotRequirement) {
		require.Equal(t, karpv1.CapacityTypeSpot, offering.CapacityType())
		require.Zero(t, offering.ReservationCapacity)
	}
}

func TestReservedCapacityGateOffLeavesOfferingsUnchanged(t *testing.T) {
	nodeClass := reservedNodeClass(l4Reservation("100"))
	baseline := listInstanceType(t, reservedCapacityContext(false), newTestProvider(), &v1alpha1.GCENodeClass{}, "n2-standard-4")

	p := newReservedTestProvider(map[string]int{"100": 2})
	for _, name := range []string{"n2-standard-4", "g2-standard-16"} {
		it := listInstanceType(t, reservedCapacityContext(false), p, nodeClass, name)
		require.Empty(t, reservedOfferings(it))
		require.False(t, it.Requirements.Has(cloudprovider.ReservationIDLabel))
		for _, offering := range it.Offerings {
			require.False(t, offering.Requirements.Has(cloudprovider.ReservationIDLabel))
		}
	}
	gateOff := listInstanceType(t, reservedCapacityContext(false), p, nodeClass, "n2-standard-4")
	require.Equal(t, baseline.Requirements.String(), gateOff.Requirements.String())
	require.Len(t, gateOff.Offerings, len(baseline.Offerings))
}
