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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/api/compute/v1"
	"google.golang.org/api/option"
	karpoptions "sigs.k8s.io/karpenter/pkg/operator/options"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
)

// l4Reservation mirrors a reservation of g2 machines as Compute Engine returns it.
func l4Reservation(id uint64, name, zone string, count, inUse int64) *compute.Reservation {
	return &compute.Reservation{
		Id:     id,
		Name:   name,
		Status: "READY",
		Zone:   "https://www.googleapis.com/compute/v1/projects/p/zones/" + zone,
		ShareSettings: &compute.ShareSettings{
			ShareType: "LOCAL",
		},
		SpecificReservation: &compute.AllocationSpecificSKUReservation{
			Count:        count,
			AssuredCount: count,
			InUseCount:   inUse,
			InstanceProperties: &compute.AllocationSpecificSKUAllocationReservedInstanceProperties{
				MachineType:       "g2-standard-16",
				GuestAccelerators: []*compute.AcceleratorConfig{{AcceleratorType: "nvidia-l4", AcceleratorCount: 1}},
			},
		},
	}
}

// newTestProvider serves the aggregated list built by items for every project and counts the calls.
func newTestProvider(t *testing.T, items func() map[string]compute.ReservationsScopedList) (*DefaultProvider, *atomic.Int32) {
	t.Helper()
	return newListingProvider(t, func() *compute.ReservationAggregatedList {
		return &compute.ReservationAggregatedList{Items: items()}
	})
}

// newListingProvider serves the response built by list for every project and counts the calls.
func newListingProvider(t *testing.T, list func() *compute.ReservationAggregatedList) (*DefaultProvider, *atomic.Int32) {
	t.Helper()
	calls := &atomic.Int32{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(list())
	}))
	t.Cleanup(srv.Close)
	svc, err := compute.NewService(context.Background(), option.WithEndpoint(srv.URL+"/"), option.WithoutAuthentication())
	require.NoError(t, err)
	return NewDefaultProvider(svc, "p", "europe-west4"), calls
}

func requireExists(t *testing.T, provider *DefaultProvider, id string, want bool) {
	t.Helper()
	exists, err := provider.Exists(context.Background(), "p", id)
	require.NoError(t, err)
	require.Equal(t, want, exists)
}

func TestListKeepsSpecificReservationsOfTheRegion(t *testing.T) {
	t.Parallel()
	provider, calls := newTestProvider(t, func() map[string]compute.ReservationsScopedList {
		return map[string]compute.ReservationsScopedList{
			"zones/europe-west4-c": {Reservations: []*compute.Reservation{
				l4Reservation(20, "second", "europe-west4-c", 2, 1),
				l4Reservation(10, "first", "europe-west4-c", 1, 0),
				{Id: 30, Name: "aggregate", Status: "READY", AggregateReservation: &compute.AllocationAggregateReservation{}},
			}},
			"zones/us-central1-a":  {Reservations: []*compute.Reservation{l4Reservation(40, "other-region", "us-central1-a", 1, 0)}},
			"zones/europe-west4-a": {},
		}
	})

	listed, err := provider.List(context.Background(), "")
	require.NoError(t, err)
	require.Len(t, listed, 2)
	require.Equal(t, v1alpha1.Reservation{
		ID: "10", Name: "first", Project: "p", Zone: "europe-west4-c", MachineType: "g2-standard-16", Status: "READY",
		GuestAccelerators: []v1alpha1.ReservationAccelerator{{Type: "nvidia-l4", Count: 1}},
	}, listed[0].Reservation)
	require.Equal(t, "20", listed[1].ID)

	// A second List is served from the cache; only Refresh lists again.
	_, err = provider.List(context.Background(), "p")
	require.NoError(t, err)
	require.EqualValues(t, 1, calls.Load())
	require.NoError(t, provider.Refresh(context.Background()))
	require.EqualValues(t, 2, calls.Load())

	requireExists(t, provider, "10", true)
	requireExists(t, provider, "30", false) // an aggregate reservation cannot be launched into
	requireExists(t, provider, "40", false) // a reservation of another region is out of reach
}

func TestAvailableFollowsLaunchesFailuresAndRefresh(t *testing.T) {
	t.Parallel()
	inUse := int64(0)
	provider, _ := newTestProvider(t, func() map[string]compute.ReservationsScopedList {
		return map[string]compute.ReservationsScopedList{"zones/europe-west4-c": {Reservations: []*compute.Reservation{
			l4Reservation(10, "first", "europe-west4-c", 2, inUse),
		}}}
	})
	ctx := context.Background()

	require.Zero(t, provider.Available("10"), "an unlisted reservation has no capacity")
	_, err := provider.List(ctx, "")
	require.NoError(t, err)
	require.Equal(t, 2, provider.Available("10"))

	// A launch counts before Compute Engine reports it, and only once after it does.
	provider.MarkLaunched("10")
	require.Equal(t, 1, provider.Available("10"))
	inUse = 1
	require.NoError(t, provider.Refresh(ctx))
	require.Equal(t, 1, provider.Available("10"))

	// A refused launch empties the reservation even though the listing still shows room.
	provider.MarkUnavailable(ctx, "10", "no capacity", time.Hour)
	require.NoError(t, provider.Refresh(ctx))
	require.Zero(t, provider.Available("10"))
	provider.MarkUnavailable(ctx, "10", "no capacity", time.Nanosecond)
	time.Sleep(time.Millisecond)
	require.Equal(t, 1, provider.Available("10"))

	// More VMs in use than the provider launched never yields a negative count.
	inUse = 2
	require.NoError(t, provider.Refresh(ctx))
	provider.MarkLaunched("10")
	require.Zero(t, provider.Available("10"))

}

func TestRefreshForgetsDeletedReservations(t *testing.T) {
	t.Parallel()
	deleted := false
	provider, _ := newTestProvider(t, func() map[string]compute.ReservationsScopedList {
		if deleted {
			return nil
		}
		return map[string]compute.ReservationsScopedList{"zones/europe-west4-c": {Reservations: []*compute.Reservation{
			l4Reservation(10, "first", "europe-west4-c", 2, 0),
		}}}
	})
	_, err := provider.List(context.Background(), "")
	require.NoError(t, err)
	requireExists(t, provider, "10", true)

	deleted = true
	require.NoError(t, provider.Refresh(context.Background()))
	requireExists(t, provider, "10", false)
	require.Zero(t, provider.Available("10"))
}

func TestAvailableIsZeroUntilReady(t *testing.T) {
	t.Parallel()
	provider, _ := newTestProvider(t, func() map[string]compute.ReservationsScopedList {
		creating := l4Reservation(10, "first", "europe-west4-c", 2, 0)
		creating.Status = "CREATING"
		return map[string]compute.ReservationsScopedList{"zones/europe-west4-c": {Reservations: []*compute.Reservation{creating}}}
	})
	_, err := provider.List(context.Background(), "")
	require.NoError(t, err)
	requireExists(t, provider, "10", true)
	require.Zero(t, provider.Available("10"))
}

// A zone Compute Engine cannot reach is missing from the listing without any error status.
func TestPartialListingKeepsThePreviousResult(t *testing.T) {
	t.Parallel()
	full := map[string]compute.ReservationsScopedList{
		"zones/europe-west4-a": {Reservations: []*compute.Reservation{l4Reservation(5, "a", "europe-west4-a", 1, 0)}},
		"zones/europe-west4-c": {Reservations: []*compute.Reservation{l4Reservation(10, "first", "europe-west4-c", 2, 0)}},
	}
	partials := map[string]*compute.ReservationAggregatedList{
		"unreachables": {
			Items:        map[string]compute.ReservationsScopedList{"zones/europe-west4-a": full["zones/europe-west4-a"]},
			Unreachables: []string{"zones/europe-west4-c"},
		},
		"unreachable scope of the region": {Items: map[string]compute.ReservationsScopedList{
			"zones/europe-west4-a": full["zones/europe-west4-a"],
			"zones/europe-west4-c": {Warning: &compute.ReservationsScopedListWarning{Code: "UNREACHABLE"}},
		}},
	}
	for name, partial := range partials {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			response := &compute.ReservationAggregatedList{Items: full}
			provider, _ := newListingProvider(t, func() *compute.ReservationAggregatedList { return response })
			ctx := context.Background()
			_, err := provider.List(ctx, "")
			require.NoError(t, err)

			response = partial
			require.ErrorContains(t, provider.Refresh(ctx), "partial listing")

			// The reservation of the unreachable zone is still known, with its capacity...
			listed, err := provider.List(ctx, "")
			require.NoError(t, err)
			require.Len(t, listed, 2)
			require.Equal(t, 2, provider.Available("10"))
			// ...but whether it exists right now is unknown, not "no".
			_, err = provider.Exists(ctx, "p", "10")
			require.ErrorContains(t, err, "partial listing")

			response = &compute.ReservationAggregatedList{Items: full}
			require.NoError(t, provider.Refresh(ctx))
			requireExists(t, provider, "10", true)
		})
	}
}

func TestPartialFirstListingIsAnError(t *testing.T) {
	t.Parallel()
	provider, _ := newListingProvider(t, func() *compute.ReservationAggregatedList {
		return &compute.ReservationAggregatedList{Unreachables: []string{"zones/europe-west4-c"}}
	})
	_, err := provider.List(context.Background(), "")
	require.ErrorContains(t, err, "partial listing")
	_, err = provider.Exists(context.Background(), "p", "10")
	require.Error(t, err)
}

// An unreachable zone of another region hides nothing the provider lists.
func TestUnreachablesOutsideTheRegionDoNotFailTheListing(t *testing.T) {
	t.Parallel()
	items := map[string]compute.ReservationsScopedList{
		"zones/europe-west4-c": {Reservations: []*compute.Reservation{l4Reservation(10, "first", "europe-west4-c", 2, 0)}},
	}
	for _, unreachable := range []string{
		"zones/us-central1-a",
		"regions/us-central1",
		"https://www.googleapis.com/compute/v1/projects/p/zones/us-central1-a",
		"zones/europe-west1-b",
	} {
		t.Run(unreachable, func(t *testing.T) {
			t.Parallel()
			provider, _ := newListingProvider(t, func() *compute.ReservationAggregatedList {
				return &compute.ReservationAggregatedList{Items: items, Unreachables: []string{unreachable}}
			})
			listed, err := provider.List(context.Background(), "")
			require.NoError(t, err)
			require.Len(t, listed, 1)
			require.Equal(t, 2, provider.Available("10"))
			requireExists(t, provider, "10", true)
		})
	}
	for _, unreachable := range []string{
		"zones/europe-west4-c",
		"zones/europe-west4-a",
		"regions/europe-west4",
		"europe-west4-c",
		"https://www.googleapis.com/compute/v1/projects/p/zones/europe-west4-c",
		"https://www.googleapis.com/compute/v1/projects/p/regions/europe-west4",
	} {
		t.Run(unreachable, func(t *testing.T) {
			t.Parallel()
			provider, _ := newListingProvider(t, func() *compute.ReservationAggregatedList {
				return &compute.ReservationAggregatedList{Items: items, Unreachables: []string{"zones/us-central1-a", unreachable}}
			})
			_, err := provider.List(context.Background(), "")
			require.ErrorContains(t, err, "partial listing")
			require.Zero(t, provider.Available("10"))
		})
	}
}

// A scope outside the cluster's region being unreachable does not concern the provider.
func TestUnreachableScopeOfAnotherRegionIsIgnored(t *testing.T) {
	t.Parallel()
	provider, _ := newTestProvider(t, func() map[string]compute.ReservationsScopedList {
		return map[string]compute.ReservationsScopedList{
			"zones/us-central1-a":  {Warning: &compute.ReservationsScopedListWarning{Code: "UNREACHABLE"}},
			"zones/europe-west4-a": {Warning: &compute.ReservationsScopedListWarning{Code: "NO_RESULTS_ON_PAGE"}},
			"zones/europe-west4-c": {Reservations: []*compute.Reservation{l4Reservation(10, "first", "europe-west4-c", 2, 0)}},
		}
	})
	requireExists(t, provider, "10", true)
}

// A launch that completes while a listing is in flight is not in that listing's in-use count.
func TestRefreshKeepsLaunchesTheListingCannotInclude(t *testing.T) {
	t.Parallel()
	var provider *DefaultProvider
	launchDuringListing := false
	inUse := int64(0)
	provider, _ = newTestProvider(t, func() map[string]compute.ReservationsScopedList {
		if launchDuringListing {
			provider.MarkLaunched("10")
		}
		return map[string]compute.ReservationsScopedList{"zones/europe-west4-c": {Reservations: []*compute.Reservation{
			l4Reservation(10, "first", "europe-west4-c", 3, inUse),
		}}}
	})
	ctx := context.Background()
	_, err := provider.List(ctx, "")
	require.NoError(t, err)
	require.Equal(t, 3, provider.Available("10"))

	// Compute Engine reports one VM in use: the launch made before the listing started.
	provider.MarkLaunched("10")
	launchDuringListing, inUse = true, 1
	require.NoError(t, provider.Refresh(ctx))
	require.Equal(t, 1, provider.Available("10"), "3 slots, 1 in use per the listing, 1 launched during it")

	// The next listing started after that launch was reported, and counts it.
	launchDuringListing, inUse = false, 2
	require.NoError(t, provider.Refresh(ctx))
	require.Equal(t, 1, provider.Available("10"))
}

func TestSelect(t *testing.T) {
	t.Parallel()
	reservation := func(id, name, project, zone, shareType string) *Reservation {
		return &Reservation{Reservation: v1alpha1.Reservation{ID: id, Name: name, Project: project, Zone: zone}, ShareType: shareType}
	}
	all := []*Reservation{
		reservation("3", "gpu", "p", "europe-west4-c", "LOCAL"),
		reservation("1", "gpu", "p", "europe-west4-a", "LOCAL"),
		reservation("2", "cpu", "p", "europe-west4-c", "LOCAL"),
		reservation("4", "shared", "owner", "europe-west4-c", "SPECIFIC_PROJECTS"),
		reservation("5", "private", "owner", "europe-west4-c", "LOCAL"),
	}
	ids := func(terms ...v1alpha1.ReservationSelectorTerm) []string {
		selected := Select(all, terms, "p")
		out := make([]string, 0, len(selected))
		for _, r := range selected {
			out = append(out, r.ID)
		}
		return out
	}

	require.Equal(t, []string{"1", "3"}, ids(v1alpha1.ReservationSelectorTerm{Name: "gpu"}))
	require.Equal(t, []string{"3"}, ids(v1alpha1.ReservationSelectorTerm{Name: "gpu", Zone: "europe-west4-c"}))
	require.Equal(t, []string{"2", "3"}, ids(v1alpha1.ReservationSelectorTerm{Zone: "europe-west4-c"}), "a term without project stays in the cluster's project")
	require.Equal(t, []string{"1", "2", "3"}, ids(v1alpha1.ReservationSelectorTerm{Project: "p"}))
	require.Equal(t, []string{"4"}, ids(v1alpha1.ReservationSelectorTerm{Project: "owner"}), "a reservation another project keeps to itself is not consumable")
	require.Equal(t, []string{"2", "4"}, ids(v1alpha1.ReservationSelectorTerm{Name: "cpu"}, v1alpha1.ReservationSelectorTerm{Project: "owner", Name: "shared"}))
	require.Empty(t, ids(v1alpha1.ReservationSelectorTerm{Name: "missing"}))

	require.Equal(t, []string{"owner", "p"}, Projects([]v1alpha1.ReservationSelectorTerm{{Name: "a"}, {Project: "owner"}, {Zone: "z"}}, "p"))
	require.Equal(t, "gpu", AffinityValue(all[0].Reservation, "p"))
	require.Equal(t, "projects/owner/reservations/shared", AffinityValue(all[3].Reservation, "p"))
}

func TestParseResourceName(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		resource            string
		project, zone, name string
		ok                  bool
	}{
		"URL":             {resource: "https://www.googleapis.com/compute/v1/projects/p/zones/europe-west4-c/reservations/gpu", project: "p", zone: "europe-west4-c", name: "gpu", ok: true},
		"relative path":   {resource: "projects/p/zones/europe-west4-c/reservations/gpu", project: "p", zone: "europe-west4-c", name: "gpu", ok: true},
		"domain project":  {resource: "projects/example.com:p/zones/z/reservations/gpu", project: "example.com:p", zone: "z", name: "gpu", ok: true},
		"nothing":         {},
		"bare name":       {resource: "gpu"},
		"not zonal":       {resource: "projects/p/reservations/gpu", project: "p", name: "gpu"},
		"truncated":       {resource: "projects/p/zones/z/reservations", project: "p", zone: "z"},
		"another kind":    {resource: "projects/p/zones/z/instances/vm", project: "p", zone: "z"},
		"trailing slash":  {resource: "projects/p/zones/z/reservations/", project: "p", zone: "z"},
		"reservation sub": {resource: "projects/p/zones/z/reservations/gpu/reservationBlocks/b", project: "p", zone: "z", name: "gpu", ok: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			project, zone, reservationName, ok := ParseResourceName(tt.resource)
			require.Equal(t, tt.ok, ok)
			require.Equal(t, []string{tt.project, tt.zone, tt.name}, []string{project, zone, reservationName})
		})
	}
}

func TestEnabledFollowsTheFeatureGate(t *testing.T) {
	t.Parallel()
	require.False(t, Enabled(context.Background()), "a context without options has no gate")
	require.False(t, Enabled(karpoptions.ToContext(context.Background(), &karpoptions.Options{})))
	require.True(t, Enabled(karpoptions.ToContext(context.Background(), &karpoptions.Options{FeatureGates: karpoptions.FeatureGates{ReservedCapacity: true}})))
}
