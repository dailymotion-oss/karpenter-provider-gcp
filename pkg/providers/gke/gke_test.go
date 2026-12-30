/*
Copyright 2025 The CloudPilot AI Authors.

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

package gke

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/patrickmn/go-cache"
	"github.com/stretchr/testify/require"
	computev1 "google.golang.org/api/compute/v1"
	containerv1 "google.golang.org/api/container/v1"
	googleapioption "google.golang.org/api/option"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/operator/options"
)

func TestIsMultiNetworkingEnabled(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		cluster *containerv1.Cluster
		want    bool
	}{
		{name: "no cluster"},
		{name: "no network config", cluster: &containerv1.Cluster{}},
		{name: "disabled", cluster: &containerv1.Cluster{NetworkConfig: &containerv1.NetworkConfig{}}},
		{name: "enabled", cluster: &containerv1.Cluster{NetworkConfig: &containerv1.NetworkConfig{EnableMultiNetworking: true}}, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, IsMultiNetworkingEnabled(tt.cluster))
		})
	}
}

func TestGetServerConfig_CacheHit(t *testing.T) {
	var calls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		resp := &containerv1.ServerConfig{
			Channels: []*containerv1.ReleaseChannelConfig{
				{Channel: "STABLE", DefaultVersion: "1.34.6-gke.1068000"},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	svc, err := containerv1.NewService(context.Background(),
		googleapioption.WithoutAuthentication(),
		googleapioption.WithEndpoint(srv.URL+"/"),
	)
	require.NoError(t, err)

	p := &DefaultProvider{
		containerService:  svc,
		projectID:         "p",
		nodeLocation:      "us-central1",
		serverConfigCache: cache.New(serverConfigCacheTTL, serverConfigCacheTTL),
	}

	sc1, err := p.GetServerConfig(context.Background())
	require.NoError(t, err)
	require.Len(t, sc1.Channels, 1)
	require.Equal(t, int32(1), calls.Load())

	sc2, err := p.GetServerConfig(context.Background())
	require.NoError(t, err)
	require.Equal(t, sc1, sc2)
	require.Equal(t, int32(1), calls.Load(), "second call must hit cache")
}

func TestResolveClusterZones_UsesClusterLocations(t *testing.T) {
	var calls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		resp := &containerv1.Cluster{
			Name:      "test-cluster",
			Location:  "europe-west4-a",
			Locations: []string{"europe-west4-c", "europe-west4-a"},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	p := newTestProvider(t, srv.URL, "europe-west4-a")

	zones, err := p.ResolveClusterZones(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"europe-west4-a", "europe-west4-c"}, zones)
	require.Equal(t, int32(1), calls.Load())

	zones, err = p.ResolveClusterZones(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"europe-west4-a", "europe-west4-c"}, zones)
	require.Equal(t, int32(1), calls.Load(), "second call must hit cache")
}

func TestResolveClusterZones_FallsBackToRegionZonesWhenClusterLocationsEmpty(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/projects/p/locations/europe-west4-a/clusters/test-cluster":
			_ = json.NewEncoder(w).Encode(&containerv1.Cluster{Name: "test-cluster", Location: "europe-west4-a"})
		case "/projects/p/zones":
			_ = json.NewEncoder(w).Encode(&computev1.ZoneList{Items: []*computev1.Zone{
				{Name: "europe-west4-c"},
				{Name: "europe-west4-a"},
				{Name: "us-central1-a"},
			}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	p := newTestProvider(t, srv.URL, "europe-west4-a")
	ctx := options.ToContext(context.Background(), &options.Options{ProjectID: "p", ClusterLocation: "europe-west4-a"})

	zones, err := p.ResolveClusterZones(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"europe-west4-a", "europe-west4-c"}, zones)
}

// zonesAPI serves one cluster and the project's zones, one page of the listing per element
// of pages, and counts the listings. It fails the listing while fail is set.
type zonesAPI struct {
	pages    atomic.Pointer[[][]*computev1.Zone]
	fail     atomic.Bool
	listings atomic.Int32
}

func upZones(names ...string) []*computev1.Zone {
	zones := make([]*computev1.Zone, 0, len(names))
	for _, name := range names {
		zones = append(zones, &computev1.Zone{Name: name, Status: "UP"})
	}
	return zones
}

func newZonesAPI(t *testing.T, cluster *containerv1.Cluster, pages ...[]*computev1.Zone) (*zonesAPI, *DefaultProvider) {
	t.Helper()
	api := &zonesAPI{}
	api.pages.Store(&pages)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/projects/p/locations/" + cluster.Location + "/clusters/test-cluster":
			_ = json.NewEncoder(w).Encode(cluster)
		case "/projects/p/zones":
			token := r.URL.Query().Get("pageToken")
			if token == "" {
				api.listings.Add(1)
			}
			if api.fail.Load() {
				http.Error(w, "zones unavailable", http.StatusInternalServerError)
				return
			}
			pages := *api.pages.Load()
			index, _ := strconv.Atoi(token)
			list := &computev1.ZoneList{Items: pages[index]}
			if index+1 < len(pages) {
				list.NextPageToken = strconv.Itoa(index + 1)
			}
			_ = json.NewEncoder(w).Encode(list)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return api, newTestProvider(t, srv.URL, cluster.Location)
}

func TestResolveClusterZones_RegionalClusterUsesEveryUpZoneOfTheRegion(t *testing.T) {
	api, p := newZonesAPI(t,
		&containerv1.Cluster{Name: "test-cluster", Location: "europe-west4", Locations: []string{"europe-west4-a"}},
		[]*computev1.Zone{
			{Name: "europe-west4-c", Status: "UP"},
			{Name: "europe-west4-b", Status: "DOWN"},
			{Name: "europe-west4-a", Status: "UP"},
			{Name: "europe-west40-a", Status: "UP"},
			{Name: "us-central1-a", Status: "UP"},
		})

	zones, err := p.ResolveClusterZones(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"europe-west4-a", "europe-west4-c"}, zones)

	zones, err = p.ResolveClusterZones(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"europe-west4-a", "europe-west4-c"}, zones)
	require.Equal(t, int32(1), api.listings.Load(), "second call must hit cache")
}

func TestResolveClusterZones_RegionalClusterWithoutNodeLocations(t *testing.T) {
	_, p := newZonesAPI(t,
		&containerv1.Cluster{Name: "test-cluster", Location: "europe-west4"},
		[]*computev1.Zone{
			{Name: "europe-west4-b", Status: "UP"},
			{Name: "europe-west4-a", Status: "UP"},
			{Name: "europe-west4-c", Status: "DOWN"},
		})

	zones, err := p.ResolveClusterZones(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"europe-west4-a", "europe-west4-b"}, zones)
}

func TestResolveClusterZones_RegionalClusterReadsEveryPageOfTheListing(t *testing.T) {
	api, p := newZonesAPI(t,
		&containerv1.Cluster{Name: "test-cluster", Location: "europe-west4", Locations: []string{"europe-west4-a"}},
		upZones("us-central1-a", "europe-west4-c"),
		upZones("us-central1-b"),
		upZones("europe-west4-b", "europe-west4-a"))

	zones, err := p.ResolveClusterZones(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"europe-west4-a", "europe-west4-b", "europe-west4-c"}, zones)
	require.Equal(t, int32(1), api.listings.Load())
}

// A node location that is not UP may still hold nodes, whose offerings must not disappear.
func TestResolveClusterZones_RegionalClusterKeepsNodeLocationsThatAreNotUp(t *testing.T) {
	_, p := newZonesAPI(t,
		&containerv1.Cluster{Name: "test-cluster", Location: "europe-west4", Locations: []string{"europe-west4-b"}},
		[]*computev1.Zone{
			{Name: "europe-west4-a", Status: "UP"},
			{Name: "europe-west4-b", Status: "DOWN"},
			{Name: "europe-west4-c", Status: "DOWN"},
		})

	zones, err := p.ResolveClusterZones(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"europe-west4-a", "europe-west4-b"}, zones)
}

func TestResolveClusterZones_RegionalClusterUsesAnAIZoneOnlyAsNodeLocation(t *testing.T) {
	listed := upZones("europe-west4-a", "europe-west4-ai1a", "europe-west4-ai1b", "europe-west4-b")

	_, p := newZonesAPI(t,
		&containerv1.Cluster{Name: "test-cluster", Location: "europe-west4", Locations: []string{"europe-west4-a"}},
		listed)
	zones, err := p.ResolveClusterZones(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"europe-west4-a", "europe-west4-b"}, zones)

	_, p = newZonesAPI(t,
		&containerv1.Cluster{Name: "test-cluster", Location: "europe-west4", Locations: []string{"europe-west4-a", "europe-west4-ai1a"}},
		listed)
	zones, err = p.ResolveClusterZones(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"europe-west4-a", "europe-west4-ai1a", "europe-west4-b"}, zones)
}

func TestResolveClusterZones_RegionalClusterFailsWithoutAnySuccessfulListing(t *testing.T) {
	api, p := newZonesAPI(t,
		&containerv1.Cluster{Name: "test-cluster", Location: "europe-west4", Locations: []string{"europe-west4-a"}},
		upZones("europe-west4-a", "europe-west4-c"))
	api.fail.Store(true)

	_, err := p.ResolveClusterZones(context.Background())
	require.ErrorContains(t, err, "listing zones of region europe-west4")
	_, cached := p.zoneCache.Get(zoneCacheKey)
	require.False(t, cached, "a failure with nothing to serve must not be cached")
}

func TestResolveClusterZones_RegionalClusterKeepsThePreviousZonesWhenTheListingFails(t *testing.T) {
	api, p := newZonesAPI(t,
		&containerv1.Cluster{Name: "test-cluster", Location: "europe-west4", Locations: []string{"europe-west4-a"}},
		upZones("europe-west4-a", "europe-west4-c"))

	zones, err := p.ResolveClusterZones(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"europe-west4-a", "europe-west4-c"}, zones)

	api.fail.Store(true)
	p.zoneCache.Flush()
	zones, err = p.ResolveClusterZones(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"europe-west4-a", "europe-west4-c"}, zones)

	_, expiration, cached := p.zoneCache.GetWithExpiration(zoneCacheKey)
	require.True(t, cached, "the previous zones must be cached so that a failing API is not asked on every call")
	require.WithinDuration(t, time.Now().Add(staleZoneCacheExpiration), expiration, 5*time.Second,
		"the previous zones must be cached for a short time only")
	_, err = p.ResolveClusterZones(context.Background())
	require.NoError(t, err)
	require.Equal(t, int32(2), api.listings.Load(), "a call within the short cache time must not list again")

	recovered := [][]*computev1.Zone{upZones("europe-west4-a", "europe-west4-b")}
	api.pages.Store(&recovered)
	api.fail.Store(false)
	p.zoneCache.Flush()
	zones, err = p.ResolveClusterZones(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"europe-west4-a", "europe-west4-b"}, zones)

	_, expiration, _ = p.zoneCache.GetWithExpiration(zoneCacheKey)
	require.WithinDuration(t, time.Now().Add(zoneCacheExpiration), expiration, 5*time.Second)
}

func TestResolveClusterZones_ZonalClusterKeepsItsNodeLocations(t *testing.T) {
	api, p := newZonesAPI(t,
		&containerv1.Cluster{Name: "test-cluster", Location: "europe-west4-a", Locations: []string{"europe-west4-b", "europe-west4-a"}},
		upZones("europe-west4-a", "europe-west4-b", "europe-west4-c"))

	zones, err := p.ResolveClusterZones(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"europe-west4-a", "europe-west4-b"}, zones)
	require.Zero(t, api.listings.Load(), "a zonal cluster with node locations must not list the region's zones")
}

func newTestProvider(t *testing.T, endpoint, nodeLocation string) *DefaultProvider {
	t.Helper()
	containerService, err := containerv1.NewService(context.Background(),
		googleapioption.WithoutAuthentication(),
		googleapioption.WithEndpoint(endpoint+"/"),
	)
	require.NoError(t, err)

	computeService, err := computev1.NewService(context.Background(),
		googleapioption.WithoutAuthentication(),
		googleapioption.WithEndpoint(endpoint+"/"),
	)
	require.NoError(t, err)

	return &DefaultProvider{
		computeService:   computeService,
		containerService: containerService,
		projectID:        "p",
		nodeLocation:     nodeLocation,
		clusterName:      "test-cluster",
		clusterCache:     cache.New(clusterCacheTTL, clusterCacheTTL),
		zoneCache:        cache.New(zoneCacheExpiration, zoneCacheCleanupInterval),
	}
}

func TestGetClusterConfig_CacheHit(t *testing.T) {
	var calls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		resp := &containerv1.Cluster{
			Name:    "test-cluster",
			Network: "default",
			NetworkConfig: &containerv1.NetworkConfig{
				Network:    "projects/p/global/networks/default",
				Subnetwork: "projects/p/regions/us-central1/subnetworks/default",
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	svc, err := containerv1.NewService(context.Background(),
		googleapioption.WithoutAuthentication(),
		googleapioption.WithEndpoint(srv.URL+"/"),
	)
	require.NoError(t, err)

	p := &DefaultProvider{
		containerService: svc,
		projectID:        "p",
		nodeLocation:     "us-central1",
		clusterName:      "test-cluster",
		clusterCache:     cache.New(clusterCacheTTL, clusterCacheTTL),
	}

	// First call: should hit the API.
	c1, err := p.GetClusterConfig(context.Background())
	require.NoError(t, err)
	require.Equal(t, "test-cluster", c1.Name)
	require.Equal(t, int32(1), calls.Load())

	// Second call: should return from cache without calling the API.
	c2, err := p.GetClusterConfig(context.Background())
	require.NoError(t, err)
	require.Equal(t, c1, c2)
	require.Equal(t, int32(1), calls.Load(), "expected no additional API calls on cache hit")
}
