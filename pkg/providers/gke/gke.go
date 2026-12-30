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
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/patrickmn/go-cache"
	"google.golang.org/api/compute/v1"
	containerv1 "google.golang.org/api/container/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/operator/options"
)

const (
	zoneCacheExpiration = 5 * time.Minute
	// staleZoneCacheExpiration is how long the zones of an earlier listing are served after a
	// failed one before Compute Engine is asked again.
	staleZoneCacheExpiration = 30 * time.Second
	zoneCacheCleanupInterval = 1 * time.Minute
	// Cluster location changes are visible after the cached cluster config expires.
	clusterCacheTTL      = 30 * time.Minute
	serverConfigCacheTTL = 30 * time.Minute

	zoneCacheKey         = "zone-cache"
	clusterCacheKey      = "cluster"
	serverConfigCacheKey = "server-config"

	// zoneStatusUp is the status Compute Engine reports for a zone that accepts new VMs.
	zoneStatusUp = "UP"
	// aiZoneSuffixPrefix starts the part of an AI zone's name that follows its region, as in
	// "europe-west4-ai1a". Standard zones have a single letter there.
	aiZoneSuffixPrefix = "ai"
)

// IsMultiNetworkingEnabled interprets the networking capability in the fetched cluster config.
func IsMultiNetworkingEnabled(cluster *containerv1.Cluster) bool {
	return cluster != nil && cluster.NetworkConfig != nil && cluster.NetworkConfig.EnableMultiNetworking
}

type Provider interface {
	// ResolveClusterZones returns, sorted, the zones the cluster's nodes can run in: every
	// usable zone of the region for a regional cluster, the cluster's node locations for a
	// zonal one. A NodePool's zone requirement narrows them further.
	ResolveClusterZones(ctx context.Context) ([]string, error)
	GetClusterConfig(ctx context.Context) (*containerv1.Cluster, error)
	InvalidateClusterConfig()
	GetServerConfig(ctx context.Context) (*containerv1.ServerConfig, error)
}

type DefaultProvider struct {
	computeService   *compute.Service
	containerService *containerv1.Service

	projectID    string
	nodeLocation string
	clusterName  string

	clusterMu         sync.Mutex
	clusterGeneration uint64
	zoneCache         *cache.Cache
	clusterCache      *cache.Cache
	serverConfigCache *cache.Cache

	regionZonesMu sync.Mutex
	// regionZones holds what the last successful listing of a regional cluster's region
	// returned. It is nil until a listing succeeds, and never modified once stored.
	regionZones []string
}

func NewDefaultProvider(computeService *compute.Service, containerService *containerv1.Service, projectID, nodeLocation, clusterName string) Provider {
	return &DefaultProvider{
		computeService:    computeService,
		containerService:  containerService,
		projectID:         projectID,
		nodeLocation:      nodeLocation,
		clusterName:       clusterName,
		zoneCache:         cache.New(zoneCacheExpiration, zoneCacheCleanupInterval),
		clusterCache:      cache.New(clusterCacheTTL, clusterCacheTTL),
		serverConfigCache: cache.New(serverConfigCacheTTL, serverConfigCacheTTL),
	}
}

func (p *DefaultProvider) ResolveClusterZones(ctx context.Context) ([]string, error) {
	zone, ok := p.zoneCache.Get(zoneCacheKey)
	if ok {
		return zone.([]string), nil
	}

	cluster, err := p.GetClusterConfig(ctx)
	if err != nil {
		return nil, err
	}
	if isRegion(cluster.Location) {
		zones, expiration, err := p.regionalClusterZones(ctx, cluster)
		if err != nil {
			return nil, err
		}
		p.zoneCache.Set(zoneCacheKey, zones, expiration)
		return zones, nil
	}
	if len(cluster.Locations) != 0 {
		zones := append([]string(nil), cluster.Locations...)
		sort.Strings(zones)
		p.zoneCache.Set(zoneCacheKey, zones, cache.DefaultExpiration)
		return zones, nil
	}

	projectID := options.FromContext(ctx).ProjectID
	clusterLocation := options.FromContext(ctx).ClusterLocation

	region := clusterLocation
	if strings.Count(clusterLocation, "-") == 2 {
		parts := strings.Split(clusterLocation, "-")
		region = strings.Join(parts[:2], "-")
	}

	var zones []string
	prefix := region + "-"
	err = p.computeService.Zones.List(projectID).Pages(ctx, func(page *compute.ZoneList) error {
		for _, z := range page.Items {
			if strings.HasPrefix(z.Name, prefix) {
				zones = append(zones, z.Name)
			}
		}
		return nil
	})
	if err != nil {
		log.FromContext(ctx).Error(err, "error listing zones from GCP")
		return nil, err
	}

	if len(zones) == 0 {
		return nil, fmt.Errorf("no zones found for region: %s", region)
	}

	sort.Strings(zones)
	p.zoneCache.Set(zoneCacheKey, zones, cache.DefaultExpiration)
	return zones, nil
}

// isRegion reports whether a GKE cluster location names a region ("europe-west4") rather
// than a zone ("europe-west4-a"). GKE sets Cluster.Location to the region of a regional
// cluster and to the control plane's zone of a zonal one.
func isRegion(location string) bool {
	return strings.Count(location, "-") == 1
}

// regionalClusterZones returns the standard zones of a regional cluster's region that are UP,
// plus the cluster's node locations, and how long the result may be cached. The cloud
// controller manager of a regional cluster manages the nodes of every zone of the region, so
// nodes are not limited to the node locations. The node locations stay in the result whatever
// their status or kind, so that it never loses a zone existing nodes run in: an instance type
// whose offering in a node's zone disappears drifts that node. For the same reason a failed
// listing keeps the previous result, cached for a shorter time, rather than falling back to
// the node locations; it is an error only when no listing has succeeded yet.
func (p *DefaultProvider) regionalClusterZones(ctx context.Context, cluster *containerv1.Cluster) ([]string, time.Duration, error) {
	expiration := zoneCacheExpiration
	listed, err := p.listRegionZones(ctx, cluster.Location)
	p.regionZonesMu.Lock()
	if err == nil {
		p.regionZones = listed
	} else {
		listed = p.regionZones
	}
	p.regionZonesMu.Unlock()
	if err != nil {
		if listed == nil {
			return nil, 0, err
		}
		log.FromContext(ctx).Error(err, "using the zones of the last successful listing", "region", cluster.Location)
		expiration = staleZoneCacheExpiration
	}

	zones := append(slices.Clone(cluster.Locations), listed...)
	if len(zones) == 0 {
		return nil, 0, fmt.Errorf("no zones found for region: %s", cluster.Location)
	}
	slices.Sort(zones)
	return slices.Compact(zones), expiration, nil
}

// listRegionZones returns the standard zones of region that are UP. AI zones are left out:
// they only take reserved capacity, and a cluster uses one only as a node location.
func (p *DefaultProvider) listRegionZones(ctx context.Context, region string) ([]string, error) {
	zones := []string{}
	prefix := region + "-"
	err := p.computeService.Zones.List(p.projectID).Pages(ctx, func(page *compute.ZoneList) error {
		for _, z := range page.Items {
			suffix, inRegion := strings.CutPrefix(z.Name, prefix)
			if inRegion && z.Status == zoneStatusUp && !strings.HasPrefix(suffix, aiZoneSuffixPrefix) {
				zones = append(zones, z.Name)
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("listing zones of region %s: %w", region, err)
	}
	return zones, nil
}

func (p *DefaultProvider) GetClusterConfig(ctx context.Context) (*containerv1.Cluster, error) {
	p.clusterMu.Lock()
	if v, ok := p.clusterCache.Get(clusterCacheKey); ok {
		p.clusterMu.Unlock()
		return v.(*containerv1.Cluster), nil
	}
	generation := p.clusterGeneration
	p.clusterMu.Unlock()
	name := fmt.Sprintf("projects/%s/locations/%s/clusters/%s", p.projectID, p.nodeLocation, p.clusterName)
	cluster, err := p.containerService.Projects.Locations.Clusters.Get(name).Context(ctx).Do()
	if err != nil {
		return nil, fmt.Errorf("fetching cluster config: %w", err)
	}
	p.clusterMu.Lock()
	if generation == p.clusterGeneration {
		p.clusterCache.SetDefault(clusterCacheKey, cluster)
	}
	p.clusterMu.Unlock()
	return cluster, nil
}

// InvalidateClusterConfig forces the next discovery read to fetch current GKE configuration.
func (p *DefaultProvider) InvalidateClusterConfig() {
	p.clusterMu.Lock()
	defer p.clusterMu.Unlock()
	p.clusterCache.Delete(clusterCacheKey)
	p.clusterGeneration++
}

func (p *DefaultProvider) GetServerConfig(ctx context.Context) (*containerv1.ServerConfig, error) {
	if v, ok := p.serverConfigCache.Get(serverConfigCacheKey); ok {
		return v.(*containerv1.ServerConfig), nil
	}
	location := fmt.Sprintf("projects/%s/locations/%s", p.projectID, p.nodeLocation)
	sc, err := p.containerService.Projects.Locations.GetServerConfig(location).Context(ctx).Do()
	if err != nil {
		return nil, fmt.Errorf("fetching server config: %w", err)
	}
	p.serverConfigCache.SetDefault(serverConfigCacheKey, sc)
	return sc, nil
}
