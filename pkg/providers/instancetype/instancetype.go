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

package instancetype

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	compute "cloud.google.com/go/compute/apiv1"
	"cloud.google.com/go/compute/apiv1/computepb"
	"github.com/awslabs/operatorpkg/status"
	"github.com/mitchellh/hashstructure/v2"
	"github.com/patrickmn/go-cache"
	"github.com/samber/lo"
	"google.golang.org/api/iterator"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/auth"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/gke"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/offerings/unavailableofferings"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/pricing"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/reservation"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/utils/localssd"
)

const (
	// StaticInstanceTypesCacheTTL bounds cached NodeClass-derived instance type shapes.
	// Dynamic offerings are injected on each List call and are not stored here.
	StaticInstanceTypesCacheTTL     = 30 * time.Hour
	staticInstanceTypesCacheCleanup = time.Minute

	// reservedPriceDivisor turns an on-demand price into the price of a reserved offering.
	// A reservation is paid for whether or not a VM runs in it, so launching into one costs
	// nothing more; the price only has to sort below spot while keeping the relative order
	// of instance types. The AWS provider uses the same divisor.
	reservedPriceDivisor = 10_000_000.0
)

// ZoneData contains information about a GCE zone and its availability
type ZoneData struct {
	ID            string
	Available     bool
	SpotAvailable bool
}

type Provider interface {
	LivenessProbe(*http.Request) error
	List(ctx context.Context, nodeClass *v1alpha1.GCENodeClass) ([]*cloudprovider.InstanceType, error)
	UpdateInstanceTypes(ctx context.Context) error
	UpdateInstanceTypeOfferings(ctx context.Context) error
	// GetMachineType returns a cached GCE machine type, if present.
	GetMachineType(name string) *computepb.MachineType
}

type DefaultProvider struct {
	authOptions        *auth.Credential
	machineTypesClient *compute.MachineTypesClient
	pricingProvider    pricing.Provider
	gkeProvider        gke.Provider
	kubeClient         client.Client

	// We assume that all instance types with spot are available in all zones.
	// Reference: https://cloud.google.com/compute/docs/instances/provisioning-models

	muInstanceTypesInfo    sync.RWMutex
	instanceTypesByName    map[string]*computepb.MachineType
	instanceTypesOfferings map[string]sets.Set[string]
	instanceTypesSeqNum    uint64
	cm                     *pretty.ChangeMonitor

	// customMachineTypePrices holds the operator-supplied prices for Ready
	// v1alpha1.GCECustomMachineType registrations, keyed by their real GCE machine type name.
	// GCP does not publish prices for custom shapes, so these come from the registration
	// itself rather than the regular pricing provider. See proposals/0009.
	customMachineTypePrices map[string]customMachineTypePrice

	unavailableOfferings *unavailableofferings.UnavailableOfferings
	// reservationProvider reports how many VMs each reservation can still take. Nil when
	// the provider is built without reservation support.
	reservationProvider reservation.Provider

	staticInstanceTypesCache   *cache.Cache
	muStaticInstanceTypesCache sync.Mutex
}

type staticInstanceType struct {
	machineType  *computepb.MachineType
	instanceType *cloudprovider.InstanceType
	// densityAware is the instance type with the density-aware reservation
	// formula, used for nodes whose image selects a release at or after
	// utils.DensityAwareReservationMinRelease. It is nil when no image does.
	densityAware *cloudprovider.InstanceType
	ssdCount     int
	gpuSharing   *v1alpha1.GPUSharingConfig
	gpuPartition *v1alpha1.GPUPartitionConfig
}

func NewDefaultProvider(ctx context.Context, authOptions *auth.Credential, pricingProvider pricing.Provider,
	gkeProvider gke.Provider, unavailableOfferingsCache *unavailableofferings.UnavailableOfferings, kubeClient client.Client,
	reservationProvider reservation.Provider) *DefaultProvider {
	machineTypesClient, err := compute.NewMachineTypesRESTClient(ctx)
	if err != nil {
		log.FromContext(ctx).Error(err, "failed to create default provider for node pool template")
		os.Exit(1)
	}
	return &DefaultProvider{
		authOptions:              authOptions,
		machineTypesClient:       machineTypesClient,
		pricingProvider:          pricingProvider,
		gkeProvider:              gkeProvider,
		kubeClient:               kubeClient,
		staticInstanceTypesCache: cache.New(StaticInstanceTypesCacheTTL, staticInstanceTypesCacheCleanup),
		instanceTypesOfferings:   make(map[string]sets.Set[string]),
		unavailableOfferings:     unavailableOfferingsCache,
		reservationProvider:      reservationProvider,
		cm:                       pretty.NewChangeMonitor(),
		instanceTypesSeqNum:      0,
	}
}

func (p *DefaultProvider) LivenessProbe(req *http.Request) error {
	return p.pricingProvider.LivenessProbe(req)
}

func (p *DefaultProvider) GetMachineType(name string) *computepb.MachineType {
	p.muInstanceTypesInfo.RLock()
	defer p.muInstanceTypesInfo.RUnlock()
	return p.instanceTypesByName[name]
}

func (p *DefaultProvider) validateState() error {
	if len(p.instanceTypesByName) == 0 {
		return fmt.Errorf("no instance types found")
	}

	return nil
}

func (p *DefaultProvider) List(ctx context.Context, nodeClass *v1alpha1.GCENodeClass) ([]*cloudprovider.InstanceType, error) {
	p.muInstanceTypesInfo.RLock()
	defer p.muInstanceTypesInfo.RUnlock()

	if err := p.validateState(); err != nil {
		return nil, err
	}

	zones, err := p.gkeProvider.ResolveClusterZones(ctx)
	if err != nil {
		return nil, err
	}

	staticInstanceTypes, err := p.getStaticInstanceTypes(ctx, nodeClass)
	if err != nil {
		return nil, err
	}

	return p.injectOfferings(ctx, staticInstanceTypes, zones, nodeClass), nil
}

func (p *DefaultProvider) getStaticInstanceTypes(ctx context.Context, nodeClass *v1alpha1.GCENodeClass) ([]staticInstanceType, error) {
	kcHash, _ := hashstructure.Hash(nodeClass.Spec.KubeletConfiguration, hashstructure.FormatV2, &hashstructure.HashOptions{SlicesAsSets: true})
	disksHash, _ := hashstructure.Hash(nodeClass.Spec.Disks, hashstructure.FormatV2, &hashstructure.HashOptions{SlicesAsSets: true})
	gpuSharingHash, _ := hashstructure.Hash(nodeClass.Spec.GPUSharingConfig, hashstructure.FormatV2, nil)
	gpuPartitionHash, _ := hashstructure.Hash(nodeClass.Spec.GPUPartitionConfig, hashstructure.FormatV2, nil)
	// ThreadsPerCore changes the vCPUs a node reports, so it changes cached capacity.
	var threadsPerCore int32
	if amf := nodeClass.Spec.AdvancedMachineFeatures; amf != nil && amf.ThreadsPerCore != nil {
		threadsPerCore = *amf.ThreadsPerCore
	}
	// Boot-disk swap changes the ephemeral storage reserved from pods, and its
	// automatic size depends on each machine's memory, so the configuration
	// rather than one resolved size identifies the cached shapes.
	swapHash, _ := hashstructure.Hash(nodeClass.BootDiskSwapConfig(), hashstructure.FormatV2, nil)
	// The release of the selected image decides which reservation formula a node
	// uses, and the image family decides that formula's base overhead, so both
	// identify the cached shapes. Zero keeps the earlier formula for every type.
	densityBase := densityAwareBaseOverheadMiB(nodeClass)
	key := fmt.Sprintf("%d-%d-%d-%s-%d-%d-%d-%d-%d", atomic.LoadUint64(&p.instanceTypesSeqNum), kcHash, disksHash, nodeClass.Spec.LocalSsdMode, gpuSharingHash, gpuPartitionHash, threadsPerCore, swapHash, densityBase)

	if item, ok := p.staticInstanceTypesCache.Get(key); ok {
		return item.([]staticInstanceType), nil
	}

	p.muStaticInstanceTypesCache.Lock()
	defer p.muStaticInstanceTypesCache.Unlock()
	if item, ok := p.staticInstanceTypesCache.Get(key); ok {
		return item.([]staticInstanceType), nil
	}

	instanceTypes := []staticInstanceType{}
	for _, name := range slices.Sorted(maps.Keys(p.instanceTypesByName)) {
		mt := p.instanceTypesByName[name]
		instanceType := lo.FromPtr(mt.Name)
		if instanceType == "" || mt.MemoryMb == nil || mt.GuestCpus == nil {
			continue
		}

		for _, ssdCount := range ssdCountVariants(mt) {
			if static, ok := newStaticInstanceTypeVariants(ctx, mt, nodeClass, ssdCount, densityBase); ok {
				instanceTypes = append(instanceTypes, static)
			}
		}
	}
	p.staticInstanceTypesCache.SetDefault(key, instanceTypes)
	return instanceTypes, nil
}

// newStaticInstanceTypeVariants builds the cached shapes of one machine type:
// the earlier reservation formula and, when densityBase is positive, the
// density-aware one. It reports false for a machine the node class cannot use.
func newStaticInstanceTypeVariants(ctx context.Context, mt *computepb.MachineType, nodeClass *v1alpha1.GCENodeClass, ssdCount int, densityBase int64) (staticInstanceType, bool) {
	it := NewStaticInstanceType(ctx, mt, nodeClass, ssdCount)
	if it == nil {
		return staticInstanceType{}, false
	}
	static := staticInstanceType{machineType: mt, instanceType: it, ssdCount: ssdCount, gpuSharing: nodeClass.Spec.GPUSharingConfig, gpuPartition: nodeClass.Spec.GPUPartitionConfig}
	if densityBase > 0 {
		static.densityAware = newStaticInstanceType(ctx, mt, nodeClass, ssdCount, reservationFormula{densityBaseOverheadMiB: densityBase})
	}
	return static, true
}

func (p *DefaultProvider) injectOfferings(ctx context.Context, staticInstanceTypes []staticInstanceType, zones []string, nodeClass *v1alpha1.GCENodeClass) []*cloudprovider.InstanceType {
	images := nodeClass.Status.Images
	reservedCapacity := p.reservationProvider != nil && reservation.Enabled(ctx)
	instanceTypes := []*cloudprovider.InstanceType{}
	for _, cached := range staticInstanceTypes {
		instanceType := cached.instanceType.Name
		zoneData := p.buildZoneData(instanceType, zones)
		offerings := p.createOfferings(ctx, cached.machineType, zoneData)
		if reservedCapacity {
			offerings = append(excludeFromReservations(offerings), p.createReservedOfferings(cached, zoneData, nodeClass)...)
		}
		if len(offerings) == 0 {
			continue
		}

		requirements := computeRequirements(cached.machineType, offerings, p.authOptions.Region, cached.ssdCount, cached.gpuSharing, cached.gpuPartition)
		if reservedCapacity {
			requirements.Add(reservationIDRequirement(offerings))
		}
		static := cached.instanceType
		if cached.densityAware != nil && usesDensityAwareReservation(images, requirements) {
			static = cached.densityAware
		}
		it := static.DeepCopy()
		it.Offerings = offerings
		it.Requirements = requirements
		instanceTypes = append(instanceTypes, it)
	}
	return instanceTypes
}

func ssdCountVariants(mt *computepb.MachineType) []int {
	name := lo.FromPtr(mt.Name)
	if localssd.FamilySupportsConfigurableLocalSSDs(name) {
		allowed := localssd.AllowedLocalSSDCounts(name, mt.GetGuestCpus())
		return append([]int{0}, allowed...)
	}
	// Skip bundled-SSD types with no partition count rather than advertising them without SSDs.
	if bls := mt.GetBundledLocalSsds(); bls != nil {
		if bls.PartitionCount != nil && *bls.PartitionCount > 0 {
			return []int{int(*bls.PartitionCount)}
		}
		return nil
	}
	return []int{0}
}

// buildZoneData checks zonal availability from cached offerings while keeping spot
// availability enabled for all zones per GCP spot provisioning behavior.
func (p *DefaultProvider) buildZoneData(instanceType string, zones []string) []ZoneData {
	ofs, ok := p.instanceTypesOfferings[instanceType]
	return lo.Map(zones, func(zoneID string, _ int) ZoneData {
		ret := ZoneData{ID: zoneID, Available: true, SpotAvailable: true}
		if !ok || !ofs.Has(zoneID) {
			ret.Available = false
		}
		return ret
	})
}

// createOfferings creates a set of mutually exclusive offerings for a given instance type. This provider maintains an
// invariant that each offering is mutually exclusive. Specifically, there is an offering for each permutation of zone
// and capacity type. ZoneID is also injected into the offering requirements, when available, but there is a 1-1
// mapping between zone and zoneID so this does not change the number of offerings.
//
// Each requirement on the offering is guaranteed to have a single value. To get the value for a requirement on an
// offering, you can do the following thanks to this invariant:
//
//	offering.Requirements.Get(v1.TopologyLabelZone).Any()
func (p *DefaultProvider) createOfferings(_ context.Context, mt *computepb.MachineType, zones []ZoneData) []*cloudprovider.Offering {
	instanceType := lo.FromPtr(mt.Name)
	var offerings []*cloudprovider.Offering
	for _, zone := range zones {
		if !zone.Available {
			continue
		}

		odPrice, odOK := p.pricingProvider.OnDemandPrice(instanceType)
		spotPrice, spotOK := p.pricingProvider.SpotPrice(instanceType, zone.ID)
		if custom, ok := p.customMachineTypePrices[instanceType]; ok {
			// A registered GCE custom machine type: GCP does not publish a price for it, so
			// the operator-supplied price on its GCECustomMachineType registration is
			// authoritative, not the regular pricing provider. See proposals/0009.
			odPrice, odOK = custom.onDemand, true
			spotPrice, spotOK = custom.spot, true
		}

		if odOK {
			isUnavailable := p.unavailableOfferings.IsUnavailable(instanceType, zone.ID, karpv1.CapacityTypeOnDemand)
			offeringAvailable := !isUnavailable && zone.Available

			offerings = append(offerings, p.createOffering(zone.ID, karpv1.CapacityTypeOnDemand, odPrice, offeringAvailable))
		}

		if spotOK && zone.SpotAvailable {
			isUnavailable := p.unavailableOfferings.IsUnavailable(instanceType, zone.ID, karpv1.CapacityTypeSpot)
			offeringAvailable := !isUnavailable && zone.Available

			offerings = append(offerings, p.createOffering(zone.ID, karpv1.CapacityTypeSpot, spotPrice, offeringAvailable))
		}
	}

	return offerings
}

// excludeFromReservations marks spot and on-demand offerings as outside any reservation, the
// requirement core expects on every offering that is not reserved: a NodeClaim core pinned to
// reservation IDs must not match them.
func excludeFromReservations(offerings []*cloudprovider.Offering) []*cloudprovider.Offering {
	for _, offering := range offerings {
		offering.Requirements.Add(scheduling.NewRequirement(cloudprovider.ReservationIDLabel, corev1.NodeSelectorOpDoesNotExist))
	}
	return offerings
}

// reservationIDRequirement is the instance type requirement for the reservations its
// offerings can launch into.
func reservationIDRequirement(offerings []*cloudprovider.Offering) *scheduling.Requirement {
	ids := lo.FilterMap(offerings, func(o *cloudprovider.Offering, _ int) (string, bool) {
		return o.ReservationID(), o.CapacityType() == karpv1.CapacityTypeReserved
	})
	if len(ids) == 0 {
		return scheduling.NewRequirement(cloudprovider.ReservationIDLabel, corev1.NodeSelectorOpDoesNotExist)
	}
	return scheduling.NewRequirement(cloudprovider.ReservationIDLabel, corev1.NodeSelectorOpIn, ids...)
}

// createReservedOfferings returns one offering per reservation of the node class that a VM
// of this instance type variant would consume. A full reservation keeps its offering, with
// no capacity left, so core tells a full reservation from one that is gone. Spot VMs cannot
// consume reservations, so a reservation never yields a spot offering.
func (p *DefaultProvider) createReservedOfferings(cached staticInstanceType, zones []ZoneData, nodeClass *v1alpha1.GCENodeClass) []*cloudprovider.Offering {
	instanceType := lo.FromPtr(cached.machineType.Name)
	var offerings []*cloudprovider.Offering
	for _, r := range nodeClass.Status.Reservations {
		if !reservationMatches(r, cached.machineType, cached.ssdCount, nodeClass.Spec.MinCpuPlatform) {
			continue
		}
		if !lo.ContainsBy(zones, func(zone ZoneData) bool { return zone.ID == r.Zone && zone.Available }) {
			continue
		}
		price, ok := p.pricingProvider.OnDemandPrice(instanceType)
		if custom, isCustom := p.customMachineTypePrices[instanceType]; isCustom {
			price, ok = custom.onDemand, true
		}
		if !ok {
			continue
		}
		offering := p.createOffering(r.Zone, karpv1.CapacityTypeReserved, price/reservedPriceDivisor, true)
		offering.Requirements.Add(scheduling.NewRequirement(cloudprovider.ReservationIDLabel, corev1.NodeSelectorOpIn, r.ID))
		offering.ReservationCapacity = p.reservationProvider.Available(r.ID)
		offerings = append(offerings, offering)
	}
	return offerings
}

// reservationMatches reports whether a VM of the machine type, launched with ssdCount local
// SSDs and the node class's minimum CPU platform, has the properties Compute Engine requires
// to match before the VM can consume the reservation: machine type, minimum CPU platform,
// local SSDs and accelerators.
func reservationMatches(r v1alpha1.Reservation, mt *computepb.MachineType, ssdCount int, minCPUPlatform string) bool {
	if r.Status != reservation.StatusReady || r.MachineType != mt.GetName() {
		return false
	}
	if normalizeCPUPlatform(r.MinCPUPlatform) != normalizeCPUPlatform(minCPUPlatform) {
		return false
	}
	// A machine type with bundled local SSDs always carries them, whether or not the
	// reservation lists them.
	bundled := mt.GetBundledLocalSsds() != nil
	if int(r.LocalSSDCount) != ssdCount && (!bundled || r.LocalSSDCount != 0) {
		return false
	}
	// The provider attaches no accelerator of its own: a VM has the ones its machine type includes.
	accelerators := map[string]int32{}
	for _, accelerator := range mt.GetAccelerators() {
		if count := accelerator.GetGuestAcceleratorCount(); count > 0 {
			accelerators[accelerator.GetGuestAcceleratorType()] += count
		}
	}
	reserved := map[string]int32{}
	for _, accelerator := range r.GuestAccelerators {
		reserved[accelerator.Type] += accelerator.Count
	}
	return maps.Equal(accelerators, reserved)
}

// normalizeCPUPlatform maps the two spellings of "no minimum CPU platform" to one.
func normalizeCPUPlatform(platform string) string {
	if strings.EqualFold(platform, "automatic") {
		return ""
	}
	return platform
}

func (p *DefaultProvider) createOffering(zone, capacityType string, price float64, available bool) *cloudprovider.Offering {
	return &cloudprovider.Offering{
		Requirements: scheduling.NewRequirements(
			scheduling.NewRequirement(karpv1.CapacityTypeLabelKey, corev1.NodeSelectorOpIn, capacityType),
			scheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, zone),
			scheduling.NewRequirement(v1alpha1.LabelTopologyZoneID, corev1.NodeSelectorOpIn, zone),
		),
		Price:     price,
		Available: available,
	}
}

func (p *DefaultProvider) UpdateInstanceTypeOfferings(ctx context.Context) error {
	p.muInstanceTypesInfo.Lock()
	defer p.muInstanceTypesInfo.Unlock()

	types, err := p.getInstanceTypes(ctx)
	if err != nil {
		return fmt.Errorf("getting instance type offerings: %w", err)
	}
	customTypes, _, err := p.listCustomMachineTypes(ctx)
	if err != nil {
		return fmt.Errorf("getting custom machine type offerings: %w", err)
	}
	types = append(types, customTypes...)

	newInstanceTypesOfferings := make(map[string]sets.Set[string])
	for _, mt := range types {
		ofs, ok := newInstanceTypesOfferings[*mt.Name]
		if !ok {
			ofs = sets.New[string]()
		}

		zone := *mt.Zone
		if lastSlash := strings.LastIndex(zone, "/"); lastSlash != -1 {
			zone = zone[lastSlash+1:]
		}
		newInstanceTypesOfferings[*mt.Name] = ofs.Insert(zone)
	}
	p.instanceTypesOfferings = newInstanceTypesOfferings

	log.FromContext(ctx).
		WithValues("newInstanceTypesOfferings count", len(newInstanceTypesOfferings)).
		Info("updated instance type offerings from aggregated list", "region", p.authOptions.Region)
	return nil
}

func (p *DefaultProvider) UpdateInstanceTypes(ctx context.Context) error {
	p.muInstanceTypesInfo.Lock()
	defer p.muInstanceTypesInfo.Unlock()

	types, err := p.getInstanceTypes(ctx)
	if err != nil {
		return fmt.Errorf("getting instance types: %w", err)
	}
	customTypes, customPrices, err := p.listCustomMachineTypes(ctx)
	if err != nil {
		return fmt.Errorf("getting custom machine types: %w", err)
	}
	types = append(types, customTypes...)

	byName := indexInstanceTypesByName(types)
	if p.cm.HasChanged("instance-types", byName) {
		atomic.AddUint64(&p.instanceTypesSeqNum, 1)
		p.staticInstanceTypesCache.Flush()
	}
	p.instanceTypesByName = byName
	p.customMachineTypePrices = customPrices

	return nil
}

func indexInstanceTypesByName(types []*computepb.MachineType) map[string]*computepb.MachineType {
	byName := make(map[string]*computepb.MachineType, len(types))
	for _, mt := range types {
		if name := lo.FromPtr(mt.Name); name != "" {
			byName[name] = mt
		}
	}
	return byName
}

func (p *DefaultProvider) getInstanceTypes(ctx context.Context) ([]*computepb.MachineType, error) {
	vmFilter := fmt.Sprintf("(zone eq .*%s-.*)", p.authOptions.Region)
	req := &computepb.AggregatedListMachineTypesRequest{
		Project: p.authOptions.ProjectID,
		Filter:  &vmFilter,
	}

	it := p.machineTypesClient.AggregatedList(ctx, req)

	var vmTypes []*computepb.MachineType
	for {
		resp, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}

		if err != nil {
			return nil, err
		}

		vmTypes = append(vmTypes, resp.Value.MachineTypes...)
	}

	return vmTypes, nil
}

// customMachineTypePrice is the operator-supplied price for a registered
// v1alpha1.GCECustomMachineType, since GCP does not publish one.
type customMachineTypePrice struct {
	onDemand float64
	spot     float64
}

// listCustomMachineTypes merges Ready v1alpha1.GCECustomMachineType registrations into the
// catalog, synthesizing one machineType entry per zone the gcecustommachinetype controller
// confirmed the shape available in (matching machineTypes.aggregatedList's own
// one-entry-per-zone shape), so the rest of this provider treats a registered custom shape
// exactly like a predefined one. Pricing for these names comes from the registration itself,
// since GCP does not publish custom-shape prices. See proposals/0009.
func (p *DefaultProvider) listCustomMachineTypes(ctx context.Context) ([]*computepb.MachineType, map[string]customMachineTypePrice, error) {
	list := &v1alpha1.GCECustomMachineTypeList{}
	if err := p.kubeClient.List(ctx, list); err != nil {
		return nil, nil, fmt.Errorf("listing GCECustomMachineTypes: %w", err)
	}

	// winners tracks, per machine type name, the highest-ranked Ready registration seen so far.
	// Nothing prevents two objects from registering the same spec.machineType; the
	// gcecustommachinetype controller resolves that within one reconcile of each object by
	// setting Ready=False on the outranked one, but a brief window where both still read
	// Ready=True is possible. Applying the same deterministic tie-break here (rather than
	// letting whichever is iterated last silently win) keeps that window from producing an
	// arbitrary price.
	winners := make(map[string]*v1alpha1.GCECustomMachineType, len(list.Items))
	for i := range list.Items {
		obj := &list.Items[i]
		if !obj.StatusConditions().Get(status.ConditionReady).IsTrue() {
			continue
		}
		if existing, ok := winners[obj.Spec.MachineType]; ok {
			winner, loser := existing, obj
			if outranksCustomMachineType(obj, existing) {
				winner, loser = obj, existing
			}
			log.FromContext(ctx).Error(nil, "multiple Ready GCECustomMachineType registrations for the same machine type; using the higher-ranked one",
				"machineType", obj.Spec.MachineType, "kept", winner.Name, "dropped", loser.Name)
			winners[obj.Spec.MachineType] = winner
			continue
		}
		winners[obj.Spec.MachineType] = obj
	}

	var machineTypes []*computepb.MachineType
	prices := make(map[string]customMachineTypePrice, len(winners))
	for machineType, obj := range winners {
		onDemand, err := strconv.ParseFloat(obj.Spec.Prices.OnDemand, 64)
		if err != nil {
			log.FromContext(ctx).Error(err, "invalid onDemand price on GCECustomMachineType, skipping", "name", obj.Name)
			continue
		}
		spot, err := strconv.ParseFloat(obj.Spec.Prices.Spot, 64)
		if err != nil {
			log.FromContext(ctx).Error(err, "invalid spot price on GCECustomMachineType, skipping", "name", obj.Name)
			continue
		}

		for _, zone := range obj.Status.Zones {
			machineTypes = append(machineTypes, &computepb.MachineType{
				Name:      lo.ToPtr(machineType),
				GuestCpus: lo.ToPtr(obj.Status.GuestCpus),
				MemoryMb:  lo.ToPtr(obj.Status.MemoryMb),
				Zone:      lo.ToPtr(zone),
			})
		}
		prices[machineType] = customMachineTypePrice{onDemand: onDemand, spot: spot}
	}
	return machineTypes, prices, nil
}

// outranksCustomMachineType mirrors the tie-break the gcecustommachinetype controller uses to
// pick a single winner among GCECustomMachineType objects registering the same machine type:
// earliest creation wins; ties fall back to the lexicographically smaller name.
func outranksCustomMachineType(a, b *v1alpha1.GCECustomMachineType) bool {
	at, bt := a.CreationTimestamp.Time, b.CreationTimestamp.Time
	if !at.Equal(bt) {
		return at.Before(bt)
	}
	return a.Name < b.Name
}
