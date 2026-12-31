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

// Package reservation discovers Compute Engine reservations and tracks how many
// VMs each one can still take, for the "reserved" capacity type.
package reservation

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/patrickmn/go-cache"
	"github.com/samber/lo"
	"google.golang.org/api/compute/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"
	karpoptions "sigs.k8s.io/karpenter/pkg/operator/options"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
)

const (
	// StatusReady is the status of a reservation VMs can consume.
	StatusReady = "READY"
	// AffinityKey is the reservationAffinity key that targets a reservation by name.
	AffinityKey = "compute.googleapis.com/reservation-name"
	// AffinitySpecific, AffinityAny and AffinityNone are the consumeReservationType values the
	// provider sets. Compute Engine only lets a reservation created with
	// specificReservationRequired be targeted by name (AffinitySpecific); any other
	// reservation is consumed through AffinityAny, where Compute Engine picks the reservation.
	AffinitySpecific = "SPECIFIC_RESERVATION"
	AffinityAny      = "ANY_RESERVATION"
	AffinityNone     = "NO_RESERVATION"
	// InstanceLabelKey is the Compute Engine instance label that records the ID of the
	// reservation a VM was launched into, so the capacity type and reservation of a VM can be
	// read back without the reservation API (and after the reservation is gone).
	InstanceLabelKey = "karpenter-k8s-gcp-reservation-id"
	// InstanceProjectLabelKey records the project that owns the reservation of a VM launched
	// with AffinityAny, whose reservationAffinity names no reservation to read it from.
	InstanceProjectLabelKey = "karpenter-k8s-gcp-reservation-project"
	// PendingInstanceLabelKey marks a VM launched with AffinityAny until the reservation it
	// really consumed has been read back. Its value is the ID of the reservation the launch
	// was meant for. Such a VM is not reserved yet: InstanceLabelKey replaces this label once
	// the consumption is confirmed, and the VM is deleted when it consumed nothing.
	PendingInstanceLabelKey = "karpenter-k8s-gcp-reservation-pending"

	shareTypeLocal             = "LOCAL"
	warningUnreachable         = "UNREACHABLE"
	unavailableCleanupInterval = time.Minute
)

// Enabled reports whether core's ReservedCapacity feature gate is on. Without
// it the provider builds no reserved offering and never calls the reservation API.
func Enabled(ctx context.Context) bool {
	opts := optionsFromContext(ctx)
	return opts != nil && opts.FeatureGates.ReservedCapacity
}

// optionsFromContext returns core's options, or nil for a context that carries
// none (core panics there; unit tests of unrelated paths build such contexts).
func optionsFromContext(ctx context.Context) (opts *karpoptions.Options) {
	defer func() {
		if recover() != nil {
			opts = nil
		}
	}()
	return karpoptions.FromContext(ctx)
}

// Reservation is a specific reservation with its consumption counts.
type Reservation struct {
	v1alpha1.Reservation
	// Count is the number of VMs the reservation holds, InUseCount how many run in it.
	Count      int64
	InUseCount int64
	// ShareType is the reservation's share type (LOCAL, SPECIFIC_PROJECTS, ...).
	ShareType string
}

type Provider interface {
	// List returns the specific reservations project owns in the cluster's region. An empty
	// project means the cluster's project. Results are cached until the next Refresh.
	List(ctx context.Context, project string) ([]*Reservation, error)
	// Refresh lists again every project List was asked for, and the cluster's project.
	Refresh(ctx context.Context) error
	// Exists reports whether project, the owner of the reservation, still has it. An error
	// means the project could not be listed, so nothing is known about the reservation.
	Exists(ctx context.Context, project, id string) (bool, error)
	// Available returns how many more VMs the reservation can take: its free count at the
	// last listing, less the launches made since, and zero while it is marked unavailable.
	Available(id string) int
	// MarkLaunched accounts for a VM launched into the reservation before the next listing.
	MarkLaunched(id string)
	// MarkUnavailable reports the reservation as full for ttl, after Compute Engine refused
	// a launch into it. A listing does not lift it: a reservation whose properties the VM
	// does not match keeps showing free slots while refusing every launch.
	MarkUnavailable(ctx context.Context, id, reason string, ttl time.Duration)
}

type DefaultProvider struct {
	computeService *compute.Service
	projectID      string
	region         string

	mu        sync.RWMutex
	byProject map[string][]*Reservation
	byID      map[string]*Reservation
	launched  map[string]int64
	// failed holds, per project, the error of its latest listing when that listing failed.
	// What is cached for such a project is older than one refresh interval.
	failed map[string]error
	// unavailable holds the IDs of reservations Compute Engine refused a launch into.
	unavailable *cache.Cache
}

func NewDefaultProvider(computeService *compute.Service, projectID, region string) *DefaultProvider {
	return &DefaultProvider{
		computeService: computeService,
		projectID:      projectID,
		region:         region,
		byProject:      map[string][]*Reservation{},
		byID:           map[string]*Reservation{},
		launched:       map[string]int64{},
		failed:         map[string]error{},
		unavailable:    cache.New(cache.NoExpiration, unavailableCleanupInterval),
	}
}

func (p *DefaultProvider) List(ctx context.Context, project string) ([]*Reservation, error) {
	project = lo.CoalesceOrEmpty(project, p.projectID)
	p.mu.RLock()
	cached, ok := p.byProject[project]
	p.mu.RUnlock()
	if ok {
		return cached, nil
	}
	return p.fetch(ctx, project)
}

func (p *DefaultProvider) Refresh(ctx context.Context) error {
	p.mu.RLock()
	projects := lo.Uniq(append(lo.Keys(p.byProject), p.projectID))
	p.mu.RUnlock()
	slices.Sort(projects)

	var errs []error
	for _, project := range projects {
		if _, err := p.fetch(ctx, project); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// fetch lists the reservations of project and replaces what is cached for it.
// A failed listing keeps the previous result, and so does a partial one: a zone
// Compute Engine could not reach would otherwise make its reservations look deleted.
func (p *DefaultProvider) fetch(ctx context.Context, project string) ([]*Reservation, error) {
	// Launches reported before the listing starts are in its in-use counts; later ones may not be.
	p.mu.RLock()
	counted := maps.Clone(p.launched)
	p.mu.RUnlock()

	var reservations []*Reservation
	zonePrefix := "zones/" + p.region + "-"
	err := p.computeService.Reservations.AggregatedList(project).Context(ctx).Pages(ctx, func(page *compute.ReservationAggregatedList) error {
		if unreachable := lo.Filter(page.Unreachables, func(scope string, _ int) bool { return p.inRegion(scope) }); len(unreachable) > 0 {
			return fmt.Errorf("partial listing, unreachable: %s", strings.Join(unreachable, ", "))
		}
		for scope, scoped := range page.Items {
			if !strings.HasPrefix(scope, zonePrefix) {
				continue
			}
			if scoped.Warning != nil && scoped.Warning.Code == warningUnreachable {
				return fmt.Errorf("partial listing, %s is unreachable", scope)
			}
			for _, r := range scoped.Reservations {
				if reservation, ok := newReservation(project, r); ok {
					reservations = append(reservations, reservation)
				}
			}
		}
		return nil
	})
	if err != nil {
		err = fmt.Errorf("listing reservations of project %s: %w", project, err)
		p.mu.Lock()
		p.failed[project] = err
		p.mu.Unlock()
		return nil, err
	}
	slices.SortFunc(reservations, func(a, b *Reservation) int { return strings.Compare(a.ID, b.ID) })

	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.failed, project)
	for _, old := range p.byProject[project] {
		delete(p.byID, old.ID)
		if p.launched[old.ID] -= counted[old.ID]; p.launched[old.ID] <= 0 {
			delete(p.launched, old.ID)
		}
	}
	p.byProject[project] = reservations
	for _, r := range reservations {
		p.byID[r.ID] = r
	}
	for id := range counted {
		if _, listed := p.byID[id]; !listed {
			delete(p.launched, id)
		}
	}
	log.FromContext(ctx).V(1).Info("listed reservations", "project", project, "count", len(reservations))
	return reservations, nil
}

// inRegion reports whether an unreachable scope is the cluster's region or one of its zones.
// Only those can hide reservations the provider lists. The scope is matched by path segment,
// so "zones/europe-west4-c", "regions/europe-west4", a bare name and a full resource URL all
// work: the exact form Compute Engine uses is not documented.
func (p *DefaultProvider) inRegion(scope string) bool {
	return lo.ContainsBy(strings.Split(scope, "/"), func(segment string) bool {
		return segment == p.region || strings.HasPrefix(segment, p.region+"-")
	})
}

// newReservation converts a Compute Engine reservation. It reports false for
// one the provider cannot launch into: reservations without specific SKU
// properties (aggregate and other future-style reservations).
func newReservation(project string, r *compute.Reservation) (*Reservation, bool) {
	if r == nil || r.SpecificReservation == nil || r.SpecificReservation.InstanceProperties == nil {
		return nil, false
	}
	props := r.SpecificReservation.InstanceProperties
	count := r.SpecificReservation.Count
	if assured := r.SpecificReservation.AssuredCount; assured > 0 && assured < count {
		count = assured
	}
	out := &Reservation{
		Reservation: v1alpha1.Reservation{
			ID:                          strconv.FormatUint(r.Id, 10),
			Name:                        r.Name,
			Project:                     project,
			Zone:                        lastPathSegment(r.Zone),
			MachineType:                 lastPathSegment(props.MachineType),
			MinCPUPlatform:              props.MinCpuPlatform,
			LocalSSDCount:               int32(len(props.LocalSsds)), //nolint:gosec
			SpecificReservationRequired: r.SpecificReservationRequired,
			Status:                      r.Status,
		},
		Count:      count,
		InUseCount: r.SpecificReservation.InUseCount,
	}
	if r.ShareSettings != nil {
		out.ShareType = r.ShareSettings.ShareType
	}
	for _, accelerator := range props.GuestAccelerators {
		if accelerator == nil || accelerator.AcceleratorCount <= 0 {
			continue
		}
		out.GuestAccelerators = append(out.GuestAccelerators, v1alpha1.ReservationAccelerator{
			Type:  lastPathSegment(accelerator.AcceleratorType),
			Count: int32(accelerator.AcceleratorCount), //nolint:gosec
		})
	}
	slices.SortFunc(out.GuestAccelerators, func(a, b v1alpha1.ReservationAccelerator) int { return strings.Compare(a.Type, b.Type) })
	return out, true
}

func lastPathSegment(value string) string {
	return value[strings.LastIndex(value, "/")+1:]
}

func (p *DefaultProvider) Exists(ctx context.Context, project, id string) (bool, error) {
	listed, err := p.List(ctx, project)
	if err != nil {
		return false, err
	}
	// A listing kept from before a failed refresh proves nothing about the present.
	p.mu.RLock()
	err = p.failed[project]
	p.mu.RUnlock()
	if err != nil {
		return false, err
	}
	return lo.ContainsBy(listed, func(r *Reservation) bool { return r.ID == id }), nil
}

func (p *DefaultProvider) Available(id string) int {
	if _, unavailable := p.unavailable.Get(id); unavailable {
		return 0
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	r, ok := p.byID[id]
	if !ok || r.Status != StatusReady {
		return 0
	}
	return int(max(r.Count-r.InUseCount-p.launched[id], 0))
}

func (p *DefaultProvider) MarkLaunched(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.launched[id]++
}

func (p *DefaultProvider) MarkUnavailable(ctx context.Context, id, reason string, ttl time.Duration) {
	log.FromContext(ctx).Info("Marking reservation as unavailable", "reservation-id", id, "unavailable", reason, "ttl", ttl)
	p.unavailable.Set(id, struct{}{}, ttl)
}

// Select returns the reservations the terms select among those the cluster's
// project can consume, sorted by ID.
func Select(reservations []*Reservation, terms []v1alpha1.ReservationSelectorTerm, clusterProject string) []v1alpha1.Reservation {
	selected := []v1alpha1.Reservation{}
	for _, r := range reservations {
		// A reservation another project keeps to itself cannot be consumed from here.
		if r.Project != clusterProject && r.ShareType == shareTypeLocal {
			continue
		}
		if lo.ContainsBy(terms, func(term v1alpha1.ReservationSelectorTerm) bool {
			return lo.CoalesceOrEmpty(term.Project, clusterProject) == r.Project &&
				(term.Name == "" || term.Name == r.Name) &&
				(term.Zone == "" || term.Zone == r.Zone)
		}) {
			selected = append(selected, r.Reservation)
		}
	}
	slices.SortFunc(selected, func(a, b v1alpha1.Reservation) int { return strings.Compare(a.ID, b.ID) })
	return selected
}

// Projects returns the projects the terms name, the cluster's project standing
// in for a term that names none.
func Projects(terms []v1alpha1.ReservationSelectorTerm, clusterProject string) []string {
	projects := lo.Uniq(lo.Map(terms, func(term v1alpha1.ReservationSelectorTerm, _ int) string {
		return lo.CoalesceOrEmpty(term.Project, clusterProject)
	}))
	slices.Sort(projects)
	return projects
}

// ParseResourceName splits the resource name or URL of a zonal reservation, as reported in
// an instance's resourceStatus.reservationConsumptionInfo.consumedReservation
// ("https://www.googleapis.com/compute/v1/projects/p/zones/z/reservations/name" or the same
// from "projects/" on), into its project, zone and name. It reports false for anything else.
func ParseResourceName(resource string) (project, zone, name string, ok bool) {
	parts := strings.Split(resource, "/")
	for i := 0; i+1 < len(parts); i++ {
		switch parts[i] {
		case "projects":
			project = parts[i+1]
		case "zones":
			zone = parts[i+1]
		case "reservations":
			name = parts[i+1]
		}
	}
	return project, zone, name, project != "" && zone != "" && name != ""
}

// AffinityProject returns the project that owns the reservation a reservationAffinity value
// targets from the cluster's project. It is the inverse of AffinityValue.
func AffinityProject(value, clusterProject string) string {
	if parts := strings.Split(value, "/"); len(parts) == 4 && parts[0] == "projects" && parts[2] == "reservations" {
		return parts[1]
	}
	return clusterProject
}

// AffinityValue returns the reservationAffinity value that targets the
// reservation from the cluster's project: its name, or its project-qualified
// path when another project shares it.
func AffinityValue(r v1alpha1.Reservation, clusterProject string) string {
	if r.Project == "" || r.Project == clusterProject {
		return r.Name
	}
	return fmt.Sprintf("projects/%s/reservations/%s", r.Project, r.Name)
}
