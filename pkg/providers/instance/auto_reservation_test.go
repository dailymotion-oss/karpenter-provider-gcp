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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/api/compute/v1"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/operator/options"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/reservation"
)

const testZoneURL = "https://www.googleapis.com/compute/v1/projects/test-project/zones/us-central1-a"

func reservationURL(project, name string) string {
	return "https://www.googleapis.com/compute/v1/projects/" + project + "/zones/us-central1-a/reservations/" + name
}

// fakeReservingCompute is a Compute Engine holding at most one VM. It reports consumed as the
// reservation of any VM whose affinity lets it consume one, the way Compute Engine places a
// VM launched with ANY_RESERVATION: silently, in whatever matches, or in nothing.
type fakeReservingCompute struct {
	mu       sync.Mutex
	consumed string
	// status and created are what the VM reports; RUNNING for an hour by default, old enough
	// for a VM that reports no consumed reservation to be taken to consume none.
	status     string
	created    time.Time
	failGet    bool
	failDelete bool
	vm         *compute.Instance
	listed     []*compute.Instance
	inserted   []*compute.Instance
	setLabels  []map[string]string
	deleted    []string
}

func (f *fakeReservingCompute) view() *compute.Instance {
	if f.vm == nil {
		return nil
	}
	view := *f.vm
	view.Zone = testZoneURL
	view.LabelFingerprint = "fingerprint"
	view.Status = f.status
	if view.Status == "" {
		view.Status = InstanceStatusRunning
	}
	created := f.created
	if created.IsZero() {
		created = time.Now().Add(-time.Hour)
	}
	view.CreationTimestamp = created.Format(time.RFC3339)
	if f.consumed != "" && view.ReservationAffinity != nil && view.ReservationAffinity.ConsumeReservationType == reservation.AffinityAny {
		view.ResourceStatus = &compute.ResourceStatus{ReservationConsumptionInfo: &compute.ResourceStatusReservationConsumptionInfo{ConsumedReservation: f.consumed}}
	}
	return &view
}

func (f *fakeReservingCompute) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	done := &compute.Operation{Name: "op-1", Status: "DONE"}
	path := r.URL.Path
	switch {
	case strings.Contains(path, "/operations/"):
		writeJSON(w, done)
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/setLabels"):
		var request compute.InstancesSetLabelsRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.LabelFingerprint != "fingerprint" || f.vm == nil {
			http.Error(w, "bad setLabels request", http.StatusPreconditionFailed)
			return
		}
		f.setLabels = append(f.setLabels, request.Labels)
		f.vm.Labels = request.Labels
		writeJSON(w, done)
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/instances"):
		var inst compute.Instance
		if err := json.NewDecoder(r.Body).Decode(&inst); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		stored := inst
		f.inserted = append(f.inserted, &inst)
		f.vm = &stored
		writeJSON(w, done)
	case r.Method == http.MethodDelete:
		if f.failDelete {
			http.Error(w, "delete refused", http.StatusForbidden)
			return
		}
		f.deleted = append(f.deleted, lastPathSegment(path))
		f.vm = nil
		writeJSON(w, done)
	case strings.HasSuffix(path, "/aggregated/instances"):
		list := &compute.InstanceAggregatedList{}
		if vm := f.view(); vm != nil {
			list.Items = map[string]compute.InstancesScopedList{"zones/us-central1-a": {Instances: []*compute.Instance{vm}}}
		}
		writeJSON(w, list)
	case strings.HasSuffix(path, "/regions/us-central1"):
		writeJSON(w, &compute.Region{Zones: []string{testZoneURL}})
	case strings.HasSuffix(path, "/instances"):
		writeJSON(w, &compute.InstanceList{Items: f.listed})
	case strings.Contains(path, "/instances/"):
		if f.failGet {
			http.Error(w, "read refused", http.StatusForbidden)
			return
		}
		vm := f.view()
		if vm == nil {
			http.NotFound(w, r)
			return
		}
		writeJSON(w, vm)
	default:
		http.NotFound(w, r)
	}
}

func newReservingProvider(t *testing.T, gce *fakeReservingCompute) (*DefaultProvider, *recordingReservationProvider) {
	t.Helper()
	p := newFakeComputeProvider(t, gce)
	useFakeCreateDependencies(p, "us-central1-a")
	reservations := &recordingReservationProvider{}
	p.reservationProvider = reservations
	// A VM that consumes nothing is only known as such once the read-back gives up.
	p.consumptionReadBackTimeout = time.Millisecond
	return p, reservations
}

func (f *fakeReservingCompute) set(change func(*fakeReservingCompute)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(f)
}

// pendingVM is the VM of NodeClaim "crashed", launched for reservation 100 and not settled.
func pendingVM() *compute.Instance {
	return &compute.Instance{
		Name:                "karpenter-crashed",
		MachineType:         testZoneURL + "/machineTypes/n2-standard-4",
		Labels:              map[string]string{reservation.PendingInstanceLabelKey: "100", "keep": "me"},
		ReservationAffinity: &compute.ReservationAffinity{ConsumeReservationType: "ANY_RESERVATION"},
	}
}

func crashedNodeClaim() *karpv1.NodeClaim {
	nodeClaim := pinnedNodeClaim("100")
	nodeClaim.Name = "crashed"
	return nodeClaim
}

// launchAutoConsumed launches a NodeClaim pinned to the automatically consumed reservation
// 100 of a node class that also selects reservation 200.
func launchAutoConsumed(t *testing.T, gce *fakeReservingCompute) (*compute.Instance, bool, error, *recordingReservationProvider) {
	t.Helper()
	p, reservations := newReservingProvider(t, gce)
	nodeClass := reservedNodeClass(autoConsumedReservation("100"), autoConsumedReservation("200"))
	instance, _, retryable, err := p.createInstanceWithPodRanges(reservedCapacityContext(true), pinnedNodeClaim("100"), nodeClass,
		reservedInstanceType(reservedOfferingFor("100", "us-central1-a", 1)),
		makeSourceMetadata("cloud.google.com/gke-np-default-subnet=source-subnet,cloud.google.com/gke-np-default-pod-range=source-pods"),
		makeCluster("projects/p/global/networks/default", "regions/us-central1/subnetworks/target-subnet", "cluster-pods", false),
		"us-central1-a", "test-node", karpv1.CapacityTypeReserved, nil, 0, nil, testLaunchImage(nodeClass))
	return instance, retryable, err, reservations
}

// Compute Engine refuses to have a reservation without specificReservationRequired targeted
// by name, so the launch asks for any reservation, and what the VM is comes from the
// reservation Compute Engine then reports it as consuming.
func TestAutoConsumedLaunchReadsBackTheConsumedReservation(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		consumed string
		wantID   string
	}{
		"the reservation the launch was meant for":           {consumed: reservationURL("test-project", "gpu-100"), wantID: "100"},
		"another reservation the node class selects":         {consumed: reservationURL("test-project", "gpu-200"), wantID: "200"},
		"a consumed reservation reported as a relative path": {consumed: "projects/test-project/zones/us-central1-a/reservations/gpu-100", wantID: "100"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			gce := &fakeReservingCompute{consumed: tt.consumed}
			instance, _, err, reservations := launchAutoConsumed(t, gce)
			require.NoError(t, err)

			require.Len(t, gce.inserted, 1)
			inserted := gce.inserted[0]
			require.Equal(t, "ANY_RESERVATION", inserted.ReservationAffinity.ConsumeReservationType)
			require.Empty(t, inserted.ReservationAffinity.Key)
			require.Empty(t, inserted.ReservationAffinity.Values)
			require.NotEqual(t, "SPOT", inserted.Scheduling.ProvisioningModel)
			// Nothing is known at insert: the VM is only marked as awaiting the read-back.
			require.Equal(t, "100", inserted.Labels[reservation.PendingInstanceLabelKey])
			require.NotContains(t, inserted.Labels, reservation.InstanceLabelKey)

			// The reservation read back is recorded on the VM, and takes the slot.
			require.Len(t, gce.setLabels, 1)
			require.Equal(t, tt.wantID, gce.setLabels[0][reservation.InstanceLabelKey])
			require.Equal(t, "test-project", gce.setLabels[0][reservation.InstanceProjectLabelKey])
			require.NotContains(t, gce.setLabels[0], reservation.PendingInstanceLabelKey)
			require.Equal(t, []string{tt.wantID}, reservations.launched)
			require.Empty(t, reservations.unavailable)
			require.Empty(t, gce.deleted)

			capacityType, reservationID := resolveCapacityType(instance)
			require.Equal(t, karpv1.CapacityTypeReserved, capacityType)
			require.Equal(t, tt.wantID, reservationID)
			require.Equal(t, "test-project", reservationProject(instance, reservationID, "cluster-project"))
		})
	}
}

// Compute Engine picks the reservation: when it is not the one the launch was meant for, the
// slot is counted to the one the VM is in, or the other would be sold one short.
func TestAutoConsumedLaunchCountsTheSlotToTheConsumedReservation(t *testing.T) {
	t.Parallel()
	gce := &fakeReservingCompute{consumed: reservationURL("test-project", "gpu-200")}
	instance, _, err, reservations := launchAutoConsumed(t, gce)

	require.NoError(t, err)
	require.Equal(t, "100", gce.inserted[0].Labels[reservation.PendingInstanceLabelKey], "the launch was meant for reservation 100")
	require.Equal(t, []string{"200"}, reservations.launched)
	require.Equal(t, "200", instance.Labels[reservation.InstanceLabelKey])
	require.Empty(t, reservations.unavailable)
}

// When Compute Engine fills in the consumed reservation is not known, so a VM that does not
// report one yet is not a VM that consumes none: the read-back gives up without deciding,
// the VM stays pending, and it is neither handed to core nor replaced.
func TestAutoConsumedReadBackTimeoutKeepsTheVMPending(t *testing.T) {
	t.Parallel()
	tests := map[string]*fakeReservingCompute{
		"running, created just now":       {created: time.Now()},
		"running within the grace":        {created: time.Now().Add(-consumptionGracePeriod + 30*time.Second)},
		"not running yet, past the grace": {status: InstanceStatusStaging, created: time.Now().Add(-consumptionGracePeriod - time.Minute)},
	}
	for name, gce := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			instance, retryable, err, reservations := launchAutoConsumed(t, gce)

			require.Nil(t, instance, "a pending VM is not a node")
			require.ErrorIs(t, err, errReservationUnsettled)
			require.False(t, cloudprovider.IsInsufficientCapacityError(err), "nothing is known about capacity: %v", err)
			require.False(t, retryable, "no other instance type is launched while the VM exists")
			require.Empty(t, gce.deleted)
			require.Equal(t, "100", gce.vm.Labels[reservation.PendingInstanceLabelKey])
			require.NotContains(t, gce.vm.Labels, reservation.InstanceLabelKey)
			require.Empty(t, gce.setLabels)
			require.Empty(t, reservations.unavailable)
			require.Empty(t, reservations.launched)
		})
	}
}

// The retries of a launch whose read-back timed out converge: each finds the pending VM and
// neither adopts it nor launches another, until Compute Engine reports the reservation.
func TestCreate_RetriesSettleAPendingVM(t *testing.T) {
	t.Parallel()
	gce := &fakeReservingCompute{created: time.Now()}
	p, reservations := newReservingProvider(t, gce)
	nodeClaim := nodeClaimAllowing(karpv1.CapacityTypeReserved, karpv1.CapacityTypeSpot, karpv1.CapacityTypeOnDemand)
	nodeClaim.Name = "slow"
	nodeClass := reservedNodeClass(autoConsumedReservation("100"))
	create := func() (*Instance, error) {
		return p.Create(reservedCapacityContext(true), nodeClass, nodeClaim, []*cloudprovider.InstanceType{reservedSpotAndOnDemandIT(1)})
	}

	for range 3 {
		instance, err := create()
		require.Nil(t, instance)
		require.ErrorIs(t, err, errReservationUnsettled)
		require.False(t, cloudprovider.IsInsufficientCapacityError(err), "%v", err)
	}
	require.Len(t, gce.inserted, 1, "no spot or on-demand VM is launched beside the pending one")
	require.Empty(t, gce.deleted)

	gce.set(func(f *fakeReservingCompute) { f.consumed = reservationURL("test-project", "gpu-100") })
	instance, err := create()
	require.NoError(t, err)
	require.Equal(t, karpv1.CapacityTypeReserved, instance.CapacityType)
	require.Equal(t, "100", instance.CapacityReservationID)
	require.Len(t, gce.inserted, 1)
	require.Equal(t, []string{"100"}, reservations.launched)
}

// A VM that never reports anything does not stay pending forever: once it has been RUNNING
// for the grace period, or exists for the give-up period whatever its status, it is taken to
// consume nothing. The grace is counted from the VM's creation, so retries get there.
func TestAutoConsumedDefiniteNothingDeletesWithTheStockoutBackoff(t *testing.T) {
	t.Parallel()
	tests := map[string]*fakeReservingCompute{
		"running past the grace":        {created: time.Now().Add(-consumptionGracePeriod - time.Second)},
		"never running, past the limit": {status: InstanceStatusStaging, created: time.Now().Add(-consumptionGiveUpAfter - time.Second)},
	}
	for name, gce := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			instance, retryable, err, reservations := launchAutoConsumed(t, gce)

			require.Nil(t, instance)
			require.True(t, cloudprovider.IsInsufficientCapacityError(err), "%v", err)
			require.True(t, retryable)
			require.Equal(t, []string{"test-node"}, gce.deleted)
			// Another VM may simply have taken the last slot: the stock-out backoff, not the
			// one for a configuration problem.
			require.Equal(t, map[string]time.Duration{"100": options.DefaultStockoutTTL}, reservations.unavailable)
			require.Less(t, options.DefaultStockoutTTL, reservationMismatchTTL)
			require.Empty(t, reservations.launched)
		})
	}
}

// A read-back that fails says nothing about the VM, which is kept.
func TestAutoConsumedReadBackErrorKeepsTheVM(t *testing.T) {
	t.Parallel()
	gce := &fakeReservingCompute{failGet: true, consumed: reservationURL("test-project", "gpu-100")}
	instance, retryable, err, reservations := launchAutoConsumed(t, gce)

	require.Nil(t, instance)
	require.ErrorIs(t, err, errReservationUnsettled)
	require.False(t, cloudprovider.IsInsufficientCapacityError(err), "%v", err)
	require.False(t, retryable)
	require.Empty(t, gce.deleted)
	require.Equal(t, "100", gce.vm.Labels[reservation.PendingInstanceLabelKey])
	require.Empty(t, gce.setLabels)
	require.Empty(t, reservations.unavailable)
	require.Empty(t, reservations.launched)
}

// A VM that could not be deleted is still pending, so it is still not a node, and the next
// attempt deletes it. The reservation is set aside even so: nothing launches into it again.
func TestAutoConsumedFailedDeleteLeavesTheVMPendingForTheRetry(t *testing.T) {
	t.Parallel()
	gce := &fakeReservingCompute{vm: pendingVM(), failDelete: true}
	p, reservations := newReservingProvider(t, gce)
	nodeClass := reservedNodeClass(autoConsumedReservation("100"))

	adopted, err := p.Adopt(reservedCapacityContext(true), nodeClass, crashedNodeClaim())
	require.Nil(t, adopted)
	require.ErrorIs(t, err, errReservationUnsettled)
	require.False(t, cloudprovider.IsInsufficientCapacityError(err), "%v", err)
	require.NotNil(t, gce.vm)
	require.Equal(t, "100", gce.vm.Labels[reservation.PendingInstanceLabelKey])
	require.Empty(t, gce.setLabels)
	require.Contains(t, reservations.unavailable, "100")

	// Create neither adopts the VM nor launches beside it.
	instance, err := p.Create(reservedCapacityContext(true), nodeClass, crashedNodeClaim(), []*cloudprovider.InstanceType{reservedSpotAndOnDemandIT(1)})
	require.Nil(t, instance)
	require.ErrorIs(t, err, errReservationUnsettled)
	require.Empty(t, gce.inserted)

	gce.set(func(f *fakeReservingCompute) { f.failDelete = false })
	adopted, err = p.Adopt(reservedCapacityContext(true), nodeClass, crashedNodeClaim())
	require.Nil(t, adopted)
	require.True(t, cloudprovider.IsInsufficientCapacityError(err), "%v", err)
	require.Equal(t, []string{"karpenter-crashed"}, gce.deleted)
	require.Nil(t, gce.vm)
}

// With ANY_RESERVATION Compute Engine creates a plain on-demand VM when no reservation has
// room, or uses a matching reservation nobody selected. Neither may stay as a reserved node.
// Only the second is a configuration problem, with the long backoff.
func TestAutoConsumedLaunchOutsideTheReservationIsDeleted(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		consumed string
		wantTTL  time.Duration
	}{
		"consumed nothing": {wantTTL: options.DefaultStockoutTTL},
		"consumed a reservation the node class does not select": {consumed: reservationURL("test-project", "someone-elses"), wantTTL: reservationMismatchTTL},
		"consumed a namesake in another project":                {consumed: reservationURL("other-project", "gpu-100"), wantTTL: reservationMismatchTTL},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			gce := &fakeReservingCompute{consumed: tt.consumed}
			instance, retryable, err, reservations := launchAutoConsumed(t, gce)

			require.Nil(t, instance)
			require.True(t, cloudprovider.IsInsufficientCapacityError(err), "core must schedule again without the reservation: %v", err)
			require.True(t, retryable)
			require.Contains(t, err.Error(), reservationNotConsumedCode)
			require.Equal(t, []string{"test-node"}, gce.deleted)
			require.Nil(t, gce.vm)
			require.Empty(t, gce.setLabels, "a VM outside the reservation is never labelled reserved")
			require.Empty(t, reservations.launched)
			require.Equal(t, map[string]time.Duration{"100": tt.wantTTL}, reservations.unavailable)
		})
	}
}

// End to end: the reserved attempt lands outside the reservation, is deleted, and the
// NodeClaim gets an on-demand VM that opts out of reservations instead.
func TestCreate_AutoConsumedReservationWithoutRoomFallsBackToOnDemand(t *testing.T) {
	t.Parallel()
	gce := &fakeReservingCompute{}
	p, reservations := newReservingProvider(t, gce)
	nodeClaim := nodeClaimAllowing(karpv1.CapacityTypeReserved, karpv1.CapacityTypeOnDemand)
	nodeClaim.Name = "auto"

	instance, err := p.Create(reservedCapacityContext(true), reservedNodeClass(autoConsumedReservation("100")), nodeClaim, []*cloudprovider.InstanceType{reservedSpotAndOnDemandIT(1)})

	require.NoError(t, err)
	require.Equal(t, karpv1.CapacityTypeOnDemand, instance.CapacityType)
	require.Empty(t, instance.CapacityReservationID)
	require.Len(t, gce.inserted, 2)
	require.Equal(t, "ANY_RESERVATION", gce.inserted[0].ReservationAffinity.ConsumeReservationType)
	require.Equal(t, "NO_RESERVATION", gce.inserted[1].ReservationAffinity.ConsumeReservationType)
	require.NotContains(t, gce.inserted[1].Labels, reservation.PendingInstanceLabelKey)
	require.Equal(t, []string{"karpenter-auto"}, gce.deleted)
	require.Contains(t, reservations.unavailable, "100")
	require.Empty(t, reservations.launched)
}

func TestCreate_AutoConsumedReservation(t *testing.T) {
	t.Parallel()
	gce := &fakeReservingCompute{consumed: reservationURL("test-project", "gpu-100")}
	p, reservations := newReservingProvider(t, gce)
	nodeClaim := nodeClaimAllowing(karpv1.CapacityTypeReserved, karpv1.CapacityTypeSpot, karpv1.CapacityTypeOnDemand)
	nodeClaim.Name = "auto"

	instance, err := p.Create(reservedCapacityContext(true), reservedNodeClass(autoConsumedReservation("100")), nodeClaim, []*cloudprovider.InstanceType{reservedSpotAndOnDemandIT(1)})

	require.NoError(t, err)
	require.Equal(t, karpv1.CapacityTypeReserved, instance.CapacityType)
	require.Equal(t, "100", instance.CapacityReservationID)
	require.Equal(t, "test-project", instance.CapacityReservationProject)
	require.Equal(t, "100", instance.Labels[reservation.InstanceLabelKey])
	require.Len(t, gce.inserted, 1)
	require.Equal(t, []string{"100"}, reservations.launched)
}

// A controller that stopped between the launch and the read-back left a VM that is not known
// to be reserved. The retried Create finds it and settles it before adopting it.
func TestAdoptSettlesAnUnconfirmedReservation(t *testing.T) {
	t.Parallel()
	pending := pendingVM
	nodeClaim := crashedNodeClaim()
	nodeClass := reservedNodeClass(autoConsumedReservation("100"))

	t.Run("in the reservation", func(t *testing.T) {
		t.Parallel()
		gce := &fakeReservingCompute{vm: pending(), consumed: reservationURL("test-project", "gpu-100")}
		p, reservations := newReservingProvider(t, gce)

		adopted, err := p.Adopt(reservedCapacityContext(true), nodeClass, nodeClaim)

		require.NoError(t, err)
		require.Equal(t, karpv1.CapacityTypeReserved, adopted.CapacityType)
		require.Equal(t, "100", adopted.CapacityReservationID)
		require.Equal(t, "test-project", adopted.CapacityReservationProject)
		require.Equal(t, map[string]string{reservation.InstanceLabelKey: "100", reservation.InstanceProjectLabelKey: "test-project", "keep": "me"}, gce.vm.Labels)
		require.Equal(t, []string{"100"}, reservations.launched)
		require.Empty(t, gce.inserted)
	})
	t.Run("outside it", func(t *testing.T) {
		t.Parallel()
		gce := &fakeReservingCompute{vm: pending()}
		p, reservations := newReservingProvider(t, gce)

		adopted, err := p.Adopt(reservedCapacityContext(true), nodeClass, nodeClaim)

		require.Nil(t, adopted)
		require.True(t, cloudprovider.IsInsufficientCapacityError(err), "%v", err)
		require.Equal(t, []string{"karpenter-crashed"}, gce.deleted)
		require.Contains(t, reservations.unavailable, "100")

		// Create does not launch on offerings that predate the deletion.
		gce.set(func(f *fakeReservingCompute) { f.vm = pending() })
		instance, err := p.Create(reservedCapacityContext(true), nodeClass, nodeClaim, []*cloudprovider.InstanceType{reservedSpotAndOnDemandIT(1)})
		require.Nil(t, instance)
		require.True(t, cloudprovider.IsInsufficientCapacityError(err), "%v", err)
		require.Empty(t, gce.inserted)
	})
}

// A restarted controller knows nothing but what the VMs say. A reserved node launched with
// ANY_RESERVATION keeps its capacity type, reservation and owner; the nodes of the previous
// build read back as they did.
func TestRestartReadsBackReservedNodesOfBothKinds(t *testing.T) {
	t.Parallel()
	anyAffinity := &compute.ReservationAffinity{ConsumeReservationType: "ANY_RESERVATION"}
	gce := &fakeReservingCompute{listed: []*compute.Instance{
		{Name: "auto", MachineType: "n2-standard-4", ReservationAffinity: anyAffinity,
			Labels: map[string]string{reservation.InstanceLabelKey: "100", reservation.InstanceProjectLabelKey: "owner-project"}},
		// A project ID that cannot be a label value is read from what Compute Engine reports.
		{Name: "auto-unlabelled-owner", MachineType: "n2-standard-4", ReservationAffinity: anyAffinity,
			Labels:         map[string]string{reservation.InstanceLabelKey: "300"},
			ResourceStatus: &compute.ResourceStatus{ReservationConsumptionInfo: &compute.ResourceStatusReservationConsumptionInfo{ConsumedReservation: reservationURL("example.com:owner", "gpu-300")}}},
		{Name: "unconfirmed", MachineType: "n2-standard-4", ReservationAffinity: anyAffinity,
			Labels: map[string]string{reservation.PendingInstanceLabelKey: "100"}},
		{Name: "specific", MachineType: "n2-standard-4", Labels: map[string]string{reservation.InstanceLabelKey: "200"},
			ReservationAffinity: &compute.ReservationAffinity{ConsumeReservationType: "SPECIFIC_RESERVATION", Key: reservation.AffinityKey, Values: []string{"gpu-200"}}},
		{Name: "on-demand", MachineType: "n2-standard-4", ReservationAffinity: &compute.ReservationAffinity{ConsumeReservationType: "NO_RESERVATION"}},
		{Name: "default", MachineType: "n2-standard-4", ReservationAffinity: anyAffinity},
	}}
	p, _ := newReservingProvider(t, gce)

	instances, err := p.List(context.Background())
	require.NoError(t, err)

	type identity struct{ capacityType, reservationID, project string }
	got := map[string]identity{}
	for _, inst := range instances {
		got[inst.Name] = identity{inst.CapacityType, inst.CapacityReservationID, inst.CapacityReservationProject}
	}
	require.Equal(t, map[string]identity{
		"auto":                  {karpv1.CapacityTypeReserved, "100", "owner-project"},
		"auto-unlabelled-owner": {karpv1.CapacityTypeReserved, "300", "example.com:owner"},
		"unconfirmed":           {karpv1.CapacityTypeOnDemand, "", ""},
		"specific":              {karpv1.CapacityTypeReserved, "200", "test-project"},
		"on-demand":             {karpv1.CapacityTypeOnDemand, "", ""},
		"default":               {karpv1.CapacityTypeOnDemand, "", ""},
	}, got)
}

// The refusal seen in production when a reservation without specificReservationRequired was
// targeted by name. It is a configuration error: it is reported as one and set aside for
// longer than a stock-out, while the NodeClaim can still fall back.
func TestReservedLaunchNotTargetableIsAConfigurationError(t *testing.T) {
	t.Parallel()
	const refusal = "Invalid value for field 'resource.reservationAffinity': '{  \"consumeReservationType\": \"SPECIFIC_ALLOCATION\",  \"key\": \"compute.googleapis.com/reservation-name...'. Specified reservations gpu-100 can not be targeted as specificReservationRequired is not set."
	instance, retryable, err, reservations, unavailable := launchReserved(t, func(w http.ResponseWriter, _ *compute.Instance) {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{"error": map[string]any{"code": 400, "message": refusal, "errors": []map[string]string{{"reason": "invalid", "message": refusal}}}})
	})

	require.Nil(t, instance)
	require.True(t, cloudprovider.IsInsufficientCapacityError(err), "the NodeClaim must still fall back: %v", err)
	require.True(t, retryable)
	require.Contains(t, err.Error(), reservationNotTargetableCode)
	require.Contains(t, err.Error(), "configuration error")
	require.NotContains(t, err.Error(), reservationUnavailableCode)
	require.Equal(t, map[string]time.Duration{"100": reservationMismatchTTL}, reservations.unavailable)
	require.Empty(t, reservations.launched)
	require.False(t, unavailable.IsUnavailable("n2-standard-4", "us-central1-a", karpv1.CapacityTypeOnDemand))

	require.True(t, isReservationNotTargetableError(err))
	require.False(t, isReservationNotTargetableError(nil))
	require.False(t, isReservationNotTargetableError(&retryableError{err: context.DeadlineExceeded}))
}
