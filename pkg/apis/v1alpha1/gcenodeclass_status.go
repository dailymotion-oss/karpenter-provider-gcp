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

package v1alpha1

import (
	"github.com/awslabs/operatorpkg/status"
	corev1 "k8s.io/api/core/v1"
)

const (
	ConditionTypeImagesReady = "ImagesReady"
)

// GCENodeClassStatus contains the resolved state of the GCENodeClass
type GCENodeClassStatus struct {
	// Image contains the current image that are available to the
	// cluster under the Image selectors.
	// +optional
	Images []Image `json:"images,omitempty"`
	// SubnetRanges contains the pod secondary IPv4 ranges considered for launch
	// and their Compute-reported free IPv4 address counts when known.
	// +optional
	SubnetRanges []SubnetRangeStatus `json:"subnetRanges,omitempty"`
	// Reservations contains the Compute Engine reservations selected by
	// spec.reservationSelectorTerms. Consumption counts are not reported here: they change with
	// every launch and are tracked in memory.
	// +optional
	Reservations []Reservation `json:"reservations,omitempty"`
	// Conditions contains signals for health and readiness
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []status.Condition `json:"conditions,omitempty"`
}

// SubnetRangeStatus is a resolved pod secondary range considered for node launch.
type SubnetRangeStatus struct {
	// Name is the subnetwork secondary IPv4 range name.
	// +required
	Name string `json:"name"`
	// TotalFreeIP is the Compute-reported number of free IPv4 addresses in this
	// secondary range. Omitted when unknown; zero means no free addresses were reported.
	// Counts are snapshots, not a guarantee of an allocatable contiguous pod CIDR block.
	// +kubebuilder:validation:Minimum=0
	// +optional
	TotalFreeIP *int64 `json:"totalFreeIP,omitempty"`
}

// Image contains resolved image selector values utilized for node launch
// Reservation is a Compute Engine specific reservation resolved for a GCENodeClass, with the
// properties a VM must match to consume it.
type Reservation struct {
	// ID is the unique numeric identifier of the reservation. It is the value of the
	// karpenter.k8s.gcp/reservation-id label on nodes launched into the reservation.
	// +kubebuilder:validation:Pattern:=`^[0-9]+$`
	// +required
	ID string `json:"id"`
	// Name is the name of the reservation.
	// +required
	Name string `json:"name"`
	// Project is the ID of the project that owns the reservation.
	// +required
	Project string `json:"project"`
	// Zone is the zone of the reservation.
	// +required
	Zone string `json:"zone"`
	// MachineType is the machine type the reservation holds.
	// +required
	MachineType string `json:"machineType"`
	// MinCPUPlatform is the minimum CPU platform of the reserved VMs, when the reservation sets one.
	// +optional
	MinCPUPlatform string `json:"minCpuPlatform,omitempty"`
	// LocalSSDCount is the number of local SSD disks attached to each reserved VM.
	// +kubebuilder:validation:Minimum=0
	// +optional
	LocalSSDCount int32 `json:"localSsdCount,omitempty"`
	// GuestAccelerators are the accelerators attached to each reserved VM.
	// +optional
	GuestAccelerators []ReservationAccelerator `json:"guestAccelerators,omitempty"`
	// SpecificReservationRequired reports whether only VMs that target the reservation by name
	// consume it. When false, any matching VM with the default reservation affinity also does.
	// +optional
	SpecificReservationRequired bool `json:"specificReservationRequired,omitempty"`
	// Status is the status Compute Engine reported for the reservation, for example READY.
	// +optional
	Status string `json:"status,omitempty"`
}

// ReservationAccelerator is an accelerator type and count of a reserved VM.
type ReservationAccelerator struct {
	// Type is the accelerator type, for example "nvidia-l4".
	// +required
	Type string `json:"type"`
	// Count is the number of accelerators of this type.
	// +kubebuilder:validation:Minimum=1
	// +required
	Count int32 `json:"count"`
}

type Image struct {
	// SourceImage represents the source image, format like projects/gke-node-images/global/images/gke-1309-gke1046000-cos-113-18244-291-9-c-pre
	// +required
	SourceImage string `json:"sourceImage"`
	// KubernetesVersion is the GKE release selected with this image for new-node bootstrap.
	// It is independent of the source node pool version and is not a drift trigger.
	// Older controller status is refreshed before a new VM can use this image.
	// +optional
	KubernetesVersion string `json:"kubernetesVersion,omitempty"`
	// Requirements of the Image to be utilized on an instance type
	// +required
	Requirements []corev1.NodeSelectorRequirement `json:"requirements"`
}

func (in *GCENodeClass) StatusConditions(opts ...status.ForOption) status.ConditionSet {
	return status.NewReadyConditions(
		ConditionTypeImagesReady,
	).For(in, opts...)
}

func (in *GCENodeClass) GetConditions() []status.Condition {
	return in.Status.Conditions
}

func (in *GCENodeClass) SetConditions(conditions []status.Condition) {
	in.Status.Conditions = conditions
}
