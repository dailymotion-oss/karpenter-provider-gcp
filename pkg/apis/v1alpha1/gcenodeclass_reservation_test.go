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
	"regexp"
	"testing"

	"github.com/stretchr/testify/require"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
)

func reservationTermsSpec(terms ...any) map[string]any {
	return map[string]any{"reservationSelectorTerms": terms}
}

func TestGCENodeClassCRDReservationSelectorTerms(t *testing.T) {
	requireAdmitted(t, reservationTermsSpec(map[string]any{"name": "gpu-l4-reservation"}))
	requireAdmitted(t, reservationTermsSpec(map[string]any{"zone": "europe-west4-c"}))
	requireAdmitted(t, reservationTermsSpec(map[string]any{"project": "owner-project", "name": "shared"}, map[string]any{"name": "local"}))
	requireRejected(t, reservationTermsSpec(map[string]any{}), "expected at least one of name, project or zone")

	term := specSchema(t).Properties["reservationSelectorTerms"]
	require.NotNil(t, term.MaxItems)
	require.EqualValues(t, 30, *term.MaxItems)
	properties := term.Items.Schema.Properties
	for field, values := range map[string]map[string]bool{
		"name":    {"gpu-l4-reservation": true, "reservation-20261022-160315-europe-west4-c": true, "Gpu": false, "projects/p/reservations/gpu": false, "": false},
		"zone":    {"europe-west4-c": true, "us-central1-a": true, "europe-west4": false, "zones/europe-west4-c": false},
		"project": {"dm-data-platform-stg": true, "example.com:project": true, "P": false, "projects/p": false},
	} {
		pattern := regexp.MustCompile(properties[field].Pattern)
		for value, want := range values {
			require.Equal(t, want, pattern.MatchString(value), "%s %q", field, value)
		}
	}
}

func TestReservationSelectorTermsDoNotDriftNodes(t *testing.T) {
	nodeClass := &GCENodeClass{}
	before := nodeClass.Hash()
	nodeClass.Spec.ReservationSelectorTerms = []ReservationSelectorTerm{{Name: "gpu-l4-reservation"}}
	require.Equal(t, before, nodeClass.Hash(), "selecting a reservation must not replace running nodes")
}

func TestReservationIDLabelIsRegisteredWithCore(t *testing.T) {
	require.Equal(t, "karpenter.k8s.gcp/reservation-id", LabelReservationID)
	require.Equal(t, LabelReservationID, cloudprovider.ReservationIDLabel)
	require.True(t, cloudprovider.ReservedCapacityLabels.Has(LabelReservationID))
	require.True(t, karpv1.WellKnownLabels.Has(LabelReservationID), "a NodePool may require a reservation by ID")
}
