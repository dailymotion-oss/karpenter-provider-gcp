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
package status

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	karpoptions "sigs.k8s.io/karpenter/pkg/operator/options"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/reservation"
)

// listedReservations serves a fixed listing per project and records which projects were listed.
type listedReservations struct {
	reservation.Provider
	byProject map[string][]*reservation.Reservation
	err       error
	failing   map[string]error
	listed    []string
}

func (l *listedReservations) List(_ context.Context, project string) ([]*reservation.Reservation, error) {
	l.listed = append(l.listed, project)
	if err := l.failing[project]; err != nil {
		return nil, err
	}
	return l.byProject[project], l.err
}

func gateContext(enabled bool) context.Context {
	return karpoptions.ToContext(context.Background(), &karpoptions.Options{FeatureGates: karpoptions.FeatureGates{ReservedCapacity: enabled}})
}

func listed(id, name, project string) *reservation.Reservation {
	return &reservation.Reservation{Reservation: v1alpha1.Reservation{ID: id, Name: name, Project: project, Zone: "europe-west4-c"}, ShareType: "SPECIFIC_PROJECTS"}
}

func TestReservationStatusResolvesSelectorTerms(t *testing.T) {
	provider := &listedReservations{byProject: map[string][]*reservation.Reservation{
		"p":     {listed("2", "gpu", "p"), listed("1", "cpu", "p")},
		"owner": {listed("3", "shared", "owner")},
	}}
	reconciler := &Reservation{reservationProvider: provider, projectID: "p"}
	nodeClass := &v1alpha1.GCENodeClass{Spec: v1alpha1.GCENodeClassSpec{ReservationSelectorTerms: []v1alpha1.ReservationSelectorTerm{
		{Name: "gpu"}, {Project: "owner", Name: "shared"},
	}}}

	result, err := reconciler.Reconcile(gateContext(true), nodeClass)
	require.NoError(t, err)
	require.Equal(t, reservationStatusRequeue, result.RequeueAfter)
	require.Equal(t, []string{"owner", "p"}, provider.listed)
	require.Len(t, nodeClass.Status.Reservations, 2)
	require.Equal(t, "gpu", nodeClass.Status.Reservations[0].Name)
	require.Equal(t, "shared", nodeClass.Status.Reservations[1].Name)

	// A listing failure keeps what was resolved: nodes may be running in those reservations.
	provider.err = errors.New("compute.reservations.list denied")
	_, err = reconciler.Reconcile(gateContext(true), nodeClass)
	require.Error(t, err)
	require.Len(t, nodeClass.Status.Reservations, 2)
}

// A project that cannot be listed keeps its entries and does not hold back the others.
func TestReservationStatusRefreshesProjectsThatListWhenAnotherFails(t *testing.T) {
	provider := &listedReservations{byProject: map[string][]*reservation.Reservation{
		"p":     {listed("2", "gpu", "p")},
		"owner": {listed("3", "shared", "owner")},
	}}
	reconciler := &Reservation{reservationProvider: provider, projectID: "p"}
	nodeClass := &v1alpha1.GCENodeClass{Spec: v1alpha1.GCENodeClassSpec{ReservationSelectorTerms: []v1alpha1.ReservationSelectorTerm{
		{Zone: "europe-west4-c"}, {Project: "owner", Name: "shared"},
	}}}
	_, err := reconciler.Reconcile(gateContext(true), nodeClass)
	require.NoError(t, err)
	require.Len(t, nodeClass.Status.Reservations, 2)

	// The shared project stops listing while the cluster's project gains one reservation
	// and loses another.
	provider.failing = map[string]error{"owner": errors.New("compute.reservations.list denied in owner")}
	provider.byProject["p"] = []*reservation.Reservation{listed("1", "new", "p")}
	provider.byProject["owner"] = nil

	result, err := reconciler.Reconcile(gateContext(true), nodeClass)
	require.ErrorContains(t, err, "denied in owner")
	require.Zero(t, result.RequeueAfter, "the error requeues with backoff")
	names := []string{}
	for _, r := range nodeClass.Status.Reservations {
		names = append(names, r.Project+"/"+r.Name)
	}
	require.Equal(t, []string{"p/new", "owner/shared"}, names)

	// Once it lists again its entries follow the listing.
	provider.failing = nil
	_, err = reconciler.Reconcile(gateContext(true), nodeClass)
	require.NoError(t, err)
	require.Len(t, nodeClass.Status.Reservations, 1)
	require.Equal(t, "new", nodeClass.Status.Reservations[0].Name)
}

func TestReservationStatusMakesNoAPICallWithoutGateOrTerms(t *testing.T) {
	stale := []v1alpha1.Reservation{{ID: "1"}}
	terms := []v1alpha1.ReservationSelectorTerm{{Name: "gpu"}}
	for name, tt := range map[string]struct {
		ctx   context.Context
		terms []v1alpha1.ReservationSelectorTerm
	}{
		"gate off": {ctx: gateContext(false), terms: terms},
		"no terms": {ctx: gateContext(true)},
	} {
		t.Run(name, func(t *testing.T) {
			provider := &listedReservations{}
			nodeClass := &v1alpha1.GCENodeClass{Spec: v1alpha1.GCENodeClassSpec{ReservationSelectorTerms: tt.terms}}
			nodeClass.Status.Reservations = stale

			result, err := (&Reservation{reservationProvider: provider, projectID: "p"}).Reconcile(tt.ctx, nodeClass)
			require.NoError(t, err)
			require.Zero(t, result.RequeueAfter)
			require.Empty(t, provider.listed)
			require.Empty(t, nodeClass.Status.Reservations)
		})
	}
}
