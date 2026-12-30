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
	"slices"
	"strings"
	"time"

	"github.com/samber/lo"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/reservation"
)

// reservationStatusRequeue follows the refresh interval of the reservation provider.
const reservationStatusRequeue = time.Minute

// Reservation resolves spec.reservationSelectorTerms into status.reservations.
type Reservation struct {
	reservationProvider reservation.Provider
	projectID           string
}

func (r *Reservation) Reconcile(ctx context.Context, nodeClass *v1alpha1.GCENodeClass) (reconcile.Result, error) {
	terms := nodeClass.Spec.ReservationSelectorTerms
	if len(terms) == 0 || !reservation.Enabled(ctx) {
		nodeClass.Status.Reservations = nil
		return reconcile.Result{}, nil
	}

	// Each project stands on its own: one that cannot be listed keeps the reservations
	// resolved for it earlier, since nodes may be running in them, and does not hold back
	// the others. Its error is still returned, after the status is patched, to retry.
	var reservations []*reservation.Reservation
	var kept []v1alpha1.Reservation
	var errs []error
	for _, project := range reservation.Projects(terms, r.projectID) {
		listed, err := r.reservationProvider.List(ctx, project)
		if err != nil {
			errs = append(errs, err)
			kept = append(kept, lo.Filter(nodeClass.Status.Reservations, func(previous v1alpha1.Reservation, _ int) bool {
				return previous.Project == project
			})...)
			continue
		}
		reservations = append(reservations, listed...)
	}
	resolved := append(reservation.Select(reservations, terms, r.projectID), kept...)
	slices.SortFunc(resolved, func(a, b v1alpha1.Reservation) int { return strings.Compare(a.ID, b.ID) })
	nodeClass.Status.Reservations = resolved
	if len(errs) > 0 {
		return reconcile.Result{}, errors.Join(errs...)
	}
	return reconcile.Result{RequeueAfter: reservationStatusRequeue}, nil
}
