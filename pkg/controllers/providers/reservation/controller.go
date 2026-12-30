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
	"fmt"
	"time"

	"github.com/awslabs/operatorpkg/reconciler"
	"github.com/awslabs/operatorpkg/singleton"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/karpenter/pkg/operator/injection"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/reservation"
)

// Reservation consumption changes with every VM that starts or stops in a reservation,
// including VMs this controller does not manage.
const refreshInterval = time.Minute

type Controller struct {
	reservationProvider reservation.Provider
}

func NewController(reservationProvider reservation.Provider) *Controller {
	return &Controller{reservationProvider: reservationProvider}
}

func (c *Controller) Reconcile(ctx context.Context) (reconciler.Result, error) {
	ctx = injection.WithControllerName(ctx, "providers.reservation")

	if err := c.reservationProvider.Refresh(ctx); err != nil {
		return reconciler.Result{}, fmt.Errorf("refreshing reservations, %w", err)
	}
	return reconciler.Result{RequeueAfter: refreshInterval}, nil
}

func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named("providers.reservation").
		WatchesRawSource(singleton.Source()).
		Complete(singleton.AsReconciler(c))
}
