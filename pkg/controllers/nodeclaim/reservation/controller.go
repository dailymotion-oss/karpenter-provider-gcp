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
// Package reservation demotes reserved NodeClaims whose reservation no longer exists.
package reservation

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/awslabs/operatorpkg/reconciler"
	"github.com/awslabs/operatorpkg/singleton"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/operator/injection"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/reservation"
)

const reconcileInterval = time.Minute

// Controller relabels a reserved NodeClaim, and its Node, as on-demand once its reservation
// no longer exists. Deleting a reservation leaves its VMs running, billed on demand, so the
// node is still valid capacity but no longer reserved capacity. Core expects the provider to
// make this demotion: it then keeps the node if its NodePool allows on-demand and drifts it
// otherwise.
//
// A reservation that still exists but that the node class no longer selects is left alone
// here; CloudProvider.IsDrifted reports it, since the VM still occupies the reservation.
type Controller struct {
	kubeClient          client.Client
	reservationProvider reservation.Provider
}

func NewController(kubeClient client.Client, reservationProvider reservation.Provider) *Controller {
	return &Controller{kubeClient: kubeClient, reservationProvider: reservationProvider}
}

func (c *Controller) Reconcile(ctx context.Context) (reconciler.Result, error) {
	ctx = injection.WithControllerName(ctx, "nodeclaim.reservation")

	nodeClaims := &karpv1.NodeClaimList{}
	if err := c.kubeClient.List(ctx, nodeClaims, client.MatchingLabels{karpv1.CapacityTypeLabelKey: karpv1.CapacityTypeReserved}); err != nil {
		return reconciler.Result{}, fmt.Errorf("listing reserved nodeclaims, %w", err)
	}

	var errs []error
	for i := range nodeClaims.Items {
		nodeClaim := &nodeClaims.Items[i]
		gone, err := c.reservationGone(ctx, nodeClaim)
		if err != nil {
			errs = append(errs, fmt.Errorf("checking the reservation of nodeclaim %s, %w", nodeClaim.Name, err))
			continue
		}
		if !gone {
			continue
		}
		if err := c.demote(ctx, nodeClaim); err != nil {
			errs = append(errs, fmt.Errorf("demoting nodeclaim %s, %w", nodeClaim.Name, err))
		}
	}
	return reconciler.Result{RequeueAfter: reconcileInterval}, errors.Join(errs...)
}

// reservationGone reports whether the reservation of a reserved NodeClaim no longer exists.
// It only says so when the project recorded on the NodeClaim as the owner of the reservation
// was listed, completely, and does not have it. Which projects node classes select from, now
// or since the controller started, plays no part: a reservation that is merely no longer
// selected still exists. A NodeClaim without that record is left as it is.
func (c *Controller) reservationGone(ctx context.Context, nodeClaim *karpv1.NodeClaim) (bool, error) {
	owner := nodeClaim.Annotations[v1alpha1.AnnotationReservationProject]
	if owner == "" {
		return false, nil
	}
	exists, err := c.reservationProvider.Exists(ctx, owner, nodeClaim.Labels[v1alpha1.LabelReservationID])
	return err == nil && !exists, err
}

// demote relabels the NodeClaim and its Node as on-demand.
func (c *Controller) demote(ctx context.Context, nodeClaim *karpv1.NodeClaim) error {
	stored := nodeClaim.DeepCopy()
	demoteLabels(nodeClaim.Labels)
	delete(nodeClaim.Annotations, v1alpha1.AnnotationReservationProject)
	if err := c.kubeClient.Patch(ctx, nodeClaim, client.MergeFrom(stored)); err != nil {
		return client.IgnoreNotFound(err)
	}
	log.FromContext(ctx).Info("demoted nodeclaim to on-demand, its reservation no longer exists",
		"NodeClaim", nodeClaim.Name, "reservation-id", stored.Labels[v1alpha1.LabelReservationID])

	if nodeClaim.Status.NodeName == "" {
		return nil
	}
	node := &corev1.Node{}
	if err := c.kubeClient.Get(ctx, types.NamespacedName{Name: nodeClaim.Status.NodeName}, node); err != nil {
		return client.IgnoreNotFound(err)
	}
	storedNode := node.DeepCopy()
	demoteLabels(node.Labels)
	// Core copied the NodeClaim's annotations onto the Node at registration.
	delete(node.Annotations, v1alpha1.AnnotationReservationProject)
	return client.IgnoreNotFound(c.kubeClient.Patch(ctx, node, client.MergeFrom(storedNode)))
}

func demoteLabels(labels map[string]string) {
	if labels == nil {
		return
	}
	labels[karpv1.CapacityTypeLabelKey] = karpv1.CapacityTypeOnDemand
	delete(labels, v1alpha1.LabelReservationID)
}

func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named("nodeclaim.reservation").
		WatchesRawSource(singleton.Source()).
		Complete(singleton.AsReconciler(c))
}
