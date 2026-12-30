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
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/reservation"
)

type refreshCounter struct {
	reservation.Provider
	refreshes int
	err       error
}

func (r *refreshCounter) Refresh(context.Context) error {
	r.refreshes++
	return r.err
}

func TestReconcileRefreshesReservationsEveryInterval(t *testing.T) {
	provider := &refreshCounter{}
	result, err := NewController(provider).Reconcile(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, provider.refreshes)
	require.Equal(t, refreshInterval, result.RequeueAfter)
}

// A failed refresh is returned, so the singleton retries with backoff instead of waiting a
// full interval while offerings are built from an ageing listing.
func TestReconcileReturnsRefreshFailure(t *testing.T) {
	provider := &refreshCounter{err: errors.New("partial listing")}
	result, err := NewController(provider).Reconcile(context.Background())
	require.ErrorContains(t, err, "partial listing")
	require.Zero(t, result.RequeueAfter)
}
