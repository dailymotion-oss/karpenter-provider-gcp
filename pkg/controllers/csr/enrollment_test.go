/*
Copyright 2026 The Karpenter GCP Authors.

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

package csr

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
)

// patchRecorder is a client whose Patch returns a fixed error and keeps the
// object it was asked to write.
type patchRecorder struct {
	client.Client
	err     error
	patched *karpv1.NodeClaim
}

func (p *patchRecorder) Patch(_ context.Context, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
	p.patched = obj.(*karpv1.NodeClaim)
	return p.err
}

func TestPatchEnrollment(t *testing.T) {
	conflict := apierrors.NewConflict(schema.GroupResource{Group: "karpenter.sh", Resource: "nodeclaims"}, "claim", errors.New("the object has been modified"))
	unavailable := errors.New("apiserver unavailable")

	for name, tc := range map[string]struct {
		patchErr     error
		wantRecorded bool
		wantErr      error
	}{
		"written": {wantRecorded: true},
		"stale NodeClaim is retried, not an error": {patchErr: conflict},
		"other failures are reported":              {patchErr: unavailable, wantErr: unavailable},
	} {
		t.Run(name, func(t *testing.T) {
			recorder := &patchRecorder{err: tc.patchErr}
			c := &Controller{client: recorder, now: func() time.Time { return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC) }}

			recorded, err := c.patchEnrollment(context.Background(), &karpv1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: "claim"}})

			require.Equal(t, tc.wantRecorded, recorded)
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, "2026-01-02T03:04:05Z", recorder.patched.Annotations[v1alpha1.AnnotationKubeletEnrolledAt])
		})
	}
}
