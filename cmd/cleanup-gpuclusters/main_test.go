/*
Copyright (c), NVIDIA CORPORATION.  All rights reserved.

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

package main

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	nvidiav1alpha1 "github.com/NVIDIA/gpu-operator/api/nvidia/v1alpha1"
)

func TestDeleteGPUClusterWaitsForStaticIMEXTeardown(t *testing.T) {
	checkErr := errors.New("cannot read ComputeDomainDaemonSet")
	deleteErr := errors.New("GPUCluster delete reached")
	for name, tc := range map[string]struct {
		hasGPUCluster bool
		hasStaticIMEX bool
		deleting      bool
		probeError    error
		wantError     error
		wantBlocked   bool
	}{
		"static configuration present": {
			hasGPUCluster: true, hasStaticIMEX: true, wantBlocked: true,
		},
		"static configuration still deleting": {
			hasGPUCluster: true, hasStaticIMEX: true, deleting: true, wantBlocked: true,
		},
		"configuration teardown complete": {
			hasGPUCluster: true, wantError: deleteErr,
		},
		"static IMEX API absent": {
			hasGPUCluster: true,
			probeError:    &meta.NoKindMatchError{GroupKind: schema.GroupKind{Group: "resource.nvidia.com", Kind: "ComputeDomainDaemonSet"}},
			wantError:     deleteErr,
		},
		"cannot verify teardown": {
			hasGPUCluster: true, probeError: checkErr, wantError: checkErr,
		},
		"no chart-managed GPUCluster": {
			hasStaticIMEX: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			require.NoError(t, nvidiav1alpha1.AddToScheme(scheme))
			builder := fake.NewClientBuilder().WithScheme(scheme)
			const gpuCluster = "gpucluster"
			if tc.hasGPUCluster {
				builder.WithObjects(&nvidiav1alpha1.GPUCluster{ObjectMeta: metav1.ObjectMeta{Name: gpuCluster}})
			}
			if tc.hasStaticIMEX {
				staticIMEX := &unstructured.Unstructured{}
				staticIMEX.SetAPIVersion("resource.nvidia.com/v1beta1")
				staticIMEX.SetKind("ComputeDomainDaemonSet")
				staticIMEX.SetName("default")
				if tc.deleting {
					now := metav1.Now()
					staticIMEX.SetDeletionTimestamp(&now)
					staticIMEX.SetFinalizers([]string{"resource.nvidia.com/computeDomainDaemonSet"})
				}
				builder.WithObjects(staticIMEX)
			}
			deleted := false
			kubeClient := builder.WithInterceptorFuncs(interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*unstructured.Unstructured); ok && tc.probeError != nil {
						return tc.probeError
					}
					return c.Get(ctx, key, obj, opts...)
				},
				Delete: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.DeleteOption) error {
					deleted = true
					require.IsType(t, &nvidiav1alpha1.GPUCluster{}, obj)
					return deleteErr
				},
			}).Build()

			err := deleteGPUCluster(t.Context(), kubeClient, gpuCluster)
			require.Equal(t, tc.wantError == deleteErr, deleted)
			switch {
			case tc.wantBlocked:
				require.ErrorContains(t, err, "ComputeDomainDaemonSet/default still exists")
			case tc.wantError != nil:
				require.ErrorIs(t, err, tc.wantError)
			default:
				require.NoError(t, err)
			}
		})
	}
}
