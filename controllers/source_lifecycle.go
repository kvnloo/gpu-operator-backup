/**
# Copyright (c) NVIDIA CORPORATION.  All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
**/

package controllers

import (
	"context"
	"reflect"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	gpuv1 "github.com/NVIDIA/gpu-operator/api/nvidia/v1"
	gpu "github.com/NVIDIA/gpu-operator/api/nvidia/v1alpha1"
)

const (
	nodeCleanupFinalizer = "nvidia.com/gpu-operator-node-cleanup"
	operandsRemoved      = "OperandsRemoved"
	lifecycleRetry       = 5 * time.Second
)

func sourceConditions(obj client.Object) *[]metav1.Condition {
	switch obj := obj.(type) {
	case *gpuv1.ClusterPolicy:
		return &obj.Status.Conditions
	case *gpu.GPUCluster:
		return &obj.Status.Conditions
	default:
		return nil
	}
}
func operandsRemovedTrue(obj client.Object) bool {
	cs := sourceConditions(obj)
	return cs != nil && meta.IsStatusConditionTrue(*cs, operandsRemoved)
}

// Source controllers own teardown status. Node labeling observes OperandsRemoved.
func setOperandsRemoved(ctx context.Context, c client.Client, obj client.Object, done bool, reason, message string) error {
	original := obj.DeepCopyObject().(client.Object)
	status := metav1.ConditionFalse
	if done {
		status = metav1.ConditionTrue
	}
	cs := sourceConditions(obj)
	meta.SetStatusCondition(cs, metav1.Condition{Type: operandsRemoved, Status: status, Reason: reason, Message: message, ObservedGeneration: obj.GetGeneration()})
	meta.SetStatusCondition(cs, metav1.Condition{Type: "Ready", Status: metav1.ConditionFalse, Reason: reason, Message: message, ObservedGeneration: obj.GetGeneration()})
	switch o := obj.(type) {
	case *gpuv1.ClusterPolicy:
		o.Status.State = gpuv1.NotReady
	case *gpu.GPUCluster:
		o.Status.State = gpu.NotReady
	}
	if reflect.DeepEqual(original, obj) {
		return nil
	}
	return c.Status().Patch(ctx, obj, client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{}))
}

func stackExclusiveKeys(source client.Object) map[string]bool {
	if _, ok := source.(*gpuv1.ClusterPolicy); ok {
		return devicePluginOnlyStateLabelKeys()
	}
	keys := map[string]bool{}
	for key := range gpuClusterStateLabels {
		if key != driverDeployLabelKey {
			keys[key] = true
		}
	}
	return keys
}

// cleanSourceNode removes placement metadata for the given resource and reports
// whether the node changed. Preserve per-node opt-outs for later reinstallation.
// Discovery and independent driver metadata belong to their respective controllers.
func cleanSourceNode(node *corev1.Node, source client.Object, keepDriver bool) bool {
	changed := false
	for key := range stackExclusiveKeys(source) {
		if value, ok := node.Labels[key]; ok && value != "false" {
			delete(node.Labels, key)
			changed = true
		}
	}
	if !keepDriver {
		for _, key := range []string{driverDeployLabelKey, vgpuManagerDeployLabelKey} {
			if value, ok := node.Labels[key]; ok && value != "false" {
				delete(node.Labels, key)
				changed = true
			}
		}
	}
	return changed
}
