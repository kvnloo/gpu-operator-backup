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
	"fmt"
	"maps"
	"slices"

	"github.com/NVIDIA/k8s-operator-libs/pkg/upgrade"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	gpuv1 "github.com/NVIDIA/gpu-operator/api/nvidia/v1"
	gpu "github.com/NVIDIA/gpu-operator/api/nvidia/v1alpha1"
	"github.com/NVIDIA/gpu-operator/internal/coexistence"
)

const devicePluginDeployLabelKey = "nvidia.com/gpu.deploy.device-plugin"

func annotationChanged(a, b client.Object, key string) bool {
	av, ap := a.GetAnnotations()[key]
	bv, bp := b.GetAnnotations()[key]
	return av != bv || ap != bp
}

func allocationEligibility(cp *gpuv1.ClusterPolicy, gc *gpu.GPUCluster) (bool, bool) {
	devicePluginEligible := cp != nil && cp.DeletionTimestamp.IsZero() && controllerutil.ContainsFinalizer(cp, nodeCleanupFinalizer)
	draSourceEligible := gc != nil && gc.DeletionTimestamp.IsZero() && controllerutil.ContainsFinalizer(gc, nodeCleanupFinalizer)
	if clusterPolicyCreatedAfterGPUCluster(cp, gc) {
		return false, draSourceEligible
	}

	draEligible := draSourceEligible && clusterPolicyCoexistenceBlocker(cp, gc) == ""
	return devicePluginEligible, draEligible
}

// desiredStackForNode uses source presence to resolve the node's requested stack.
// Placement checks eligibility separately so a request can wait for its stack.
func desiredStackForNode(node *corev1.Node, cpPresent, gcPresent bool, defaultStack string) (string, error) {
	mode, explicit := node.Labels[coexistence.ModeLabel]
	record, present := node.Annotations[coexistence.SelectionAnnotation]
	if present && record == "" && !explicit {
		return "", fmt.Errorf("empty allocator selection annotation")
	}
	return coexistence.Select(mode, explicit, record, cpPresent, gcPresent, defaultStack)
}

// reconcileNodeAllocator reconciles the node's allocator annotation and placement labels.
func (nlc *nodeLabelingController) reconcileNodeAllocator(ctx context.Context, node *corev1.Node) (bool, error) {
	// Reserve even when discovery or customer mode changes during teardown.
	if nodeReservedForTeardown(node, nlc.clusterPolicy, nlc.gpuCluster) {
		return false, nil
	}
	if hasOperandsDisabled(node.Labels) {
		// Forget the allocator without selecting a replacement during maintenance.
		_, recorded := node.Annotations[coexistence.SelectionAnnotation]
		labelsChanged := nlc.reconcileDisabledNodeLabels(ctx, node)
		delete(node.Annotations, coexistence.SelectionAnnotation)
		return recorded || labelsChanged, nil
	}
	if !hasCommonGPULabel(node.Labels) {
		return removeAllGPUStateLabels(node.Labels), nil
	}

	cpPresent := nlc.clusterPolicy != nil && nlc.clusterPolicy.DeletionTimestamp.IsZero()
	gcPresent := nlc.gpuCluster != nil && nlc.gpuCluster.DeletionTimestamp.IsZero()
	stack, selectionErr := desiredStackForNode(node, cpPresent, gcPresent, nlc.defaultStack)
	if selectionErr == nil && nlc.waitingForSourceFinalizer(stack, cpPresent, gcPresent) {
		return false, nil
	}

	previousLabels := maps.Clone(node.Labels)
	previousAnnotations := maps.Clone(node.Annotations)

	// A disappeared source cannot keep its automatic selection on this node.
	record := node.Annotations[coexistence.SelectionAnnotation]
	if (record == coexistence.DP && !cpPresent) || (record == coexistence.DRA && !gcPresent) {
		delete(node.Annotations, coexistence.SelectionAnnotation)
	}

	if selectionErr != nil {
		nlc.withdrawPlacement(ctx, node.Labels, node.Name)
	} else {
		nlc.reconcileAllocatorPlacement(ctx, node, stack)
	}

	changed := !maps.Equal(previousLabels, node.Labels) || !maps.Equal(previousAnnotations, node.Annotations)
	return changed, selectionErr
}

// A disabled node can still need ClusterPolicy operand cleanup. Use its existing
// placement rather than activating the mode or default it will use on re-enable.
func (nlc *nodeLabelingController) reconcileDisabledNodeLabels(ctx context.Context, node *corev1.Node) bool {
	stack := ""
	if nlc.clusterPolicy != nil {
		cpOnly := nlc.gpuCluster == nil
		if cpOnly || (hasStackMetadata(node, coexistence.DP) && !hasStackMetadata(node, coexistence.DRA)) {
			stack = coexistence.DP
		}
	}
	return nlc.updateGPUStateLabels(ctx, node.Labels, node.Name, stack)
}

// waitingForSourceFinalizer protects operands that predate the finalizer on upgrade.
func (nlc *nodeLabelingController) waitingForSourceFinalizer(stack string, cpPresent, gcPresent bool) bool {
	switch stack {
	case coexistence.DP:
		return cpPresent && !controllerutil.ContainsFinalizer(nlc.clusterPolicy, nodeCleanupFinalizer)
	case coexistence.DRA:
		return gcPresent && !controllerutil.ContainsFinalizer(nlc.gpuCluster, nodeCleanupFinalizer)
	default:
		return false
	}
}

func (nlc *nodeLabelingController) reconcileAllocatorPlacement(ctx context.Context, node *corev1.Node, stack string) {
	labels := node.Labels
	dpEligible, draEligible := allocationEligibility(nlc.clusterPolicy, nlc.gpuCluster)
	eligible := (stack == coexistence.DP && dpEligible) || (stack == coexistence.DRA && draEligible)
	if !eligible {
		nlc.withdrawPlacement(ctx, labels, node.Name)
		if stack != "" {
			nlc.logger.Info("Waiting to deploy desired GPU stack on node", "node", node.Name, "stack", stack)
		}
		return
	}

	// On a DRA-to-device-plugin switch, keep the DRA kubelet plugin running
	// while kubelet needs it to unprepare claims. After removing its deploy label,
	// wait for the plugin Pod to disappear before enabling device-plugin placement.
	if stack == coexistence.DP && nlc.draPlacementPending(ctx, node) {
		nlc.withdrawPlacement(ctx, labels, node.Name)
		nlc.draPluginRemovalDeferred = true
		if labels[draDriverDeployLabelKey] != "" {
			nlc.logger.Info("Waiting for DRA claim cleanup before enabling device-plugin placement", "node", node.Name)
		} else {
			nlc.logger.Info("Waiting to confirm the DRA kubelet plugin has exited before enabling device-plugin placement", "node", node.Name)
		}
		return
	}

	// A replacement validator may be needed to finish the upgrade. Defer only
	// incoming placement, including fallback after cleanup clears the selection.
	recordedStack := node.Annotations[coexistence.SelectionAnnotation]
	upgradeState := labels[upgrade.GetUpgradeStateLabelKey()]
	if recordedStack != stack && !driverUpgradeAllowsNewStack(upgradeState) {
		// A node upgraded from an earlier operator may already have the full
		// placement. Recording it is safe even while its operands are paused.
		if recordedStack == "" && placementLabelBlocker(node, stack, nlc.clusterPolicy) == "" {
			metav1.SetMetaDataAnnotation(&node.ObjectMeta, coexistence.SelectionAnnotation, stack)
			return
		}
		nlc.logger.Info("Waiting for driver validation before placing GPU stack", "node", node.Name, "stack", stack, "upgradeState", upgradeState)
		return
	}

	metav1.SetMetaDataAnnotation(&node.ObjectMeta, coexistence.SelectionAnnotation, stack)
	nlc.updateGPUStateLabels(ctx, labels, node.Name, stack)
}

func driverUpgradeAllowsNewStack(state string) bool {
	switch state {
	case upgrade.UpgradeStateUnknown: // No managed upgrade on this node.
		return true
	case upgrade.UpgradeStateValidationRequired, upgrade.UpgradeStateUncordonRequired, upgrade.UpgradeStateDone:
		return true
	default:
		return false
	}
}

func (nlc *nodeLabelingController) withdrawPlacement(ctx context.Context, labels map[string]string, nodeName string) {
	driver, driverOK := labels[driverDeployLabelKey]
	vgpu, vgpuOK := labels[vgpuManagerDeployLabelKey]
	plugin, pluginOK := labels[draDriverDeployLabelKey]
	removeAllGPUStateLabels(labels)
	if driverOK {
		labels[driverDeployLabelKey] = driver
	}
	if vgpuOK {
		labels[vgpuManagerDeployLabelKey] = vgpu
	}
	if pluginOK && plugin != "" && nlc.nodeHasDRAClaimPods(ctx, nodeName) {
		labels[draDriverDeployLabelKey] = plugin
		nlc.draPluginRemovalDeferred = true
	}
}

// stackPlacementBlocker counts nodes preventing initialization and describes one of them.
func stackPlacementBlocker(ctx context.Context, c client.Client, source client.Object, defaultStack string) (string, error) {
	cp, gc, err := resolveActiveConfig(ctx, c)
	if err != nil {
		return "", err
	}

	stack := stackForSource(source)
	dpEligible, draEligible := allocationEligibility(cp, gc)
	stackEligible := (stack == coexistence.DP && dpEligible) || (stack == coexistence.DRA && draEligible)
	// The cached source may not yet show the finalizer that was just added.
	if !stackEligible {
		return fmt.Sprintf("Waiting for %s to be eligible for placement", stack), nil
	}

	nodes := &corev1.NodeList{}
	if err := c.List(ctx, nodes); err != nil {
		return "", err
	}
	cpPresent := cp != nil && cp.DeletionTimestamp.IsZero()
	gcPresent := gc != nil && gc.DeletionTimestamp.IsZero()

	blockedCount := 0
	var exampleNode, exampleMessage string
	for i := range nodes.Items {
		node := &nodes.Items[i]
		expectsPlacement := hasGPULabels(node.Labels) && !nodeReservedForTeardown(node, cp, gc)
		if expectsPlacement {
			desired, err := desiredStackForNode(node, cpPresent, gcPresent, defaultStack)
			expectsPlacement = err == nil && desired == stack
		}

		message := nodePlacementBlocker(node, stack, cp, expectsPlacement)
		if message == "" {
			continue
		}
		blockedCount++
		// Use the same example regardless of informer list order.
		if blockedCount == 1 || node.Name < exampleNode {
			exampleNode, exampleMessage = node.Name, message
		}
	}
	if blockedCount > 1 {
		return fmt.Sprintf("%d nodes are waiting for placement. %s", blockedCount, exampleMessage), nil
	}
	return exampleMessage, nil
}

func nodePlacementBlocker(node *corev1.Node, stack string, cp *gpuv1.ClusterPolicy, expectsPlacement bool) string {
	if hasOperandsDisabled(node.Labels) {
		if _, recorded := node.Annotations[coexistence.SelectionAnnotation]; recorded {
			return fmt.Sprintf("Node %s is waiting for its allocator selection to be cleared", node.Name)
		}
		// Disabled nodes need no assignment. Still check for conflicting placement.
		if hasDeployLabelAllowingPlacement(node, coexistence.DP) && hasDeployLabelAllowingPlacement(node, coexistence.DRA) {
			return fmt.Sprintf("Node %s still has deploy labels for both allocators", node.Name)
		}
		return ""
	}
	if !expectsPlacement {
		// Only stale deploy labels can place this stack's operands here.
		if hasDeployLabelAllowingPlacement(node, stack) {
			return fmt.Sprintf("Node %s still has deploy labels that allow %s placement", node.Name, stack)
		}
		return ""
	}
	if node.Annotations[coexistence.SelectionAnnotation] != stack {
		// During coexistence, ClusterPolicy completes adoption before GPUCluster starts.
		// A node queued for a driver upgrade can still be waiting to switch to DRA.
		// Waiting for that switch here would block GPUCluster from creating the
		// validator that another node needs to release its upgrade slot. Adoption
		// can proceed if neither allocator can schedule operands on the queued node.
		if stack == coexistence.DRA && cp != nil && canDeferQueuedDRASelection(node) {
			return ""
		}
		return fmt.Sprintf("Node %s is waiting for its %s selection to be recorded", node.Name, stack)
	}
	if blocker := placementLabelBlocker(node, stack, cp); blocker != "" {
		return fmt.Sprintf("Node %s: %s", node.Name, blocker)
	}
	return ""
}

func canDeferQueuedDRASelection(node *corev1.Node) bool {
	if !hasCommonGPULabel(node.Labels) || node.Labels[upgrade.GetUpgradeStateLabelKey()] != upgrade.UpgradeStateUpgradeRequired {
		return false
	}
	return !hasDeployLabelAllowingPlacement(node, coexistence.DRA) && !hasDeployLabelAllowingPlacement(node, coexistence.DP)
}

func placementLabelBlocker(node *corev1.Node, stack string, cp *gpuv1.ClusterPolicy) string {
	if !hasCommonGPULabel(node.Labels) {
		return "waiting for the GPU discovery label " + commonGPULabelKey
	}

	otherStack := coexistence.DP
	if stack == coexistence.DP {
		otherStack = coexistence.DRA
	}
	// Driver-manager can stamp an empty value for an operand that was absent
	// when it paused the node. Such labels cannot place the other stack.
	for _, key := range slices.Sorted(maps.Keys(stackExclusiveKeys(otherStack))) {
		if node.Labels[key] != "" {
			return "waiting for removal of " + key
		}
	}

	deployLabels := gpuClusterStateLabels
	if stack == coexistence.DP {
		sandbox := &cp.Spec.SandboxWorkloads
		config, _ := getWorkloadConfig(node.Labels, sandbox.IsEnabled(), getDefaultWorkloadConfig(sandbox))
		deployLabels = getEffectiveStateLabels(config, sandbox.Mode)
	}

	// An opt-out or a temporary pause still counts as an initialized label.
	for _, key := range slices.Sorted(maps.Keys(deployLabels)) {
		if node.Labels[key] == "" {
			return "waiting for deploy label " + key
		}
	}
	return ""
}

// hasDeployLabelAllowingPlacement checks whether a stack-specific deploy label
// can enable placement given the node's mode. The DRA kubelet plugin follows its
// deploy label regardless of mode so it can finish releasing claims.
func hasDeployLabelAllowingPlacement(node *corev1.Node, stack string) bool {
	if mode, explicit := node.Labels[coexistence.ModeLabel]; explicit && mode != stack {
		return stack == coexistence.DRA && node.Labels[draDriverDeployLabelKey] == "true"
	}
	for key := range stackExclusiveKeys(stack) {
		if node.Labels[key] == "true" {
			return true
		}
	}
	return false
}
