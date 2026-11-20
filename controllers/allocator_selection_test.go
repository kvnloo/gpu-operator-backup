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
	"encoding/json"
	"maps"
	"testing"

	"github.com/NVIDIA/k8s-operator-libs/pkg/upgrade"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	gpuv1 "github.com/NVIDIA/gpu-operator/api/nvidia/v1"
	"github.com/NVIDIA/gpu-operator/internal/coexistence"
	"github.com/NVIDIA/gpu-operator/internal/utils"
)

func selectedNode(record string) *corev1.Node {
	n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node", Labels: map[string]string{commonGPULabelKey: "true", "feature.node.kubernetes.io/pci-10de.present": "true"}}}
	if record != "" {
		n.Annotations = map[string]string{coexistence.SelectionAnnotation: record}
	}
	return n
}

func TestNodeSelectionPolicy(t *testing.T) {
	for name, tc := range map[string]struct {
		cp, gc                     bool
		mode                       *string
		record, defaultStack, want string
		hostRoot                   string
		dp, dra, invalid           bool
	}{
		"sole CP":          {cp: true, want: coexistence.DP, dp: true},
		"sole GC":          {gc: true, want: coexistence.DRA, dra: true},
		"both default DP":  {cp: true, gc: true, want: coexistence.DP, dp: true},
		"both default DRA": {cp: true, gc: true, defaultStack: coexistence.DRA, want: coexistence.DRA, dra: true},
		"custom CP host root blocks DRA placement":         {cp: true, gc: true, hostRoot: "/cp-root", mode: new(coexistence.DRA)},
		"custom CP host root preserves DP placement":       {cp: true, gc: true, hostRoot: "/cp-root", record: coexistence.DP, want: coexistence.DP, dp: true},
		"unavailable DRA default stays unrecorded":         {cp: true, defaultStack: coexistence.DRA},
		"unavailable DP default stays unrecorded":          {gc: true, defaultStack: coexistence.DP},
		"existing selection ignores new default":           {cp: true, gc: true, record: coexistence.DP, defaultStack: coexistence.DRA, want: coexistence.DP, dp: true},
		"sole GC replaces stale DP":                        {gc: true, record: coexistence.DP, want: coexistence.DRA, dra: true},
		"removed mode keeps DRA":                           {cp: true, gc: true, record: coexistence.DRA, want: coexistence.DRA, dra: true},
		"explicit missing source":                          {gc: true, mode: new(coexistence.DP)},
		"explicit missing source keeps older valid record": {gc: true, mode: new(coexistence.DP), record: coexistence.DRA, want: coexistence.DRA},
		"explicit repairs record":                          {gc: true, mode: new(coexistence.DRA), record: "bad", want: coexistence.DRA, dra: true},
		"repair waits for eligible source":                 {cp: true, mode: new(coexistence.DRA), record: "bad", want: "bad"},
		"invalid mode":                                     {cp: true, mode: new("bad"), invalid: true},
		"invalid record":                                   {cp: true, record: "bad", want: "bad", invalid: true},
	} {
		t.Run(name, func(t *testing.T) {
			nlc := &nodeLabelingController{client: lifecycleClient(t), logger: logr.Discard(), defaultStack: tc.defaultStack}
			if tc.cp {
				nlc.clusterPolicy = testSourceCP()
				nlc.clusterPolicy.Spec.HostPaths.RootFS = tc.hostRoot
			}
			if tc.gc {
				nlc.gpuCluster = testSourceGC()
			}
			node := selectedNode(tc.record)
			if tc.mode != nil {
				node.Labels[coexistence.ModeLabel] = *tc.mode
			}
			_, err := nlc.reconcileNodeAllocator(t.Context(), node)
			require.Equal(t, tc.invalid, err != nil)
			require.Equal(t, tc.want, node.Annotations[coexistence.SelectionAnnotation])
			require.Equal(t, tc.dp, node.Labels[devicePluginDeployLabelKey] == "true")
			require.Equal(t, tc.dra, node.Labels[draDriverDeployLabelKey] == "true")
			changed, _ := nlc.reconcileNodeAllocator(t.Context(), node)
			require.False(t, changed, "reconciliation must converge")
		})
	}
}

func TestInitialAdoptionDuringFailedDriverUpgrade(t *testing.T) {
	ctx := t.Context()
	cp := testSourceCP()
	cp.Status.Conditions = nil
	node := selectedNode("")
	maps.Copy(node.Labels, gpuStateLabels[gpuWorkloadConfigContainer])
	node.Labels[upgrade.GetUpgradeStateLabelKey()] = upgrade.UpgradeStateFailed
	node.Labels[devicePluginDeployLabelKey] = "paused-for-driver-upgrade"
	node.Labels[draValidatorDeployLabelKey] = "" // Driver-manager paused an absent operand.
	before := maps.Clone(node.Labels)

	c := lifecycleClient(t, cp, node)
	nlc := &nodeLabelingController{client: c, clusterPolicy: cp, logger: logr.Discard()}
	_, err := observeStackPlacement(ctx, c, cp, "")
	require.NoError(t, err)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(cp), cp))
	condition := meta.FindStatusCondition(cp.Status.Conditions, nodeSelectionInitialized)
	require.NotNil(t, condition)
	require.Equal(t, metav1.ConditionFalse, condition.Status)
	require.Contains(t, condition.Message, "Node node is waiting for its device-plugin selection to be recorded")

	_, err = nlc.labelGPUNodes(ctx)
	require.NoError(t, err)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(node), node))
	require.Equal(t, coexistence.DP, node.Annotations[coexistence.SelectionAnnotation])
	require.Equal(t, before, node.Labels)

	_, err = observeStackPlacement(ctx, c, cp, "")
	require.NoError(t, err)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(cp), cp))
	require.True(t, nodeSelectionInitializedTrue(cp))
}

func TestNewStackWaitsForDriverValidation(t *testing.T) {
	for _, tc := range []struct {
		name          string
		recordedStack string
		requestedMode string
		resumeState   string
	}{
		{"explicit switch", coexistence.DP, coexistence.DRA, upgrade.UpgradeStateValidationRequired},
		{"fallback after ClusterPolicy cleanup", "", "", upgrade.UpgradeStateValidationRequired},
		{"node first observed after validation", "", "", upgrade.UpgradeStateUncordonRequired},
		{"node first observed after upgrade", "", "", upgrade.UpgradeStateDone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nlc := &nodeLabelingController{client: lifecycleClient(t), gpuCluster: testSourceGC(), logger: logr.Discard()}
			node := selectedNode(tc.recordedStack)
			if tc.requestedMode != "" {
				nlc.clusterPolicy = testSourceCP()
				node.Labels[coexistence.ModeLabel] = tc.requestedMode
				node.Labels[devicePluginDeployLabelKey] = "paused-for-driver-upgrade"
			}
			upgradeLabel := upgrade.GetUpgradeStateLabelKey()
			for _, state := range []string{upgrade.UpgradeStateDrainRequired, upgrade.UpgradeStatePodRestartRequired, upgrade.UpgradeStateFailed} {
				node.Labels[upgradeLabel] = state
				before := node.DeepCopy()
				changed, err := nlc.reconcileNodeAllocator(t.Context(), node)
				require.NoError(t, err)
				require.False(t, changed, state)
				require.Equal(t, before, node, state)
			}

			node.Labels[upgradeLabel] = tc.resumeState
			changed, err := nlc.reconcileNodeAllocator(t.Context(), node)
			require.NoError(t, err)
			require.True(t, changed)
			require.Equal(t, coexistence.DRA, node.Annotations[coexistence.SelectionAnnotation])
			require.Equal(t, "true", node.Labels[draDriverDeployLabelKey])
			require.NotContains(t, node.Labels, devicePluginDeployLabelKey)
		})
	}
}

func TestDisabledNodeReselectsOnEnable(t *testing.T) {
	for _, tc := range []struct {
		name, initialDefault, newDefault, mode, want string
	}{
		{"switch to new default", coexistence.DP, coexistence.DRA, "", coexistence.DRA},
		{"switch from DRA", coexistence.DRA, coexistence.DP, "", coexistence.DP},
		{"keep explicit mode", coexistence.DP, coexistence.DRA, coexistence.DP, coexistence.DP},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nlc := &nodeLabelingController{client: lifecycleClient(t), clusterPolicy: testSourceCP(), gpuCluster: testSourceGC(), logger: logr.Discard()}
			node := selectedNode("")
			nlc.defaultStack = tc.initialDefault
			if tc.mode != "" {
				node.Labels[coexistence.ModeLabel] = tc.mode
			}
			reconcile := func() bool {
				changed, err := nlc.reconcileNodeAllocator(t.Context(), node)
				require.NoError(t, err)
				return changed
			}
			reconcile()
			nlc.defaultStack = tc.newDefault
			reconcile()
			require.Equal(t, tc.initialDefault, node.Annotations[coexistence.SelectionAnnotation])

			node.Labels[commonOperandsLabelKey] = "false"
			require.True(t, reconcile())
			require.NotContains(t, node.Annotations, coexistence.SelectionAnnotation)
			require.NotContains(t, node.Labels, devicePluginDeployLabelKey)
			require.False(t, reconcile())
			for _, stack := range []string{coexistence.DP, coexistence.DRA} {
				require.Empty(t, nodePlacementBlocker(node, stack, nlc.clusterPolicy, true))
			}

			delete(node.Labels, commonOperandsLabelKey)
			reconcile()
			// A returning device-plugin Node can require another pass to observe
			// removal of the previous DRA plugin before enabling DP placement.
			reconcile()
			require.Equal(t, tc.want, node.Annotations[coexistence.SelectionAnnotation])
			require.Equal(t, tc.mode, node.Labels[coexistence.ModeLabel])
			require.Equal(t, tc.want == coexistence.DP, node.Labels[devicePluginDeployLabelKey] == "true")
			require.Equal(t, tc.want == coexistence.DRA, node.Labels[draDriverDeployLabelKey] == "true")
		})
	}
}

func TestDisabledSelectionWaitsForAvailableStackAfterReenable(t *testing.T) {
	cp := testSourceCP()
	nlc := &nodeLabelingController{client: lifecycleClient(t), clusterPolicy: cp, logger: logr.Discard(), defaultStack: coexistence.DRA}
	node := selectedNode(coexistence.DP)
	node.Labels[commonOperandsLabelKey] = "false"
	_, err := nlc.reconcileNodeAllocator(t.Context(), node)
	require.NoError(t, err)
	delete(node.Labels, commonOperandsLabelKey)
	_, err = nlc.reconcileNodeAllocator(t.Context(), node)
	require.NoError(t, err)
	require.NotContains(t, node.Annotations, coexistence.SelectionAnnotation)
	require.NotContains(t, node.Labels, devicePluginDeployLabelKey)
	require.NotContains(t, node.Labels, draDriverDeployLabelKey)
}

func TestMissingDefaultDoesNotStick(t *testing.T) {
	nlc := &nodeLabelingController{client: lifecycleClient(t), clusterPolicy: testSourceCP(), defaultStack: coexistence.DRA, logger: logr.Discard()}
	node := selectedNode("")
	_, err := nlc.reconcileNodeAllocator(t.Context(), node)
	require.NoError(t, err)
	require.Empty(t, node.Annotations)
	nlc.defaultStack = coexistence.DP
	_, err = nlc.reconcileNodeAllocator(t.Context(), node)
	require.NoError(t, err)
	require.Equal(t, coexistence.DP, node.Annotations[coexistence.SelectionAnnotation])
}

func TestAdoptionWaitsForCachedFinalizerAndNodePlacement(t *testing.T) {
	ctx := t.Context()
	cp := testSourceCP()
	cp.Finalizers = nil
	cp.Status.Conditions = nil
	node := selectedNode("")
	c := lifecycleClient(t, cp, node)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(cp), cp))
	beforePatch := cp.DeepCopy()
	require.NoError(t, utils.EnsureFinalizer(ctx, c, cp, nodeCleanupFinalizer))

	// Only the informer list lags behind the successful finalizer patch.
	stale := interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if policies, ok := list.(*gpuv1.ClusterPolicyList); ok {
				policies.Items = []gpuv1.ClusterPolicy{*beforePatch}
				return nil
			}
			return c.List(ctx, list, opts...)
		},
	})

	checkCondition := func(reader client.Client, want metav1.ConditionStatus) {
		t.Helper()
		_, err := observeStackPlacement(ctx, reader, cp, "")
		require.NoError(t, err)
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(cp), cp))
		condition := meta.FindStatusCondition(cp.Status.Conditions, nodeSelectionInitialized)
		require.NotNil(t, condition)
		require.Equal(t, want, condition.Status)
	}
	checkCondition(stale, metav1.ConditionFalse)
	checkCondition(c, metav1.ConditionFalse)

	nlc := &nodeLabelingController{client: c, clusterPolicy: cp, logger: logr.Discard()}
	_, err := nlc.labelGPUNodes(ctx)
	require.NoError(t, err)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(node), node))
	require.Equal(t, coexistence.DP, node.Annotations[coexistence.SelectionAnnotation])
	checkCondition(c, metav1.ConditionTrue)
}

func TestAdoptionWaitsForCompatiblePlacement(t *testing.T) {
	cp := testSourceCP()
	cp.Status.Conditions = nil
	unrecorded := selectedNode("")
	c := lifecycleClient(t, cp, unrecorded)
	nlc := &nodeLabelingController{client: c, clusterPolicy: cp, logger: logr.Discard()}
	_, err := nlc.labelGPUNodes(t.Context())
	require.NoError(t, err)
	adopted := &corev1.Node{}
	require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(unrecorded), adopted))
	waitingForDRA := adopted.DeepCopy()
	waitingForDRA.Labels[coexistence.ModeLabel] = coexistence.DRA
	waitingForDRA.Labels[devicePluginDeployLabelKey] = "false"
	delete(waitingForDRA.Annotations, coexistence.SelectionAnnotation)

	for name, tc := range map[string]struct {
		node           *corev1.Node
		labelOverrides map[string]string
		defaultStack   string
		wantBlocker    string
	}{
		"unrecorded eligible node":    {node: unrecorded, wantBlocker: "Node node is waiting for its device-plugin selection to be recorded"},
		"unavailable default":         {node: unrecorded, defaultStack: coexistence.DRA},
		"adopted node":                {node: adopted},
		"stale DRA deploy label":      {node: adopted, labelOverrides: map[string]string{draDriverDeployLabelKey: "false"}, wantBlocker: "Node node: waiting for removal of " + draDriverDeployLabelKey},
		"missing device plugin label": {node: adopted, labelOverrides: map[string]string{devicePluginDeployLabelKey: ""}, wantBlocker: "Node node: waiting for deploy label " + devicePluginDeployLabelKey},
		"paused device plugin":        {node: adopted, labelOverrides: map[string]string{devicePluginDeployLabelKey: "false"}},
		"explicit mode waits for DRA": {node: waitingForDRA},
	} {
		t.Run(name, func(t *testing.T) {
			node := tc.node.DeepCopy()
			maps.Copy(node.Labels, tc.labelOverrides)
			c := lifecycleClient(t, cp, node)
			blocker, err := stackPlacementBlocker(t.Context(), c, cp, tc.defaultStack)
			require.NoError(t, err)
			require.Equal(t, tc.wantBlocker, blocker)
		})
	}
}

func TestNodeSelectionConditionCountsBlockedNodes(t *testing.T) {
	ctx := t.Context()
	cp := testSourceCP()
	cp.Status.Conditions = nil
	ready := selectedNode(coexistence.DP)
	ready.Name = "worker-000"
	maps.Copy(ready.Labels, gpuStateLabels[gpuWorkloadConfigContainer])

	missingLabels := ready.DeepCopy()
	missingLabels.Name = "worker-001"
	delete(missingLabels.Labels, devicePluginDeployLabelKey)
	delete(missingLabels.Labels, gfdDeployLabelKey)
	unrecorded := ready.DeepCopy()
	unrecorded.Name = "worker-002"
	unrecorded.Annotations = nil
	c := lifecycleClient(t, cp, unrecorded, ready, missingLabels)

	checkCondition := func(status metav1.ConditionStatus, message string) {
		t.Helper()
		_, err := observeStackPlacement(ctx, c, cp, "")
		require.NoError(t, err)
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(cp), cp))
		condition := meta.FindStatusCondition(cp.Status.Conditions, nodeSelectionInitialized)
		require.NotNil(t, condition)
		require.Equal(t, status, condition.Status)
		require.Equal(t, message, condition.Message)
	}
	checkCondition(metav1.ConditionFalse, "2 nodes are waiting for placement. Node worker-001: waiting for deploy label "+devicePluginDeployLabelKey)

	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(missingLabels), missingLabels))
	maps.Copy(missingLabels.Labels, gpuStateLabels[gpuWorkloadConfigContainer])
	require.NoError(t, c.Update(ctx, missingLabels))
	checkCondition(metav1.ConditionFalse, "Node worker-002 is waiting for its device-plugin selection to be recorded")

	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(unrecorded), unrecorded))
	metav1.SetMetaDataAnnotation(&unrecorded.ObjectMeta, coexistence.SelectionAnnotation, coexistence.DP)
	require.NoError(t, c.Update(ctx, unrecorded))
	checkCondition(metav1.ConditionTrue, "Observed selection records and compatible placement on eligible discovered nodes")
}

func TestAdoptionUsesClusterPolicySandboxDefault(t *testing.T) {
	for workload, tc := range map[string]struct {
		mode       gpuv1.SandboxWorkloadsMode
		deployKey  string
		staleState bool
	}{
		gpuWorkloadConfigVMPassthrough: {gpuv1.Kata, kataDevicePluginDeployLabelKey, true},
		gpuWorkloadConfigVMVgpu:        {gpuv1.KubeVirt, vgpuManagerDeployLabelKey, false},
	} {
		t.Run(workload, func(t *testing.T) {
			ctx := t.Context()
			cp := testSourceCP()
			cp.Status.Conditions = nil
			cp.Spec.SandboxWorkloads = gpuv1.SandboxWorkloadsSpec{
				Enabled:         new(true),
				DefaultWorkload: workload,
				Mode:            string(tc.mode),
			}
			node := selectedNode("")
			if tc.staleState {
				node.Annotations = map[string]string{coexistence.SelectionAnnotation: coexistence.DP}
				maps.Copy(node.Labels, gpuStateLabels[gpuWorkloadConfigContainer])
			}
			c := lifecycleClient(t, cp, node)
			blocker, err := stackPlacementBlocker(ctx, c, cp, "")
			require.NoError(t, err)
			require.NotEmpty(t, blocker)

			nlc := &nodeLabelingController{client: c, clusterPolicy: cp, logger: logr.Discard()}
			_, err = nlc.labelGPUNodes(ctx)
			require.NoError(t, err)
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(node), node))
			require.Equal(t, "true", node.Labels[tc.deployKey])
			require.NotContains(t, node.Labels, devicePluginDeployLabelKey)
			require.NotContains(t, node.Labels, gpuWorkloadConfigLabelKey)

			blocker, err = stackPlacementBlocker(ctx, c, cp, "")
			require.NoError(t, err)
			require.Empty(t, blocker)
		})
	}
}

func TestAdoptionContinuesWithInvalidAllocatorSelection(t *testing.T) {
	for name, tc := range map[string]struct {
		stack       string
		deployKey   string
		wantPending bool
	}{
		"invalid annotation with stale device-plugin placement": {coexistence.DP, devicePluginDeployLabelKey, true},
		"invalid mode with stale DRA plugin placement":          {coexistence.DRA, draDriverDeployLabelKey, true},
		"invalid mode with stale DRA validator placement":       {coexistence.DRA, draValidatorDeployLabelKey, false},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			invalid := selectedNode("")
			invalid.Name = "invalid"
			invalid.Labels[tc.deployKey] = "true"
			recorder := events.NewFakeRecorder(1)
			nlc := &nodeLabelingController{logger: logr.Discard(), recorder: recorder, defaultStack: tc.stack}
			var source client.Object
			if tc.stack == coexistence.DP {
				nlc.clusterPolicy = testSourceCP()
				nlc.clusterPolicy.Status.Conditions = nil
				source = nlc.clusterPolicy
				invalid.Annotations = map[string]string{coexistence.SelectionAnnotation: ""}
			} else {
				nlc.gpuCluster = testSourceGC()
				source = nlc.gpuCluster
				invalid.Labels[coexistence.ModeLabel] = "invalid"
			}
			c := lifecycleClient(t, source, invalid)
			nlc.client = c
			healthy := selectedNode("")
			_, err := nlc.reconcileNodeAllocator(ctx, healthy)
			require.NoError(t, err)
			require.NoError(t, c.Create(ctx, healthy))

			blocker, err := stackPlacementBlocker(ctx, c, source, tc.stack)
			require.NoError(t, err)
			require.Equal(t, tc.wantPending, blocker != "", "only stale placement that can still schedule must block adoption")

			_, err = nlc.labelGPUNodes(ctx)
			require.NoError(t, err)
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(invalid), invalid))
			require.NotContains(t, invalid.Labels, tc.deployKey)
			require.Len(t, recorder.Events, 1)
			require.Contains(t, <-recorder.Events, "Warning InvalidAllocatorSelection")

			ready, err := observeStackPlacement(ctx, c, source, tc.stack)
			require.NoError(t, err)
			require.False(t, ready, "the adoption condition must be observed in another pass")
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(source), source))
			require.True(t, nodeSelectionInitializedTrue(source))
		})
	}
}

func TestDRAHandoffWaitsForClaimsAndPlugin(t *testing.T) {
	for _, driver := range []string{NVIDIAGPUDRADriverName, nvidiaComputeDomainDRADriverName} {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			namespace := "gpu-operator"
			node := selectedNode(coexistence.DRA)
			node.Labels[coexistence.ModeLabel] = coexistence.DP
			node.Labels[draDriverDeployLabelKey] = "true"
			node.Labels[draValidatorDeployLabelKey] = "true"
			node.Labels[driverDeployLabelKey] = "true"
			node.Labels[upgrade.GetUpgradeStateLabelKey()] = upgrade.UpgradeStatePodRestartRequired

			claim := &resourcev1.ResourceClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "claim", Namespace: namespace},
				Status: resourcev1.ResourceClaimStatus{Allocation: &resourcev1.AllocationResult{
					Devices: resourcev1.DeviceAllocationResult{Results: []resourcev1.DeviceRequestAllocationResult{{
						Driver: driver, AdminAccess: new(driver == NVIDIAGPUDRADriverName),
					}}},
				}},
			}
			consumer := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "validator", Namespace: namespace},
				Spec: corev1.PodSpec{NodeName: node.Name, ResourceClaims: []corev1.PodResourceClaim{{
					Name: "gpu", ResourceClaimName: &claim.Name,
				}}},
			}
			plugin := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: "dra-plugin", Namespace: namespace, Finalizers: []string{"test.nvidia.com/hold"},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "apps/v1", Kind: "DaemonSet", Name: draKubeletPluginDaemonSetName, Controller: new(true),
					}},
				},
				Spec: corev1.PodSpec{NodeName: node.Name},
			}
			pending := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "pending-dra-plugin", Namespace: namespace, OwnerReferences: plugin.OwnerReferences},
				Spec: corev1.PodSpec{Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchFields: []corev1.NodeSelectorRequirement{{
							Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{node.Name},
						}}}},
					},
				}}},
			}
			c := lifecycleClient(t, claim, consumer, plugin, pending)
			nlc := &nodeLabelingController{
				client: c, namespace: namespace, clusterPolicy: testSourceCP(), gpuCluster: testSourceGC(), logger: logr.Discard(),
			}

			checkWaiting := func(pluginLabelPresent bool) {
				t.Helper()
				nlc.draPluginRemovalDeferred = false
				_, err := nlc.reconcileNodeAllocator(ctx, node)
				require.NoError(t, err)
				require.Equal(t, coexistence.DRA, node.Annotations[coexistence.SelectionAnnotation])
				require.Equal(t, "true", node.Labels[driverDeployLabelKey])
				require.NotContains(t, node.Labels, draValidatorDeployLabelKey)
				require.NotContains(t, node.Labels, devicePluginDeployLabelKey)
				if pluginLabelPresent {
					require.Equal(t, "true", node.Labels[draDriverDeployLabelKey])
				} else {
					require.NotContains(t, node.Labels, draDriverDeployLabelKey)
				}
				require.True(t, nlc.draPluginRemovalDeferred)
			}

			checkWaiting(true)
			require.NoError(t, c.Delete(ctx, consumer))
			checkWaiting(false)

			require.NoError(t, c.Delete(ctx, plugin))
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(plugin), plugin))
			require.NotNil(t, plugin.DeletionTimestamp)
			checkWaiting(false)

			plugin.Finalizers = nil
			require.NoError(t, c.Update(ctx, plugin))
			checkWaiting(false)
			require.NoError(t, c.Delete(ctx, pending))
			beforeValidation := node.DeepCopy()
			changed, err := nlc.reconcileNodeAllocator(ctx, node)
			require.NoError(t, err)
			require.False(t, changed)
			require.Equal(t, beforeValidation, node)
			node.Labels[upgrade.GetUpgradeStateLabelKey()] = upgrade.UpgradeStateValidationRequired
			_, err = nlc.reconcileNodeAllocator(ctx, node)
			require.NoError(t, err)
			require.NotContains(t, node.Labels, draDriverDeployLabelKey)
			require.Equal(t, "true", node.Labels[devicePluginDeployLabelKey])
			require.Equal(t, coexistence.DP, node.Annotations[coexistence.SelectionAnnotation])
		})
	}
}

func TestSelectionPatchRejectsConcurrentModeChange(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node", Labels: map[string]string{commonGPULabelKey: "true", "feature.node.kubernetes.io/pci-10de.present": "true"}}}
	cp := testSourceCP()
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(node).
		WithIndex(&corev1.Pod{}, podNodeNameIndexKey, podNodeNameIndexer).WithInterceptorFuncs(interceptor.Funcs{Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
		data, err := patch.Data(obj)
		require.NoError(t, err)
		var body map[string]any
		require.NoError(t, json.Unmarshal(data, &body))
		require.NotEmpty(t, body["metadata"].(map[string]any)["resourceVersion"])
		latest := &corev1.Node{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(obj), latest))
		latest.Labels[coexistence.ModeLabel] = coexistence.DRA
		require.NoError(t, c.Update(ctx, latest))
		return c.Patch(ctx, obj, patch, opts...)
	}}).Build()
	nlc := &nodeLabelingController{client: c, clusterPolicy: cp, logger: logr.Discard()}
	_, err := nlc.labelGPUNodes(context.Background())
	require.True(t, apierrors.IsConflict(err))
	actual := &corev1.Node{}
	require.NoError(t, c.Get(context.Background(), client.ObjectKeyFromObject(node), actual))
	require.Equal(t, coexistence.DRA, actual.Labels[coexistence.ModeLabel])
	require.NotContains(t, actual.Annotations, coexistence.SelectionAnnotation)
	require.NotContains(t, actual.Labels, "nvidia.com/gpu.deploy.device-plugin")
}

func TestSandboxLabelDerivationDoesNotMutateSharedMap(t *testing.T) {
	original := maps.Clone(gpuStateLabels[gpuWorkloadConfigVMPassthrough])
	for mode, pluginLabel := range map[gpuv1.SandboxWorkloadsMode]string{
		gpuv1.Kata:     kataDevicePluginDeployLabelKey,
		gpuv1.KubeVirt: kubevirtDevicePluginDeployLabelKey,
	} {
		t.Run(string(mode), func(t *testing.T) {
			labels := getEffectiveStateLabels(gpuWorkloadConfigVMPassthrough, string(mode))
			require.Contains(t, labels, pluginLabel)
			require.Equal(t, original, gpuStateLabels[gpuWorkloadConfigVMPassthrough])
		})
	}
}

func TestUpgradeDoesNotWithdrawOperandsBeforeFinalizerRegistration(t *testing.T) {
	for stack, deployLabel := range map[string]string{
		coexistence.DP:  devicePluginDeployLabelKey,
		coexistence.DRA: draDriverDeployLabelKey,
	} {
		t.Run(stack, func(t *testing.T) {
			nlc := &nodeLabelingController{client: lifecycleClient(t)}
			if stack == coexistence.DP {
				nlc.clusterPolicy = testSourceCP()
				nlc.clusterPolicy.Finalizers = nil
			} else {
				nlc.gpuCluster = testSourceGC()
				nlc.gpuCluster.Finalizers = nil
			}
			node := selectedNode("")
			node.Labels[deployLabel] = "true"
			changed, err := nlc.reconcileNodeAllocator(t.Context(), node)
			require.NoError(t, err)
			require.False(t, changed)
			require.Equal(t, "true", node.Labels[deployLabel])
			require.NotContains(t, node.Annotations, coexistence.SelectionAnnotation)
			fresh := selectedNode("")
			changed, err = nlc.reconcileNodeAllocator(t.Context(), fresh)
			require.NoError(t, err)
			require.False(t, changed)
			require.NotContains(t, fresh.Annotations, coexistence.SelectionAnnotation)
		})
	}
}

func TestAdoptionBlocksStaleLabelsOutsideSelectedPool(t *testing.T) {
	for name, discovered := range map[string]bool{
		"discovered node selected for device plugin": true,
		"node no longer discovered":                  false,
	} {
		t.Run(name, func(t *testing.T) {
			cp := testSourceCP()
			gc := testSourceGC()
			node := selectedNode(coexistence.DP)
			node.Labels[coexistence.ModeLabel] = coexistence.DP
			node.Labels[draDriverDeployLabelKey] = "true"
			if !discovered {
				delete(node.Labels, "feature.node.kubernetes.io/pci-10de.present")
				node.Labels[commonGPULabelKey] = "false"
			}
			c := lifecycleClient(t, cp, gc, node)
			blocker, err := stackPlacementBlocker(t.Context(), c, gc, "")
			require.NoError(t, err)
			require.NotEmpty(t, blocker, "DRA must not start on stale labels outside its selected pool")
			delete(node.Labels, draDriverDeployLabelKey)
			require.NoError(t, c.Update(t.Context(), node))
			blocker, err = stackPlacementBlocker(t.Context(), c, gc, "")
			require.NoError(t, err)
			require.Empty(t, blocker)
		})
	}
}
