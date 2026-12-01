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

package state

import (
	"context"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nvidiav1 "github.com/NVIDIA/gpu-operator/api/nvidia/v1"
	nvidiav1alpha1 "github.com/NVIDIA/gpu-operator/api/nvidia/v1alpha1"
	"github.com/NVIDIA/gpu-operator/internal/image"
)

const (
	// draDriverImageEnvName is the fallback env var for the DRA driver image when the
	// CR does not specify repository/image/version.
	draDriverImageEnvName = "DRA_DRIVER_IMAGE"
	// draValidatorImageEnvName is the env var for the gpu-operator image that ships the
	// nvidia-validator binary used by the kubelet-plugin driver-validation init container.
	draValidatorImageEnvName = "VALIDATOR_IMAGE"

	// Default gRPC health service ports of the kubelet-plugin containers, matching the
	// upstream k8s-dra-driver-gpu Helm chart.
	defaultGPUsHealthcheckPort           = int32(51516)
	defaultComputeDomainsHealthcheckPort = int32(51515)

	// healthcheckPortEnvName is rendered from healthcheck.port. kubeletPlugin.env is
	// appended after it and the last duplicate wins, so a user entry would move the
	// health service away from both the port validation and its probes, which keep
	// the spec port.
	healthcheckPortEnvName = "HEALTHCHECK_PORT"
)

// resolveHealthcheckPort returns the spec-provided health service port, or the
// container's default when unset; -1 (disabled) omits the probes at render time.
func resolveHealthcheckPort(hc *nvidiav1alpha1.DRADriverHealthcheckSpec, defaultPort int32) int32 {
	if hc != nil && hc.Enabled != nil && !*hc.Enabled {
		return -1
	}
	if hc != nil && hc.Port != nil {
		return *hc.Port
	}
	return defaultPort
}

// validateHealthcheckPorts rejects a GPUCluster whose two kubelet-plugin containers
// would bind the same gRPC health port. Both containers share the pod's network
// namespace, so the second bind fails with EADDRINUSE and that container crash-loops;
// which one loses is a startup race. The check runs on resolved ports so a user who
// sets only one port to the other container's default is caught too. A port <= 0
// means the health service is disabled, so no bind happens.
func validateHealthcheckPorts(computeDomainsEnabled bool, gpusPort, computeDomainsPort int32) error {
	if !computeDomainsEnabled || gpusPort <= 0 || gpusPort != computeDomainsPort {
		return nil
	}
	return fmt.Errorf("spec.draDriver.gpus.kubeletPlugin.healthcheck.port and "+
		"spec.draDriver.computeDomains.kubeletPlugin.healthcheck.port must differ "+
		"when computeDomains is enabled; both resolve to %d", gpusPort)
}

// validateKubeletPluginEnv rejects a GPUCluster whose kubeletPlugin.env sets
// HEALTHCHECK_PORT (see healthcheckPortEnvName). The gpus container is always
// rendered, so its env is always checked: the probe mismatch breaks it even without
// a collision. The compute-domains container is only rendered when enabled.
func validateKubeletPluginEnv(computeDomainsEnabled bool, gpusEnv, computeDomainsEnv []nvidiav1.EnvVar) error {
	type envList struct {
		field string
		env   []nvidiav1.EnvVar
	}
	lists := []envList{{"spec.draDriver.gpus.kubeletPlugin.env", gpusEnv}}
	if computeDomainsEnabled {
		lists = append(lists, envList{"spec.draDriver.computeDomains.kubeletPlugin.env", computeDomainsEnv})
	}

	for _, l := range lists {
		for _, e := range l.env {
			if e.Name == healthcheckPortEnvName {
				return fmt.Errorf("%s must not set %s; it is managed by the operator "+
					"(use the healthcheck.port field for the health service port)", l.field, healthcheckPortEnvName)
			}
		}
	}
	return nil
}

type stateDRADriver struct {
	stateSkel
}

var _ State = (*stateDRADriver)(nil)

func NewStateDRADriver(
	k8sClient client.Client,
	namespace string,
	scheme *runtime.Scheme,
	manifestDir string) (State, error) {

	skel, err := newStateSkel(k8sClient, namespace, scheme, manifestDir,
		"state-dra-driver", "NVIDIA DRA driver deployed in the cluster")
	if err != nil {
		return nil, err
	}
	return &stateDRADriver{stateSkel: skel}, nil
}

func (s *stateDRADriver) Sync(ctx context.Context, customResource any, infoCatalog InfoCatalog) (SyncState, error) {
	cr, ok := customResource.(*nvidiav1alpha1.GPUCluster)
	if !ok {
		return SyncStateError, fmt.Errorf("GPUCluster CR not provided as input to Sync()")
	}

	objs, err := s.getManifestObjects(ctx, cr, infoCatalog)
	if err != nil {
		return SyncStateNotReady, fmt.Errorf("failed to create k8s objects from manifests: %w", err)
	}

	if len(objs) == 0 {
		// The gpus capability renders unconditionally, so an empty render indicates a
		// bug (e.g. missing manifests); surface it rather than reporting ready.
		return SyncStateNotReady, fmt.Errorf("no objects rendered for the DRA driver state")
	}

	return s.syncObjects(ctx, cr, objs)
}

func (s *stateDRADriver) GetWatchSources(mgr ctrlManager) map[string]SyncingSource {
	return gpuClusterDaemonSetSource(mgr)
}

func (s *stateDRADriver) getManifestObjects(ctx context.Context, cr *nvidiav1alpha1.GPUCluster, infoCatalog InfoCatalog) ([]*unstructured.Unstructured, error) {
	apiVersion, err := draResourceAPIVersion(infoCatalog)
	if err != nil {
		return nil, fmt.Errorf("failed to get DRA resource apiVersion: %w", err)
	}

	draDriverSpec, err := getDRADriverSpec(&cr.Spec.DRADriver)
	if err != nil {
		return nil, fmt.Errorf("failed to construct DRA driver spec: %w", err)
	}

	hostPaths := cr.Spec.HostPaths
	daemonsets := cr.Spec.Daemonsets
	openshiftVersion, err := clusterOpenshiftVersion(infoCatalog)
	if err != nil {
		return nil, fmt.Errorf("failed to get OpenShift version: %w", err)
	}

	gpusHealthcheckPort := resolveHealthcheckPort(
		cr.Spec.DRADriver.GPUs.KubeletPlugin.Healthcheck, defaultGPUsHealthcheckPort)
	computeDomainsHealthcheckPort := resolveHealthcheckPort(
		cr.Spec.DRADriver.ComputeDomains.KubeletPlugin.Healthcheck, defaultComputeDomainsHealthcheckPort)
	if err := validateHealthcheckPorts(cr.Spec.DRADriver.IsComputeDomainsEnabled(),
		gpusHealthcheckPort, computeDomainsHealthcheckPort); err != nil {
		return nil, fmt.Errorf("invalid DRA driver healthcheck configuration: %w", err)
	}
	if err := validateKubeletPluginEnv(cr.Spec.DRADriver.IsComputeDomainsEnabled(),
		cr.Spec.DRADriver.GPUs.KubeletPlugin.Env, cr.Spec.DRADriver.ComputeDomains.KubeletPlugin.Env); err != nil {
		return nil, fmt.Errorf("invalid DRA driver kubelet-plugin env configuration: %w", err)
	}

	renderData := &draDriverRenderData{
		DRADriver:                     draDriverSpec,
		HostPaths:                     &hostPaths,
		Daemonsets:                    &daemonsets,
		Namespace:                     s.namespace,
		OpenshiftVersion:              openshiftVersion,
		DeviceClassAPIVersion:         apiVersion,
		FeatureGates:                  cr.Spec.DRADriver.FeatureGates,
		GPUsHealthcheckPort:           gpusHealthcheckPort,
		ComputeDomainsHealthcheckPort: computeDomainsHealthcheckPort,
	}

	return s.renderObjects(ctx, renderData)
}

// getDRADriverSpec builds the render-time DRA driver spec, resolving the DRA driver
// image (from the CR, falling back to DRA_DRIVER_IMAGE) and the init-container image
// (the gpu-operator image carrying nvidia-validator, from VALIDATOR_IMAGE).
func getDRADriverSpec(spec *nvidiav1alpha1.DRADriverSpec) (*draDriverSpec, error) {
	lifecycle, err := resolveIMEXDaemonLifecycle(spec)
	if err != nil {
		return nil, err
	}
	imagePath, err := image.ImagePath(spec.Repository, spec.Image, spec.Version, draDriverImageEnvName)
	if err != nil {
		return nil, fmt.Errorf("failed to construct DRA driver image path: %w", err)
	}

	initImagePath, err := image.ImagePath("", "", "", draValidatorImageEnvName)
	if err != nil {
		return nil, fmt.Errorf("failed to construct DRA driver validator image path: %w", err)
	}

	resourceRequirements := []*nvidiav1.ResourceRequirements{
		spec.GPUs.KubeletPlugin.Resources,
	}
	if spec.IsComputeDomainsEnabled() {
		resourceRequirements = append(resourceRequirements, spec.ComputeDomains.KubeletPlugin.Resources)
	}
	hostSocketPath := spec.ComputeDomains.IMEX.HostSocketPath
	if hostSocketPath == "" {
		hostSocketPath = "/etc/nvidia-imex/imex_ctrl.sock"
	}
	maxChannels := int32(2048)
	if spec.ComputeDomains.IMEX.MaxChannels != nil {
		maxChannels = *spec.ComputeDomains.IMEX.MaxChannels
	}
	configOverrides := make([]string, 0, len(spec.ComputeDomains.IMEX.Config))
	for key, value := range spec.ComputeDomains.IMEX.Config {
		configOverrides = append(configOverrides, key+"="+value)
	}
	slices.Sort(configOverrides)

	return &draDriverSpec{
		Spec:                   spec,
		ImagePath:              imagePath,
		InitImagePath:          initImagePath,
		InitContainerResources: maxResourceRequirements(resourceRequirements...),
		IMEXDaemonLifecycle:    lifecycle,
		IMEXHostSocketPath:     hostSocketPath,
		IMEXMaxChannels:        maxChannels,
		IMEXConfigOverrides:    strings.Join(configOverrides, ","),
	}, nil
}

//nolint:staticcheck // Resolve the deprecated IMEX mode for compatibility with existing values.
func resolveIMEXDaemonLifecycle(spec *nvidiav1alpha1.DRADriverSpec) (string, error) {
	domains := spec.ComputeDomains
	imex := domains.IMEX
	lifecycle := imex.DaemonLifecycle
	mode := imex.Mode
	if !spec.IsComputeDomainsEnabled() {
		return "", nil
	}
	if lifecycle == "" && mode == "" {
		var err error
		lifecycle, err = resolveComputeDomainEnv("IMEX_DAEMON_LIFECYCLE", domains.Controller.Env, domains.KubeletPlugin.Env)
		if err != nil {
			return "", err
		}
		mode, err = resolveComputeDomainEnv("IMEX_MODE", domains.Controller.Env, domains.KubeletPlugin.Env)
		if err != nil {
			return "", err
		}
	}
	if lifecycle == "" {
		lifecycle = "perComputeDomain"
		if mode == "hostManaged" {
			lifecycle = "hostManaged"
		}
	}
	switch mode {
	case "", "driverManaged", "hostManaged":
	default:
		return "", fmt.Errorf("unknown IMEX mode %q", mode)
	}
	if mode == "hostManaged" && lifecycle != "hostManaged" {
		return "", fmt.Errorf("IMEX mode=hostManaged conflicts with daemonLifecycle=%s; unset the deprecated mode or IMEX_MODE override", lifecycle)
	}
	switch lifecycle {
	case "perComputeDomain":
	case "static":
		for _, gate := range []string{"ComputeDomainDaemonSet", "ComputeDomainChannelReservations"} {
			if !spec.FeatureGates[gate] {
				return "", fmt.Errorf("IMEX daemonLifecycle=static requires featureGates.%s=true", gate)
			}
		}
	case "hostManaged":
		if !spec.FeatureGates["HostManagedIMEXDaemon"] {
			return "", fmt.Errorf("IMEX daemonLifecycle=hostManaged requires featureGates.HostManagedIMEXDaemon=true")
		}
	default:
		return "", fmt.Errorf("unknown IMEX daemonLifecycle %q", lifecycle)
	}
	if spec.FeatureGates["ComputeDomainDaemonSet"] {
		if !spec.FeatureGates["ComputeDomainChannelReservations"] {
			return "", fmt.Errorf("featureGates.ComputeDomainDaemonSet requires ComputeDomainChannelReservations=true")
		}
		// These upstream gates default to true; an explicit false breaks static daemons.
		for _, gate := range []string{"ComputeDomainCliques", "IMEXDaemonsWithDNSNames"} {
			if enabled, set := spec.FeatureGates[gate]; set && !enabled {
				return "", fmt.Errorf("featureGates.ComputeDomainDaemonSet requires %s=true", gate)
			}
		}
	}
	if imex.MaxChannels != nil {
		if *imex.MaxChannels < 1 || *imex.MaxChannels > 2048 {
			return "", fmt.Errorf("IMEX maxChannels must be between 1 and 2048")
		}
		if *imex.MaxChannels == 1 && spec.FeatureGates["ComputeDomainChannelReservations"] {
			return "", fmt.Errorf("IMEX maxChannels must be at least 2 when ComputeDomainChannelReservations is enabled because channel 0 is reserved for legacy claims")
		}
	}
	for key, value := range imex.Config {
		// Settings use a comma-separated KEY=VALUE environment variable upstream.
		if strings.TrimSpace(key) == "" || strings.ContainsAny(key, "=,\r\n") || strings.ContainsAny(value, ",\r\n") {
			return "", fmt.Errorf("IMEX config setting %q cannot be encoded as KEY=VALUE", key)
		}
		if strings.TrimSpace(key) == "IMEX_CMD_BIND_INTERFACE_IP" || strings.TrimSpace(key) == "IMEX_NODE_CONFIG_FILE" {
			return "", fmt.Errorf("IMEX config setting %q is managed by the driver", key)
		}
	}
	return lifecycle, nil
}

// Match the effective environment value when an operand lists the same key twice.
// Both operands must agree because the lifecycle also controls shared resources.
func resolveComputeDomainEnv(key string, controllerEnv, pluginEnv []nvidiav1.EnvVar) (string, error) {
	lastValue := func(env []nvidiav1.EnvVar) string {
		for _, entry := range slices.Backward(env) {
			if entry.Name == key {
				return entry.Value
			}
		}
		return ""
	}
	controller, plugin := lastValue(controllerEnv), lastValue(pluginEnv)
	if controller != "" && plugin != "" && controller != plugin {
		return "", fmt.Errorf("conflicting %s overrides on the ComputeDomain controller and kubelet plugin; set imex.daemonLifecycle", key)
	}
	if controller != "" {
		return controller, nil
	}
	return plugin, nil
}

func maxResourceRequirements(requirements ...*nvidiav1.ResourceRequirements) *nvidiav1.ResourceRequirements {
	result := &nvidiav1.ResourceRequirements{}

	for _, requirement := range requirements {
		if requirement == nil {
			continue
		}
		result.Requests = maxResourceList(result.Requests, requirement.Requests)
		result.Limits = maxResourceList(result.Limits, requirement.Limits)
	}

	// A request-only container can have a larger request than another container's
	// explicit limit. Keep the merged requirement valid without adding limits for
	// resources that were unbounded in every source container.
	for name, request := range result.Requests {
		limit, ok := result.Limits[name]
		if ok && request.Cmp(limit) > 0 {
			result.Limits[name] = request.DeepCopy()
		}
	}

	if len(result.Requests) == 0 && len(result.Limits) == 0 {
		return nil
	}
	return result
}

func maxResourceList(resourceLists ...corev1.ResourceList) corev1.ResourceList {
	var result corev1.ResourceList

	for _, resourceList := range resourceLists {
		for name, quantity := range resourceList {
			current, ok := result[name]
			if ok && quantity.Cmp(current) <= 0 {
				continue
			}
			if result == nil {
				result = corev1.ResourceList{}
			}
			result[name] = quantity.DeepCopy()
		}
	}

	return result
}
