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
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	nvidiav1 "github.com/NVIDIA/gpu-operator/api/nvidia/v1"
	nvidiav1alpha1 "github.com/NVIDIA/gpu-operator/api/nvidia/v1alpha1"
)

//nolint:staticcheck // Exercise compatibility with deprecated IMEX fields.
func TestDRADriverIMEX(t *testing.T) {
	for name, tc := range map[string]struct {
		imex      nvidiav1alpha1.DRADriverIMEXSpec
		gates     map[string]bool
		lifecycle string
		wantError string
	}{
		"defaults":              {lifecycle: "perComputeDomain"},
		"explicit per-domain":   {imex: nvidiav1alpha1.DRADriverIMEXSpec{DaemonLifecycle: "perComputeDomain"}, lifecycle: "perComputeDomain"},
		"legacy driver-managed": {imex: nvidiav1alpha1.DRADriverIMEXSpec{Mode: "driverManaged"}, lifecycle: "perComputeDomain"},
		"legacy host-managed":   {imex: nvidiav1alpha1.DRADriverIMEXSpec{Mode: "hostManaged"}, gates: map[string]bool{"HostManagedIMEXDaemon": true}, lifecycle: "hostManaged"},
		"host-managed":          {imex: nvidiav1alpha1.DRADriverIMEXSpec{DaemonLifecycle: "hostManaged"}, gates: map[string]bool{"HostManagedIMEXDaemon": true}, lifecycle: "hostManaged"},
		"host gate absent":      {imex: nvidiav1alpha1.DRADriverIMEXSpec{DaemonLifecycle: "hostManaged"}, wantError: "HostManagedIMEXDaemon"},
		"static":                {imex: nvidiav1alpha1.DRADriverIMEXSpec{DaemonLifecycle: "static"}, gates: map[string]bool{"ComputeDomainDaemonSet": true, "ComputeDomainChannelReservations": true}, lifecycle: "static"},
		"static with AllAlpha":  {imex: nvidiav1alpha1.DRADriverIMEXSpec{DaemonLifecycle: "static"}, gates: map[string]bool{"AllAlpha": true}, lifecycle: "static"},
		"static with daemon set explicitly disabled": {
			imex:      nvidiav1alpha1.DRADriverIMEXSpec{DaemonLifecycle: "static"},
			gates:     map[string]bool{"AllAlpha": true, "ComputeDomainDaemonSet": false},
			wantError: "requires featureGates.ComputeDomainDaemonSet=true",
		},
		"static with reservations explicitly disabled": {
			imex:      nvidiav1alpha1.DRADriverIMEXSpec{DaemonLifecycle: "static"},
			gates:     map[string]bool{"AllAlpha": true, "ComputeDomainChannelReservations": false},
			wantError: "requires featureGates.ComputeDomainChannelReservations=true",
		},
		"explicit lifecycle overrides legacy driver-managed": {imex: nvidiav1alpha1.DRADriverIMEXSpec{DaemonLifecycle: "static", Mode: "driverManaged"}, gates: map[string]bool{"ComputeDomainDaemonSet": true, "ComputeDomainChannelReservations": true}, lifecycle: "static"},
		"static gate absent":                       {imex: nvidiav1alpha1.DRADriverIMEXSpec{DaemonLifecycle: "static"}, wantError: "ComputeDomainDaemonSet"},
		"channel reservations absent":              {imex: nvidiav1alpha1.DRADriverIMEXSpec{DaemonLifecycle: "static"}, gates: map[string]bool{"ComputeDomainDaemonSet": true}, wantError: "ComputeDomainChannelReservations"},
		"cliques disabled":                         {imex: nvidiav1alpha1.DRADriverIMEXSpec{DaemonLifecycle: "static"}, gates: map[string]bool{"ComputeDomainDaemonSet": true, "ComputeDomainChannelReservations": true, "ComputeDomainCliques": false}, wantError: "ComputeDomainCliques"},
		"DNS disabled":                             {imex: nvidiav1alpha1.DRADriverIMEXSpec{DaemonLifecycle: "static"}, gates: map[string]bool{"ComputeDomainDaemonSet": true, "ComputeDomainChannelReservations": true, "IMEXDaemonsWithDNSNames": false}, wantError: "IMEXDaemonsWithDNSNames"},
		"gate dependency independent of lifecycle": {gates: map[string]bool{"ComputeDomainDaemonSet": true}, wantError: "ComputeDomainChannelReservations"},
		"conflicting legacy mode":                  {imex: nvidiav1alpha1.DRADriverIMEXSpec{DaemonLifecycle: "perComputeDomain", Mode: "hostManaged"}, wantError: "conflicts"},
		"invalid lifecycle":                        {imex: nvidiav1alpha1.DRADriverIMEXSpec{DaemonLifecycle: "invalid"}, wantError: "unknown IMEX daemonLifecycle"},
		"invalid mode":                             {imex: nvidiav1alpha1.DRADriverIMEXSpec{Mode: "invalid"}, wantError: "unknown IMEX mode"},
		"deprecated isolation ignored":             {imex: nvidiav1alpha1.DRADriverIMEXSpec{Isolation: "anything"}, lifecycle: "perComputeDomain"},
		"zero channels":                            {imex: nvidiav1alpha1.DRADriverIMEXSpec{MaxChannels: new(int32(0))}, wantError: "between 1 and 2048"},
		"too many channels":                        {imex: nvidiav1alpha1.DRADriverIMEXSpec{MaxChannels: new(int32(2049))}, wantError: "between 1 and 2048"},
		"minimum channels":                         {imex: nvidiav1alpha1.DRADriverIMEXSpec{MaxChannels: new(int32(1))}, lifecycle: "perComputeDomain"},
		"one channel with reservations": {
			imex:      nvidiav1alpha1.DRADriverIMEXSpec{MaxChannels: new(int32(1))},
			gates:     map[string]bool{"ComputeDomainChannelReservations": true},
			wantError: "maxChannels must be at least 2 when ComputeDomainChannelReservations is enabled",
		},
		"two channels with reservations": {
			imex:      nvidiav1alpha1.DRADriverIMEXSpec{MaxChannels: new(int32(2))},
			gates:     map[string]bool{"ComputeDomainChannelReservations": true},
			lifecycle: "perComputeDomain",
		},
		"driver connectivity key": {imex: nvidiav1alpha1.DRADriverIMEXSpec{Config: map[string]string{"IMEX_NODE_CONFIG_FILE": "override"}}, wantError: "managed by the driver"},
		"driver bind key":         {imex: nvidiav1alpha1.DRADriverIMEXSpec{Config: map[string]string{" IMEX_CMD_BIND_INTERFACE_IP ": "override"}}, wantError: "managed by the driver"},
		"comma in config":         {imex: nvidiav1alpha1.DRADriverIMEXSpec{Config: map[string]string{"KEY": "a,b"}}, wantError: "cannot be encoded"},
		"newline in config":       {imex: nvidiav1alpha1.DRADriverIMEXSpec{Config: map[string]string{"KEY": "a\nb"}}, wantError: "cannot be encoded"},
		"empty config key":        {imex: nvidiav1alpha1.DRADriverIMEXSpec{Config: map[string]string{" ": "a"}}, wantError: "cannot be encoded"},
	} {
		t.Run(name, func(t *testing.T) {
			s := newTestDRAState(t)
			cr := sampleGPUCluster()
			cr.Spec.DRADriver.ComputeDomains.Enabled = new(true)
			cr.Spec.DRADriver.ComputeDomains.IMEX = tc.imex
			cr.Spec.DRADriver.FeatureGates = tc.gates
			objs, err := s.getManifestObjects(context.Background(), cr, draSupportedCatalog())
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				return
			}
			require.NoError(t, err)
			controllerEnv := envMap(findDeployment(t, objs).Spec.Template.Spec.Containers[0].Env)
			pluginEnv := envMap(containerByName(t, findDaemonSet(t, objs), "compute-domains").Env)
			require.Equal(t, tc.lifecycle, controllerEnv["IMEX_DAEMON_LIFECYCLE"])
			require.Equal(t, tc.lifecycle, pluginEnv["IMEX_DAEMON_LIFECYCLE"])
			require.Equal(t, "/etc/nvidia-imex/imex_ctrl.sock", pluginEnv["IMEX_HOST_SOCKET_PATH"])
			if tc.imex.MaxChannels == nil {
				require.Equal(t, "2048", controllerEnv["IMEX_MAX_CHANNELS"])
			} else {
				require.Equal(t, fmt.Sprint(*tc.imex.MaxChannels), controllerEnv["IMEX_MAX_CHANNELS"])
			}
			names := map[string]bool{}
			for _, obj := range objs {
				names[obj.GetKind()+"/"+obj.GetName()] = true
				require.NotEqual(t, "ComputeDomainDaemonSet", obj.GetKind(), "daemon configuration belongs to the administrator")
			}
			require.True(t, names["DeviceClass/compute-domain-channel.nvidia.com"])
			require.Equal(t, tc.lifecycle != "hostManaged", names["DeviceClass/compute-domain-daemon.nvidia.com"])
			require.Equal(t, tc.lifecycle != "hostManaged", names["ServiceAccount/compute-domain-daemon-service-account"])
			require.Equal(t, tc.lifecycle != "hostManaged", names["ClusterRole/compute-domain-daemon"])
			require.Equal(t, tc.lifecycle != "hostManaged", names["ClusterRoleBinding/compute-domain-daemon"])
		})
	}
}

func TestDRADriverLegacyIMEXEnvironment(t *testing.T) {
	for name, tc := range map[string]struct {
		controller []nvidiav1.EnvVar
		plugin     []nvidiav1.EnvVar
		typed      string
		want       string
		wantError  string
	}{
		"both operands configured": {
			controller: []nvidiav1.EnvVar{{Name: "IMEX_MODE", Value: "hostManaged"}},
			plugin:     []nvidiav1.EnvVar{{Name: "IMEX_MODE", Value: "hostManaged"}},
			want:       "hostManaged",
		},
		"plugin supplies the fallback": {
			plugin: []nvidiav1.EnvVar{{Name: "IMEX_MODE", Value: "hostManaged"}},
			want:   "hostManaged",
		},
		"controller supplies the fallback": {
			controller: []nvidiav1.EnvVar{{Name: "IMEX_MODE", Value: "hostManaged"}},
			want:       "hostManaged",
		},
		"lifecycle environment override is shared": {
			controller: []nvidiav1.EnvVar{{Name: "IMEX_DAEMON_LIFECYCLE", Value: "hostManaged"}},
			want:       "hostManaged",
		},
		"conflicting overrides": {
			controller: []nvidiav1.EnvVar{{Name: "IMEX_MODE", Value: "hostManaged"}},
			plugin:     []nvidiav1.EnvVar{{Name: "IMEX_MODE", Value: "driverManaged"}},
			wantError:  "conflicting IMEX_MODE overrides",
		},
		"typed lifecycle takes precedence": {
			typed:      "perComputeDomain",
			controller: []nvidiav1.EnvVar{{Name: "IMEX_MODE", Value: "hostManaged"}},
			plugin:     []nvidiav1.EnvVar{{Name: "IMEX_DAEMON_LIFECYCLE", Value: "hostManaged"}},
			want:       "perComputeDomain",
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := newTestDRAState(t)
			cr := sampleGPUCluster()
			driver := &cr.Spec.DRADriver
			driver.FeatureGates = map[string]bool{"HostManagedIMEXDaemon": true}
			driver.ComputeDomains.Enabled = new(true)
			driver.ComputeDomains.IMEX.DaemonLifecycle = tc.typed
			driver.ComputeDomains.Controller.Env = slices.Clone(tc.controller)
			driver.ComputeDomains.Controller.Env = append(driver.ComputeDomains.Controller.Env, nvidiav1.EnvVar{Name: "LOG_VERBOSITY", Value: "5"})
			driver.ComputeDomains.KubeletPlugin.Env = tc.plugin
			before := cr.DeepCopy()

			objs, err := s.getManifestObjects(context.Background(), cr, draSupportedOpenshiftCatalog())
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				return
			}
			require.NoError(t, err)
			require.Equal(t, before, cr)
			controller := findDeployment(t, objs).Spec.Template.Spec.Containers[0]
			plugin := containerByName(t, findDaemonSet(t, objs), "compute-domains")
			for _, container := range []corev1.Container{controller, plugin} {
				var lifecycleValues []string
				for _, env := range container.Env {
					require.NotEqual(t, "IMEX_MODE", env.Name)
					if env.Name == "IMEX_DAEMON_LIFECYCLE" {
						lifecycleValues = append(lifecycleValues, env.Value)
					}
				}
				require.Equal(t, []string{tc.want}, lifecycleValues, container.Name)
			}
			require.Equal(t, "5", envMap(controller.Env)["LOG_VERBOSITY"])
			daemonResources := map[string]bool{
				"DeviceClass/compute-domain-daemon.nvidia.com":                           false,
				"ServiceAccount/compute-domain-daemon-service-account":                   false,
				"ClusterRoleBinding/compute-domain-daemon-openshift-anyuid-role-binding": false,
			}
			for _, obj := range objs {
				key := obj.GetKind() + "/" + obj.GetName()
				if _, tracked := daemonResources[key]; tracked {
					daemonResources[key] = true
				}
			}
			for key, rendered := range daemonResources {
				require.Equal(t, tc.want != "hostManaged", rendered, key)
			}
			scc := findSCC(t, objs, "nvidia-dra-driver")
			require.NotNil(t, scc)
			if tc.want == "hostManaged" {
				require.NotContains(t, sccUsers(t, scc), "system:serviceaccount:test-operator:compute-domain-daemon-service-account")
			}
		})
	}
}

func TestDRADriverIMEXChannelLimitEnvironment(t *testing.T) {
	const reservations = "ComputeDomainChannelReservations"
	for name, tc := range map[string]struct {
		typedReservations bool
		typedLimit        *int32
		env               []nvidiav1.EnvVar
		want              []corev1.EnvVar
		wantError         string
	}{
		"limit override below reservation minimum": {
			typedReservations: true,
			env:               []nvidiav1.EnvVar{{Name: "IMEX_MAX_CHANNELS", Value: "1"}},
			wantError:         "maxChannels must be at least 2",
		},
		"gate override enables reservations": {
			typedLimit: new(int32(1)),
			env:        []nvidiav1.EnvVar{{Name: "FEATURE_GATES", Value: reservations + "=true"}},
			wantError:  "maxChannels must be at least 2",
		},
		"AllAlpha override enables reservations": {
			typedLimit: new(int32(1)),
			env:        []nvidiav1.EnvVar{{Name: "FEATURE_GATES", Value: "AllAlpha=true"}},
			wantError:  "maxChannels must be at least 2",
		},
		"explicit gate disables reservations under AllAlpha": {
			typedLimit: new(int32(1)),
			env:        []nvidiav1.EnvVar{{Name: "FEATURE_GATES", Value: "AllAlpha=true,ComputeDomainDaemonSet=false," + reservations + "=false"}},
			want: []corev1.EnvVar{
				{Name: "IMEX_MAX_CHANNELS", Value: "1"},
				{Name: "FEATURE_GATES", Value: "AllAlpha=true," + reservations + "=false,ComputeDomainDaemonSet=false"},
			},
		},
		"valid overridden boundary": {
			typedLimit: new(int32(1)),
			env: []nvidiav1.EnvVar{
				{Name: "FEATURE_GATES", Value: reservations + "=true"},
				{Name: "IMEX_MAX_CHANNELS", Value: "1"},
				{Name: "IMEX_MAX_CHANNELS", Value: "2"},
			},
			want: []corev1.EnvVar{
				{Name: "IMEX_MAX_CHANNELS", Value: "2"},
				{Name: "FEATURE_GATES", Value: reservations + "=true"},
			},
		},
		"gate override replaces the typed list": {
			typedReservations: true,
			typedLimit:        new(int32(1)),
			env:               []nvidiav1.EnvVar{{Name: "FEATURE_GATES", Value: "HostManagedIMEXDaemon=true"}},
			want: []corev1.EnvVar{
				{Name: "IMEX_MAX_CHANNELS", Value: "1"},
				{Name: "FEATURE_GATES", Value: "HostManagedIMEXDaemon=true"},
			},
		},
		"invalid limit override": {
			env:       []nvidiav1.EnvVar{{Name: "IMEX_MAX_CHANNELS", Value: "invalid"}},
			wantError: "invalid IMEX_MAX_CHANNELS override",
		},
		"expand earlier variables in both overrides": {
			env: []nvidiav1.EnvVar{
				{Name: "RESERVE", Value: "true"},
				{Name: "LIMIT", Value: "$(LOG_VERBOSITY)"},
				{Name: "LIMIT_ALIAS", Value: "$(LIMIT)"},
				{Name: "FEATURE_GATES", Value: reservations + "=$(RESERVE)"},
				{Name: "IMEX_MAX_CHANNELS", Value: "$(LIMIT_ALIAS)"},
				{Name: "RESERVE", Value: "false"},
			},
			want: []corev1.EnvVar{
				{Name: "IMEX_MAX_CHANNELS", Value: "4"},
				{Name: "FEATURE_GATES", Value: reservations + "=true"},
			},
		},
		"expanded limit below reservation minimum": {
			typedReservations: true,
			env: []nvidiav1.EnvVar{
				{Name: "LIMIT", Value: "1"},
				{Name: "IMEX_MAX_CHANNELS", Value: "$(LIMIT)"},
			},
			wantError: "maxChannels must be at least 2",
		},
		"forward reference stays unresolved": {
			env: []nvidiav1.EnvVar{
				{Name: "IMEX_MAX_CHANNELS", Value: "$(LIMIT)"},
				{Name: "LIMIT", Value: "2"},
			},
			wantError: "invalid IMEX_MAX_CHANNELS override",
		},
		"escaped reference stays literal through an alias": {
			env: []nvidiav1.EnvVar{
				{Name: "LIMIT", Value: "2"},
				{Name: "ALIAS", Value: "$$(LIMIT)"},
				{Name: "IMEX_MAX_CHANNELS", Value: "$(ALIAS)"},
			},
			wantError: "invalid IMEX_MAX_CHANNELS override",
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := newTestDRAState(t)
			cr := sampleGPUCluster()
			driver := &cr.Spec.DRADriver
			driver.FeatureGates = map[string]bool{reservations: tc.typedReservations}
			driver.ComputeDomains.Enabled = new(true)
			driver.ComputeDomains.IMEX.MaxChannels = tc.typedLimit
			driver.ComputeDomains.Controller.Env = tc.env

			objs, err := s.getManifestObjects(context.Background(), cr, draSupportedCatalog())
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				return
			}
			require.NoError(t, err)
			var rendered []corev1.EnvVar
			for _, env := range findDeployment(t, objs).Spec.Template.Spec.Containers[0].Env {
				if env.Name == "IMEX_MAX_CHANNELS" || env.Name == "FEATURE_GATES" {
					rendered = append(rendered, env)
				}
			}
			require.ElementsMatch(t, tc.want, rendered)
		})
	}
}

func TestDRADriverIMEXResourceClaimAPI(t *testing.T) {
	for name, tc := range map[string]struct {
		deviceClassVersion   string
		resourceClaimVersion string
		static               bool
		featureGatesEnv      string
		wantError            bool
	}{
		"beta DRA without reservations": {
			deviceClassVersion: "v1beta2", resourceClaimVersion: "v1beta2",
		},
		"static mode on beta-only DRA": {
			deviceClassVersion: "v1beta2", resourceClaimVersion: "v1beta2", static: true, wantError: true,
		},
		"v1 DeviceClass with only beta ResourceClaims": {
			deviceClassVersion: "v1", resourceClaimVersion: "v1beta2", static: true, wantError: true,
		},
		"controller override enables reservations on beta-only DRA": {
			deviceClassVersion: "v1beta2", resourceClaimVersion: "v1beta2", featureGatesEnv: "ComputeDomainChannelReservations=true", wantError: true,
		},
		"AllAlpha enables reservations on beta-only DRA": {
			deviceClassVersion: "v1beta2", resourceClaimVersion: "v1beta2", featureGatesEnv: "AllAlpha=true", wantError: true,
		},
		"static mode with v1 ResourceClaims": {
			deviceClassVersion: "v1", resourceClaimVersion: "v1", static: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := newTestDRAState(t)
			claims := schema.GroupVersion{Group: "resource.k8s.io", Version: tc.resourceClaimVersion}
			mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{claims})
			mapper.Add(claims.WithKind("ResourceClaim"), meta.RESTScopeNamespace)
			s.client = fake.NewClientBuilder().WithRESTMapper(mapper).Build()

			catalog := NewInfoCatalog()
			catalog.Add(InfoTypeClusterInfo, testClusterInfo{
				draSupported: true,
				draResourceGVR: schema.GroupVersionResource{
					Group: "resource.k8s.io", Version: tc.deviceClassVersion, Resource: "deviceclasses",
				},
			})
			cr := sampleGPUCluster()
			driver := &cr.Spec.DRADriver
			driver.ComputeDomains.Enabled = new(true)
			if tc.static {
				driver.ComputeDomains.IMEX.DaemonLifecycle = "static"
				driver.FeatureGates["ComputeDomainDaemonSet"] = true
				driver.FeatureGates["ComputeDomainChannelReservations"] = true
			}
			if tc.featureGatesEnv != "" {
				driver.ComputeDomains.Controller.Env = []nvidiav1.EnvVar{
					{Name: "FEATURE_GATES", Value: tc.featureGatesEnv},
				}
			}
			objs, err := s.getManifestObjects(t.Context(), cr, catalog)
			if tc.wantError {
				require.ErrorContains(t, err, "ComputeDomainChannelReservations requires the cluster to serve resource.k8s.io/v1 ResourceClaims")
				require.Empty(t, objs)
				return
			}
			require.NoError(t, err)
			require.NotEmpty(t, objs)
		})
	}
}

func TestDRADriverIMEXOverrides(t *testing.T) {
	s := newTestDRAState(t)
	cr := sampleGPUCluster()
	cr.Spec.DRADriver.ComputeDomains.Enabled = new(true)
	cr.Spec.DRADriver.ComputeDomains.IMEX = nvidiav1alpha1.DRADriverIMEXSpec{
		HostSocketPath: "/custom/imex.sock",
		MaxChannels:    new(int32(64)),
		Config:         map[string]string{"IMEX_SERVER_PORT": "50000", "IMEX_NODE_DISCONNECTED_GRACE_TIME": "60"},
	}
	objs, err := s.getManifestObjects(context.Background(), cr, draSupportedCatalog())
	require.NoError(t, err)
	controllerEnv := envMap(findDeployment(t, objs).Spec.Template.Spec.Containers[0].Env)
	require.Equal(t, "64", controllerEnv["IMEX_MAX_CHANNELS"])
	require.Equal(t, "IMEX_NODE_DISCONNECTED_GRACE_TIME=60,IMEX_SERVER_PORT=50000", controllerEnv["IMEX_CONFIG_OVERRIDES"])
	pluginEnv := envMap(containerByName(t, findDaemonSet(t, objs), "compute-domains").Env)
	require.Equal(t, "/custom/imex.sock", pluginEnv["IMEX_HOST_SOCKET_PATH"])
	require.NotContains(t, controllerEnv, "IMEX_MODE")
	require.NotContains(t, pluginEnv, "IMEX_ISOLATION")
}

func TestDRADriverDisabledIMEXIgnoresConfiguration(t *testing.T) {
	s := newTestDRAState(t)
	cr := sampleGPUCluster()
	cr.Spec.DRADriver.ComputeDomains.Enabled = new(false)
	cr.Spec.DRADriver.ComputeDomains.IMEX.DaemonLifecycle = "static"
	objs, err := s.getManifestObjects(context.Background(), cr, draSupportedCatalog())
	require.NoError(t, err)
	require.Len(t, findDaemonSet(t, objs).Spec.Template.Spec.Containers, 1)
}
