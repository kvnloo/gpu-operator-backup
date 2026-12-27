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

package dcgmexporter

import (
	"maps"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	gpuv1 "github.com/NVIDIA/gpu-operator/api/nvidia/v1"
)

const (
	PodLabelsEnvName         = "DCGM_EXPORTER_KUBERNETES_ENABLE_POD_LABELS"
	PodUIDEnvName            = "DCGM_EXPORTER_KUBERNETES_ENABLE_POD_UID"
	PodLabelAllowlistEnvName = "DCGM_EXPORTER_KUBERNETES_POD_LABEL_ALLOWLIST_REGEX"
	ConfigMapDataEnvName     = "DCGM_EXPORTER_CONFIGMAP_DATA"
	ConfigFileEnvName        = "DCGM_EXPORTER_CONFIG_FILE"
)

// MetadataEnv follows the order of the metadata switches in both DaemonSets
// before the user environment is applied.
func MetadataEnv(spec *gpuv1.DCGMExporterSpec) []corev1.EnvVar {
	env := []corev1.EnvVar{{Name: "DCGM_EXPORTER_KUBERNETES", Value: "true"}}
	if spec.IsPodLabelsEnabled() {
		env = append(env, corev1.EnvVar{Name: PodLabelsEnvName, Value: "true"})
	}
	if spec.IsPodUIDEnabled() {
		env = append(env, corev1.EnvVar{Name: PodUIDEnvName, Value: "true"})
	}
	return env
}

// Overrides holds effective exporter options keyed by environment variable.
type Overrides map[string]string

// ParseOverrides expands direct references in container order. CLI flags take
// precedence, but their references still use the original environment.
func ParseOverrides(env []corev1.EnvVar, args []string) Overrides {
	values := make(Overrides, len(env))
	for _, v := range env {
		values[v.Name] = expand(v.Value, values)
	}

	flags := make(Overrides)
	for i := 0; i < len(args); i++ {
		if args[i] == "--" {
			break
		}
		flag, value, assigned := strings.Cut(args[i], "=")
		var name string
		switch flag {
		case "--kubernetes-enable-pod-labels", "-kubernetes-enable-pod-labels":
			name = PodLabelsEnvName
		case "--kubernetes-enable-pod-uid", "-kubernetes-enable-pod-uid":
			name = PodUIDEnvName
		case "--config-file", "-config-file":
			name = ConfigFileEnvName
		case "--configmap-data", "-configmap-data", "-m", "--m":
			name = ConfigMapDataEnvName
		case "--kubernetes-pod-label-allowlist-regex", "-kubernetes-pod-label-allowlist-regex":
			name = PodLabelAllowlistEnvName
		default:
			continue
		}

		if !assigned {
			switch name {
			case PodLabelsEnvName, PodUIDEnvName:
				value = "true"
			default:
				if i+1 == len(args) {
					continue
				}
				i++
				value = args[i]
			}
		}
		flags[name] = expand(value, values)
	}
	maps.Copy(values, flags)
	return values
}

func expand(value string, values Overrides) string {
	if strings.HasPrefix(value, "$(") && strings.HasSuffix(value, ")") {
		if expanded, ok := values[value[2:len(value)-1]]; ok {
			return expanded
		}
	}
	return value
}

// PodLabelAllowlist supplies the legacy default only when it cannot
// override a user filter. Even an empty explicit filter must not become .*.
func (o Overrides) PodLabelAllowlist(spec *gpuv1.DCGMExporterSpec) []string {
	if len(spec.PodLabelAllowlistRegex) > 0 {
		return spec.PodLabelAllowlistRegex
	}
	if _, explicit := o[PodLabelAllowlistEnvName]; explicit || o[ConfigFileEnvName] != "" {
		return nil
	}

	enabled, err := strconv.ParseBool(o[PodLabelsEnvName])
	if err != nil {
		enabled = spec.IsPodLabelsEnabled()
	}
	if enabled {
		return []string{".*"}
	}
	return nil
}
