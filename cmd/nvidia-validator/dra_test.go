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

package main

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/NVIDIA/go-nvlib/pkg/nvpci"
	"github.com/stretchr/testify/require"
)

func TestDRAGPUValidate(t *testing.T) {
	errNoGPUs := errors.New("exit status 6")

	gpusWithDrivers := func(drivers ...string) func() ([]*nvpci.NvidiaPCIDevice, error) {
		return func() ([]*nvpci.NvidiaPCIDevice, error) {
			var gpus []*nvpci.NvidiaPCIDevice
			for i, d := range drivers {
				gpus = append(gpus, &nvpci.NvidiaPCIDevice{Address: fmt.Sprintf("0000:0%d:00.0", i), Driver: d})
			}
			return gpus, nil
		}
	}

	tests := map[string]struct {
		listErr     error
		versionErr  error
		getGPUs     func() ([]*nvpci.NvidiaPCIDevice, error)
		wantErr     string
		wantCommand []string
	}{
		"nvidia-smi lists GPUs": {
			wantCommand: []string{"-L"},
		},
		"all GPUs bound to vfio-pci": {
			listErr:     errNoGPUs,
			getGPUs:     gpusWithDrivers("vfio-pci", "vfio-pci"),
			wantCommand: []string{"-L", "--version"},
		},
		"all GPUs bound to nvgrace_gpu_vfio_pci": {
			listErr:     errNoGPUs,
			getGPUs:     gpusWithDrivers("nvgrace_gpu_vfio_pci"),
			wantCommand: []string{"-L", "--version"},
		},
		"one GPU bound to nvidia": {
			listErr:     errNoGPUs,
			getGPUs:     gpusWithDrivers("vfio-pci", "nvidia"),
			wantErr:     `'nvidia-smi -L' failed (exit status 6) and not all GPUs are bound to a VFIO driver: GPU 0000:01:00.0 uses driver "nvidia"`,
			wantCommand: []string{"-L"},
		},
		"one GPU without a driver": {
			listErr:     errNoGPUs,
			getGPUs:     gpusWithDrivers("vfio-pci", ""),
			wantErr:     "not all GPUs are bound to a VFIO driver: GPU 0000:01:00.0 has no driver",
			wantCommand: []string{"-L"},
		},
		"no GPUs": {
			listErr:     errNoGPUs,
			getGPUs:     gpusWithDrivers(),
			wantErr:     "not all GPUs are bound to a VFIO driver: no NVIDIA GPUs found",
			wantCommand: []string{"-L"},
		},
		"error listing PCI devices": {
			listErr: errNoGPUs,
			getGPUs: func() ([]*nvpci.NvidiaPCIDevice, error) {
				return nil, errors.New("sysfs not readable")
			},
			wantErr:     "'nvidia-smi -L' failed (exit status 6) and NVIDIA PCI devices could not be listed: sysfs not readable",
			wantCommand: []string{"-L"},
		},
		"nvidia-smi --version fails": {
			listErr:     errNoGPUs,
			versionErr:  errors.New("exit status 9"),
			getGPUs:     gpusWithDrivers("vfio-pci"),
			wantErr:     "error running 'nvidia-smi --version': exit status 9",
			wantCommand: []string{"-L", "--version"},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			var commands []string
			d := &DRAGPU{
				nvpci: &nvpci.InterfaceMock{GetGPUsFunc: tc.getGPUs},
				runCommand: func(command string, args []string, _ bool) error {
					require.Equal(t, "nvidia-smi", command)
					commands = append(commands, strings.Join(args, " "))
					if args[0] == "-L" {
						return tc.listErr
					}
					return tc.versionErr
				},
			}

			err := d.validate()
			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErr)
			}
			require.Equal(t, tc.wantCommand, commands)
		})
	}
}
