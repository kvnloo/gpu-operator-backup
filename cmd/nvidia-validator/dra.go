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
	"fmt"

	"github.com/NVIDIA/go-nvlib/pkg/nvpci"
	log "github.com/sirupsen/logrus"
)

const draGPUComponent = "dra-gpu"

// DRAGPU validates the GPUs that the DRA driver injects into the validator pod.
type DRAGPU struct {
	nvpci      nvpci.Interface
	runCommand func(command string, args []string, silent bool) error
}

// validate passes when 'nvidia-smi -L' lists the GPUs. If it fails, validate
// passes only when every NVIDIA GPU on the node is bound to a VFIO driver.
// In that case 'nvidia-smi --version' must succeed to show that the injected
// driver libraries work.
func (d *DRAGPU) validate() error {
	log.Info("Running 'nvidia-smi -L'")
	listErr := d.runCommand("nvidia-smi", []string{"-L"}, false)
	if listErr == nil {
		return nil
	}
	log.Infof("'nvidia-smi -L' failed (%v). This is expected if all GPUs are bound to a VFIO driver. Checking the GPU drivers", listErr)

	gpus, err := d.nvpci.GetGPUs()
	if err != nil {
		return fmt.Errorf("'nvidia-smi -L' failed (%w) and NVIDIA PCI devices could not be listed: %w", listErr, err)
	}
	if err := checkAllBoundToVFIO(gpus); err != nil {
		return fmt.Errorf("'nvidia-smi -L' failed (%w) and not all GPUs are bound to a VFIO driver: %w", listErr, err)
	}

	log.Info("All GPUs are bound to a VFIO driver. Running 'nvidia-smi --version' to check the driver libraries")
	if err := d.runCommand("nvidia-smi", []string{"--version"}, false); err != nil {
		return fmt.Errorf("error running 'nvidia-smi --version': %w", err)
	}
	log.Info("DRA GPU validation passed: all GPUs are bound to a VFIO driver")
	return nil
}

func checkAllBoundToVFIO(gpus []*nvpci.NvidiaPCIDevice) error {
	if len(gpus) == 0 {
		return fmt.Errorf("no NVIDIA GPUs found")
	}
	for _, gpu := range gpus {
		if gpu.Driver == "" {
			return fmt.Errorf("GPU %s has no driver", gpu.Address)
		}
		if !isVFIODriver(gpu.Driver) {
			return fmt.Errorf("GPU %s uses driver %q", gpu.Address, gpu.Driver)
		}
	}
	return nil
}
