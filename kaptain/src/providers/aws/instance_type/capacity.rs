// Copyright 2026 The Kaptain Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Predict kubelet capacity before DaemonSet and workload requests.

use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use kaptain_api::aws::v1alpha1::AWSNodeTemplateSpec;
use kaptain_api::aws::v1alpha1::node_template::AMIFamily;

use super::{InstanceSpec, InstanceTypeCatalog};
use crate::labels::ARCH_ARM64;
use crate::model::instance_type::{Capacity, InstanceResources};
use crate::model::resources::{
    Allocatable, RESOURCE_CPU, RESOURCE_EPHEMERAL_STORAGE, RESOURCE_MEMORY, RESOURCE_PODS,
    normalized_cpu,
};

const GIB: i64 = 1 << 30;
const BASIS_POINTS_PER_UNIT: i128 = 10_000;
const GRAVITON_CMA_MIB: i64 = 64;
const EVICTION_MEMORY_MIB: i64 = 100;

impl InstanceTypeCatalog {
    pub(in crate::providers::aws) fn default_max_pods(&self, machine: &str) -> Option<u32> {
        self.types.get(machine)?.eni_pods()?.try_into().ok()
    }
}

impl InstanceSpec {
    pub(super) fn resources(
        &self,
        template: &AWSNodeTemplateSpec,
        arch: &str,
        storage_gib: Option<i64>,
        vm_memory_overhead_bps: u16,
        cpu_baseline: Option<f64>,
    ) -> Option<InstanceResources> {
        let eni_pods = self.eni_pods();
        let pods = template
            .kubelet
            .as_ref()
            .and_then(|k| k.max_pods)
            .map(i64::from)
            .or(eni_pods)?;
        let reservation_pods = match template.ami_family {
            AMIFamily::Bottlerocket => pods,
            AMIFamily::AL2023 => eni_pods.unwrap_or(pods),
        };
        let memory = self.memory_mib
            - if arch == ARCH_ARM64 {
                GRAVITON_CMA_MIB
            } else {
                0
            };
        // Round usable memory down to a whole MiB before kubelet reservations.
        let usable_bps = BASIS_POINTS_PER_UNIT - i128::from(vm_memory_overhead_bps);
        let memory = (i128::from(memory) * usable_bps / BASIS_POINTS_PER_UNIT) as i64;
        let kube_memory = 255 + 11 * reservation_pods;
        let alloc_memory = memory - kube_memory - EVICTION_MEMORY_MIB;
        if alloc_memory <= 0 || pods == 0 {
            return None;
        }

        let mut capacity = Capacity::new(self.vcpus, memory);
        let resources = &mut capacity.resources;
        resources.insert(RESOURCE_PODS.into(), Quantity(pods.to_string()));
        let physical_cpu = i64::from(self.vcpus) * 1000 - reserved_cpu(self.vcpus);
        let (cpu, cpu_ratio) = if let Some(baseline) = cpu_baseline {
            let (cpu, ratio) = normalized_cpu(physical_cpu, self.cpu_performance_ratio?, baseline)?;
            (cpu, Some(ratio))
        } else {
            (physical_cpu, None)
        };
        let mut allocatable = Allocatable::from([
            (RESOURCE_CPU.into(), cpu),
            (RESOURCE_MEMORY.into(), alloc_memory.checked_mul(1 << 20)?),
            (RESOURCE_PODS.into(), pods),
        ]);
        for (key, count) in &self.gpus {
            resources.insert((*key).into(), Quantity(count.to_string()));
            allocatable.insert((*key).into(), i64::from(*count));
        }
        if let Some(size) = storage_gib {
            // Reserve 1 GiB for kubelet and 10% for nodefs eviction.
            let available = (size * GIB * 9 / 10 - GIB).max(0);
            resources.insert(
                RESOURCE_EPHEMERAL_STORAGE.into(),
                Quantity(format!("{size}Gi")),
            );
            allocatable.insert(RESOURCE_EPHEMERAL_STORAGE.into(), available);
        }
        Some(InstanceResources {
            capacity,
            allocatable,
            cpu_ratio,
        })
    }

    fn eni_pods(&self) -> Option<i64> {
        let enis = i64::from(self.max_enis.filter(|&n| n > 0)?);
        let ips = i64::from(self.ipv4_per_eni.filter(|&n| n > 0)?);
        Some(enis * (ips - 1) + 2)
    }
}

// EKS reserves 6%, 1%, 0.5%, then 0.25% of successive CPU ranges, in millicores.
fn reserved_cpu(vcpus: i32) -> i64 {
    let cores = i64::from(vcpus);
    60 + (cores - 1).min(1) * 10 + (cores - 2).clamp(0, 2) * 5 + (cores - 4).max(0) * 5 / 2
}
