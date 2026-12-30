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

//! Properties that hold across all zones and purchase options for a machine.

use std::collections::BTreeMap;

use kaptain_api::aws::v1alpha1::node_template::AMI;

use super::{InstanceSpec, InstanceTypeCatalog};
use crate::labels::{
    LABEL_ARCH, LABEL_INSTANCE_CPU, LABEL_INSTANCE_GPU_COUNT, LABEL_INSTANCE_GPU_MANUFACTURER,
    LABEL_INSTANCE_MEMORY, LABEL_INSTANCE_TYPE, LABEL_OS, LABEL_REGION,
};
use crate::model::requirements::matches_selector;
use crate::model::resources::{RESOURCE_AMD_GPU, RESOURCE_NVIDIA_GPU};

const LABEL_INSTANCE_FAMILY: &str = "aws.kaptain.sh/instance-family";
const LABEL_INSTANCE_SIZE: &str = "aws.kaptain.sh/instance-size";
const LABEL_INSTANCE_CATEGORY: &str = "aws.kaptain.sh/instance-category";
const LABEL_INSTANCE_GENERATION: &str = "aws.kaptain.sh/instance-generation";

impl InstanceTypeCatalog {
    pub(in crate::providers::aws) fn is_machine_label(key: &str) -> bool {
        matches!(
            key,
            LABEL_INSTANCE_CPU
                | LABEL_INSTANCE_MEMORY
                | LABEL_INSTANCE_GPU_COUNT
                | LABEL_INSTANCE_GPU_MANUFACTURER
                | LABEL_INSTANCE_FAMILY
                | LABEL_INSTANCE_SIZE
                | LABEL_INSTANCE_CATEGORY
                | LABEL_INSTANCE_GENERATION
        )
    }

    pub(crate) fn registration_labels(&self, name: &str) -> Option<BTreeMap<String, String>> {
        Some(self.types.get(name)?.machine_labels(name))
    }
}

impl InstanceSpec {
    pub(super) fn matches_ami(&self, ami: &AMI, arch: &str) -> bool {
        // Resolved AMIs currently constrain only architecture and GPU drivers.
        ami.requirements.iter().all(|req| match req.key.as_str() {
            LABEL_ARCH => matches_selector(req, Some(arch)),
            LABEL_INSTANCE_GPU_COUNT => matches_selector(req, self.gpu_count_label().as_deref()),
            LABEL_INSTANCE_GPU_MANUFACTURER => matches_selector(req, self.gpu_manufacturer()),
            _ => false,
        })
    }

    fn gpu_count_label(&self) -> Option<String> {
        (!self.gpus.is_empty()).then(|| self.gpus.values().sum::<i32>().to_string())
    }

    fn gpu_manufacturer(&self) -> Option<&'static str> {
        if self.gpus.contains_key(RESOURCE_AMD_GPU) {
            Some("amd")
        } else if self.gpus.contains_key(RESOURCE_NVIDIA_GPU) {
            Some("nvidia")
        } else {
            None
        }
    }

    pub(super) fn labels(&self, name: &str, region: &str, arch: &str) -> BTreeMap<String, String> {
        let mut labels = self.machine_labels(name);
        labels.extend([
            (LABEL_INSTANCE_TYPE.into(), name.into()),
            (LABEL_REGION.into(), region.into()),
            (LABEL_OS.into(), "linux".into()),
            (LABEL_ARCH.into(), arch.into()),
        ]);
        labels
    }

    fn machine_labels(&self, name: &str) -> BTreeMap<String, String> {
        let mut labels = BTreeMap::from([
            (LABEL_INSTANCE_CPU.into(), self.vcpus.to_string()),
            (LABEL_INSTANCE_MEMORY.into(), self.memory_mib.to_string()),
        ]);
        if let Some(count) = self.gpu_count_label() {
            labels.insert(LABEL_INSTANCE_GPU_COUNT.into(), count);
        }
        if let Some(manufacturer) = self.gpu_manufacturer() {
            labels.insert(LABEL_INSTANCE_GPU_MANUFACTURER.into(), manufacturer.into());
        }
        if let Some((family, size)) = name.split_once('.') {
            labels.insert(LABEL_INSTANCE_FAMILY.into(), family.into());
            labels.insert(LABEL_INSTANCE_SIZE.into(), size.into());
            // c7i-flex.large -> category c, generation 7.
            let suffix = family.trim_start_matches(|c: char| c.is_ascii_alphabetic());
            let category = &family[..family.len() - suffix.len()];
            let generation = suffix
                .split(|c: char| !c.is_ascii_digit())
                .next()
                .unwrap_or_default();
            if !category.is_empty() && !generation.is_empty() {
                labels.insert(LABEL_INSTANCE_CATEGORY.into(), category.into());
                labels.insert(LABEL_INSTANCE_GENERATION.into(), generation.into());
            }
        }
        labels
    }
}
