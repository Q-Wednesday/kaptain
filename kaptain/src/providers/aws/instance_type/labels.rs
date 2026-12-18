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

use k8s_openapi::api::core::v1::NodeSelectorRequirement;

use super::InstanceSpec;
use crate::labels::{
    LABEL_ARCH, LABEL_INSTANCE_CATEGORY, LABEL_INSTANCE_CPU, LABEL_INSTANCE_FAMILY,
    LABEL_INSTANCE_GENERATION, LABEL_INSTANCE_GPU_COUNT, LABEL_INSTANCE_GPU_MANUFACTURER,
    LABEL_INSTANCE_MEMORY, LABEL_INSTANCE_SIZE, LABEL_INSTANCE_TYPE, LABEL_OS, LABEL_REGION,
};
use crate::providers::instance_type::{RESOURCE_AMD_GPU, RESOURCE_NVIDIA_GPU};

impl InstanceSpec {
    pub(super) fn labels(&self, name: &str, region: &str, arch: &str) -> BTreeMap<String, String> {
        let mut labels = BTreeMap::from([
            (LABEL_INSTANCE_TYPE.into(), name.into()),
            (LABEL_REGION.into(), region.into()),
            (LABEL_OS.into(), "linux".into()),
            (LABEL_ARCH.into(), arch.into()),
            (LABEL_INSTANCE_CPU.into(), self.vcpus.to_string()),
            (LABEL_INSTANCE_MEMORY.into(), self.memory_mib.to_string()),
        ]);
        if !self.gpus.is_empty() {
            labels.insert(
                LABEL_INSTANCE_GPU_COUNT.into(),
                self.gpus.values().sum::<i32>().to_string(),
            );
        }
        for (resource, manufacturer) in [(RESOURCE_NVIDIA_GPU, "nvidia"), (RESOURCE_AMD_GPU, "amd")]
        {
            if self.gpus.contains_key(resource) {
                labels.insert(LABEL_INSTANCE_GPU_MANUFACTURER.into(), manufacturer.into());
            }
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

pub(super) fn matches(labels: &BTreeMap<String, String>, req: &NodeSelectorRequirement) -> bool {
    let value = labels.get(&req.key);
    let values = req.values.as_deref().unwrap_or_default();
    match req.operator.as_str() {
        "In" => value.is_some_and(|v| values.contains(v)),
        "NotIn" => value.is_none_or(|v| !values.contains(v)),
        "Exists" => value.is_some(),
        "DoesNotExist" => value.is_none(),
        "Gt" | "Lt" => {
            let (Some(actual), [limit]) = (value, values) else {
                return false;
            };
            let (Ok(a), Ok(b)) = (actual.parse::<i64>(), limit.parse::<i64>()) else {
                return false;
            };
            if req.operator == "Gt" { a > b } else { a < b }
        }
        _ => false,
    }
}
