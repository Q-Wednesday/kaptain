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

//! Check EC2 machine properties and the running AMI against the current template.

use kaptain_api::v1alpha1::{AWSNodeTemplate, NodeInstance};
use kube::ResourceExt;

use super::AWSProvider;
use crate::labels::{
    LABEL_INSTANCE_CATEGORY, LABEL_INSTANCE_CPU, LABEL_INSTANCE_FAMILY, LABEL_INSTANCE_GENERATION,
    LABEL_INSTANCE_GPU_COUNT, LABEL_INSTANCE_GPU_MANUFACTURER, LABEL_INSTANCE_MEMORY,
    LABEL_INSTANCE_SIZE, LABEL_INSTANCE_TYPE,
};
use crate::providers::drift::{DriftProvider, DriftStatus};

impl DriftProvider for AWSProvider {
    fn is_machine_label(key: &str) -> bool {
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

    async fn template_drift(
        &self,
        ni: &NodeInstance,
        template: Option<&AWSNodeTemplate>,
    ) -> DriftStatus {
        let image = ni.status.as_ref().and_then(|s| s.image_id.as_deref());
        let machine = ni.labels().get(LABEL_INSTANCE_TYPE);
        let current = match (template, machine, image) {
            (Some(template), Some(machine), Some(id)) if !id.is_empty() => self
                .instance_types
                .read()
                .await
                .image_matches(template, machine, id),
            _ => None,
        };
        match current {
            Some(true) => DriftStatus::Current,
            Some(false) => DriftStatus::Changed(
                "ImageChanged",
                "The running image no longer matches the template for this instance type".into(),
            ),
            None => DriftStatus::Unknown(
                "ImageUnresolved",
                "Cannot verify the running image against the current template".into(),
            ),
        }
    }
}
