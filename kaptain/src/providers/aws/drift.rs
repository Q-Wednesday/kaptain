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

//! Check EC2 machine properties, the launch role, the running AMI and networking.

mod network;

#[cfg(test)]
mod tests;

use kaptain_api::v1alpha1::{AWSNodeTemplate, NodeInstance};
use kube::ResourceExt;
use serde::Deserialize;

use super::AWSProvider;
use crate::labels::{
    LABEL_INSTANCE_CATEGORY, LABEL_INSTANCE_CPU, LABEL_INSTANCE_FAMILY, LABEL_INSTANCE_GENERATION,
    LABEL_INSTANCE_GPU_COUNT, LABEL_INSTANCE_GPU_MANUFACTURER, LABEL_INSTANCE_MEMORY,
    LABEL_INSTANCE_SIZE, LABEL_INSTANCE_TYPE,
};
use crate::providers::drift::{DriftProvider, DriftStatus};
use crate::providers::instance::NODE_TEMPLATE_SNAPSHOT;

// Read only the fields used for drift, independently of the rest of the stored spec.
#[derive(Deserialize)]
struct LaunchSettings<'a> {
    role: &'a str,
}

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
        let Some(template) = template else {
            return image_unresolved();
        };
        let launch = ni
            .annotations()
            .get(NODE_TEMPLATE_SNAPSHOT)
            .and_then(|raw| serde_json::from_str(raw).ok());
        let role = role_drift(launch.as_ref(), &template.spec.role);
        if matches!(role, DriftStatus::Changed(..)) {
            return role;
        }
        self.image_drift(ni, template)
            .await
            .merge(role)
            .merge(network::check(ni, template))
    }
}

fn role_drift(launch: Option<&LaunchSettings<'_>>, role: &str) -> DriftStatus {
    // An instance profile can be recreated without changing the IAM role.
    match launch {
        Some(old) if old.role.eq_ignore_ascii_case(role) => DriftStatus::Current,
        Some(old) if !old.role.is_empty() => DriftStatus::Changed(
            "RoleChanged",
            "The launch IAM role no longer matches the template".into(),
        ),
        _ => DriftStatus::Unknown(
            "RoleUnresolved",
            "Cannot verify the launch IAM role from the template snapshot".into(),
        ),
    }
}

impl AWSProvider {
    async fn image_drift(&self, ni: &NodeInstance, template: &AWSNodeTemplate) -> DriftStatus {
        let image = ni.status.as_ref().and_then(|s| s.image_id.as_deref());
        let machine = ni.labels().get(LABEL_INSTANCE_TYPE);
        let current = match (machine, image) {
            (Some(machine), Some(id)) if !id.is_empty() => self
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
            None => image_unresolved(),
        }
    }
}

fn image_unresolved() -> DriftStatus {
    DriftStatus::Unknown(
        "ImageUnresolved",
        "Cannot verify the running image against the current template".into(),
    )
}
