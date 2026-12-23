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

//! Report drift independently of readiness and disruption budgets.

use futures_util::FutureExt;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, Time};
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::{NodeInstance, NodePool};
use kube::{Resource, ResourceExt};

use super::Controller;
use crate::controllers::conditions::{
    DRIFTED, IMAGE_CHANGED, IMAGE_UNRESOLVED, NO_DRIFT_DETECTED, NODE_POOL_UNAVAILABLE,
    STATUS_FALSE, STATUS_TRUE, STATUS_UNKNOWN, TEMPLATE_REF_CHANGED, set_condition,
};
use crate::labels::LABEL_INSTANCE_TYPE;
use crate::providers::instance::{ImageStatus, InstanceProvider};

impl<P: InstanceProvider> Controller<P> {
    pub(super) async fn image_status(&self, ni: &NodeInstance) -> ImageStatus {
        let image = ni.status.as_ref().and_then(|s| s.image_id.as_deref());
        let machine = ni.labels().get(LABEL_INSTANCE_TYPE);
        let (Some(image), Some(machine)) = (image.filter(|id| !id.is_empty()), machine) else {
            return ImageStatus::Unknown;
        };
        // A cold template cache must not delay the first Ready update.
        let Some(Ok(template)) = self.template(ni).now_or_never() else {
            return ImageStatus::Unknown;
        };
        if template.meta().deletion_timestamp.is_some() {
            return ImageStatus::Unknown;
        }
        self.provider.image_status(&template, machine, image).await
    }
}

pub(super) async fn update(
    ni: &NodeInstance,
    pool: Option<&NodePool>,
    image: impl Future<Output = ImageStatus>,
    conditions: &mut Vec<Condition>,
) {
    let original = &ni.spec.template_ref;
    let (state, reason, message) = match pool.map(|p| &p.spec.template_ref) {
        None => (
            STATUS_UNKNOWN,
            NODE_POOL_UNAVAILABLE,
            "Cannot resolve the owning NodePool".into(),
        ),
        Some(current) if current != original => (
            STATUS_TRUE,
            TEMPLATE_REF_CHANGED,
            format!(
                "NodePool templateRef changed from {}/{} to {}/{}",
                original.kind, original.name, current.kind, current.name
            ),
        ),
        Some(_) => image_condition(image.await),
    };
    set_condition(
        conditions,
        DRIFTED,
        state,
        reason,
        message,
        ni.metadata.generation.unwrap_or_default(),
        &Time(Timestamp::now()),
    );
}

fn image_condition(image: ImageStatus) -> (&'static str, &'static str, String) {
    match image {
        ImageStatus::Current => (STATUS_FALSE, NO_DRIFT_DETECTED, String::new()),
        ImageStatus::Changed => (
            STATUS_TRUE,
            IMAGE_CHANGED,
            "The running image no longer matches the template for this instance type".into(),
        ),
        ImageStatus::Unknown => (
            STATUS_UNKNOWN,
            IMAGE_UNRESOLVED,
            "Cannot verify the running image against the current template".into(),
        ),
    }
}
