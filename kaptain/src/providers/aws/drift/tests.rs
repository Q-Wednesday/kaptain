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

use serde_json::json;

use super::*;
use crate::providers::aws::drift_fixture;
use crate::providers::drift::DriftStatus::{Changed, Current, Unknown};

pub(super) fn instance() -> NodeInstance {
    serde_json::from_value(json!({
        "metadata": {"generation": 1, "labels": {LABEL_INSTANCE_TYPE: "m5.large"}},
        "spec": {"templateRef": {"kind": "AWSNodeTemplate", "name": "default"}, "requirements": []},
        "status": {"imageID": "ami-test"}
    }))
    .unwrap()
}

#[tokio::test]
async fn drift_compares_the_launch_role_even_when_the_image_is_unresolved() {
    let mut ni = instance();
    let (provider, mut template) = drift_fixture(&mut ni);
    let mut changed = template.clone();
    changed.spec.role = "replacement-role".into();
    changed.metadata.generation = Some(2);
    assert!(matches!(
        provider.template_drift(&ni, Some(&changed)).await,
        Changed("RoleChanged", _)
    ));

    template.spec.role.make_ascii_uppercase();
    template.status.as_mut().unwrap().instance_profile = Some("replacement-profile".into());
    assert_eq!(provider.template_drift(&ni, Some(&template)).await, Current);
}

#[tokio::test]
async fn drift_reads_only_the_launch_role_and_preserves_confirmed_image_drift() {
    let mut ni = instance();
    let (provider, template) = drift_fixture(&mut ni);
    ni.annotations_mut().insert(
        NODE_TEMPLATE_SNAPSHOT.into(),
        json!({"role": template.spec.role, "amiFamily": "legacy"}).to_string(),
    );
    assert_eq!(provider.template_drift(&ni, Some(&template)).await, Current);

    ni.annotations_mut().remove(NODE_TEMPLATE_SNAPSHOT);
    assert!(matches!(
        provider.template_drift(&ni, Some(&template)).await,
        Unknown("RoleUnresolved", _)
    ));
    ni.status.as_mut().unwrap().image_id = Some("ami-old".into());
    assert!(matches!(
        provider.template_drift(&ni, Some(&template)).await,
        Changed("ImageChanged", _)
    ));
}
