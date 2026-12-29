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

use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use serde_json::json;

use super::*;
use crate::providers::aws::disk::AL2023_KUBELET_DEVICE;
use crate::providers::aws::drift_fixture;
use crate::providers::drift::DriftStatus::{Changed, Current, Unknown};
use crate::providers::instance::InstanceProvider;

pub(super) fn instance() -> NodeInstance {
    serde_json::from_value(json!({
        "metadata": {"generation": 1, "labels": {LABEL_INSTANCE_TYPE: "m5.large"}},
        "spec": {"templateRef": {"group": "aws.kaptain.sh", "kind": "AWSNodeTemplate", "name": "default"}, "requirements": []},
        "status": {"imageID": "ami-test"}
    }))
    .unwrap()
}

fn save_snapshot(ni: &mut NodeInstance, template: &AWSNodeTemplate) {
    ni.annotations_mut().insert(
        NODE_TEMPLATE_SNAPSHOT.into(),
        AWSProvider::template_snapshot(template),
    );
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
async fn drift_ignores_unrelated_snapshot_fields_and_preserves_confirmed_image_drift() {
    let mut ni = instance();
    let (provider, template) = drift_fixture(&mut ni);
    let mut snapshot = json!(template.spec);
    snapshot["amiFamily"] = "legacy".into();
    ni.annotations_mut()
        .insert(NODE_TEMPLATE_SNAPSHOT.into(), snapshot.to_string());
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

#[tokio::test]
async fn incompatible_snapshot_fields_do_not_mask_other_changes() {
    let mut ni = instance();
    let (provider, template) = drift_fixture(&mut ni);
    let mut changed = template.clone();
    changed.spec.kubelet = None;
    changed.spec.block_device_mappings.clear();
    for (field, invalid, reason, confirmed) in [
        (
            "userData",
            json!("bad digest"),
            "UserDataUnresolved",
            "KubeletChanged",
        ),
        (
            "kubelet",
            json!({"maxPods": "bad"}),
            "KubeletUnresolved",
            "BlockDeviceMappingsChanged",
        ),
        (
            "blockDeviceMappings",
            json!("bad"),
            "BlockDeviceMappingsUnresolved",
            "KubeletChanged",
        ),
    ] {
        let mut snapshot = json!(template.spec);
        snapshot[field] = invalid;
        ni.annotations_mut()
            .insert(NODE_TEMPLATE_SNAPSHOT.into(), snapshot.to_string());
        assert!(matches!(
            provider.template_drift(&ni, Some(&template)).await,
            Unknown(actual, _) if actual == reason
        ));
        assert!(matches!(
            provider.template_drift(&ni, Some(&changed)).await,
            Changed(actual, _) if actual == confirmed
        ));
    }
}

#[tokio::test]
async fn launch_changes_take_priority_over_unresolved_candidates_and_clear_on_rollback() {
    let mut ni = instance();
    let (provider, template) = drift_fixture(&mut ni);
    let mut changed = template.clone();
    changed.spec.user_data = Some("echo hello".into());
    changed.spec.kubelet = None;
    changed.spec.block_device_mappings.clear();
    changed.status.as_mut().unwrap().subnets[0].id = "subnet-b".into();
    assert!(matches!(
        provider.template_drift(&ni, Some(&changed)).await,
        Changed("SubnetChanged", _)
    ));
    changed.metadata.generation = Some(2);
    assert!(matches!(
        provider.template_drift(&ni, Some(&changed)).await,
        Changed("UserDataChanged", _)
    ));
    changed.spec.user_data = None;
    assert!(matches!(
        provider.template_drift(&ni, Some(&changed)).await,
        Changed("KubeletChanged", _)
    ));

    changed.spec.kubelet = template.spec.kubelet.clone();
    assert!(matches!(
        provider.template_drift(&ni, Some(&changed)).await,
        Changed("BlockDeviceMappingsChanged", _)
    ));
    changed.spec.block_device_mappings = template.spec.block_device_mappings.clone();
    assert!(matches!(
        provider.template_drift(&ni, Some(&changed)).await,
        Unknown("ImageUnresolved", _)
    ));
    assert_eq!(provider.template_drift(&ni, Some(&template)).await, Current);
}

#[tokio::test]
async fn user_data_compares_the_saved_digest_and_treats_an_empty_script_as_absent() {
    let mut ni = instance();
    let (provider, mut template) = drift_fixture(&mut ni);
    template.spec.user_data = Some(String::new());
    assert_eq!(provider.template_drift(&ni, Some(&template)).await, Current);

    template.spec.user_data = Some("echo hello".into());
    save_snapshot(&mut ni, &template);
    assert_eq!(provider.template_drift(&ni, Some(&template)).await, Current);
    for replacement in [Some("echo changed".into()), None] {
        template.spec.user_data = replacement;
        assert!(matches!(
            provider.template_drift(&ni, Some(&template)).await,
            Changed("UserDataChanged", _)
        ));
    }
}

#[tokio::test]
async fn kubelet_uses_the_instance_type_default_only_for_omitted_max_pods() {
    let mut ni = instance();
    let (provider, mut template) = drift_fixture(&mut ni);
    let explicit = template.spec.kubelet.take();
    // The snapshot's 58 pods match m5.xlarge, but m5.large defaults to 29.
    assert!(matches!(
        provider.template_drift(&ni, Some(&template)).await,
        Changed("KubeletChanged", _)
    ));
    ni.labels_mut()
        .insert(LABEL_INSTANCE_TYPE.into(), "m5.xlarge".into());
    assert_eq!(provider.template_drift(&ni, Some(&template)).await, Current);
    save_snapshot(&mut ni, &template);
    template.spec.kubelet = explicit;
    assert_eq!(provider.template_drift(&ni, Some(&template)).await, Current);
}

#[tokio::test]
async fn disk_defaults_and_order_are_ignored_but_size_expressions_are_literal() {
    let mut ni = instance();
    let (provider, mut template) = drift_fixture(&mut ni);
    template.spec.block_device_mappings = serde_json::from_value(json!([
        {"deviceName": "/dev/xvdf", "ebs": {"volumeSizeGiB": "$VCPU * 10"}}
    ]))
    .unwrap();
    save_snapshot(&mut ni, &template);
    template.spec.block_device_mappings = serde_json::from_value(json!([
        {"deviceName": AL2023_KUBELET_DEVICE, "rootVolume": true,
         "ebs": {"volumeSizeGiB": 20, "encrypted": true, "deleteOnTermination": true}},
        {"deviceName": "/dev/xvdf",
         "ebs": {"volumeSizeGiB": "$VCPU * 10", "iops": 3000, "throughput": 125}}
    ]))
    .unwrap();
    assert_eq!(provider.template_drift(&ni, Some(&template)).await, Current);

    ni.labels_mut().remove(LABEL_INSTANCE_TYPE);
    for size in [
        IntOrString::String("10 * $VCPU".into()),
        IntOrString::Int(20),
    ] {
        template.spec.block_device_mappings[1].ebs.volume_size_gib = Some(size);
        assert!(matches!(
            provider.template_drift(&ni, Some(&template)).await,
            Changed("BlockDeviceMappingsChanged", _)
        ));
    }
}
