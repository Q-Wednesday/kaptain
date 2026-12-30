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

use std::cell::Cell;

use aws_sdk_ec2::types::{BlockDeviceMapping as ImageDevice, EbsBlockDevice, Image};
use aws_sdk_eks::types::{Certificate, Cluster as EKSCluster, KubernetesNetworkConfigResponse};
use base64::engine::general_purpose::STANDARD;
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use kaptain_api::core::v1alpha1::node_pool::{Requirement, RequirementOperator};
use serde_json::json;

use super::super::disk::AL2023_KUBELET_DEVICE;
use super::super::instance_type::tests::{launch_catalog, provider};
use super::*;
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_INSTANCE_TYPE, LABEL_ZONE};
use crate::model::resources::RESOURCE_CPU;

fn cluster() -> Cluster {
    let eks = EKSCluster::builder()
        .name("demo")
        .endpoint("https://example.invalid")
        .certificate_authority(Certificate::builder().data("Q0E=").build())
        .kubernetes_network_config(
            KubernetesNetworkConfigResponse::builder()
                .service_ipv4_cidr("10.100.0.0/16")
                .build(),
        )
        .build();
    Cluster::from_eks(&eks).unwrap()
}

fn instance() -> NodeInstance {
    instance_for(
        &["c5.large", "m5.large", "m5.xlarge"],
        &["us-east-1a"],
        CapacityType::OnDemand,
    )
}

fn instance_for(types: &[&str], zones: &[&str], capacity: CapacityType) -> NodeInstance {
    serde_json::from_value(json!({
        "metadata": {"name": "private-ni", "uid": "ni-uid", "labels": {
            "example.com/team": "platform", "kaptain.sh/nodepool": "workers",
            "kubernetes.io/arch": "amd64"
        }},
        "spec": {
            "templateRef": {"group":"aws.kaptain.sh","kind":"AWSNodeTemplate","name":"aws-default"},
            "requirements": [
                {"key":LABEL_INSTANCE_TYPE,"operator":"In","values":types},
                {"key":LABEL_ZONE,"operator":"In","values":zones},
                {"key":LABEL_CAPACITY_TYPE,"operator":"In","values":[capacity.as_str()]}
            ],
            "taints": [{"key":"dedicated","value":"ci","effect":"NoSchedule"}],
            "startupTaints": [{"key":"init","effect":"NoExecute"}]
        }
    }))
    .unwrap()
}

fn template() -> AWSNodeTemplate {
    let mut t: AWSNodeTemplate = serde_saphyr::from_str(sample!("awsnodetemplate.yaml")).unwrap();
    t.metadata.uid = Some("owner".into());
    t.metadata.generation = Some(4);
    t.spec.kubelet = None;
    t.status = Some(serde_json::from_value(json!({
        "instanceProfile": "profile",
        "securityGroups": [{"id":"sg-b","name":"b"},{"id":"sg-a","name":"a"}],
        "amis": [{"id": "ami-test", "requirements": []}],
        "subnets": [{"id":"subnet-b","zone":"us-east-1b"},{"id":"subnet-a","zone":"us-east-1a"}],
        "conditions": [{"type":"Ready","status":"True","observedGeneration":4,
            "lastTransitionTime":"2026-01-01T00:00:00Z","reason":"Ready","message":""}]
    })).unwrap());
    t
}

fn build(
    ni: &NodeInstance,
    t: &AWSNodeTemplate,
    capacity: CapacityType,
) -> Result<Vec<Plan>, LaunchTemplateError> {
    let catalog = launch_catalog();
    let subnets = catalog.subnets.select(&ready_status(ni, t)?.subnets, None);
    let (plans, _) = plan::build(&catalog, ni, t, subnets, &cluster(), capacity)?;
    Ok(plans)
}

#[test]
fn groups_compatible_types_and_preserves_their_pod_limits() {
    let mut t = template();
    let ni = instance();
    let capacity = CapacityType::OnDemand;
    let groups = build(&ni, &t, capacity).unwrap();
    assert_eq!(groups.len(), 2);
    for plan in groups {
        assert_eq!(plan.template.image_id, "ami-test");
        let names: Vec<_> = plan
            .overrides
            .iter()
            .map(|o| o.instance_type().unwrap().as_str())
            .collect();
        let (size, pods) = match names.as_slice() {
            ["c5.large", "m5.large"] => (40, 29),
            ["m5.xlarge"] => (44, 58),
            _ => panic!("unexpected group {names:?}"),
        };
        assert_eq!(
            plan.template.disks[0].ebs.volume_size_gib,
            Some(IntOrString::Int(size))
        );
        assert_eq!(
            plan.template.user_data,
            cluster().user_data(&ni, capacity, pods, None).unwrap()
        );
    }

    // Different pod limits must still split groups with identical EBS sizes.
    t.spec.block_device_mappings[0].ebs.volume_size_gib = Some(IntOrString::Int(50));
    assert_eq!(build(&ni, &t, capacity).unwrap().len(), 2);
}

#[test]
fn launch_rechecks_normalized_cpu_for_the_planned_baseline() {
    let mut ni = instance_for(
        &["m5.large", "c5.large"],
        &["us-east-1a"],
        CapacityType::OnDemand,
    );
    ni.spec
        .requests
        .insert(RESOURCE_CPU.into(), Quantity("2200m".into()));
    let t = template();
    assert!(build(&ni, &t, CapacityType::OnDemand).is_err());
    ni.spec.cpu_normalization_baseline = Some("m5.large".into());
    let groups = build(&ni, &t, CapacityType::OnDemand).unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].overrides.len(), 1);
    assert_eq!(
        groups[0].overrides[0].instance_type().unwrap().as_str(),
        "c5.large"
    );
}

#[test]
fn applies_remaining_requirements_after_catalog_lookup() {
    let t = template();
    let mut ni = instance();
    ni.spec.requirements.push(Requirement {
        key: LABEL_INSTANCE_TYPE.into(),
        operator: RequirementOperator::In,
        values: vec!["m5.large".into()],
    });
    let groups = build(&ni, &t, CapacityType::OnDemand).unwrap();
    assert_eq!(groups.len(), 1);
    let [only] = groups[0].overrides.as_slice() else {
        panic!("expected one matching offering");
    };
    assert_eq!(only.instance_type().unwrap().as_str(), "m5.large");
    assert_eq!(only.subnet_id(), Some("subnet-a"));
    assert!(build(&ni, &t, CapacityType::Spot).is_err());

    ni.spec
        .requests
        .insert(RESOURCE_CPU.into(), Quantity("3".into()));
    assert!(build(&ni, &t, CapacityType::OnDemand).is_err());
}

#[test]
fn previously_ready_bottlerocket_templates_cannot_schedule_or_launch() {
    let mut t = template();
    t.spec.ami_family = AMIFamily::Bottlerocket;
    let catalog = launch_catalog();
    assert!(catalog.resolve(&t, None).unwrap().types.is_empty());
    assert!(matches!(ready_status(&instance(), &t), Err(Invalid(_))));
}

#[test]
fn rejects_stale_template_readiness() {
    let mut t = template();
    t.metadata.generation = Some(5);
    assert!(ready_status(&instance(), &t).is_err());
}

#[test]
fn extra_disks_split_groups_and_snapshot_sizes_stay_unset() {
    let mut t = template();
    let ni = instance();
    let mut extra = t.spec.block_device_mappings[0].clone();
    extra.device_name = "/dev/xvdf".into();
    extra.ebs.volume_size_gib = Some(IntOrString::String("$MEMORY_GIB".into()));
    t.spec.block_device_mappings.push(extra.clone());
    extra.device_name = "/dev/xvdg".into();
    extra.ebs.volume_size_gib = None;
    extra.ebs.snapshot_id = Some("snap-123".into());
    t.spec.block_device_mappings.push(extra);
    let groups = build(&ni, &t, CapacityType::OnDemand).unwrap();
    assert_eq!(groups.len(), 3);
    assert_eq!(groups[0].template.disks[2].ebs.volume_size_gib, None);
}

#[test]
fn al2023_user_data_preserves_node_config_and_script_boundaries() {
    let render = |script| cluster().user_data(&instance(), CapacityType::Spot, 29, Some(script));
    let decode =
        |script| String::from_utf8(STANDARD.decode(render(script).unwrap()).unwrap()).unwrap();
    let plain = decode("");
    assert!(plain.contains("\r\n\r\n--KAPTAIN\r\nContent-Type: application/node.eks.aws\r\n\r\n{"));
    let config: serde_json::Value = plain
        .lines()
        .find_map(|line| serde_json::from_str(line).ok())
        .unwrap();
    assert_eq!(config["spec"]["cluster"]["certificateAuthority"], "Q0E=");
    assert_eq!(config["spec"]["kubelet"]["config"]["maxPods"], 29);
    assert_eq!(
        config["spec"]["kubelet"]["flags"],
        json!([
            "--node-labels=example.com/team=platform,kaptain.sh/capacity-type=spot,kaptain.sh/nodepool=workers",
            "--register-with-taints=dedicated=ci:NoSchedule,init=:NoExecute,kaptain.sh/unregistered=:NoExecute"
        ])
    );
    assert!(plain.ends_with("}\r\n--KAPTAIN--\r\n"));
    let script = "#!/bin/bash\necho '{config} {boundary} {script_part}'";
    let mime = decode(script);
    assert!(mime.ends_with(&format!(
        "text/x-shellscript\r\n\r\n{script}\r\n--KAPTAIN--\r\n"
    )));
    assert!(render("#cloud-config").is_err());
    assert!(render("#!/bin/sh\n--KAPTAIN--").is_err());
}

#[test]
fn cache_key_tracks_template_settings_but_ignores_fleet_overrides() {
    let mut t = template();
    let key = |ni: &NodeInstance, t: &AWSNodeTemplate| {
        let settings = LaunchSettings::new(t, ready_status(ni, t).unwrap(), &cluster()).unwrap();
        let plans = build(ni, t, CapacityType::OnDemand).unwrap();
        settings.cache_key(&plans[0].template)
    };
    let ni = instance_for(&["c5.large"], &["us-east-1a"], CapacityType::OnDemand);
    let initial = key(&ni, &t);
    t.status.as_mut().unwrap().security_groups.reverse();
    let mut ni = instance_for(&["m5.large"], &["us-east-1a"], CapacityType::OnDemand);
    ni.metadata.name = Some("another".into());
    assert_eq!(initial, key(&ni, &t));
    t.spec.tags.insert("team".into(), "ci".into());
    assert_ne!(initial, key(&ni, &t));
}

#[test]
fn ec2_request_combines_shared_settings_and_resolved_disks() {
    let mut t = template();
    let ni = instance_for(&["m5.large"], &["us-east-1a"], CapacityType::OnDemand);
    let mut extra = t.spec.block_device_mappings[0].clone();
    extra.device_name = "/dev/xvdf".into();
    extra.ebs.volume_size_gib = None;
    extra.ebs.snapshot_id = Some("snap-123".into());
    t.spec.block_device_mappings.push(extra);
    let settings = LaunchSettings::new(&t, ready_status(&ni, &t).unwrap(), &cluster()).unwrap();
    let plan = build(&ni, &t, CapacityType::OnDemand)
        .unwrap()
        .pop()
        .unwrap();
    let user_data = plan.template.user_data.clone();
    let request = plan.template.request(&settings).unwrap();
    assert_eq!(request.security_group_ids(), ["sg-a", "sg-b"]);
    assert_eq!(
        request.iam_instance_profile().unwrap().name(),
        Some("profile")
    );
    assert_eq!(request.user_data(), Some(user_data.as_str()));
    let disks = request.block_device_mappings();
    assert_eq!(disks[0].ebs().unwrap().volume_size(), Some(40));
    assert_eq!(disks[1].ebs().unwrap().volume_size(), None);
}

pub(in crate::providers::aws) async fn cached_templates(
    types: &[&str],
    zones: &[&str],
    capacity: CapacityType,
    root_gib: i32,
) -> (AWSProvider, NodeInstance, AWSNodeTemplate) {
    let mut provider = provider().with_cluster_name(Some("demo".into()));
    *provider.instance_types.get_mut() = launch_catalog();
    let cache = &provider.launch_templates;
    assert!(cache.cluster.set(cluster()).is_ok());
    let image = Image::builder()
        .image_id("ami-test")
        .root_device_name(AL2023_KUBELET_DEVICE)
        .block_device_mappings(
            ImageDevice::builder()
                .device_name(AL2023_KUBELET_DEVICE)
                .ebs(EbsBlockDevice::builder().volume_size(root_gib).build())
                .build(),
        )
        .build();
    cache.record_image(&image).await;

    let ni = instance_for(types, zones, capacity);
    let t = template();
    let settings = LaunchSettings::new(&t, ready_status(&ni, &t).unwrap(), &cluster()).unwrap();
    for plan in build(&ni, &t, capacity).unwrap() {
        let entry = cache
            .entry(settings.cache_key(&plan.template))
            .await
            .unwrap();
        entry.template.set(template_version(&entry.token)).unwrap();
    }
    (provider, ni, t)
}

#[tokio::test]
async fn only_groups_large_enough_for_the_ami_survive() {
    let capacity = CapacityType::OnDemand;
    // Both groups are cached, but the AMI needs more than the smaller group's 40 GiB.
    let (provider, ni, t) =
        cached_templates(&["m5.large", "m5.xlarge"], &["us-east-1a"], capacity, 42).await;
    let groups = provider
        .ensure_launch_templates(&ni, &t, capacity, None)
        .await
        .unwrap()
        .configs;
    assert_eq!(groups.len(), 1);
    let [only] = groups[0].overrides() else {
        panic!("expected one compatible override")
    };
    assert_eq!(only.instance_type().unwrap().as_str(), "m5.xlarge");
    let ni = instance_for(&["m5.large"], &["us-east-1a"], capacity);
    assert!(matches!(
        provider
            .ensure_launch_templates(&ni, &t, capacity, None)
            .await,
        Err(Invalid(_))
    ));
}

fn template_version(id: &str) -> TemplateVersion {
    TemplateVersion::builder()
        .launch_template_id(id)
        .version("1")
        .build()
}

#[tokio::test]
async fn concurrent_creates_share_one_version_until_evicted() {
    let provider = provider();
    let templates = &provider.launch_templates;
    let key = [0; 32];
    let first = templates.entry(key).await.unwrap();
    let failed = first
        .template
        .get_or_try_init(|| async { Err(Invalid("lost response")) })
        .await;
    assert!(failed.is_err());

    let (retry, concurrent) = tokio::try_join!(templates.entry(key), templates.entry(key)).unwrap();
    assert_eq!(retry.token, first.token);
    let calls = Cell::new(0);
    let create = || async {
        calls.set(calls.get() + 1);
        tokio::task::yield_now().await;
        template_version(&retry.token)
    };
    let (a, b) = tokio::join!(
        retry.template.get_or_init(create),
        concurrent.template.get_or_init(create)
    );
    assert_eq!(a, b);
    assert_eq!(calls.get(), 1);

    provider.invalidate_launch_templates(&[&first.token]).await;
    assert_ne!(templates.entry(key).await.unwrap().token, first.token);
}
