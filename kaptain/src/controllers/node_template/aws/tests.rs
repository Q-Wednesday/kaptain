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

use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, Time};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use kaptain_api::aws::v1alpha1::AWSNodeTemplate;
use kaptain_api::aws::v1alpha1::node_template::{
    AMI, AMIFamily, AWSNodeTemplateStatus, SecurityGroup, Subnet,
};

use kube::client::Body;
use kube::{Api, Client};
use serde_json::json;

use super::gc::protected_profiles;
use super::status::{
    BLOCK_DEVICE_MAPPINGS_READY, INVALID_BLOCK_DEVICE_MAPPING, UNSUPPORTED_AMI_FAMILY,
    template_status,
};
use super::{ReconcileError, ensure_unreferenced, refresh_interval};
use crate::controllers::conditions::{READY, STATUS_FALSE, STATUS_TRUE};
use crate::controllers::defaults::DRIFT_REFRESH_INTERVAL;
use crate::providers::aws::{
    AMIS_READY, InstanceProfileError, SubnetResolutionError, profile_name,
};
use crate::runtime::RETRY_INTERVAL;

fn template() -> AWSNodeTemplate {
    let mut template: AWSNodeTemplate =
        serde_saphyr::from_str(sample!("awsnodetemplate.yaml")).unwrap();
    template.metadata.generation = Some(4);
    template
}

fn now(second: i64) -> Time {
    Time(k8s_openapi::jiff::Timestamp::from_second(second).unwrap())
}

fn subnets() -> Vec<Subnet> {
    vec![Subnet {
        id: "subnet-aaaa".to_owned(),
        zone: "us-east-1a".to_owned(),
    }]
}

fn security_groups() -> Vec<SecurityGroup> {
    vec![SecurityGroup {
        id: "sg-aaaa".to_owned(),
        name: "workers".to_owned(),
    }]
}

fn amis() -> Vec<AMI> {
    vec![AMI {
        id: "ami-aaaa".into(),
        name: Some("example-eks-node".into()),
        requirements: Vec::new(),
    }]
}

fn resolved_status(template: &AWSNodeTemplate, now: Time) -> AWSNodeTemplateStatus {
    template_status(
        template,
        Ok(subnets()),
        Ok(security_groups()),
        Ok(amis()),
        Ok("workers".into()),
        now,
    )
}

fn condition<'a>(status: &'a AWSNodeTemplateStatus, kind: &str) -> &'a Condition {
    let mut matches = status.conditions.iter().filter(|c| c.type_ == kind);
    let condition = matches
        .next()
        .unwrap_or_else(|| panic!("missing condition {kind}"));
    assert!(matches.next().is_none(), "duplicate condition {kind}");
    condition
}

#[test]
fn resolution_is_stable_and_new_generations_do_not_reuse_ready() {
    let mut template = template();
    let status = resolved_status(&template, now(1));
    assert_eq!(status.subnets, subnets());
    assert_eq!(status.security_groups, security_groups());
    assert_eq!(status.instance_profile.as_deref(), Some("workers"));
    for kind in [
        "SubnetsReady",
        "SecurityGroupsReady",
        "AMIsReady",
        "InstanceProfileReady",
        "Ready",
    ] {
        let current = condition(&status, kind);
        assert_eq!(current.status, "True");
        assert_eq!(current.reason, kind);
    }
    template.status = Some(status.clone());
    assert_eq!(resolved_status(&template, now(2)), status);

    template.metadata.generation = Some(5);
    let newer = template_status(
        &template,
        Ok(subnets()),
        Ok(security_groups()),
        Ok(Vec::new()),
        Ok("workers".into()),
        now(3),
    );
    assert!(newer.amis.is_empty());
    assert_eq!(condition(&newer, "AMIsReady").reason, "AMINotFound");
    assert_eq!(condition(&newer, "Ready").reason, "UnhealthyDependents");
    for kind in ["Ready", "AMIsReady"] {
        let condition = condition(&newer, kind);
        assert_eq!(condition.status, "False");
        assert_eq!(condition.observed_generation, Some(5));
        assert_eq!(condition.last_transition_time, now(3));
    }
    for kind in [
        "SubnetsReady",
        "SecurityGroupsReady",
        "InstanceProfileReady",
    ] {
        assert_eq!(condition(&newer, kind).observed_generation, Some(5));
        assert_eq!(condition(&newer, kind).last_transition_time, now(1));
    }
    template.status = Some(newer);
    let recovered = resolved_status(&template, now(4));
    assert_eq!(recovered.amis, amis());
    assert_eq!(condition(&recovered, "Ready").status, "True");
}

#[test]
fn unsupported_launch_family_preserves_images_and_recovers_on_spec_change() {
    let mut template = template();
    template.spec.ami_family = AMIFamily::Bottlerocket;
    let status = resolved_status(&template, now(1));
    assert_eq!(status.amis, amis());
    assert_eq!(condition(&status, AMIS_READY).status, STATUS_TRUE);
    let ready = condition(&status, READY);
    assert_eq!(ready.status, STATUS_FALSE);
    assert_eq!(ready.reason, UNSUPPORTED_AMI_FAMILY);

    template.status = Some(status);
    template.metadata.generation = Some(5);
    template.spec.ami_family = AMIFamily::AL2023;
    let recovered = resolved_status(&template, now(2));
    assert_eq!(condition(&recovered, READY).status, STATUS_TRUE);
}

#[test]
fn unsupported_launch_family_still_retries_failed_dependencies() {
    let mut template = template();
    template.spec.ami_family = AMIFamily::Bottlerocket;
    let generation = template.metadata.generation.unwrap();
    let failed = template_status(
        &template,
        Ok(subnets()),
        Ok(security_groups()),
        Ok(amis()),
        Err(InstanceProfileError::Unconfirmed("waiting for IAM")),
        now(1),
    );
    assert_eq!(condition(&failed, READY).reason, UNSUPPORTED_AMI_FAMILY);
    assert_eq!(
        refresh_interval(&failed.conditions, generation),
        RETRY_INTERVAL
    );

    template.status = Some(failed);
    let recovered = resolved_status(&template, now(2));
    assert_eq!(
        refresh_interval(&recovered.conditions, generation),
        DRIFT_REFRESH_INTERVAL
    );
}

#[test]
fn invalid_disk_prevents_readiness_until_the_template_is_fixed() {
    let mut template = template();
    for (input, reason) in [
        ("$UNKNOWN", "invalid expression"),
        ("$VCPU / 0", "division by zero"),
        ("0.9", "outside the EBS volume type range"),
    ] {
        template.spec.block_device_mappings[0].ebs.volume_size_gib =
            Some(IntOrString::String(input.into()));
        let status = resolved_status(&template, now(1));
        let disks = condition(&status, BLOCK_DEVICE_MAPPINGS_READY);
        assert_eq!(disks.reason, INVALID_BLOCK_DEVICE_MAPPING);
        assert!(disks.message.contains("blockDeviceMappings[0]"));
        assert!(disks.message.contains(reason));
        assert_eq!(condition(&status, READY).status, STATUS_FALSE);
        template.status = Some(status);
    }
    template.metadata.generation = Some(5);
    template.spec.block_device_mappings[0].ebs.volume_size_gib = Some(IntOrString::Int(40));
    let status = resolved_status(&template, now(2));
    assert_eq!(condition(&status, READY).status, STATUS_TRUE);
    assert_eq!(
        condition(&status, BLOCK_DEVICE_MAPPINGS_READY).observed_generation,
        Some(5)
    );
}

#[tokio::test]
async fn template_cleanup_waits_for_terminating_instances_on_later_pages() {
    let service = tower::service_fn(|request: http::Request<Body>| {
        let next = request
            .uri()
            .query()
            .unwrap_or_default()
            .contains("continue=next");
        let page = if next {
            json!({"items": [{
                "metadata": {"name": "worker", "deletionTimestamp": "2026-12-21T01:00:00Z"},
                "spec": {"templateRef": {"group": "aws.kaptain.sh", "kind": "AWSNodeTemplate", "name": "workers"}, "requirements": []}
            }]})
        } else {
            json!({"metadata": {"continue": "next"}, "items": [{
                "metadata": {"name": "other-worker"},
                "spec": {"templateRef": {"group": "other.example.com", "kind": "AWSNodeTemplate", "name": "other"}, "requirements": []}
            }]})
        };
        let response = http::Response::new(Body::from(serde_json::to_vec(&page).unwrap()));
        std::future::ready(Ok::<_, std::convert::Infallible>(response))
    });
    let api = Api::all(Client::new(service, "default"));
    assert!(matches!(
        ensure_unreferenced(&api, "workers").await,
        Err(ReconcileError::TemplateInUse)
    ));
    ensure_unreferenced(&api, "other").await.unwrap();
}

#[test]
fn gc_waits_for_current_status_and_preserves_the_published_profile() {
    let mut template = template();
    template.metadata.uid = Some("uid".into());
    template.status = Some(resolved_status(&template, now(1)));
    let (_, published, reserved) = protected_profiles(&template).unwrap();
    assert_eq!(published, "workers");
    assert_eq!(reserved, profile_name("uid", 4));

    template.metadata.generation = Some(5);
    assert_eq!(protected_profiles(&template), None);
    template.status = Some(resolved_status(&template, now(2)));
    template.metadata.deletion_timestamp = Some(now(3));
    assert_eq!(protected_profiles(&template), None);
}

#[test]
fn a_role_rollback_reserves_a_new_profile_name_across_retries() {
    // A (g4) is eligible for GC once B (g5) is published. A (g6) needs a fresh name.
    let retired = profile_name("uid", 4);
    let rollback = profile_name("uid", 6);
    assert_ne!(rollback, retired);
    assert_eq!(profile_name("uid", 6), rollback);
}

#[test]
fn unmatched_subnets_do_not_clear_security_groups() {
    let mut template = template();
    template.status = Some(resolved_status(&template, now(1)));
    let status = template_status(
        &template,
        Ok(Vec::new()),
        Ok(security_groups()),
        Ok(amis()),
        Ok("workers".into()),
        now(2),
    );

    assert!(status.subnets.is_empty());
    assert_eq!(status.security_groups, security_groups());
    assert_eq!(condition(&status, "SubnetsReady").reason, "SubnetsNotFound");
    assert_eq!(condition(&status, "Ready").status, "False");
}

#[test]
fn failed_lookup_invalidates_candidates_until_a_later_success() {
    let mut template = template();
    template.status = Some(resolved_status(&template, now(1)));
    let status = template_status(
        &template,
        Err(SubnetResolutionError::InvalidResponse(
            "an Availability Zone",
        )),
        Ok(security_groups()),
        Ok(amis()),
        Ok("workers".into()),
        now(2),
    );
    assert!(status.subnets.is_empty());
    assert_eq!(condition(&status, "SubnetsReady").status, "Unknown");
    assert_eq!(condition(&status, "Ready").status, "Unknown");
    assert_eq!(condition(&status, "Ready").reason, "ReconcilingDependents");
    template.status = Some(status);
    let recovered = resolved_status(&template, now(3));
    assert_eq!(recovered.subnets, subnets());
    assert_eq!(condition(&recovered, "SubnetsReady").status, "True");
    assert_eq!(
        condition(&recovered, "SubnetsReady").last_transition_time,
        now(3)
    );
}

#[test]
fn unmatched_security_groups_clear_candidates_and_recover_without_blocking_subnets() {
    let mut template = template();
    template.status = Some(resolved_status(&template, now(1)));
    template.metadata.generation = Some(5);
    let status = template_status(
        &template,
        Ok(subnets()),
        Ok(Vec::new()),
        Ok(amis()),
        Ok("workers".into()),
        now(2),
    );
    assert!(status.security_groups.is_empty());
    assert_eq!(status.subnets, subnets());
    let groups = condition(&status, "SecurityGroupsReady");
    assert_eq!(groups.status, "False");
    assert_eq!(groups.reason, "SecurityGroupsNotFound");
    assert_eq!(groups.observed_generation, Some(5));
    assert_eq!(groups.last_transition_time, now(2));
    let ready = condition(&status, "Ready");
    assert_eq!(ready.status, "False");
    assert_eq!(ready.observed_generation, Some(5));
    template.status = Some(status.clone());
    assert_eq!(
        template_status(
            &template,
            Ok(subnets()),
            Ok(Vec::new()),
            Ok(amis()),
            Ok("workers".into()),
            now(3)
        ),
        status
    );
    let recovered = resolved_status(&template, now(4));
    assert_eq!(recovered.security_groups, security_groups());
    assert_eq!(condition(&recovered, "SecurityGroupsReady").status, "True");
    assert_eq!(condition(&recovered, "Ready").status, "True");
}

#[test]
fn profile_failure_clears_the_old_identity_but_preserves_network_results() {
    let mut template = template();
    template.status = Some(resolved_status(&template, now(1)));
    template.metadata.generation = Some(5);
    for (error, state, reason) in [
        (
            InstanceProfileError::RoleNotFound(template.spec.role.clone()),
            "False",
            "RoleNotFound",
        ),
        (
            InstanceProfileError::Unconfirmed("waiting for IAM"),
            "Unknown",
            "ResolutionFailed",
        ),
    ] {
        let status = template_status(
            &template,
            Ok(subnets()),
            Ok(security_groups()),
            Ok(amis()),
            Err(error),
            now(2),
        );
        assert!(status.instance_profile.is_none());
        assert_eq!(status.subnets, subnets());
        assert_eq!(status.security_groups, security_groups());
        let profile = condition(&status, "InstanceProfileReady");
        assert_eq!(profile.status, state);
        assert_eq!(profile.reason, reason);
        assert_eq!(profile.observed_generation, Some(5));
        assert_eq!(condition(&status, "Ready").status, state);
    }
}
