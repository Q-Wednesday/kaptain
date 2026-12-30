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

use aws_sdk_ec2::error::SdkError;
use aws_sdk_ec2::types::{
    CreateFleetError, FleetLaunchTemplateSpecification, GroupIdentifier, InstanceState,
    LaunchTemplateAndOverridesResponse, Tag,
};

use super::super::error_code;
use super::super::launch_template::tests::cached_templates;
use super::*;

#[test]
fn template_snapshot_only_replaces_user_data() {
    let mut template: AWSNodeTemplate =
        serde_saphyr::from_str(sample!("awsnodetemplate.yaml")).unwrap();
    let mut expected = serde_json::json!(template.spec);
    let script = "#!/bin/sh\necho example";
    template.spec.user_data = Some(script.into());
    let snapshot = AWSProvider::template_snapshot(&template);
    let digest = URL_SAFE_NO_PAD.encode(Sha256::digest(script));
    expected["userData"] = format!("sha256:{digest}").into();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&snapshot).unwrap(),
        expected
    );
}

#[tokio::test]
async fn replay_requires_the_recorded_fleet_parameters() {
    let capacity = CapacityType::OnDemand;
    let (mut provider, ni, mut template) =
        cached_templates(&["m5.large"], &["us-east-1a"], capacity, 40).await;
    let plan = provider
        .plan_instance(&ni, &template, capacity, 1, None)
        .await
        .unwrap();
    assert_eq!(
        single_offering(&plan.request),
        Some(("m5.large".into(), "us-east-1a".into()))
    );
    let record = serde_json::to_value(&plan.attempt).unwrap();
    assert_eq!(record["clientToken"], "ni-uid-1");
    let recorded: LaunchAttempt<FleetIdentity> = serde_json::from_value(record).unwrap();
    provider
        .instance_types
        .get_mut()
        .subnets
        .update([("subnet-a".into(), Some(0))]);
    provider
        .record_shortages(capacity, vec![("m5.large".into(), "us-east-1a".into())])
        .await;
    let replay = provider
        .plan_instance(&ni, &template, capacity, 1, Some(&recorded.identity))
        .await
        .unwrap();
    assert_eq!(replay.attempt, recorded);

    template.status.as_mut().unwrap().subnets[1].id = "subnet-new".into();
    assert!(
        provider
            .plan_instance(&ni, &template, capacity, 1, Some(&recorded.identity))
            .await
            .is_err()
    );
    let mut changed = recorded;
    changed.number += 1;
    assert!(matches!(
        provider.create_instance(replay, &changed).await,
        Err(InstanceError::AttemptChanged)
    ));
}

#[tokio::test(start_paused = true)]
async fn replay_preserves_exclusions_after_the_shortage_expires() {
    let spot = CapacityType::Spot;
    let zones = ["us-east-1a", "us-east-1b"];
    let (provider, ni, template) = cached_templates(&["m5.large"], &zones, spot, 40).await;
    provider
        .record_shortages(spot, vec![("m5.large".into(), zones[0].into())])
        .await;
    tokio::time::advance(std::time::Duration::from_mins(359)).await;
    let plan = provider
        .plan_instance(&ni, &template, spot, 1, None)
        .await
        .unwrap();
    assert_eq!(
        single_offering(&plan.request),
        Some(("m5.large".into(), zones[1].into()))
    );
    let record = serde_json::to_vec(&plan.attempt).unwrap();
    let recorded: LaunchAttempt<FleetIdentity> = serde_json::from_slice(&record).unwrap();

    tokio::time::advance(std::time::Duration::from_mins(1)).await;
    let replay = provider
        .plan_instance(&ni, &template, spot, 1, Some(&recorded.identity))
        .await
        .unwrap();
    assert_eq!(replay.attempt, recorded);
}

#[test]
fn fleet_failures_only_allow_retry_or_fallback_for_consistent_reasons() {
    let classify = |codes: &[&str]| {
        let errors = codes
            .iter()
            .map(|&code| CreateFleetError::builder().error_code(code).build())
            .collect();
        AWSProvider::launch_failure(&InstanceError::Rejected(errors), true)
    };
    let shortage = error_code::INSUFFICIENT_INSTANCE_CAPACITY;
    let subnet_full = error_code::INSUFFICIENT_FREE_ADDRESSES_IN_SUBNET;
    let missing = error_code::TEMPLATE_ID_NOT_FOUND;
    let throttled = error_code::THROTTLING;
    assert_eq!(
        classify(&[shortage, error_code::UNFULFILLABLE_CAPACITY]),
        LaunchFailure::Capacity
    );
    assert_eq!(classify(&[missing]), LaunchFailure::Retry);
    assert_eq!(classify(&[throttled]), LaunchFailure::Retry);
    assert_eq!(classify(&[missing, throttled]), LaunchFailure::Rejected);
    assert_eq!(classify(&[subnet_full]), LaunchFailure::Rejected);
    assert_eq!(classify(&[shortage, subnet_full]), LaunchFailure::Rejected);

    let timeout = SdkError::timeout_error(std::io::Error::other("lost response"));
    assert_eq!(
        AWSProvider::launch_failure(&InstanceError::Create(Box::new(timeout)), false),
        LaunchFailure::Unknown
    );
}

#[test]
fn lookup_requires_both_ownership_tags_even_by_id() {
    let tag = |key: &str, value: &str| Tag::builder().key(key).value(value).build();
    let instance = Instance::builder()
        .instance_id("i-demo")
        .subnet_id("subnet-a")
        .security_groups(GroupIdentifier::builder().group_id("sg-b").build())
        .security_groups(GroupIdentifier::builder().group_id("sg-a").build())
        .state(
            InstanceState::builder()
                .name(InstanceStateName::Running)
                .build(),
        )
        .tags(tag(CLUSTER_TAG, "demo"))
        .tags(tag(NODE_INSTANCE_TAG, "ni-uid"))
        .build();
    for (cluster, uid) in [("other", "ni-uid"), ("demo", "other")] {
        assert!(matches!(
            CloudInstance::from_ec2(instance.clone(), cluster, uid, Some("i-demo")),
            Err(InstanceError::Ownership(_))
        ));
    }
    let lookup =
        |instance| CloudInstance::from_ec2(instance, "demo", "ni-uid", Some("i-demo")).unwrap();
    let found = lookup(instance.clone());
    assert_eq!(found.annotations[SUBNET_ID], "subnet-a");
    assert_eq!(found.annotations[SECURITY_GROUP_IDS], "sg-a,sg-b");

    let mut partial = instance;
    partial.security_groups.as_mut().unwrap()[0].group_id = None;
    let partial = lookup(partial);
    assert!(!partial.annotations.contains_key(SECURITY_GROUP_IDS));
    assert_eq!(partial.annotations[SUBNET_ID], "subnet-a");
}

#[tokio::test]
async fn mixed_errors_only_invalidate_the_missing_template() {
    let capacity = CapacityType::Spot;
    let (provider, ni, template) =
        cached_templates(&["m5.large", "m5.xlarge"], &["us-east-1a"], capacity, 40).await;
    let plan = provider
        .plan_instance(&ni, &template, capacity, 1, None)
        .await
        .unwrap();
    assert_eq!(single_offering(&plan.request), None);
    let attempt = &plan.attempt.identity;
    let ids = attempt.template_ids();
    assert_eq!(ids.len(), 2);
    let missing = FleetLaunchTemplateSpecification::builder()
        .launch_template_id(ids[1])
        .build();
    let errors = [
        CreateFleetError::builder()
            .error_code(error_code::INSUFFICIENT_INSTANCE_CAPACITY)
            .build(),
        CreateFleetError::builder()
            .error_code(error_code::TEMPLATE_ID_NOT_FOUND)
            .launch_template_and_overrides(
                LaunchTemplateAndOverridesResponse::builder()
                    .launch_template_specification(missing)
                    .build(),
            )
            .build(),
    ];
    assert_eq!(attempt.missing_templates(&errors), [ids[1]]);
}

#[tokio::test]
async fn exhausted_subnets_reject_a_new_launch_without_changing_capacity_type() {
    let spot = CapacityType::Spot;
    let (mut provider, ni, template) =
        cached_templates(&["m5.large"], &["us-east-1a"], spot, 40).await;
    provider
        .instance_types
        .get_mut()
        .subnets
        .update([("subnet-a".into(), Some(0))]);
    let error = provider
        .plan_instance(&ni, &template, spot, 1, None)
        .await
        .err()
        .unwrap();
    assert_eq!(
        AWSProvider::launch_failure(&error, false),
        LaunchFailure::Rejected
    );
}

#[tokio::test]
async fn only_cached_shortages_allow_fallback_before_launch() {
    let spot = CapacityType::Spot;
    let (provider, mut ni, template) =
        cached_templates(&["m5.large"], &["us-east-1a"], spot, 40).await;
    provider
        .record_shortages(spot, vec![("m5.large".into(), "us-east-1a".into())])
        .await;
    let failure = async |ni: &NodeInstance| {
        let error = provider
            .plan_instance(ni, &template, spot, 1, None)
            .await
            .err()
            .unwrap();
        AWSProvider::launch_failure(&error, false)
    };
    assert_eq!(failure(&ni).await, LaunchFailure::Capacity);
    ni.spec.requirements[0].values = vec!["missing.type".into()];
    assert_eq!(failure(&ni).await, LaunchFailure::Unknown);
}
