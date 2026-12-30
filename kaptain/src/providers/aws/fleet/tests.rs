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

use aws_sdk_ec2::types::{
    CreateFleetError, CreateFleetInstance, FleetLaunchTemplateOverrides,
    LaunchTemplateAndOverridesResponse,
};

use super::super::error_code;
use super::super::instance::NODE_INSTANCE_TAG;
use super::super::launch_template::tests::cached_templates;
use super::*;
use crate::labels::LABEL_NODE_POOL;
use crate::providers::instance::InstanceProvider;

#[tokio::test]
async fn fleet_selects_the_most_free_ips_in_each_available_zone() {
    let capacity = CapacityType::OnDemand;
    let (mut provider, ni, mut template) = cached_templates(
        &["c5.large", "m5.large"],
        &["us-east-1a", "us-east-1b"],
        capacity,
        40,
    )
    .await;
    let subnets = &mut template.status.as_mut().unwrap().subnets;
    let mut other = subnets[1].clone();
    other.id = "subnet-c".into();
    subnets.push(other);
    provider.instance_types.get_mut().subnets.update([
        ("subnet-a".into(), Some(10)),
        ("subnet-b".into(), Some(2)),
        ("subnet-c".into(), Some(50)),
    ]);
    let request = provider
        .plan_instance(&ni, &template, capacity, 1, None)
        .await
        .unwrap()
        .request
        .build()
        .unwrap();
    assert_eq!(request.r#type(), Some(&FleetType::Instant));
    assert_eq!(request.client_token(), Some("ni-uid-1"));
    let target = request.target_capacity_specification().unwrap();
    assert_eq!(target.total_target_capacity(), Some(1));
    assert_eq!(
        target.default_target_capacity_type(),
        Some(&DefaultTargetCapacityType::OnDemand)
    );
    assert_eq!(
        request.on_demand_options().unwrap().allocation_strategy(),
        Some(&FleetOnDemandAllocationStrategy::LowestPrice)
    );
    assert!(request.spot_options().is_none());

    let mut pairs: Vec<_> = request
        .launch_template_configs()
        .iter()
        .flat_map(|c| c.overrides())
        .map(|o| {
            (
                o.instance_type().unwrap().as_str(),
                o.availability_zone().unwrap(),
                o.subnet_id().unwrap(),
            )
        })
        .collect();
    pairs.sort_unstable();
    assert_eq!(
        pairs,
        [
            ("c5.large", "us-east-1a", "subnet-c"),
            ("m5.large", "us-east-1a", "subnet-c"),
            ("m5.large", "us-east-1b", "subnet-b"),
        ]
    );
}

#[tokio::test]
async fn spot_keeps_both_template_groups_in_the_required_zone() {
    let capacity = CapacityType::Spot;
    let (provider, ni, template) =
        cached_templates(&["m5.large", "m5.xlarge"], &["us-east-1a"], capacity, 40).await;
    let request = provider
        .plan_instance(&ni, &template, capacity, 2, None)
        .await
        .unwrap()
        .request
        .build()
        .unwrap();
    assert_eq!(
        request.spot_options().unwrap().allocation_strategy(),
        Some(&SpotAllocationStrategy::PriceCapacityOptimized)
    );
    assert!(request.on_demand_options().is_none());
    assert_eq!(request.launch_template_configs().len(), 2);
    assert!(
        request
            .launch_template_configs()
            .iter()
            .flat_map(|c| c.overrides())
            .all(|o| o.availability_zone() == Some("us-east-1a"))
    );
    for resource in [ResourceType::Instance, ResourceType::Volume] {
        let spec = request
            .tag_specifications()
            .iter()
            .find(|s| s.resource_type() == Some(&resource))
            .unwrap();
        let tag = |key| {
            spec.tags()
                .iter()
                .find(|t| t.key() == Some(key))
                .and_then(|t| t.value())
        };
        assert_eq!(tag(NODE_INSTANCE_TAG), Some("ni-uid"));
        assert_eq!(tag(LABEL_NODE_POOL), Some("workers"));
        assert_eq!(tag("kaptain.sh/cluster"), Some("demo"));
    }
}

#[test]
fn instance_id_takes_precedence_over_failed_overrides() {
    let error = CreateFleetError::builder()
        .error_code(error_code::INSUFFICIENT_INSTANCE_CAPACITY)
        .build();
    let output = CreateFleetOutput::builder().errors(error);
    let capacity = CapacityType::OnDemand;
    assert!(matches!(
        CloudInstance::from_fleet(output.clone().build(), capacity),
        Err(InstanceError::Rejected(errors)) if errors.len() == 1
    ));

    let overrides = FleetLaunchTemplateOverrides::builder()
        .availability_zone("us-east-1b")
        .build();
    let instance = CreateFleetInstance::builder()
        .instance_ids("i-demo")
        .launch_template_and_overrides(
            LaunchTemplateAndOverridesResponse::builder()
                .overrides(overrides)
                .build(),
        )
        .build();
    let mixed = output
        .instances(CreateFleetInstance::builder().instance_ids("").build())
        .instances(instance)
        .build();
    let launched = CloudInstance::from_fleet(mixed, capacity).unwrap();
    assert_eq!(launched.id, "i-demo");
    assert_eq!(launched.zone.as_deref(), Some("us-east-1b"));
}

#[test]
fn multiple_instances_are_not_an_unknown_outcome() {
    let capacity = CapacityType::OnDemand;
    assert!(matches!(
        CloudInstance::from_fleet(CreateFleetOutput::builder().build(), capacity),
        Err(InstanceError::Unknown)
    ));
    let multiple = CreateFleetInstance::builder()
        .instance_ids("i-a")
        .instance_ids("i-b")
        .build();
    let output = CreateFleetOutput::builder().instances(multiple).build();
    assert!(matches!(
        CloudInstance::from_fleet(output, capacity),
        Err(InstanceError::Multiple)
    ));
}

#[test]
fn only_identifiable_capacity_failures_block_offerings() {
    let failure = |code: &str, zone: &str| {
        let offer = FleetLaunchTemplateOverrides::builder()
            .instance_type("m5.large".into())
            .availability_zone(zone)
            .build();
        CreateFleetError::builder()
            .error_code(code)
            .launch_template_and_overrides(
                LaunchTemplateAndOverridesResponse::builder()
                    .overrides(offer)
                    .build(),
            )
            .build()
    };
    let errors = [
        failure(error_code::INSUFFICIENT_INSTANCE_CAPACITY, "us-east-1a"),
        failure(error_code::THROTTLING, "us-east-1b"),
        failure(
            error_code::INSUFFICIENT_FREE_ADDRESSES_IN_SUBNET,
            "us-east-1c",
        ),
        CreateFleetError::builder()
            .error_code(error_code::UNFULFILLABLE_CAPACITY)
            .build(),
    ];
    assert_eq!(
        capacity_shortages(&errors, CapacityType::Spot, None),
        [("m5.large".to_owned(), "us-east-1a".to_owned())]
    );
}
