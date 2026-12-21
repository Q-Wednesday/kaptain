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
    CreateFleetInstance, FleetLaunchTemplateOverrides, LaunchTemplateAndOverridesResponse,
};

use super::super::launch_template::tests::cached_templates;
use super::*;

#[tokio::test]
async fn one_target_keeps_only_real_type_zone_pairs() {
    let capacity = CapacityType::OnDemand;
    let (provider, ni, template) = cached_templates(
        &["c5.large", "m5.large"],
        &["us-east-1a", "us-east-1b"],
        capacity,
        40,
    )
    .await;
    let request = provider
        .fleet_request(&ni, &template, capacity, "ni-uid-1")
        .await
        .unwrap()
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
            ("c5.large", "us-east-1a", "subnet-a"),
            ("m5.large", "us-east-1a", "subnet-a"),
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
        .fleet_request(&ni, &template, capacity, "ni-uid-2")
        .await
        .unwrap()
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
        .error_code("InsufficientInstanceCapacity")
        .build();
    let output = CreateFleetOutput::builder().errors(error);
    let rejected = output.clone().build();
    assert_eq!(
        FleetOutcome::from(&rejected),
        FleetOutcome::Rejected(rejected.errors())
    );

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
    assert!(matches!(
        FleetOutcome::from(&mixed),
        FleetOutcome::Launched {
            id: "i-demo",
            zone: Some("us-east-1b"),
            errors: [_],
            ..
        }
    ));
}

#[test]
fn ambiguous_responses_require_reconciliation() {
    let output = CreateFleetOutput::builder();
    assert_eq!(
        FleetOutcome::from(&output.clone().build()),
        FleetOutcome::Unknown
    );
    let multiple = CreateFleetInstance::builder()
        .instance_ids("i-a")
        .instance_ids("i-b")
        .build();
    assert_eq!(
        FleetOutcome::from(&output.instances(multiple).build()),
        FleetOutcome::Unknown
    );
}
