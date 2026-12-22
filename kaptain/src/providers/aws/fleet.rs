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

//! Prepare a single instant EC2 Fleet and interpret its per-offering results.

use aws_sdk_ec2::operation::create_fleet::builders::CreateFleetInputBuilder;
use aws_sdk_ec2::operation::create_fleet::{CreateFleetInput, CreateFleetOutput};
use aws_sdk_ec2::types::{
    DefaultTargetCapacityType, FleetOnDemandAllocationStrategy, FleetType, InstanceLifecycle,
    OnDemandOptionsRequest, ResourceType, SpotAllocationStrategy, SpotOptionsRequest,
    TargetCapacitySpecificationRequest,
};
use kaptain_api::v1alpha1::node_instance::PowerState;

use super::instance::InstanceError;
use super::launch_template::PreparedTemplates;
use super::tag_specification;
use crate::model::instance_type::CapacityType;
use crate::providers::instance::CloudInstance;

impl PreparedTemplates {
    pub(super) fn into_fleet(
        self,
        capacity: CapacityType,
        client_token: &str,
    ) -> CreateFleetInputBuilder {
        let target = TargetCapacitySpecificationRequest::builder()
            .total_target_capacity(1)
            .default_target_capacity_type(DefaultTargetCapacityType::from(capacity.as_str()))
            .build();
        let request = CreateFleetInput::builder()
            .r#type(FleetType::Instant)
            .client_token(client_token)
            .target_capacity_specification(target)
            .set_launch_template_configs(Some(self.configs))
            .tag_specifications(tag_specification(ResourceType::Instance, &self.tags))
            .tag_specifications(tag_specification(ResourceType::Volume, &self.tags));
        match capacity {
            CapacityType::Spot => request.spot_options(
                SpotOptionsRequest::builder()
                    .allocation_strategy(SpotAllocationStrategy::PriceCapacityOptimized)
                    .build(),
            ),
            CapacityType::OnDemand => request.on_demand_options(
                OnDemandOptionsRequest::builder()
                    .allocation_strategy(FleetOnDemandAllocationStrategy::LowestPrice)
                    .build(),
            ),
        }
    }
}

impl CloudInstance {
    pub(super) fn from_fleet(
        output: CreateFleetOutput,
        capacity: CapacityType,
    ) -> Result<Self, InstanceError> {
        if output.instances().is_empty() && !output.errors().is_empty() {
            return Err(InstanceError::Rejected(output.errors.unwrap_or_default()));
        }

        // An instant fleet can return a successful instance alongside failed overrides.
        let mut launched = output.instances().iter().flat_map(|instance| {
            instance
                .instance_ids()
                .iter()
                .filter(|id| !id.is_empty())
                .map(move |id| (id, instance))
        });
        let Some((id, instance)) = launched.next() else {
            return Err(InstanceError::Unknown);
        };
        if launched.next().is_some() {
            return Err(InstanceError::Multiple);
        }
        let overrides = instance
            .launch_template_and_overrides()
            .and_then(|v| v.overrides());
        let capacity_type = match instance.lifecycle() {
            Some(InstanceLifecycle::Spot) => CapacityType::Spot,
            Some(InstanceLifecycle::OnDemand) => CapacityType::OnDemand,
            _ => capacity,
        };
        Ok(Self {
            id: id.clone(),
            instance_type: instance
                .instance_type()
                .or_else(|| overrides?.instance_type())
                .map(|t| t.as_str().into()),
            zone: instance
                .availability_zone()
                .or_else(|| overrides?.availability_zone())
                .map(String::from),
            subnet_id: instance
                .subnet_id()
                .or_else(|| overrides?.subnet_id())
                .map(String::from),
            image_id: overrides.and_then(|v| v.image_id()).map(String::from),
            capacity_type,
            power_state: PowerState::Starting,
        })
    }
}

#[cfg(test)]
mod tests;
