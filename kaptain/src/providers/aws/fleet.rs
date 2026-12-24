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
    CreateFleetError, DefaultTargetCapacityType, FleetOnDemandAllocationStrategy, FleetType,
    InstanceLifecycle, OnDemandOptionsRequest, ResourceType, SpotAllocationStrategy,
    SpotOptionsRequest, TargetCapacitySpecificationRequest,
};
use kaptain_api::v1alpha1::node_instance::PowerState;

use super::instance::InstanceError;
use super::launch_template::PreparedTemplates;
use super::{AWSProvider, tag_specification};
use crate::model::instance_type::CapacityType;
use crate::providers::instance::{CloudInstance, LaunchFailure};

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

// A request-level failure identifies a specific offering only for a single override.
pub(super) fn single_offering(request: &CreateFleetInputBuilder) -> Option<(String, String)> {
    let [config] = request.get_launch_template_configs().as_deref()? else {
        return None;
    };
    let [offer] = config.overrides() else {
        return None;
    };
    Some((
        offer.instance_type()?.as_str().into(),
        offer.availability_zone()?.into(),
    ))
}

fn capacity_shortages(
    errors: &[CreateFleetError],
    capacity: CapacityType,
    single: Option<&(String, String)>,
) -> Vec<(String, String)> {
    errors
        .iter()
        .filter_map(|error| {
            if LaunchFailure::from_code(error.error_code()) != LaunchFailure::Capacity
                || error
                    .lifecycle()
                    .is_some_and(|l| l.as_str() != capacity.as_str())
            {
                return None;
            }
            let offer = error
                .launch_template_and_overrides()
                .and_then(|o| o.overrides());
            let name = offer.and_then(|o| o.instance_type()).map(|t| t.as_str());
            let zone = offer.and_then(|o| o.availability_zone());
            match (name, zone) {
                (Some(name), Some(zone)) if !name.is_empty() && !zone.is_empty() => {
                    Some((name.into(), zone.into()))
                }
                _ => single.cloned(),
            }
        })
        .collect()
}

impl AWSProvider {
    pub(super) async fn fleet_result(
        &self,
        output: CreateFleetOutput,
        capacity: CapacityType,
        single: Option<&(String, String)>,
    ) -> Result<CloudInstance, InstanceError> {
        let mut shortages = capacity_shortages(output.errors(), capacity, single);
        let result = CloudInstance::from_fleet(output, capacity);
        // A successful instant Fleet can also report failures for other overrides.
        if let Ok(instance) = &result {
            shortages.retain(|(name, zone)| {
                instance
                    .instance_type
                    .as_ref()
                    .is_some_and(|actual| actual != name)
                    || instance.zone.as_ref().is_some_and(|actual| actual != zone)
            });
        }
        self.record_shortages(capacity, shortages).await;
        result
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
            security_group_ids: Vec::new(),
            capacity_type,
            power_state: PowerState::Starting,
        })
    }
}

#[cfg(test)]
mod tests;
