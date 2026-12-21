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
use kaptain_api::v1alpha1::{AWSNodeTemplate, NodeInstance};
use kube::ResourceExt;

use super::launch_template::LaunchTemplateError::{self, Invalid};
use super::{AWSProvider, tag_specification};
use crate::labels::LABEL_NODE_POOL;
use crate::model::instance_type::CapacityType;

const NODE_INSTANCE_TAG: &str = "kaptain.sh/nodeinstance-uid";

impl AWSProvider {
    /// The caller records the token and request digest before calling `send_with`.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "pending NodeInstance lifecycle integration")
    )]
    pub(super) async fn fleet_request(
        &self,
        instance: &NodeInstance,
        template: &AWSNodeTemplate,
        capacity: CapacityType,
        client_token: &str,
    ) -> Result<CreateFleetInputBuilder, LaunchTemplateError> {
        if client_token.is_empty() {
            return Err(Invalid("missing CreateFleet client token"));
        }
        let uid = instance
            .uid()
            .filter(|v| !v.is_empty())
            .ok_or(Invalid("missing NodeInstance UID"))?;
        let pool = instance
            .labels()
            .get(LABEL_NODE_POOL)
            .filter(|v| !v.is_empty())
            .ok_or(Invalid("missing NodePool label"))?;
        let prepared = self
            .ensure_launch_templates(instance, template, capacity)
            .await?;
        let mut tags = prepared.tags;
        tags.insert(NODE_INSTANCE_TAG.into(), uid);
        tags.insert(LABEL_NODE_POOL.into(), pool.clone());

        let target = TargetCapacitySpecificationRequest::builder()
            .total_target_capacity(1)
            .default_target_capacity_type(DefaultTargetCapacityType::from(capacity.as_str()))
            .build();
        let request = CreateFleetInput::builder()
            .r#type(FleetType::Instant)
            .client_token(client_token)
            .target_capacity_specification(target)
            .set_launch_template_configs(Some(prepared.configs))
            .tag_specifications(tag_specification(ResourceType::Instance, &tags))
            .tag_specifications(tag_specification(ResourceType::Volume, &tags));
        Ok(match capacity {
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
        })
    }
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "pending NodeInstance lifecycle integration")
)]
#[derive(Debug, PartialEq)]
pub(super) enum FleetOutcome<'a> {
    Launched {
        id: &'a str,
        instance_type: Option<&'a str>,
        zone: Option<&'a str>,
        subnet_id: Option<&'a str>,
        image_id: Option<&'a str>,
        lifecycle: Option<&'a InstanceLifecycle>,
        errors: &'a [CreateFleetError],
    },
    Rejected(&'a [CreateFleetError]),
    /// Reconcile by identity before considering another attempt.
    Unknown,
}

impl<'a> From<&'a CreateFleetOutput> for FleetOutcome<'a> {
    fn from(output: &'a CreateFleetOutput) -> Self {
        let errors = output.errors();
        if output.instances().is_empty() && !errors.is_empty() {
            return Self::Rejected(errors);
        }

        // An instant fleet can return a successful instance alongside failed overrides.
        let mut launched = None;
        for instance in output.instances() {
            for id in instance.instance_ids() {
                if id.is_empty() {
                    continue;
                }
                if launched.is_some() {
                    return Self::Unknown;
                }
                launched = Some((id, instance));
            }
        }
        let Some((id, instance)) = launched else {
            return Self::Unknown;
        };
        let overrides = instance
            .launch_template_and_overrides()
            .and_then(|v| v.overrides());
        Self::Launched {
            id,
            instance_type: instance
                .instance_type()
                .or_else(|| overrides?.instance_type())
                .map(|t| t.as_str()),
            zone: instance
                .availability_zone()
                .or_else(|| overrides?.availability_zone()),
            subnet_id: instance.subnet_id().or_else(|| overrides?.subnet_id()),
            image_id: overrides.and_then(|v| v.image_id()),
            lifecycle: instance.lifecycle(),
            errors,
        }
    }
}

#[cfg(test)]
mod tests;
