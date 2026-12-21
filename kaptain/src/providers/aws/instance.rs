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

//! Launch one EC2 instance and recover its identity across controller restarts.

mod error;

use aws_sdk_ec2::error::ProvideErrorMetadata;
use aws_sdk_ec2::operation::create_fleet::builders::CreateFleetInputBuilder;
use aws_sdk_ec2::types::{CreateFleetError, Instance, InstanceLifecycleType, InstanceStateName};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use kaptain_api::v1alpha1::node_instance::PowerState;
use kaptain_api::v1alpha1::{AWSNodeTemplate, NodeInstance};
use kube::ResourceExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use self::InstanceError::Invalid;
pub(crate) use self::error::{InstanceError, LaunchFailure};
use super::error_code::INSTANCE_NOT_FOUND;
use super::launch_template::{CLUSTER_TAG, PreparedTemplates};
use super::{AWSProvider, add_tag_filters, tag_value};
use crate::labels::LABEL_NODE_POOL;
use crate::model::instance_type::CapacityType;

pub(super) const NODE_INSTANCE_TAG: &str = "kaptain.sh/nodeinstance-uid";

/// Persist this before sending. The request itself stays in memory.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LaunchAttempt {
    pub(crate) number: u32,
    client_token: String,
    pub(crate) capacity_type: CapacityType,
    templates: Vec<(String, String)>,
    digest: String,
}

pub(crate) struct LaunchPlan {
    request: CreateFleetInputBuilder,
    uid: String,
    attempt: LaunchAttempt,
}

impl LaunchPlan {
    pub(crate) fn attempt(&self) -> &LaunchAttempt {
        &self.attempt
    }

    #[cfg(test)]
    pub(super) fn into_request(self) -> CreateFleetInputBuilder {
        self.request
    }
}

#[expect(
    dead_code,
    reason = "instance details are consumed by the upcoming NodeInstance controller"
)]
#[derive(Debug)]
pub(crate) struct EC2Instance {
    pub(crate) id: String,
    pub(crate) instance_type: Option<String>,
    pub(crate) zone: Option<String>,
    pub(crate) image_id: Option<String>,
    pub(crate) subnet_id: Option<String>,
    pub(crate) capacity_type: CapacityType,
    pub(crate) power_state: PowerState,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Termination {
    NotFound,
    InProgress,
    Terminated,
}

impl PreparedTemplates {
    fn launch_attempt(
        &self,
        region: &str,
        uid: &str,
        capacity: CapacityType,
        number: u32,
    ) -> Result<LaunchAttempt, InstanceError> {
        let mut templates = Vec::new();
        let mut overrides = Vec::new();
        for config in &self.configs {
            let spec = config
                .launch_template_specification()
                .ok_or(Invalid("missing launch template"))?;
            let id = spec
                .launch_template_id()
                .ok_or(Invalid("missing launch template ID"))?;
            let version = spec
                .version()
                .ok_or(Invalid("missing launch template version"))?;
            templates.push((id.to_owned(), version.to_owned()));
            overrides.push(
                config
                    .overrides()
                    .iter()
                    .map(|o| {
                        (
                            o.instance_type().map(|t| t.as_str()),
                            o.availability_zone(),
                            o.subnet_id(),
                        )
                    })
                    .collect::<Vec<_>>(),
            );
        }
        // Version the fixed Fleet policy. Preserve override order and group boundaries.
        let input = (
            "instant-v1",
            region,
            capacity.as_str(),
            &templates,
            overrides,
            &self.tags,
        );
        let bytes =
            serde_json::to_vec(&input).expect("Fleet identity contains only strings and lists");
        Ok(LaunchAttempt {
            number,
            client_token: format!("{uid}-{number}"),
            capacity_type: capacity,
            templates,
            digest: URL_SAFE_NO_PAD.encode(Sha256::digest(bytes)),
        })
    }
}

impl LaunchAttempt {
    fn template_ids(&self) -> Vec<&str> {
        self.templates.iter().map(|(id, _)| id.as_str()).collect()
    }

    /// Without an ID we must recheck the submitted templates by name on the next plan.
    fn missing_templates(&self, errors: &[CreateFleetError]) -> Vec<&str> {
        let mut missing = Vec::new();
        for error in errors {
            if LaunchFailure::from_code(error.error_code()) != LaunchFailure::TemplateNotFound {
                continue;
            }
            let id = error
                .launch_template_and_overrides()
                .and_then(|o| o.launch_template_specification())
                .and_then(|s| s.launch_template_id());
            let Some(id) = id else {
                return self.template_ids();
            };
            if let Some((id, _)) = self.templates.iter().find(|(sent, _)| sent == id) {
                missing.push(id.as_str());
            }
        }
        missing
    }
}

#[expect(
    dead_code,
    reason = "NodeInstance controller integration follows separately"
)]
impl AWSProvider {
    pub(crate) async fn plan_instance(
        &self,
        instance: &NodeInstance,
        template: &AWSNodeTemplate,
        capacity: CapacityType,
        number: u32,
    ) -> Result<LaunchPlan, InstanceError> {
        let uid = instance
            .uid()
            .filter(|v| !v.is_empty())
            .ok_or(Invalid("missing NodeInstance UID"))?;
        let pool = instance
            .labels()
            .get(LABEL_NODE_POOL)
            .filter(|v| !v.is_empty())
            .ok_or(Invalid("missing NodePool label"))?;
        let mut prepared = self
            .ensure_launch_templates(instance, template, capacity)
            .await?;
        if prepared.tags.get(CLUSTER_TAG).map(String::as_str) != self.cluster_name() {
            return Err(Invalid("launch template belongs to another cluster"));
        }
        prepared.tags.insert(NODE_INSTANCE_TAG.into(), uid.clone());
        prepared.tags.insert(LABEL_NODE_POOL.into(), pool.clone());
        let attempt = prepared.launch_attempt(self.region(), &uid, capacity, number)?;
        let request = prepared.into_fleet(capacity, &attempt.client_token);
        Ok(LaunchPlan {
            request,
            uid,
            attempt,
        })
    }

    /// Send only the recorded attempt. An empty lookup after a lost response is
    /// inconclusive, so never issue a second Fleet request here.
    pub(crate) async fn create_instance(
        &self,
        plan: LaunchPlan,
        recorded: &LaunchAttempt,
    ) -> Result<EC2Instance, InstanceError> {
        if plan.attempt() != recorded {
            return Err(InstanceError::AttemptChanged);
        }
        let result = match plan.request.send_with(&self.ec2).await {
            Ok(output) => {
                self.invalidate_launch_templates(&recorded.missing_templates(output.errors()))
                    .await;
                EC2Instance::from_fleet(output, recorded.capacity_type)
            }
            Err(e) => {
                if LaunchFailure::from_code(e.code()) == LaunchFailure::TemplateNotFound {
                    self.invalidate_launch_templates(&recorded.template_ids())
                        .await;
                }
                Err(InstanceError::Create(Box::new(e)))
            }
        };
        let launch = match result {
            Err(error) if error.failure() == Some(LaunchFailure::Unknown) => error,
            other => return other,
        };
        match self.get_instance(&plan.uid, None).await {
            Ok(Some(instance)) => Ok(instance),
            Ok(None) => Err(launch),
            Err(lookup) => Err(InstanceError::Recovery {
                launch: Box::new(launch),
                lookup: Box::new(lookup),
            }),
        }
    }

    /// Look up an ID directly, or find the instance by ownership after a lost response.
    /// None means not visible at this time, not proof that CreateFleet failed.
    pub(crate) async fn get_instance(
        &self,
        uid: &str,
        id: Option<&str>,
    ) -> Result<Option<EC2Instance>, InstanceError> {
        let cluster = self.cluster_name().ok_or(Invalid("missing clusterName"))?;
        if uid.is_empty() || id == Some("") {
            return Err(Invalid("empty NodeInstance UID or instance ID"));
        }
        let mut request = self.ec2.describe_instances();
        if let Some(id) = id {
            request = request.instance_ids(id);
        } else {
            let mut filters = Vec::new();
            let tags = [
                (CLUSTER_TAG.into(), cluster.into()),
                (NODE_INSTANCE_TAG.into(), uid.into()),
            ]
            .into();
            add_tag_filters(&mut filters, &tags).map_err(Invalid)?;
            request = request.set_filters(Some(filters));
        }
        let mut results = request.into_paginator().items().send();
        let mut found = None;
        while let Some(result) = results.next().await {
            let reservation = match result {
                Ok(reservation) => reservation,
                Err(e) if id.is_some() && e.code() == Some(INSTANCE_NOT_FOUND) => return Ok(None),
                Err(e) => return Err(InstanceError::Describe(Box::new(e))),
            };
            for item in reservation.instances.unwrap_or_default() {
                let instance = EC2Instance::from_ec2(item, cluster, uid, id)?;
                // EC2 can still return terminated instances for an hour.
                if id.is_none() && instance.power_state == PowerState::Terminated {
                    continue;
                }
                if found.is_some() {
                    return Err(InstanceError::Multiple);
                }
                found = Some(instance);
            }
        }
        Ok(found)
    }

    /// Recheck ownership immediately before termination. The caller waits for release.
    pub(crate) async fn terminate_instance(
        &self,
        uid: &str,
        id: &str,
    ) -> Result<Termination, InstanceError> {
        let Some(instance) = self.get_instance(uid, Some(id)).await? else {
            return Ok(Termination::NotFound);
        };
        match instance.power_state {
            PowerState::Terminated => return Ok(Termination::Terminated),
            PowerState::Terminating => return Ok(Termination::InProgress),
            _ => {}
        }
        match self.ec2.terminate_instances().instance_ids(id).send().await {
            Ok(_) => Ok(Termination::InProgress),
            Err(e) if e.code() == Some(INSTANCE_NOT_FOUND) => Ok(Termination::NotFound),
            Err(e) => Err(InstanceError::Terminate(Box::new(e))),
        }
    }
}

impl EC2Instance {
    fn from_ec2(
        instance: Instance,
        cluster: &str,
        uid: &str,
        expected_id: Option<&str>,
    ) -> Result<Self, InstanceError> {
        let id = instance
            .instance_id()
            .filter(|v| !v.is_empty())
            .ok_or(Invalid("DescribeInstances returned no instance ID"))?;
        if expected_id.is_some_and(|expected| id != expected)
            || tag_value(instance.tags(), CLUSTER_TAG) != Some(cluster)
            || tag_value(instance.tags(), NODE_INSTANCE_TAG) != Some(uid)
        {
            return Err(InstanceError::Ownership(id.into()));
        }
        let power_state = match instance.state().and_then(|s| s.name()) {
            Some(InstanceStateName::Pending) => PowerState::Starting,
            Some(InstanceStateName::Running) => PowerState::Running,
            Some(InstanceStateName::Stopping) => PowerState::Stopping,
            Some(InstanceStateName::Stopped) => PowerState::Stopped,
            Some(InstanceStateName::ShuttingDown) => PowerState::Terminating,
            Some(InstanceStateName::Terminated) => PowerState::Terminated,
            Some(_) => PowerState::Unknown,
            None => return Err(Invalid("DescribeInstances returned no state")),
        };
        let capacity_type = match instance.instance_lifecycle() {
            Some(InstanceLifecycleType::Spot) => CapacityType::Spot,
            None => CapacityType::OnDemand,
            Some(value) if value.as_str() == CapacityType::OnDemand.as_str() => {
                CapacityType::OnDemand
            }
            _ => return Err(Invalid("unsupported instance lifecycle")),
        };
        Ok(Self {
            id: id.into(),
            instance_type: instance.instance_type().map(|t| t.as_str().into()),
            zone: instance
                .placement()
                .and_then(|p| p.availability_zone())
                .map(String::from),
            image_id: instance.image_id,
            subnet_id: instance.subnet_id,
            capacity_type,
            power_state,
        })
    }
}

#[cfg(test)]
mod tests;
