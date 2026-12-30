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

use std::collections::{BTreeMap, BTreeSet};

use aws_sdk_ec2::error::ProvideErrorMetadata;
use aws_sdk_ec2::operation::create_fleet::builders::CreateFleetInputBuilder;
use aws_sdk_ec2::types::{CreateFleetError, Instance, InstanceLifecycleType, InstanceStateName};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use kaptain_api::aws::v1alpha1::AWSNodeTemplate;
use kaptain_api::core::v1alpha1::NodeInstance;
use kaptain_api::core::v1alpha1::node_instance::PowerState;
use kube::ResourceExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use self::InstanceError::Invalid;
pub(super) use self::error::{FleetFailure, InstanceError};
use super::error_code::INSTANCE_NOT_FOUND;
use super::fleet::single_offering;
use super::launch_template::{CLUSTER_TAG, PreparedTemplates};
use super::{AWSProvider, add_tag_filters, tag_value};
use crate::labels::LABEL_NODE_POOL;
use crate::model::instance_type::{CapacityType, InstanceResources};
use crate::providers::instance::{
    CloudInstance, InstanceProvider, LaunchAttempt, LaunchFailure, LaunchPlan, Termination,
};

pub(super) const NODE_INSTANCE_TAG: &str = "kaptain.sh/nodeinstance-uid";
pub(super) const SUBNET_ID: &str = "aws.kaptain.sh/subnet-id";
pub(super) const SECURITY_GROUP_IDS: &str = "aws.kaptain.sh/security-group-ids";

pub(super) fn user_data_digest(script: &str) -> String {
    let digest = URL_SAFE_NO_PAD.encode(Sha256::digest(script));
    format!("sha256:{digest}")
}

pub(super) fn valid_user_data_digest(digest: &str) -> bool {
    digest
        .strip_prefix("sha256:")
        .is_some_and(|value| URL_SAFE_NO_PAD.decode_slice(value, &mut [0; 32]) == Ok(32))
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FleetIdentity {
    client_token: String,
    templates: Vec<(String, String)>,
    digest: String,
    // Older attempts used every override. Keep only skipped positions in the annotation.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) excluded_overrides: Vec<usize>,
    pub(super) subnet_ids: BTreeSet<String>,
}

impl PreparedTemplates {
    fn launch_attempt(
        &self,
        region: &str,
        uid: &str,
        capacity: CapacityType,
        number: u32,
    ) -> Result<LaunchAttempt<FleetIdentity>, InstanceError> {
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
            capacity_type: capacity,
            identity: FleetIdentity {
                client_token: format!("{uid}-{number}"),
                templates,
                digest: URL_SAFE_NO_PAD.encode(Sha256::digest(bytes)),
                excluded_overrides: self.excluded_overrides.clone(),
                subnet_ids: self.subnet_ids.clone(),
            },
        })
    }
}

impl FleetIdentity {
    fn template_ids(&self) -> Vec<&str> {
        self.templates.iter().map(|(id, _)| id.as_str()).collect()
    }

    /// Without an ID we must recheck the submitted templates by name on the next plan.
    fn missing_templates(&self, errors: &[CreateFleetError]) -> Vec<&str> {
        let mut missing = Vec::new();
        for error in errors {
            if FleetFailure::from_code(error.error_code()) != FleetFailure::TemplateNotFound {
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

impl InstanceProvider for AWSProvider {
    type Template = AWSNodeTemplate;
    type Request = CreateFleetInputBuilder;
    type Identity = FleetIdentity;
    type Error = InstanceError;

    fn provider_id(&self, zone: &str, id: &str) -> String {
        format!("aws:///{zone}/{id}")
    }

    fn instance_id(provider_id: &str) -> Option<&str> {
        provider_id.rsplit_once('/').map(|(_, id)| id)
    }

    async fn resolve_launch(
        &self,
        template: &AWSNodeTemplate,
        instance: &CloudInstance,
        cpu_baseline: Option<&str>,
    ) -> Result<InstanceResources, InstanceError> {
        let machine = instance
            .instance_type
            .as_deref()
            .ok_or(Invalid("missing EC2 instance type"))?;
        if instance.image_id.as_deref().is_none_or(str::is_empty) {
            return Err(Invalid("missing EC2 image ID"));
        }
        let catalog = self
            .instance_types()
            .await
            .ok_or(Invalid("EC2 instance types not ready"))?;
        Ok(catalog
            .with_cpu_baseline(cpu_baseline)?
            .launched_resources(template, machine)?)
    }

    async fn registration_labels(&self, machine: &str) -> Option<BTreeMap<String, String>> {
        self.instance_types().await?.registration_labels(machine)
    }

    fn launch_failure(error: &InstanceError, replayed: bool) -> LaunchFailure {
        // A rejected API call cannot rule out an earlier accepted request.
        if replayed && !matches!(error, InstanceError::Rejected(_)) {
            return LaunchFailure::Unknown;
        }
        match error.failure() {
            Some(FleetFailure::TemplateNotFound | FleetFailure::Throttled) => LaunchFailure::Retry,
            Some(FleetFailure::Capacity) => LaunchFailure::Capacity,
            Some(FleetFailure::Rejected) => LaunchFailure::Rejected,
            Some(FleetFailure::Unknown) | None => LaunchFailure::Unknown,
        }
    }

    fn template_snapshot(template: &AWSNodeTemplate) -> String {
        let mut spec = template.spec.clone();
        spec.user_data = spec.user_data.as_deref().map(user_data_digest);
        serde_json::to_string(&spec).expect("serializable AWSNodeTemplate spec")
    }

    async fn plan_instance(
        &self,
        instance: &NodeInstance,
        template: &AWSNodeTemplate,
        capacity: CapacityType,
        number: u32,
        replay: Option<&FleetIdentity>,
    ) -> Result<LaunchPlan<Self>, InstanceError> {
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
            .ensure_launch_templates(instance, template, capacity, replay)
            .await?;
        if prepared.tags.get(CLUSTER_TAG).map(String::as_str) != self.cluster_name() {
            return Err(Invalid("launch template belongs to another cluster"));
        }
        prepared.tags.insert(NODE_INSTANCE_TAG.into(), uid.clone());
        prepared.tags.insert(LABEL_NODE_POOL.into(), pool.clone());
        let attempt = prepared.launch_attempt(self.region(), &uid, capacity, number)?;
        let request = prepared.into_fleet(capacity, &attempt.identity.client_token);
        Ok(LaunchPlan {
            request,
            uid,
            attempt,
        })
    }

    /// Send only the recorded attempt. An empty lookup after a lost response is
    /// inconclusive, so never issue a second Fleet request here.
    async fn create_instance(
        &self,
        plan: LaunchPlan<Self>,
        recorded: &LaunchAttempt<FleetIdentity>,
    ) -> Result<CloudInstance, InstanceError> {
        if &plan.attempt != recorded {
            return Err(InstanceError::AttemptChanged);
        }
        let single = single_offering(&plan.request);
        let capacity = recorded.capacity_type;
        let result = match plan.request.send_with(&self.ec2).await {
            Ok(output) => {
                self.invalidate_launch_templates(
                    &recorded.identity.missing_templates(output.errors()),
                )
                .await;
                self.fleet_result(output, capacity, single.as_ref()).await
            }
            Err(e) => {
                match (FleetFailure::from_code(e.code()), single) {
                    (FleetFailure::TemplateNotFound, _) => {
                        self.invalidate_launch_templates(&recorded.identity.template_ids())
                            .await;
                    }
                    (FleetFailure::Capacity, Some(offer)) => {
                        self.record_shortages(capacity, vec![offer]).await;
                    }
                    _ => {}
                }
                Err(InstanceError::Create(Box::new(e)))
            }
        };
        let launch = match result {
            Err(error) if error.failure() == Some(FleetFailure::Unknown) => error,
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
    async fn get_instance(
        &self,
        uid: &str,
        id: Option<&str>,
    ) -> Result<Option<CloudInstance>, InstanceError> {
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
                let instance = CloudInstance::from_ec2(item, cluster, uid, id)?;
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
    async fn terminate_instance(&self, uid: &str, id: &str) -> Result<Termination, InstanceError> {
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

impl CloudInstance {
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
        // A partial group list must not look like a confirmed change.
        let mut security_group_ids = instance
            .security_groups()
            .iter()
            .map(|group| group.group_id().filter(|id| !id.is_empty()))
            .collect::<Option<Vec<_>>>()
            .unwrap_or_default();
        let mut annotations = BTreeMap::new();
        if let Some(subnet) = instance.subnet_id().filter(|id| !id.is_empty()) {
            annotations.insert(SUBNET_ID.into(), subnet.into());
        }
        if !security_group_ids.is_empty() {
            security_group_ids.sort_unstable();
            security_group_ids.dedup();
            annotations.insert(SECURITY_GROUP_IDS.into(), security_group_ids.join(","));
        }
        Ok(Self {
            id: id.into(),
            instance_type: instance.instance_type().map(|t| t.as_str().into()),
            zone: instance
                .placement()
                .and_then(|p| p.availability_zone())
                .map(String::from),
            image_id: instance.image_id,
            annotations,
            capacity_type,
            power_state,
        })
    }
}

#[cfg(test)]
mod tests;
