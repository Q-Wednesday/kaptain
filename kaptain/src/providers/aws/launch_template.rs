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

//! Resolve a NodeInstance into reusable AL2023 launch templates and real EC2 offerings.

mod al2023;
mod ec2;
mod mime;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use aws_config::SdkConfig;
use aws_sdk_ec2::error::SdkError;
use aws_sdk_ec2::operation::create_launch_template::CreateLaunchTemplateError;
use aws_sdk_ec2::operation::describe_images::DescribeImagesError;
use aws_sdk_ec2::types::{
    FleetLaunchTemplateConfigRequest as TemplateConfig,
    FleetLaunchTemplateOverridesRequest as Override,
    FleetLaunchTemplateSpecificationRequest as TemplateVersion,
};
use aws_sdk_eks::operation::describe_cluster::DescribeClusterError;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use kaptain_api::v1alpha1::aws_node_template::{
    AMIFamily, AWSNodeTemplateStatus, BlockDeviceMapping, Subnet,
};
use kaptain_api::v1alpha1::node_pool::{Requirement, RequirementOperator};
use kaptain_api::v1alpha1::{AWSNodeTemplate, NodeInstance};
use kube::{Resource, ResourceExt};
use serde::Serialize;
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::sync::{Mutex, OnceCell};

use self::LaunchTemplateError::Invalid;
use self::al2023::Cluster;
use self::ec2::ImageRoot;
use super::disk::{DiskError, DiskSizes};
use super::instance_type::InstanceTypeCatalog;
use super::{AWSProvider, sdk_error_message};
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_INSTANCE_TYPE, LABEL_ZONE};
use crate::providers::instance_type::{CapacityType, InstanceType, RESOURCE_PODS};
use crate::runtime::conditions::{READY, STATUS_TRUE, condition_status};
use crate::scheduling::requirements::satisfies;
use crate::scheduling::resources::{Requests, ResourceError};

const CLUSTER_TAG: &str = "kaptain.sh/cluster";
const NO_OFFERINGS: LaunchTemplateError = Invalid("no EC2 offerings satisfy the NodeInstance");

#[derive(Debug, Error)]
pub(super) enum LaunchTemplateError {
    #[error("{0}")]
    Invalid(&'static str),
    #[error(transparent)]
    Disk(#[from] DiskError),
    #[error(transparent)]
    Resource(#[from] ResourceError),
    #[error("DescribeCluster failed: {}", sdk_error_message(.0.as_ref()))]
    DescribeCluster(#[source] Box<SdkError<DescribeClusterError>>),
    #[error("DescribeImages failed: {}", sdk_error_message(.0.as_ref()))]
    DescribeImages(#[source] Box<SdkError<DescribeImagesError>>),
    #[error("CreateLaunchTemplate failed: {}", sdk_error_message(.0.as_ref()))]
    Create(#[source] Box<SdkError<CreateLaunchTemplateError>>),
}

type Key = [u8; 32];

pub(super) struct LaunchTemplates {
    eks: aws_sdk_eks::Client,
    name: Option<String>,
    cluster: OnceCell<Cluster>,
    roots: Mutex<HashMap<String, Arc<OnceCell<ImageRoot>>>>,
    entries: Mutex<HashMap<Key, Arc<Entry>>>,
}

struct Entry {
    token: String,
    template: OnceCell<TemplateVersion>,
}

#[derive(Serialize)]
struct LaunchSettings {
    profile: String,
    security_groups: Vec<String>,
    tags: BTreeMap<String, String>,
}

impl LaunchSettings {
    fn new(
        template: &AWSNodeTemplate,
        status: &AWSNodeTemplateStatus,
        cluster: &Cluster,
    ) -> Result<Self, LaunchTemplateError> {
        let profile = status
            .instance_profile
            .as_ref()
            .filter(|name| !name.is_empty())
            .ok_or(Invalid("missing instance profile"))?;
        let mut security_groups: Vec<_> = status
            .security_groups
            .iter()
            .map(|sg| sg.id.clone())
            .collect();
        security_groups.sort_unstable();
        security_groups.dedup();
        if security_groups.first().is_none_or(String::is_empty) {
            return Err(Invalid("missing security group ID"));
        }
        let mut tags = template.spec.tags.clone();
        tags.insert(CLUSTER_TAG.into(), cluster.name.clone());
        tags.insert(
            super::OWNER_TAG.into(),
            template
                .uid()
                .ok_or(Invalid("missing AWSNodeTemplate UID"))?,
        );
        Ok(Self {
            profile: profile.clone(),
            security_groups,
            tags,
        })
    }

    fn cache_key(&self, template: &TemplateData) -> Key {
        let data = serde_json::to_vec(&(self, template)).expect("serializable launch settings");
        Sha256::digest(data).into()
    }
}

// Only these inputs vary between machines in a single planning call.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct LaunchGroup<'a> {
    image_id: &'a str,
    max_pods: i64,
    disks: DiskSizes,
}

struct Plan {
    template: TemplateData,
    overrides: Vec<Override>,
}

#[derive(Serialize)]
struct TemplateData {
    image_id: String,
    disks: Vec<BlockDeviceMapping>,
    user_data: String,
}

impl AWSProvider {
    pub(crate) fn with_cluster_name(mut self, name: Option<String>) -> Self {
        self.launch_templates.name = name;
        self.launch_templates.cluster.take();
        self
    }
}

// Only the AWS Fleet caller needs these operations. Keep them off the public API.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "consumed by the upcoming Fleet integration")
)]
impl AWSProvider {
    /// Prepare templates for one purchase option. This never launches an instance.
    pub(super) async fn ensure_launch_templates(
        &self,
        instance: &NodeInstance,
        template: &AWSNodeTemplate,
        capacity: CapacityType,
    ) -> Result<Vec<TemplateConfig>, LaunchTemplateError> {
        let status = ready_status(instance, template)?;
        let catalog = self
            .instance_types()
            .await
            .ok_or(Invalid("EC2 instance types not ready"))?;
        let templates = &self.launch_templates;
        let cluster = templates
            .cluster
            .get_or_try_init(|| templates.describe_cluster())
            .await?;
        let settings = LaunchSettings::new(template, status, cluster)?;
        let plans = plans(&catalog, instance, template, status, cluster, capacity)?;
        let mut groups = Vec::with_capacity(plans.len());
        for plan in plans {
            let data = plan.template;
            let root = self.image_root(&data.image_id).await?;
            if !root.supports(&data.disks) {
                tracing::debug!(
                    image_id = data.image_id,
                    ?root,
                    "Skipping incompatible AL2023 root volume"
                );
                continue;
            }
            let entry = templates.entry(settings.cache_key(&data)).await?;
            let version = entry
                .template
                .get_or_try_init(|| self.create_template(&entry.token, &settings, data))
                .await?;
            groups.push(
                TemplateConfig::builder()
                    .launch_template_specification(version.clone())
                    .set_overrides(Some(plan.overrides))
                    .build(),
            );
        }
        if groups.is_empty() {
            return Err(Invalid(
                "no launch template has a compatible AL2023 AMI root volume",
            ));
        }
        Ok(groups)
    }

    /// Called when EC2 reports a previously cached template is missing.
    pub(super) async fn invalidate_launch_template(&self, id: &str) {
        self.launch_templates
            .entries
            .lock()
            .await
            .retain(|_, entry| {
                entry
                    .template
                    .get()
                    .is_none_or(|v| v.launch_template_id() != Some(id))
            });
    }
}

impl LaunchTemplates {
    pub(super) fn new(config: &SdkConfig) -> Self {
        Self {
            eks: aws_sdk_eks::Client::new(config),
            name: None,
            cluster: OnceCell::new(),
            roots: Mutex::default(),
            entries: Mutex::default(),
        }
    }

    // Keep the same token if EC2 created the template but its response was lost.
    async fn entry(&self, key: Key) -> Result<Arc<Entry>, LaunchTemplateError> {
        let mut entries = self.entries.lock().await;
        if let Some(entry) = entries.get(&key) {
            return Ok(entry.clone());
        }
        let mut random = [0; 16];
        getrandom::fill(&mut random).map_err(|_| Invalid("failed to generate EC2 client token"))?;
        let entry = Arc::new(Entry {
            token: URL_SAFE_NO_PAD.encode(random),
            template: OnceCell::new(),
        });
        entries.insert(key, entry.clone());
        Ok(entry)
    }
}

fn ready_status<'a>(
    instance: &NodeInstance,
    template: &'a AWSNodeTemplate,
) -> Result<&'a AWSNodeTemplateStatus, LaunchTemplateError> {
    let reference = &instance.spec.template_ref;
    if reference.kind != AWSNodeTemplate::kind(&()) || reference.name != template.name_any() {
        return Err(Invalid("AWSNodeTemplate does not match spec.templateRef"));
    }
    if !matches!(template.spec.ami_family, AMIFamily::AL2023) {
        return Err(Invalid("only AL2023 launch templates are supported"));
    }
    template
        .status
        .as_ref()
        .filter(|status| {
            template.metadata.deletion_timestamp.is_none()
                && condition_status(&status.conditions, READY, template.metadata.generation)
                    == STATUS_TRUE
        })
        .ok_or(Invalid(
            "AWSNodeTemplate is not ready for its current generation",
        ))
}

fn plans(
    catalog: &InstanceTypeCatalog,
    instance: &NodeInstance,
    template: &AWSNodeTemplate,
    status: &AWSNodeTemplateStatus,
    cluster: &Cluster,
    capacity: CapacityType,
) -> Result<Vec<Plan>, LaunchTemplateError> {
    let requirements = resolve_requirements(instance, &status.subnets, capacity)?;
    let groups = group_offerings(catalog, template, &requirements)?;
    let mut plans = Vec::with_capacity(groups.len());
    for (group, overrides) in groups {
        let data = TemplateData {
            image_id: group.image_id.into(),
            disks: group.disks.mappings(&template.spec)?,
            user_data: cluster.user_data(
                instance,
                capacity,
                group.max_pods,
                template.spec.user_data.as_deref(),
            )?,
        };
        plans.push(Plan {
            template: data,
            overrides,
        });
    }
    Ok(plans)
}

struct LaunchRequirements<'a> {
    names: &'a [String],
    rules: Vec<&'a Requirement>,
    labels: &'a BTreeMap<String, String>,
    requests: Requests<'a>,
    subnets: BTreeMap<&'a str, &'a str>,
    capacity: CapacityType,
}

fn resolve_requirements<'a>(
    instance: &'a NodeInstance,
    subnets: &'a [Subnet],
    capacity: CapacityType,
) -> Result<LaunchRequirements<'a>, LaunchTemplateError> {
    let labels = instance.labels();
    let mut subnets = select_subnets(subnets);
    if let Some(zone) = labels.get(LABEL_ZONE) {
        subnets.retain(|z, _| *z == zone);
    }
    let mut names = None;
    let mut rules = Vec::new();
    for rule in &instance.spec.requirements {
        match (rule.key.as_str(), &rule.operator) {
            // Catalog lookup enforces just the first allowlist.
            (LABEL_INSTANCE_TYPE, RequirementOperator::In) if names.is_none() => {
                names = Some(rule.values.as_slice());
            }
            (LABEL_ZONE, _) => subnets.retain(|zone, _| satisfies(rule, Some(zone))),
            (LABEL_CAPACITY_TYPE, _) => {
                if !satisfies(rule, Some(capacity.as_str())) {
                    return Err(NO_OFFERINGS);
                }
            }
            _ => rules.push(rule),
        }
    }
    let names = names.ok_or(Invalid("NodeInstance has no instance type allowlist"))?;
    if subnets.is_empty()
        || labels
            .get(LABEL_CAPACITY_TYPE)
            .is_some_and(|v| v != capacity.as_str())
    {
        return Err(NO_OFFERINGS);
    }

    Ok(LaunchRequirements {
        names,
        rules,
        labels,
        requests: Requests::from_list(&instance.spec.requests)?,
        subnets,
        capacity,
    })
}

// Status has no free IP counts. Pick the lowest subnet ID in each zone.
fn select_subnets(subnets: &[Subnet]) -> BTreeMap<&str, &str> {
    let mut selected = BTreeMap::new();
    for subnet in subnets.iter().filter(|s| !s.id.is_empty()) {
        let id = selected
            .entry(subnet.zone.as_str())
            .or_insert(subnet.id.as_str());
        *id = (*id).min(subnet.id.as_str());
    }
    selected
}

impl LaunchRequirements<'_> {
    fn matches(&self, machine: &InstanceType) -> bool {
        self.requests.fits_free(&machine.allocatable)
            && self
                .labels
                .iter()
                .all(|(key, value)| machine.labels.get(key).is_none_or(|v| v == value))
            && self.rules.iter().all(|rule| {
                let value = machine
                    .labels
                    .get(&rule.key)
                    .or_else(|| self.labels.get(&rule.key));
                satisfies(rule, value.map(String::as_str))
            })
    }
}

type Groups<'a> = BTreeMap<LaunchGroup<'a>, Vec<Override>>;

fn group_offerings<'a>(
    catalog: &InstanceTypeCatalog,
    template: &'a AWSNodeTemplate,
    requirements: &LaunchRequirements<'_>,
) -> Result<Groups<'a>, LaunchTemplateError> {
    let mut groups = Groups::new();
    for (machine, image_id, disks) in catalog.launch_candidates(template, requirements.names)? {
        if !requirements.matches(&machine) {
            continue;
        }
        let group = LaunchGroup {
            image_id,
            max_pods: machine.allocatable[RESOURCE_PODS],
            disks,
        };
        let overrides = groups.entry(group).or_default();
        for offer in machine.offerings {
            if offer.capacity_type != requirements.capacity {
                continue;
            }
            let Some(subnet) = requirements.subnets.get(offer.zone.as_str()) else {
                continue;
            };
            overrides.push(
                Override::builder()
                    .instance_type(machine.name.as_str().into())
                    .availability_zone(offer.zone)
                    .subnet_id(*subnet)
                    .build(),
            );
        }
    }
    groups.retain(|_, overrides| !overrides.is_empty());
    if groups.is_empty() {
        return Err(NO_OFFERINGS);
    }
    Ok(groups)
}

#[cfg(test)]
mod tests;
