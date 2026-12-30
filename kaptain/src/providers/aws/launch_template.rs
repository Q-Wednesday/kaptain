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
mod plan;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use aws_config::SdkConfig;
use aws_sdk_ec2::error::SdkError;
use aws_sdk_ec2::operation::create_launch_template::CreateLaunchTemplateError;
use aws_sdk_ec2::operation::describe_images::DescribeImagesError;
use aws_sdk_ec2::operation::describe_launch_templates::DescribeLaunchTemplatesError;
use aws_sdk_ec2::types::{
    FleetLaunchTemplateConfigRequest as TemplateConfig,
    FleetLaunchTemplateOverridesRequest as Override,
    FleetLaunchTemplateSpecificationRequest as TemplateVersion,
};
use aws_sdk_eks::operation::describe_cluster::DescribeClusterError;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use kaptain_api::aws::v1alpha1::AWSNodeTemplate;
use kaptain_api::aws::v1alpha1::node_template::{
    AMIFamily, AWSNodeTemplateStatus, BlockDeviceMapping,
};
use kaptain_api::core::v1alpha1::NodeInstance;
use kube::ResourceExt;
use serde::Serialize;
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::sync::{Mutex, OnceCell};

use self::LaunchTemplateError::Invalid;
use self::al2023::Cluster;
use self::ec2::ImageRoot;
use super::disk::DiskError;
use super::instance::FleetIdentity;
use super::{AWSProvider, sdk_error_message};
use crate::model::instance_type::CapacityType;
use crate::model::resources::ResourceError;
use crate::runtime::conditions::{READY, STATUS_TRUE, condition_status};

pub(super) const CLUSTER_TAG: &str = "kaptain.sh/cluster";

#[derive(Debug, Error)]
pub(crate) enum LaunchTemplateError {
    #[error("all matching EC2 offerings are temporarily out of capacity")]
    InsufficientCapacity,
    #[error("no free IP addresses in the matching EC2 subnets")]
    SubnetExhausted,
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
    #[error("DescribeLaunchTemplates failed: {}", sdk_error_message(.0.as_ref()))]
    DescribeTemplates(#[source] Box<SdkError<DescribeLaunchTemplatesError>>),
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

pub(super) struct PreparedTemplates {
    pub(super) subnet_ids: BTreeSet<String>,
    pub(super) excluded_overrides: Vec<usize>,
    pub(super) configs: Vec<TemplateConfig>,
    pub(super) tags: BTreeMap<String, String>,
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

    pub(super) fn cluster_name(&self) -> Option<&str> {
        self.launch_templates
            .name
            .as_deref()
            .filter(|name| !name.is_empty())
    }

    /// Prepare templates for one purchase option. This never launches an instance.
    pub(super) async fn ensure_launch_templates(
        &self,
        instance: &NodeInstance,
        template: &AWSNodeTemplate,
        capacity: CapacityType,
        replay: Option<&FleetIdentity>,
    ) -> Result<PreparedTemplates, LaunchTemplateError> {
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
        let subnets = catalog
            .subnets
            .select(&status.subnets, replay.map(|r| &r.subnet_ids));
        let (plans, subnet_ids) =
            plan::build(&catalog, instance, template, subnets, cluster, capacity)?;
        let mut groups = Vec::with_capacity(plans.len());
        let mut excluded_overrides = Vec::new();
        let mut position = 0;
        for mut plan in plans {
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
            // The plan order is deterministic and the final Fleet digest still guards replay.
            plan.overrides.retain(|offer| {
                let index = position;
                position += 1;
                let skip = match replay {
                    Some(recorded) => recorded.excluded_overrides.binary_search(&index).is_ok(),
                    None => offer
                        .instance_type()
                        .zip(offer.availability_zone())
                        .is_some_and(|(machine, zone)| {
                            catalog.is_unavailable(machine.as_str(), zone, capacity)
                        }),
                };
                if skip {
                    excluded_overrides.push(index);
                }
                !skip
            });
            if plan.overrides.is_empty() {
                continue;
            }
            let key = settings.cache_key(&data);
            let entry = templates.entry(key).await?;
            let version = entry
                .template
                .get_or_try_init(|| self.resolve_template(key, &entry.token, &settings, data))
                .await?;
            groups.push(
                TemplateConfig::builder()
                    .launch_template_specification(version.clone())
                    .set_overrides(Some(plan.overrides))
                    .build(),
            );
        }
        if groups.is_empty() {
            if !excluded_overrides.is_empty() {
                return Err(LaunchTemplateError::InsufficientCapacity);
            }
            return Err(Invalid(
                "no launch template has a compatible AL2023 AMI root volume",
            ));
        }
        Ok(PreparedTemplates {
            subnet_ids,
            excluded_overrides,
            configs: groups,
            tags: settings.tags,
        })
    }

    /// Called when EC2 reports a previously cached template is missing.
    pub(super) async fn invalidate_launch_templates(&self, ids: &[&str]) {
        if ids.is_empty() {
            return;
        }
        self.launch_templates
            .entries
            .lock()
            .await
            .retain(|_, entry| {
                entry
                    .template
                    .get()
                    .and_then(|v| v.launch_template_id())
                    .is_none_or(|id| !ids.contains(&id))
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

/// Discovery can resolve images before we support their bootstrap format.
pub(crate) fn validate_launch_family(family: &AMIFamily) -> Result<(), &'static str> {
    match family {
        AMIFamily::AL2023 => Ok(()),
        AMIFamily::Bottlerocket => {
            Err("Bottlerocket launch templates are not supported. Use AL2023.")
        }
    }
}

fn ready_status<'a>(
    instance: &NodeInstance,
    template: &'a AWSNodeTemplate,
) -> Result<&'a AWSNodeTemplateStatus, LaunchTemplateError> {
    let reference = &instance.spec.template_ref;
    if !reference.refers_to::<AWSNodeTemplate>(&template.name_any()) {
        return Err(Invalid("AWSNodeTemplate does not match spec.templateRef"));
    }
    validate_launch_family(&template.spec.ami_family).map_err(Invalid)?;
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

#[cfg(test)]
pub(super) mod tests;
