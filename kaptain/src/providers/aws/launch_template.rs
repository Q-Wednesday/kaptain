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
mod mime;

use std::collections::BTreeMap;

use aws_config::SdkConfig;
use aws_sdk_ec2::error::SdkError;
use aws_sdk_ec2::types::FleetLaunchTemplateOverridesRequest as Override;
use aws_sdk_eks::operation::describe_cluster::DescribeClusterError;
use kaptain_api::v1alpha1::aws_node_template::{
    AMIFamily, AWSNodeTemplateStatus, BlockDeviceMapping, Subnet,
};
use kaptain_api::v1alpha1::node_pool::{Requirement, RequirementOperator};
use kaptain_api::v1alpha1::{AWSNodeTemplate, NodeInstance};
use kube::{Resource, ResourceExt};
use thiserror::Error;
use tokio::sync::OnceCell;

use self::LaunchTemplateError::Invalid;
use self::al2023::Cluster;
use super::disk::{DiskError, DiskSizes};
use super::instance_type::InstanceTypeCatalog;
use super::{AWSProvider, sdk_error_message};
use crate::conditions::{READY, STATUS_TRUE, condition_status};
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_INSTANCE_TYPE, LABEL_ZONE};
use crate::providers::instance_type::{CapacityType, InstanceType, RESOURCE_PODS};
use crate::scheduling::requirements::satisfies;
use crate::scheduling::resources::{Requests, ResourceError};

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
}

pub(super) struct LaunchTemplates {
    eks: aws_sdk_eks::Client,
    name: Option<String>,
    cluster: OnceCell<Cluster>,
}

// Only these inputs vary between machines in a single planning call.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct LaunchGroup<'a> {
    image_id: &'a str,
    max_pods: i64,
    disks: DiskSizes,
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "used during EC2 launch template creation")
)]
struct Plan {
    image_id: String,
    disks: Vec<BlockDeviceMapping>,
    user_data: String,
    overrides: Vec<Override>,
}

impl AWSProvider {
    pub(crate) fn with_cluster_name(mut self, name: Option<String>) -> Self {
        self.launch_templates.name = name;
        self.launch_templates.cluster.take();
        self
    }
}

impl LaunchTemplates {
    pub(super) fn new(config: &SdkConfig) -> Self {
        Self {
            eks: aws_sdk_eks::Client::new(config),
            name: None,
            cluster: OnceCell::new(),
        }
    }
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "used during EC2 launch template creation")
)]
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

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "used during EC2 launch template creation")
)]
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
    groups
        .into_iter()
        .map(|(group, overrides)| group.render(overrides, instance, template, cluster, capacity))
        .collect()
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

impl LaunchGroup<'_> {
    fn render(
        self,
        overrides: Vec<Override>,
        instance: &NodeInstance,
        template: &AWSNodeTemplate,
        cluster: &Cluster,
        capacity: CapacityType,
    ) -> Result<Plan, LaunchTemplateError> {
        Ok(Plan {
            image_id: self.image_id.into(),
            disks: self.disks.mappings(&template.spec)?,
            user_data: cluster.user_data(
                instance,
                capacity,
                self.max_pods,
                template.spec.user_data.as_deref(),
            )?,
            overrides,
        })
    }
}

#[cfg(test)]
mod tests;
