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

//! Match NodeInstance requirements and group EC2 offerings by launch template.

use std::collections::BTreeMap;

use kaptain_api::aws::v1alpha1::AWSNodeTemplate;
use kaptain_api::aws::v1alpha1::node_template::{AWSNodeTemplateStatus, Subnet};
use kaptain_api::core::v1alpha1::NodeInstance;
use kaptain_api::core::v1alpha1::node_pool::{Requirement, RequirementOperator};
use kube::ResourceExt;

use super::LaunchTemplateError::{self, Invalid};
use super::{Cluster, Override, Plan, TemplateData};
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_INSTANCE_TYPE, LABEL_ZONE};
use crate::model::instance_type::{CapacityType, InstanceType};
use crate::model::requirements::satisfies;
use crate::model::resources::{RESOURCE_PODS, Requests};
use crate::providers::aws::disk::DiskSizes;
use crate::providers::aws::instance_type::InstanceTypeCatalog;

const NO_OFFERINGS: LaunchTemplateError = Invalid("no EC2 offerings satisfy the NodeInstance");

// Only these inputs vary between machines in a single planning call.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct LaunchGroup<'a> {
    image_id: &'a str,
    max_pods: i64,
    disks: DiskSizes,
}

pub(super) fn build(
    catalog: &InstanceTypeCatalog,
    instance: &NodeInstance,
    template: &AWSNodeTemplate,
    status: &AWSNodeTemplateStatus,
    cluster: &Cluster,
    capacity: CapacityType,
) -> Result<Vec<Plan>, LaunchTemplateError> {
    let requirements = resolve_requirements(instance, &status.subnets, capacity)?;
    let catalog = catalog
        .clone()
        .with_cpu_baseline(instance.spec.cpu_normalization_baseline.as_deref())?;
    let groups = group_offerings(&catalog, template, &requirements)?;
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
