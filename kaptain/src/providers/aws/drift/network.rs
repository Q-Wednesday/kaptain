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

//! Compare confirmed instance networking with the template's resolved candidates.

use std::collections::BTreeSet;

use kaptain_api::aws::v1alpha1::AWSNodeTemplate;
use kaptain_api::aws::v1alpha1::node_template::{SecurityGroup, Subnet};
use kaptain_api::core::v1alpha1::NodeInstance;
use kube::ResourceExt;

use crate::providers::aws::instance::{SECURITY_GROUP_IDS, SUBNET_ID};
use crate::providers::aws::{SECURITY_GROUPS_READY, SUBNETS_READY};
use crate::providers::drift::{DRIFTED, DriftStatus};
use crate::runtime::conditions::{STATUS_FALSE, STATUS_TRUE, condition_status, current_condition};

const SUBNET_CHANGED: &str = "SubnetChanged";
const SECURITY_GROUPS_CHANGED: &str = "SecurityGroupsChanged";

pub(super) fn check(ni: &NodeInstance, template: &AWSNodeTemplate) -> DriftStatus {
    let ready = |kind| {
        template.status.as_ref().filter(|s| {
            condition_status(&s.conditions, kind, template.metadata.generation) == STATUS_TRUE
        })
    };
    let subnets = ready(SUBNETS_READY)
        .map(|s| s.subnets.as_slice())
        .unwrap_or_default();
    let groups = ready(SECURITY_GROUPS_READY)
        .map(|s| s.security_groups.as_slice())
        .unwrap_or_default();
    subnet_drift(ni, subnets).merge(security_group_drift(ni, groups))
}

fn subnet_drift(ni: &NodeInstance, subnets: &[Subnet]) -> DriftStatus {
    let id = ni.annotations().get(SUBNET_ID).map(String::as_str);
    let matches = match id {
        None | Some("") => None,
        Some(_) if subnets.is_empty() => previous_match(ni, SUBNET_CHANGED),
        Some(id) => Some(subnets.iter().any(|s| s.id == id)),
    };
    match matches {
        Some(true) => DriftStatus::Current,
        Some(false) => DriftStatus::Changed(
            SUBNET_CHANGED,
            "The instance subnet is no longer selected by the template".into(),
        ),
        None => DriftStatus::Unknown(
            "SubnetUnresolved",
            "Cannot verify the instance subnet against the template".into(),
        ),
    }
}

fn security_group_drift(ni: &NodeInstance, groups: &[SecurityGroup]) -> DriftStatus {
    let ids = ni
        .annotations()
        .get(SECURITY_GROUP_IDS)
        .map(String::as_str)
        .unwrap_or_default();
    let ids: BTreeSet<_> = ids.split(',').map(str::trim).collect();
    let matches = if ids.contains("") {
        None
    } else if groups.is_empty() {
        previous_match(ni, SECURITY_GROUPS_CHANGED)
    } else {
        Some(ids == groups.iter().map(|g| g.id.as_str()).collect())
    };
    match matches {
        Some(true) => DriftStatus::Current,
        Some(false) => DriftStatus::Changed(
            SECURITY_GROUPS_CHANGED,
            "The instance security groups no longer match the template".into(),
        ),
        None => DriftStatus::Unknown(
            "SecurityGroupsUnresolved",
            "Cannot verify the instance security groups against the template".into(),
        ),
    }
}

// A different drift reason tells us nothing about this network check.
fn previous_match(ni: &NodeInstance, reason: &str) -> Option<bool> {
    let previous = current_condition(
        &ni.status.as_ref()?.conditions,
        DRIFTED,
        ni.metadata.generation,
    )?;
    match previous.status.as_str() {
        STATUS_FALSE => Some(true),
        STATUS_TRUE if previous.reason == reason => Some(false),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
