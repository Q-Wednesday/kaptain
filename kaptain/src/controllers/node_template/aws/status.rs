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

//! Build AWSNodeTemplate status and conditions for the current generation.

use std::fmt::Display;

use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, Time};
use kaptain_api::aws::v1alpha1::AWSNodeTemplate;
use kaptain_api::aws::v1alpha1::node_template::{
    AMI, AMIFamily, AWSNodeTemplateStatus, SecurityGroup, Subnet,
};

use crate::controllers::conditions::{
    INVALID_SELECTOR, READY, RESOLUTION_FAILED, STATUS_FALSE, STATUS_TRUE, STATUS_UNKNOWN,
    condition_status, set_condition, set_ready,
};
use crate::providers::aws::{
    AMIResolutionError, AMIS_READY, InstanceProfileError, SECURITY_GROUPS_READY, SUBNETS_READY,
    SecurityGroupResolutionError, SubnetResolutionError, validate_disks, validate_launch_family,
};

pub(super) const BLOCK_DEVICE_MAPPINGS_READY: &str = "BlockDeviceMappingsReady";
pub(super) const INVALID_BLOCK_DEVICE_MAPPING: &str = "InvalidBlockDeviceMapping";
pub(super) const INSTANCE_PROFILE_READY: &str = "InstanceProfileReady";
const SUBNETS_NOT_FOUND: &str = "SubnetsNotFound";
const SECURITY_GROUPS_NOT_FOUND: &str = "SecurityGroupsNotFound";
const AMI_NOT_FOUND: &str = "AMINotFound";
pub(super) const UNSUPPORTED_AMI_FAMILY: &str = "UnsupportedAMIFamily";
const ROLE_NOT_FOUND: &str = "RoleNotFound";
const INSTANCE_PROFILE_CONFLICT: &str = "InstanceProfileConflict";

pub(super) const DEPENDENCIES: [&str; 5] = [
    SUBNETS_READY,
    SECURITY_GROUPS_READY,
    AMIS_READY,
    INSTANCE_PROFILE_READY,
    BLOCK_DEVICE_MAPPINGS_READY,
];

pub(super) fn template_status(
    template: &AWSNodeTemplate,
    subnets: Result<Vec<Subnet>, SubnetResolutionError>,
    security_groups: Result<Vec<SecurityGroup>, SecurityGroupResolutionError>,
    amis: Result<Vec<AMI>, AMIResolutionError>,
    profile: Result<String, InstanceProfileError>,
    now: Time,
) -> AWSNodeTemplateStatus {
    let generation = template.metadata.generation.unwrap_or_default();
    let mut conditions = template
        .status
        .as_ref()
        .map(|status| status.conditions.clone())
        .unwrap_or_default();
    let subnets = update_candidates(
        &mut conditions,
        SUBNETS_READY,
        subnets,
        |error| matches!(error, SubnetResolutionError::InvalidSelector(_)),
        (
            SUBNETS_NOT_FOUND,
            "No subnets match the configured selectors",
        ),
        generation,
        &now,
    );
    let security_groups = update_candidates(
        &mut conditions,
        SECURITY_GROUPS_READY,
        security_groups,
        |error| matches!(error, SecurityGroupResolutionError::InvalidSelector(_)),
        (
            SECURITY_GROUPS_NOT_FOUND,
            "No security groups match the configured selectors",
        ),
        generation,
        &now,
    );
    let amis = update_candidates(
        &mut conditions,
        AMIS_READY,
        amis,
        |error| matches!(error, AMIResolutionError::InvalidSelector(_)),
        (
            AMI_NOT_FOUND,
            "No available AMIs match the configured selectors",
        ),
        generation,
        &now,
    );
    let instance_profile = update_profile(&mut conditions, profile, generation, &now);
    let (state, reason, message) = match validate_disks(&template.spec) {
        Ok(()) => (STATUS_TRUE, BLOCK_DEVICE_MAPPINGS_READY, String::new()),
        Err(error) => (
            STATUS_FALSE,
            INVALID_BLOCK_DEVICE_MAPPING,
            error.to_string(),
        ),
    };
    set_condition(
        &mut conditions,
        BLOCK_DEVICE_MAPPINGS_READY,
        state,
        reason,
        message,
        generation,
        &now,
    );
    update_ready(&mut conditions, &template.spec.ami_family, generation, &now);
    AWSNodeTemplateStatus {
        subnets,
        security_groups,
        amis,
        instance_profile,
        conditions,
    }
}

fn update_ready(conditions: &mut Vec<Condition>, family: &AMIFamily, generation: i64, now: &Time) {
    if let Err(message) = validate_launch_family(family) {
        return set_condition(
            conditions,
            READY,
            STATUS_FALSE,
            UNSUPPORTED_AMI_FAMILY,
            message.into(),
            generation,
            now,
        );
    }
    let states = DEPENDENCIES.map(|kind| condition_status(conditions, kind, Some(generation)));
    let (status, message) = if states.contains(&STATUS_FALSE) {
        (
            STATUS_FALSE,
            "One or more template dependencies are not ready",
        )
    } else if states.iter().all(|state| *state == STATUS_TRUE) {
        (STATUS_TRUE, "")
    } else {
        (
            STATUS_UNKNOWN,
            "Template dependency resolution is incomplete",
        )
    };
    set_ready(conditions, status, message.to_owned(), generation, now);
}

fn update_profile(
    conditions: &mut Vec<Condition>,
    result: Result<String, InstanceProfileError>,
    generation: i64,
    now: &Time,
) -> Option<String> {
    use InstanceProfileError as Error;

    let (status, reason) = match &result {
        Ok(_) => (STATUS_TRUE, INSTANCE_PROFILE_READY),
        Err(Error::RoleNotFound(_)) => (STATUS_FALSE, ROLE_NOT_FOUND),
        Err(Error::Conflict(_)) => (STATUS_FALSE, INSTANCE_PROFILE_CONFLICT),
        Err(Error::Request { .. } | Error::Unconfirmed(_)) => (STATUS_UNKNOWN, RESOLUTION_FAILED),
    };
    let message = result
        .as_ref()
        .err()
        .map_or_else(String::new, ToString::to_string);
    set_condition(
        conditions,
        INSTANCE_PROFILE_READY,
        status,
        reason,
        message,
        generation,
        now,
    );
    result.ok()
}

fn update_candidates<T, E: Display>(
    conditions: &mut Vec<Condition>,
    kind: &str,
    result: Result<Vec<T>, E>,
    invalid_selector: impl FnOnce(&E) -> bool,
    (not_found, message): (&str, &str),
    generation: i64,
    now: &Time,
) -> Vec<T> {
    let (candidates, state, reason, message) = match result {
        Ok(items) if !items.is_empty() => (items, STATUS_TRUE, kind, String::new()),
        Ok(items) => (items, STATUS_FALSE, not_found, message.to_owned()),
        Err(error) if invalid_selector(&error) => (
            Vec::new(),
            STATUS_FALSE,
            INVALID_SELECTOR,
            error.to_string(),
        ),
        Err(error) => (
            Vec::new(),
            STATUS_UNKNOWN,
            RESOLUTION_FAILED,
            error.to_string(),
        ),
    };
    set_condition(conditions, kind, state, reason, message, generation, now);
    candidates
}
