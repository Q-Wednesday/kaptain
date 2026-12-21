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

//! Condition updates, types, and reasons shared by resource controllers.

use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, Time};
use kaptain_api::v1alpha1::NodeInstance;

pub(crate) use crate::runtime::conditions::{
    READY, STATUS_FALSE, STATUS_TRUE, STATUS_UNKNOWN, condition_status, current_condition,
};

pub(crate) const LAUNCHED: &str = "Launched";
pub(super) const LAUNCH_PENDING: &str = "LaunchPending";
pub(super) const LAUNCH_REJECTED: &str = "LaunchRejected";
pub(crate) const INITIALIZED: &str = "Initialized";
pub(crate) const FAILED: &str = "Failed";
pub(crate) const RELEASED: &str = "Released";
pub(crate) const SUBNETS_READY: &str = "SubnetsReady";
pub(crate) const SECURITY_GROUPS_READY: &str = "SecurityGroupsReady";
pub(crate) const BLOCK_DEVICE_MAPPINGS_READY: &str = "BlockDeviceMappingsReady";
pub(crate) const INVALID_BLOCK_DEVICE_MAPPING: &str = "InvalidBlockDeviceMapping";
pub(crate) const AMIS_READY: &str = "AMIsReady";
pub(crate) const INSTANCE_PROFILE_READY: &str = "InstanceProfileReady";

pub(crate) const SUBNETS_NOT_FOUND: &str = "SubnetsNotFound";
pub(crate) const SECURITY_GROUPS_NOT_FOUND: &str = "SecurityGroupsNotFound";
pub(crate) const AMI_NOT_FOUND: &str = "AMINotFound";
pub(crate) const UNSUPPORTED_AMI_FAMILY: &str = "UnsupportedAMIFamily";
pub(crate) const ROLE_NOT_FOUND: &str = "RoleNotFound";
pub(crate) const INSTANCE_PROFILE_CONFLICT: &str = "InstanceProfileConflict";
pub(crate) const INVALID_SELECTOR: &str = "InvalidSelector";
pub(crate) const RESOLUTION_FAILED: &str = "ResolutionFailed";
const UNHEALTHY_DEPENDENTS: &str = "UnhealthyDependents";
const RECONCILING_DEPENDENTS: &str = "ReconcilingDependents";

pub(crate) const TEMPLATE_REF_RESOLVED: &str = "TemplateRefResolved";
pub(crate) const UNSUPPORTED_KIND: &str = "UnsupportedKind";
pub(crate) const TEMPLATE_NOT_FOUND: &str = "TemplateNotFound";
pub(crate) const TEMPLATE_DELETING: &str = "TemplateDeleting";

pub(super) fn has_condition(instance: &NodeInstance, kind: &str) -> bool {
    instance.status.as_ref().is_some_and(|status| {
        condition_status(&status.conditions, kind, instance.metadata.generation) == STATUS_TRUE
    })
}

/// Keep specific failure reasons on the dependent conditions.
pub(super) fn set_ready(
    conditions: &mut Vec<Condition>,
    status: &str,
    message: String,
    generation: i64,
    now: &Time,
) {
    let reason = match status {
        STATUS_TRUE => READY,
        STATUS_FALSE => UNHEALTHY_DEPENDENTS,
        _ => RECONCILING_DEPENDENTS,
    };
    set_condition(conditions, READY, status, reason, message, generation, now);
}

/// Preserve the transition time when only the reason, message, or generation changes.
pub(crate) fn set_condition(
    conditions: &mut Vec<Condition>,
    kind: &str,
    status: &str,
    reason: &str,
    message: String,
    generation: i64,
    now: &Time,
) {
    let mut condition = Condition {
        type_: kind.to_owned(),
        status: status.to_owned(),
        observed_generation: Some(generation),
        reason: reason.to_owned(),
        message,
        last_transition_time: now.clone(),
    };
    if let Some(current) = conditions.iter_mut().find(|current| current.type_ == kind) {
        if current.status == status {
            condition.last_transition_time = current.last_transition_time.clone();
        }
        *current = condition;
    } else {
        conditions.push(condition);
    }
}
