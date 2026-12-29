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

//! Lifetime of a Pod reservation shared by provisioning and instance reconciliation.

use k8s_openapi::jiff::Timestamp;
use kaptain_api::core::v1alpha1::node_instance::PowerState;
use kaptain_api::core::v1alpha1::{NodeInstance, NodePool};
use kube::ResourceExt;
use kube::runtime::reflector::Store;

use super::conditions::{
    FAILED, INITIALIZED, LAUNCHED, READY, REGISTERED, RELEASED, has_condition, true_since,
};
use super::defaults::{INITIALIZATION_TIMEOUT_SECONDS, REGISTRATION_TIMEOUT_SECONDS};
use super::node_pool::in_retiring_pool;

pub(super) const FINALIZER: &str = "kaptain.sh/nodeinstance";
pub(super) const ATTEMPT: &str = "kaptain.sh/launch-attempt";
pub(super) const NOMINATED_PODS: &str = "kaptain.sh/nominated-pods";
const NOMINATION_TIMEOUT_SECONDS: i64 = 15 * 60;

pub(super) fn nominated_pods(instance: &NodeInstance) -> impl Iterator<Item = &str> {
    instance
        .annotations()
        .get(NOMINATED_PODS)
        .into_iter()
        .flat_map(|names| names.split(','))
        .map(str::trim)
}

// Unconfirmed Kubernetes writes have no creation timestamp yet.
pub(super) fn deadline(instance: &NodeInstance) -> i64 {
    instance
        .metadata
        .creation_timestamp
        .as_ref()
        .map_or(i64::MAX, |time| {
            time.0.as_second() + NOMINATION_TIMEOUT_SECONDS
        })
}

// A retiring machine still consumes quota, but cannot serve a pending Pod.
pub(super) fn reservation_until(
    instance: &NodeInstance,
    pools: &Store<NodePool>,
    now: Timestamp,
) -> Option<i64> {
    active_until(instance, now).filter(|_| !in_retiring_pool(pools, Some(instance), None))
}

pub(super) fn active_until(instance: &NodeInstance, now: Timestamp) -> Option<i64> {
    instance.metadata.name.as_ref()?;
    let status = instance.status.as_ref();
    if !matches!(
        status.and_then(|s| s.power_state),
        None | Some(PowerState::Starting | PowerState::Running | PowerState::Unknown)
    ) || [READY, INITIALIZED, FAILED, RELEASED]
        .into_iter()
        .any(|kind| has_condition(instance, kind))
    {
        return None;
    }
    let launched = true_since(instance, LAUNCHED);
    // The finalizer is observed before planning starts. An outstanding attempt
    // keeps the nomination even during deletion until cleanup confirms release.
    let deleting = instance.metadata.deletion_timestamp.is_some();
    if launched.is_none()
        && (instance.annotations().contains_key(ATTEMPT)
            || (!deleting && instance.finalizers().iter().any(|f| f == FINALIZER)))
    {
        return Some(i64::MAX);
    }
    if deleting {
        return None;
    }
    let expiry = if let Some(registered) = true_since(instance, REGISTERED) {
        registered + INITIALIZATION_TIMEOUT_SECONDS
    } else if let Some(launched) = launched {
        launched + REGISTRATION_TIMEOUT_SECONDS
    } else {
        deadline(instance)
    };
    (now.as_second() < expiry).then_some(expiry)
}
