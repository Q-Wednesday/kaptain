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

//! Resolve in-flight NodeInstance nominations from a single cache snapshot.

use std::collections::HashMap;
use std::sync::Arc;

use k8s_openapi::api::core::v1::Pod;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::NodeInstance;
use kaptain_api::v1alpha1::node_instance::PowerState;
use kube::ResourceExt;
use kube::runtime::reflector::ObjectRef;

use super::pod;
use crate::controllers::conditions::{
    FAILED, INITIALIZED, LAUNCHED, READY, REGISTERED, RELEASED, has_condition, true_since,
};
use crate::controllers::defaults::{INITIALIZATION_TIMEOUT_SECONDS, REGISTRATION_TIMEOUT_SECONDS};
use crate::controllers::node_instance::{ATTEMPT, FINALIZER};

pub(super) const NOMINATED_PODS: &str = "kaptain.sh/nominated-pods";
const NOMINATION_TIMEOUT_SECONDS: i64 = 15 * 60;

#[derive(Default)]
pub(super) struct Selection<'a> {
    pub(super) pending: Vec<&'a Pod>,
    pub(super) nominated: usize,
    // Account for pods outside the trigger batch using the very same snapshot.
    pub(super) pods: &'a [Arc<Pod>],
    reservations: HashMap<(&'a str, &'a str), Option<&'a str>>,
}

fn pod_key(pod: &Pod) -> Option<(&str, &str)> {
    Some((
        pod.metadata.namespace.as_deref()?,
        pod.metadata.name.as_deref()?,
    ))
}

impl Selection<'_> {
    // Any active nomination blocks creation, even when no single node owns the charge.
    pub(super) fn has_nomination(&self, pod: &Pod) -> bool {
        pod_key(pod).is_some_and(|key| self.reservations.contains_key(&key))
    }

    pub(super) fn reservation(&self, pod: &Pod) -> Option<&str> {
        if pod.metadata.deletion_timestamp.is_some() {
            return None;
        }
        self.reservations.get(&pod_key(pod)?).copied().flatten()
    }
}

pub(super) fn select<'a>(
    pods: &'a [Arc<Pod>],
    instances: &'a [Arc<NodeInstance>],
    batch: Vec<ObjectRef<Pod>>,
    now: Timestamp,
) -> Selection<'a> {
    let mut result = reservations(instances, now);
    result.pods = pods;
    let unbound: HashMap<_, _> = pods
        .iter()
        .filter_map(|pod| {
            if pod::node_name(pod).is_some() {
                return None;
            }
            Some((pod_key(pod)?, pod.as_ref()))
        })
        .collect();
    for key in batch {
        let Some(ns) = key.namespace.as_deref() else {
            continue;
        };
        let Some(&pod) = unbound.get(&(ns, key.name.as_str())) else {
            continue;
        };
        if !pod::provisionable(pod) {
            continue;
        }
        if result.has_nomination(pod) {
            result.nominated += 1;
        } else {
            result.pending.push(pod);
        }
    }
    result
}

pub(super) fn reservations(instances: &[Arc<NodeInstance>], now: Timestamp) -> Selection<'_> {
    let mut result = Selection::default();
    for instance in instances
        .iter()
        .filter(|instance| active_until(instance, now).is_some())
    {
        let Some(name) = instance.metadata.name.as_deref() else {
            continue;
        };
        for key in nominated_pods(instance).filter_map(|entry| entry.split_once('/')) {
            // Keep the key on conflicts, but do not charge a registered node arbitrarily.
            let slot = result.reservations.entry(key).or_insert(Some(name));
            if *slot != Some(name) {
                *slot = None;
            }
        }
    }

    result
}

pub(super) fn nominated_pods(instance: &NodeInstance) -> impl Iterator<Item = &str> {
    instance
        .annotations()
        .get(NOMINATED_PODS)
        .into_iter()
        .flat_map(|names| names.split(','))
        .map(str::trim)
}

// Unconfirmed Kubernetes writes have no creation timestamp yet.
pub(in crate::controllers) fn nomination_deadline(instance: &NodeInstance) -> i64 {
    instance
        .metadata
        .creation_timestamp
        .as_ref()
        .map_or(i64::MAX, |time| {
            time.0.as_second() + NOMINATION_TIMEOUT_SECONDS
        })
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
        nomination_deadline(instance)
    };
    (now.as_second() < expiry).then_some(expiry)
}
