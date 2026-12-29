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

//! Match a launched instance to its kubelet and track first initialization.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use k8s_openapi::api::core::v1::Node;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::core::v1alpha1::NodeInstance;
use kaptain_api::core::v1alpha1::node_instance::NodeInstanceStatus;
use kube::ResourceExt;
use kube::core::FinalizerExt;
use kube::runtime::controller::Action;

use self::Registration::{InitializationTimedOut, Matched, Multiple, TimedOut, Waiting};
use super::drift::DriftCheck;
use super::{Controller, Error, FINALIZER, cpu_normalization, metadata, status};
use crate::controllers::NODE_POOL_SNAPSHOT;
use crate::controllers::conditions::{
    EPHEMERAL_TAINTS_EXIST, LAUNCHED, NODE_NOT_READY, READY, REGISTERED, RESOURCE_NOT_REGISTERED,
    STARTUP_TAINTS_EXIST, has_condition, ready_status, true_since,
};
use crate::controllers::defaults::{
    DRIFT_REFRESH_INTERVAL, INITIALIZATION_TIMEOUT_SECONDS, REGISTRATION_TIMEOUT_SECONDS,
};
use crate::controllers::ops::replace_versioned;
use crate::labels::{
    LABEL_CAPACITY_TYPE, LABEL_INITIALIZED, LABEL_INSTANCE_TYPE, LABEL_NODE_POOL, LABEL_REGISTERED,
    LABEL_ZONE,
};
use crate::model::node::{
    CPU_NORMALIZATION_RATIO, NO_EXECUTE, NO_SCHEDULE, TAINT_NOT_READY, TAINT_UNINITIALIZED,
    TAINT_UNREACHABLE, TAINT_UNREGISTERED, TAINT_UNSCHEDULABLE, unschedulable,
};
use crate::model::resources::units;
use crate::providers::drift::DriftProvider;
use crate::runtime::{CONFLICT_RETRY_INTERVAL, RETRY_INTERVAL};

pub(super) enum Registration<'a> {
    Waiting(Duration),
    TimedOut,
    Multiple,
    Matched {
        node: &'a Node,
        blocker: Option<(&'static str, String)>,
    },
    InitializationTimedOut,
}

fn initialization_remaining(ni: &NodeInstance, now: &Time) -> Duration {
    let now = now.0.as_second();
    let start = true_since(ni, REGISTERED).unwrap_or(now);
    Duration::from_secs((start + INITIALIZATION_TIMEOUT_SECONDS - now).max(0) as u64)
}

pub(super) fn registration<'a>(
    ni: &NodeInstance,
    nodes: &'a [Arc<Node>],
    now: &Time,
) -> Option<Registration<'a>> {
    let expired = initialization_remaining(ni, now).is_zero();
    match nodes {
        [node] if node.metadata.deletion_timestamp.is_none() => {
            let blocker = initialization_blocker(ni, node);
            Some(if expired && blocker.is_some() {
                InitializationTimedOut
            } else {
                Matched { node, blocker }
            })
        }
        // Once registered, a missing or ambiguous Node must never trigger instance cleanup.
        _ if expired => Some(InitializationTimedOut),
        _ if has_condition(ni, REGISTERED) => None,
        [] => {
            let remaining =
                true_since(ni, LAUNCHED)? + REGISTRATION_TIMEOUT_SECONDS - now.0.as_second();
            Some(if remaining > 0 {
                Waiting(Duration::from_secs(remaining as u64))
            } else {
                TimedOut
            })
        }
        [_] => None, // Wait for the deleting Node to leave the cache.
        _ => Some(Multiple),
    }
}

impl<P: DriftProvider> Controller<P> {
    pub(super) async fn reconcile_node(&self, ni: &NodeInstance) -> Result<Action, Error> {
        let status = ni
            .status
            .as_ref()
            .ok_or(Error::Invalid("missing NodeInstance status"))?;
        let id = status
            .provider_id
            .as_deref()
            .filter(|id| !id.is_empty())
            .ok_or(Error::Invalid("missing providerID"))?;
        // Ready describes initial delivery, not ongoing node health.
        let ready = has_condition(ni, READY);
        self.registrations.track(id, ni);
        let matches = self.registrations.matching(id).await?;
        if let [node] = matches.as_slice() {
            if let Some(name) = &status.node_name
                && node.metadata.name.as_ref() != Some(name)
            {
                return Err(Error::Invalid("registered node name changed"));
            }
            if node.metadata.deletion_timestamp.is_some() {
                if node.has_finalizer(FINALIZER) {
                    self.delete_instance(ni).await?;
                }
                return Ok(Action::await_change());
            }
            // Backfill protection for Nodes registered before the finalizer was introduced.
            if has_condition(ni, REGISTERED) && !node.has_finalizer(FINALIZER) {
                let mut updated = node.as_ref().clone();
                updated.add_finalizer(FINALIZER);
                replace_versioned(&self.node_api, &updated).await?;
                // The Node watch skips finalizer updates for ready instances.
                return Ok(Action::requeue(CONFLICT_RETRY_INTERVAL));
            }
        }
        if ready {
            return self.save_ready(ni, status.clone(), &matches).await;
        }
        // Consume the report and release only the bootstrap taint in one versioned write.
        // Recheck the observed Node before setting Initialized, even after a timeout.
        if let [node] = matches.as_slice()
            && let Some(updated) = self.cpu_normalization.release(ni, node)
        {
            replace_versioned(&self.node_api, &updated).await?;
            return Ok(Action::requeue(CONFLICT_RETRY_INTERVAL));
        }
        let now = Time(Timestamp::now());
        let Some(step) = registration(ni, &matches, &now) else {
            return Ok(Action::requeue(initialization_remaining(ni, &now)));
        };
        let updated = status::node_status(ni, &step, &now);
        let action = match step {
            Waiting(delay) => Action::requeue(delay),
            TimedOut if status == &updated => {
                if !self
                    .registrations
                    .confirmed_missing(&self.node_api, id)
                    .await?
                {
                    return Ok(Action::requeue(RETRY_INTERVAL));
                }
                // Never set Released here. The finalizer still owns a live instance.
                return status::delete_failed(&self.api, &self.events, ni, REGISTERED).await;
            }
            Matched { node, blocker } => {
                self.sync_node(ni, node, blocker.is_none()).await?;
                if blocker.is_none() {
                    return self.save_ready(ni, updated, &matches).await;
                }
                Action::requeue(initialization_remaining(ni, &now))
            }
            _ => Action::await_change(),
        };
        self.save_status(ni, updated).await?;
        Ok(action)
    }

    async fn save_ready(
        &self,
        ni: &NodeInstance,
        mut status: NodeInstanceStatus,
        nodes: &[Arc<Node>],
    ) -> Result<Action, Error> {
        let pool = metadata::resolve_pool(ni, &self.pools);
        let node = match nodes {
            [node] => Some(node.as_ref()),
            _ => None,
        };
        let pending = node
            .zip(pool.as_deref())
            .and_then(|(node, pool)| metadata::node_update(ni, pool, node));
        let check = DriftCheck {
            ni,
            pool: pool.as_deref(),
            node,
            pending: pending.as_ref(),
        };
        self.update_drift(check, &mut status.conditions).await;
        // A status write changes resourceVersion. Sync the snapshot on its watch event.
        if !self.save_status(ni, status).await?
            && let Some(update) = pending
        {
            if let Some(updated) = update.node {
                replace_versioned(&self.node_api, &updated).await?;
            }
            if !update.pending_labels.is_empty() {
                return Ok(Action::requeue(CONFLICT_RETRY_INTERVAL));
            }
            let mut updated = ni.clone();
            updated
                .annotations_mut()
                .insert(NODE_POOL_SNAPSHOT.into(), update.snapshot);
            replace_versioned(&self.api, &updated).await?;
        }
        Ok(Action::requeue(DRIFT_REFRESH_INTERVAL))
    }

    async fn sync_node(
        &self,
        ni: &NodeInstance,
        node: &Node,
        initialized: bool,
    ) -> Result<(), Error> {
        let machine = ni
            .labels()
            .get(LABEL_INSTANCE_TYPE)
            .ok_or(Error::Invalid("missing launched instance type"))?;
        let labels = self
            .provider
            .registration_labels(machine)
            .await
            .ok_or(Error::Invalid("launched instance type is unavailable"))?;
        if let Some(updated) = registration_update(ni, node, labels, initialized) {
            replace_versioned(&self.node_api, &updated).await?;
        }
        Ok(())
    }
}

pub(super) fn registration_update(
    ni: &NodeInstance,
    node: &Node,
    mut labels: BTreeMap<String, String>,
    initialized: bool,
) -> Option<Node> {
    for key in [
        LABEL_NODE_POOL,
        LABEL_INSTANCE_TYPE,
        LABEL_ZONE,
        LABEL_CAPACITY_TYPE,
    ] {
        if let Some(value) = ni.labels().get(key) {
            labels.insert(key.into(), value.clone());
        }
    }
    labels.insert(LABEL_REGISTERED.into(), "true".into());
    if initialized {
        labels.insert(LABEL_INITIALIZED.into(), "true".into());
    }
    let mut updated = node.clone();
    updated.add_finalizer(FINALIZER);
    updated.labels_mut().extend(labels);
    // Only the CPU readiness check can release a normalized node.
    if ni.spec.cpu_normalization_baseline.is_some() {
        if let Some(ratio) = ni
            .status
            .as_ref()
            .and_then(|s| s.cpu_normalization_ratio.as_ref())
        {
            updated
                .annotations_mut()
                .insert(CPU_NORMALIZATION_RATIO.into(), ratio.clone());
        }
    } else if let Some(taints) = &mut updated.spec.as_mut()?.taints {
        taints.retain(|t| t.key != TAINT_UNREGISTERED || t.effect != NO_EXECUTE);
    }
    (updated != *node).then_some(updated)
}

pub(in crate::controllers) fn initialization_blocker(
    ni: &NodeInstance,
    node: &Node,
) -> Option<(&'static str, String)> {
    let Some(status) = ready_status(node) else {
        return Some((NODE_NOT_READY, "Node is not ready".into()));
    };
    // Keep nominations until both the cordon and its asynchronous taint have cleared.
    if unschedulable(node) {
        return Some((NODE_NOT_READY, "Node is cordoned".into()));
    }
    for t in node
        .spec
        .as_ref()
        .and_then(|s| s.taints.as_ref())
        .into_iter()
        .flatten()
    {
        if ni.spec.cpu_normalization_baseline.is_some()
            && t.key == TAINT_UNREGISTERED
            && t.effect == NO_EXECUTE
        {
            return Some((STARTUP_TAINTS_EXIST, "Waiting for CPU normalization".into()));
        }
        if ni
            .spec
            .startup_taints
            .iter()
            .any(|s| s.key == t.key && s.effect == t.effect)
        {
            return Some((
                STARTUP_TAINTS_EXIST,
                format!("Waiting for startup taint {}", t.key),
            ));
        }
        if matches!(
            (t.key.as_str(), t.effect.as_str()),
            (TAINT_NOT_READY, NO_SCHEDULE | NO_EXECUTE)
                | (
                    TAINT_UNREACHABLE | TAINT_UNINITIALIZED | TAINT_UNSCHEDULABLE,
                    NO_SCHEDULE
                )
        ) {
            return Some((
                EPHEMERAL_TAINTS_EXIST,
                format!("Waiting for taint {}", t.key),
            ));
        }
    }
    let allocatable = status.allocatable.as_ref();
    if ni.spec.cpu_normalization_baseline.is_some() && !cpu_normalization::capacity_ready(ni, node)
    {
        return Some((
            RESOURCE_NOT_REGISTERED,
            "Waiting for normalized allocatable CPU".into(),
        ));
    }
    for (name, request) in &ni.spec.requests {
        if matches!(units(name, request), Ok(0)) {
            continue;
        }
        if !allocatable
            .and_then(|a| a.get(name))
            .is_some_and(|q| matches!(units(name, q), Ok(n) if n > 0))
        {
            return Some((
                RESOURCE_NOT_REGISTERED,
                format!("Waiting for allocatable {name}"),
            ));
        }
    }
    None
}
