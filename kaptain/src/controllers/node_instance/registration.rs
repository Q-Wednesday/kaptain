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

use k8s_openapi::api::apps::v1::DaemonSet;
use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::NodeInstance;
use kaptain_api::v1alpha1::node_instance::NodeInstanceStatus;
use kube::ResourceExt;
use kube::core::{FinalizerExt, PartialObjectMeta};
use kube::runtime::controller::Action;
use kube::runtime::reflector::ObjectRef;
use serde_json::{Value, json};

use self::Registration::{InitializationTimedOut, Matched, Multiple, TimedOut, Waiting};
use super::drift::DriftCheck;
use super::{Controller, Error, FINALIZER, metadata, status};
use crate::controllers::conditions::{
    EPHEMERAL_TAINTS_EXIST, LAUNCHED, NODE_NOT_READY, READY, REGISTERED, RESOURCE_NOT_REGISTERED,
    STARTUP_TAINTS_EXIST, STATUS_TRUE, has_condition, ready_status, true_since,
};
use crate::controllers::defaults::{
    DRIFT_REFRESH_INTERVAL, INITIALIZATION_TIMEOUT_SECONDS, REGISTRATION_TIMEOUT_SECONDS,
};
use crate::controllers::patch_node;
use crate::labels::{
    LABEL_CAPACITY_TYPE, LABEL_INITIALIZED, LABEL_INSTANCE_TYPE, LABEL_NODE_POOL, LABEL_REGISTERED,
    LABEL_ZONE,
};
use crate::model::node::{
    CPU_NORMALIZATION_RATIO, NO_EXECUTE, NO_SCHEDULE, TAINT_NOT_READY, TAINT_UNINITIALIZED,
    TAINT_UNREACHABLE, TAINT_UNREGISTERED, TAINT_UNSCHEDULABLE, cpu_normalization_ready,
};
use crate::model::resources::units;
use crate::providers::drift::DriftProvider;
use crate::runtime::{CONFLICT_RETRY_INTERVAL, RETRY_INTERVAL, SharedStore};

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
    cpu_ready: bool,
) -> Option<Registration<'a>> {
    let expired = initialization_remaining(ni, now).is_zero();
    match nodes {
        [node] if node.metadata.deletion_timestamp.is_none() => {
            let blocker = initialization_blocker(ni, node, cpu_ready);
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

/// Ready certifies that the agent observed the webhook's scaled CPU and enabled its quota hook.
pub(super) async fn agent_ready(
    pods: &SharedStore<Pod>,
    sets: &SharedStore<DaemonSet>,
    key: &ObjectRef<DaemonSet>,
    node: &Node,
) -> bool {
    let Ok(Some(ds)) = sets.get(key).await else {
        return false;
    };
    let (Some(uid), Some(name), Ok(pods)) =
        (&ds.metadata.uid, &node.metadata.name, pods.ready().await)
    else {
        return false;
    };
    ds.metadata.deletion_timestamp.is_none()
        && pods
            .find(|pod| {
                pod.metadata.namespace == ds.metadata.namespace
                    && pod.metadata.deletion_timestamp.is_none()
                    && pod.spec.as_ref().and_then(|s| s.node_name.as_ref()) == Some(name)
                    && pod.owner_references().iter().any(|owner| {
                        owner.controller == Some(true)
                            && owner.api_version == "apps/v1"
                            && owner.kind == "DaemonSet"
                            && owner.name == key.name
                            && &owner.uid == uid
                    })
                    && pod.status.as_ref().is_some_and(|status| {
                        status.phase.as_deref() == Some("Running")
                            && status
                                .conditions
                                .iter()
                                .flatten()
                                .any(|c| c.type_ == READY && c.status == STATUS_TRUE)
                    })
            })
            .is_some()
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
            if has_condition(ni, REGISTERED)
                && let Some(patch) = finalizer_patch(node)
            {
                patch_node(&self.node_api, node, patch).await?;
                // The Node watch skips finalizer updates for ready instances.
                if !ready {
                    return Ok(Action::await_change());
                }
            }
        }
        if ready {
            return self.save_ready(ni, status.clone(), &matches).await;
        }
        let now = Time(Timestamp::now());
        let cpu_ready = match matches.as_slice() {
            [node] if ni.spec.cpu_normalization_baseline.is_some() => {
                cpu_normalization_ready(ni, node)
                    && agent_ready(&self.pods, &self.daemon_sets, &self.agent_key, node).await
            }
            _ => true,
        };
        let Some(step) = registration(ni, &matches, &now, cpu_ready) else {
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
                self.sync_node(ni, node, blocker.is_none(), cpu_ready)
                    .await?;
                if blocker.is_none() {
                    return self.save_ready(ni, updated, &matches).await;
                }
                // Agent readiness can change without a Node event. Stop polling at the deadline.
                let delay = initialization_remaining(ni, &now);
                Action::requeue(if cpu_ready {
                    delay
                } else {
                    delay.min(RETRY_INTERVAL)
                })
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
            && let (Some(node), Some(update)) = (node, pending)
        {
            if !update.pending_labels.is_empty() {
                patch_node(&self.node_api, node, update.patch).await?;
                return Ok(Action::requeue(CONFLICT_RETRY_INTERVAL));
            }
            self.sync_pool_changes(ni, node, update).await?;
        }
        Ok(Action::requeue(DRIFT_REFRESH_INTERVAL))
    }

    async fn sync_node(
        &self,
        ni: &NodeInstance,
        node: &Node,
        initialized: bool,
        cpu_ready: bool,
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
        if let Some(patch) = registration_patch(ni, node, labels, initialized, cpu_ready) {
            patch_node(&self.node_api, node, patch).await?;
        }
        Ok(())
    }
}

fn finalizer_patch(node: &Node) -> Option<Value> {
    if node.has_finalizer(FINALIZER) {
        return None;
    }
    let mut patch = PartialObjectMeta::<Node>::default();
    patch.finalizers_mut().extend_from_slice(node.finalizers());
    patch.add_finalizer(FINALIZER);
    Some(json!(patch))
}

pub(super) fn registration_patch(
    ni: &NodeInstance,
    node: &Node,
    mut labels: BTreeMap<String, String>,
    initialized: bool,
    cpu_ready: bool,
) -> Option<Value> {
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
    labels.retain(|key, value| node.labels().get(key) != Some(value));
    let taints = node.spec.as_ref()?.taints.as_deref().unwrap_or_default();
    let keep: Vec<_> = taints
        .iter()
        .filter(|t| t.key != TAINT_UNREGISTERED || t.effect != NO_EXECUTE)
        .collect();
    let mut patch = finalizer_patch(node).unwrap_or_default();
    if ni.spec.cpu_normalization_baseline.is_some()
        && let Some(ratio) = ni
            .status
            .as_ref()
            .and_then(|s| s.cpu_normalization_ratio.as_ref())
        && node.annotations().get(CPU_NORMALIZATION_RATIO) != Some(ratio)
    {
        patch["metadata"]["annotations"][CPU_NORMALIZATION_RATIO] = json!(ratio);
    }
    if !labels.is_empty() {
        patch["metadata"]["labels"] = json!(labels);
    }
    if keep.len() != taints.len() && cpu_ready {
        patch["spec"] = json!({"taints": keep});
    }
    (!patch.is_null()).then_some(patch)
}

fn initialization_blocker(
    ni: &NodeInstance,
    node: &Node,
    cpu_ready: bool,
) -> Option<(&'static str, String)> {
    let Some(status) = ready_status(node) else {
        return Some((NODE_NOT_READY, "Node is not ready".into()));
    };
    if !cpu_ready {
        return Some((
            RESOURCE_NOT_REGISTERED,
            "Waiting for CPU normalization".into(),
        ));
    }
    // Keep nominations until both the cordon and its asynchronous taint have cleared.
    if node
        .spec
        .as_ref()
        .is_some_and(|s| s.unschedulable == Some(true))
    {
        return Some((NODE_NOT_READY, "Node is cordoned".into()));
    }
    for t in node
        .spec
        .as_ref()
        .and_then(|s| s.taints.as_ref())
        .into_iter()
        .flatten()
    {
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
