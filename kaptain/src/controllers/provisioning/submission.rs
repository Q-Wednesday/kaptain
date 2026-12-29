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

//! Revalidate pool limits and nominations before submitting immutable NodeInstances.

mod writer;

use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::jiff::Timestamp;
use kaptain_api::core::v1alpha1::{NodeInstance, NodePool};
use kube::runtime::reflector::{ObjectRef, Store};
use kube::{Resource, ResourceExt};

use self::writer::MAX_CREATES;
#[cfg(test)]
pub(super) use self::writer::Pending;
pub(super) use self::writer::{Writer, acknowledge};
use super::{Provisioner, capacity, pod};
use crate::controllers::NODE_POOL_SNAPSHOT;
use crate::controllers::instance_type::{PoolResources, active_pool};
use crate::controllers::node_pool::owned_by;
use crate::controllers::nomination::{self, NOMINATED_PODS};
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_INSTANCE_TYPE, LABEL_NODE_POOL, LABEL_ZONE};
use crate::model::pod::bound;
use crate::providers::NodeTemplate;
use crate::runtime::{Changes, SharedStore};
use crate::scheduling::{PlannedNode, PoolView};

impl Provisioner {
    // Confirm unseen writes once per batch. A failed lookup leaves the reservation intact.
    pub(super) async fn instances(&self) -> Option<Vec<Arc<NodeInstance>>> {
        let mut writer = self.writer.lock().await;
        let store = self.instances.ready().await.ok()?;
        writer.confirm_missing(store).await;
        let instances = self.instances.ready().await.ok()?.state();
        Some(writer.with_pending(instances))
    }

    pub(super) async fn submit(&self, plans: &[PlannedNode<'_>], pools: &[PoolView<'_>]) {
        let mut writer = self.writer.lock().await;
        let mut reservations = capacity::ReservationCache::default();
        let mut windows = plans.chunks(MAX_CREATES).peekable();
        let mut snapshot = None;
        while let Some(&window) = windows.peek() {
            if snapshot.is_none() {
                snapshot = Submission::new(self, &mut writer, &mut reservations).await;
            }
            let Some(batch) = &mut snapshot else { return };
            let requests = self.prepare(window, pools, batch, &writer).await;
            // Preparation can yield. Retry this window before sending any stale requests.
            if !batch.is_current(&mut writer.pending) {
                snapshot = None;
                continue;
            }
            writer
                .write(requests, |instance| {
                    batch.index(instance, Timestamp::now());
                    capacity::charge(&mut batch.usage, &mut reservations, Some(instance), None);
                })
                .await;
            windows.next();
        }
    }

    async fn prepare(
        &self,
        plans: &[PlannedNode<'_>],
        pools: &[PoolView<'_>],
        batch: &Submission,
        writer: &Writer,
    ) -> Vec<NodeInstance> {
        let mut budgets = HashMap::new();
        let mut requests = Vec::new();
        for plan in plans {
            let pool = pools[plan.pool].pool;
            if !pool_current(&batch.pools, pool) {
                continue;
            }
            let Some(nominations) =
                current_nominations(&self.pods, &plan.pods, &batch.nominations).await
            else {
                continue;
            };
            // Earlier windows are already in usage. Share the remaining budget
            // across requests in this window before any concurrent POST starts.
            let budget = budgets.entry(plan.pool).or_insert_with(|| {
                batch
                    .usage
                    .get(&pool.name_any())
                    .copied()
                    .unwrap_or_default()
                    .remaining(pool.spec.limits.as_ref())
                    .unwrap_or_default()
            });
            if plan.try_reserve(budget) {
                let mut instance = build(plan, pools, nominations, |name| {
                    writer.pending.contains_key(name)
                        || batch.instances.get(&ObjectRef::new(name)).is_some()
                });
                // Launch retries must use the CPU units in which this plan was made.
                instance.spec.cpu_normalization_baseline = self.cpu_baseline.clone();
                requests.push(instance);
            }
        }
        requests
    }

    // The pool status write and source taint may have raced with ordinary provisioning.
    // Revalidate the entire replacement set before submitting any part of it.
    pub(super) async fn submit_replacements<T: NodeTemplate>(
        &self,
        sources: &[&str],
        requests: Vec<NodeInstance>,
    ) -> bool {
        let mut writer = self.writer.lock().await;
        let mut reservations = capacity::ReservationCache::default();
        let Some(mut batch) = Submission::new(self, &mut writer, &mut reservations).await else {
            return false;
        };
        let Ok(pods) = self.pods.ready().await else {
            return false;
        };
        for request in &requests {
            let Some(name) = request.labels().get(LABEL_NODE_POOL) else {
                return false;
            };
            let Some(pool) = batch.pools.get(&ObjectRef::new(name)) else {
                return false;
            };
            if !active_pool::<T>(&pool)
                || !owned_by(&pool, request)
                || request.annotations().get(NODE_POOL_SNAPSHOT) != Some(&pool_snapshot(&pool))
                || writer.pending.contains_key(&request.name_any())
                || batch.instances.get(&ObjectRef::from_obj(request)).is_some()
                || !batch.still_bound(request, sources, pods)
            {
                return false;
            }
            if let Some(limits) = &pool.spec.limits {
                capacity::charge(&mut batch.usage, &mut reservations, Some(request), None);
                if !batch.usage[name].within(limits).unwrap_or(false) {
                    return false;
                }
            }
        }
        if !batch.is_current(&mut writer.pending) {
            return false;
        }
        writer.write(requests, |_| {}).await
    }
}

struct Submission {
    pools: Store<NodePool>,
    nodes: Store<Node>,
    instances: Store<NodeInstance>,
    node_changes: Changes<Node>,
    instance_changes: Changes<NodeInstance>,
    by_name: HashMap<String, Arc<Node>>,
    usage: HashMap<String, PoolResources>,
    nominations: HashMap<String, i64>,
}

impl Submission {
    async fn new(
        provisioner: &Provisioner,
        writer: &mut Writer,
        reservations: &mut capacity::ReservationCache,
    ) -> Option<Self> {
        let node_changes = provisioner.nodes.changes();
        let instance_changes = provisioner.instances.changes();
        let pools = provisioner.pools.ready().await.ok()?.clone();
        let nodes = provisioner.nodes.ready().await.ok()?.clone();
        let instances = provisioner.instances.ready().await.ok()?.clone();
        let snapshot = nodes.state();
        let machines = writer.with_pending(instances.state());
        let usage = capacity::pool_usage(&snapshot, &machines, reservations).await;
        let mut batch = Self {
            pools,
            nodes,
            instances,
            node_changes,
            instance_changes,
            by_name: snapshot
                .into_iter()
                .map(|node| (node.name_any(), node))
                .collect(),
            usage,
            nominations: HashMap::new(),
        };
        let now = Timestamp::now();
        for instance in &machines {
            batch.index(instance, now);
        }
        Some(batch)
    }

    fn still_bound(&self, request: &NodeInstance, sources: &[&str], pods: &Store<Pod>) -> bool {
        let now = Timestamp::now().as_second();
        nomination::nominated_pods(request).all(|name| {
            let Some((namespace, pod)) = name.split_once('/') else {
                return false;
            };
            let key = ObjectRef::new(pod).within(namespace);
            self.nominations.get(name).is_none_or(|&until| until <= now)
                && pods.get(&key).is_some_and(|pod| {
                    bound(&pod).is_some_and(|name| sources.contains(&name))
                        && pod.metadata.deletion_timestamp.is_none()
                })
        })
    }

    fn is_current(&mut self, pending: &mut HashMap<String, writer::Pending>) -> bool {
        self.node_changes.all_known(|key| {
            self.by_name
                .get(&key.name)
                .zip(self.nodes.get(key))
                .is_some_and(|(before, after)| capacity::same_node_usage(before, &after))
        }) && self
            .instance_changes
            .all_known(|key| acknowledge(pending, key))
    }

    fn index(&mut self, instance: &NodeInstance, now: Timestamp) {
        let Some(expiry) = nomination::reservation_until(instance, &self.pools, now) else {
            return;
        };
        for pod in nomination::nominated_pods(instance) {
            // Conflicting nominations block this pod until the last one expires.
            let until = self.nominations.entry(pod.into()).or_insert(expiry);
            *until = (*until).max(expiry);
        }
    }
}

fn pool_current(store: &Store<NodePool>, planned: &NodePool) -> bool {
    let Some(current) = store.get(&ObjectRef::from_obj(planned)) else {
        return false;
    };
    current.metadata.resource_version == planned.metadata.resource_version
        && current.metadata.deletion_timestamp.is_none()
}

pub(super) async fn current_nominations(
    store: &SharedStore<Pod>,
    planned: &[&Pod],
    nominations: &HashMap<String, i64>,
) -> Option<String> {
    let pods = store.ready().await.ok()?;
    let now = Timestamp::now().as_second();
    let mut names = Vec::with_capacity(planned.len());
    for &pod in planned {
        let key = ObjectRef::from_obj(pod);
        let current = pods.get(&key)?;
        if !pod::provisionable(&current)
            || (!std::ptr::eq(current.as_ref(), pod)
                && (current.spec != pod.spec || current.labels() != pod.labels()))
        {
            return None;
        }
        let name = format!("{}/{}", key.namespace?, key.name);
        if nominations.get(&name).is_some_and(|&until| until > now) {
            return None;
        }
        names.push(name);
    }
    names.sort_unstable();
    Some(names.join(","))
}

fn pool_snapshot(pool: &NodePool) -> String {
    serde_json::to_string(&pool.spec).expect("serializable NodePool spec")
}

pub(super) fn build(
    plan: &PlannedNode<'_>,
    pools: &[PoolView<'_>],
    nominations: String,
    exists: impl Fn(&str) -> bool,
) -> NodeInstance {
    let pool = pools[plan.pool].pool;
    let pool_name = pool.name_any();
    let name = instance_name(&pool_name, &nominations, exists);
    let (spec, planned_capacity) = plan.to_spec(pools);
    let mut instance = NodeInstance::new(&name, spec);
    if let Some(node) = &pool.spec.node {
        let mut labels = node.labels.clone();
        for key in [LABEL_INSTANCE_TYPE, LABEL_ZONE, LABEL_CAPACITY_TYPE] {
            labels.remove(key);
        }
        instance.metadata.labels = Some(labels);
    }
    instance
        .labels_mut()
        .insert(LABEL_NODE_POOL.into(), pool_name);
    let annotations = instance.annotations_mut();
    annotations.insert(NODE_POOL_SNAPSHOT.into(), pool_snapshot(pool));
    annotations.insert(NOMINATED_PODS.into(), nominations);
    if !planned_capacity.is_empty() {
        let value = serde_json::to_string(planned_capacity)
            .expect("resource names and quantities serialize as strings");
        annotations.insert(capacity::PLANNED_CAPACITY.into(), value);
    }
    instance
        .owner_references_mut()
        .extend(pool.controller_owner_ref(&()));
    instance
}

// Replaying the same nominations before the watch catches up must use the same name.
// An older, no longer active instance can still exist after its nomination expires.
fn instance_name(pool: &str, pods: &str, exists: impl Fn(&str) -> bool) -> String {
    let mut attempt = 0_u64;
    loop {
        let mut hash = DefaultHasher::new();
        (pool, pods, attempt).hash(&mut hash);
        let name = format!("{pool}-{:016x}", hash.finish());
        if !exists(&name) {
            return name;
        }
        attempt += 1;
    }
}
