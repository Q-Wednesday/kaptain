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

//! Evaluate voluntary disruptions per pool, leaving drain and instance cleanup to the finalizer.

mod activity;
mod budget;
mod candidate;
mod execution;
mod planner;
mod protection;
mod strategy;
mod workload;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{StreamExt, stream};
use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::core::v1alpha1::node_pool::{DisruptionRecord, PoolLifecycle};
use kaptain_api::core::v1alpha1::{NodeInstance, NodePool};
use kube::api::PostParams;
use kube::{Api, Client, Resource, ResourceExt};
use tokio::time::sleep;

pub(super) use self::activity::Activity;
use self::candidate::{Candidate, Snapshot, Waiting, active_pools};
use self::planner::Planner;
use super::ops::replace_versioned;
use super::provisioning::{ReplacementWriter, Simulator};
use crate::model::node::{retiring, retiring_taints};
use crate::providers::drift::DriftProvider;
use crate::runtime::{ErrorPolicy, Manager, SharedStore};

const MAX_STATUS_UPDATES: usize = 8;
const REASON: &str = "kaptain.sh/disruption-reason";
const SCAN_INTERVAL: Duration = Duration::from_secs(5);
const VALIDATION_DELAY: Duration = Duration::from_secs(15);

fn elapsed(start: Timestamp, now: Timestamp, duration: Duration) -> bool {
    now >= start && now.duration_since(start).unsigned_abs() >= duration
}

fn duration(value: &str) -> Option<Duration> {
    let value = value.parse::<kube::core::Duration>().ok()?;
    (!value.is_negative()).then(|| value.into())
}

fn history(pool: &NodePool) -> &[DisruptionRecord] {
    pool.status
        .as_ref()
        .map_or(&[], |s| s.disruptions.as_slice())
}

struct Controller {
    pools: SharedStore<NodePool>,
    instances: SharedStore<NodeInstance>,
    nodes: SharedStore<Node>,
    pods: SharedStore<Pod>,
    pool_api: Api<NodePool>,
    instance_api: Api<NodeInstance>,
    node_api: Api<Node>,
    pod_api: Api<Pod>,
    activity: Activity,
    recent_notices: protection::RecentNotices,
    queue: HashMap<String, execution::Command>,
    kind: String,
}

pub(super) fn register<P: DriftProvider>(
    manager: &mut Manager,
    client: Client,
    templates: Api<P::Template>,
    provider: Arc<P>,
    scheduler: impl Simulator + ReplacementWriter,
    activity: Activity,
) {
    let planner = Planner::new(client.clone(), templates, provider, scheduler);
    let pool_api = Api::all(client.clone());
    let instance_api = Api::all(client.clone());
    let node_api = Api::all(client.clone());
    let pod_api = Api::all(client);
    let observer = activity.clone();
    let controller = Controller {
        pools: manager.store(&pool_api),
        instances: manager.store(&instance_api),
        nodes: manager.store(&node_api),
        pods: manager.observe(&pod_api, move |store, event| observer.observe(store, event)),
        pool_api,
        instance_api,
        node_api,
        pod_api,
        activity,
        recent_notices: HashMap::new(),
        queue: HashMap::new(),
        kind: P::Template::kind(&()).into_owned(),
    };
    manager.add(controller.run(planner));
}

impl Controller {
    async fn run(
        mut self,
        mut planner: Planner<impl DriftProvider, impl Simulator + ReplacementWriter>,
    ) {
        let mut waiting = Waiting::default();
        loop {
            if self.scan(&mut waiting, &mut planner).await.is_none() {
                waiting = Waiting::default();
                tracing::debug!("Deferring disruption evaluation until caches are synchronized");
            }
            sleep(SCAN_INTERVAL).await;
        }
    }

    async fn scan(
        &mut self,
        waiting: &mut Waiting,
        planner: &mut Planner<impl DriftProvider, impl Simulator + ReplacementWriter>,
    ) -> Option<()> {
        let pools = self
            .pools
            .ready()
            .await
            .ok()?
            .state_filter(|p| p.spec.template_ref.kind == self.kind);
        let active = active_pools(&pools);
        let nodes = self.nodes.ready().await.ok()?.state();
        self.activity.prune(&nodes, Timestamp::now());
        let has_retiring = pools
            .iter()
            .any(|pool| pool.spec.lifecycle == PoolLifecycle::Retiring)
            || nodes.iter().any(|node| retiring(node));
        let has_marks = nodes
            .iter()
            .any(|node| node.annotations().contains_key(REASON));
        let pods = if active.is_empty() {
            *waiting = Waiting::default();
            // Disabled pools may still have interrupted reservations or retiring taints to reconcile.
            if self.queue.is_empty()
                && !has_retiring
                && pools.iter().all(|pool| history(pool).is_empty())
                && !has_marks
            {
                return Some(());
            }
            Vec::new()
        } else {
            self.pods.ready().await.ok()?.state()
        };
        let instances = self.instances.ready().await.ok()?.state();
        let snapshot = Snapshot::new(&instances, &nodes, &pods);
        if has_marks {
            self.clear_orphan_marks(&pools, &snapshot).await;
        }
        let retiring_updates = if has_retiring {
            self.sync_retiring_taints(&pools, &snapshot).await
        } else {
            HashSet::new()
        };
        let mut selection = snapshot.select(&active, &self.activity, waiting, Timestamp::now());
        self.sync_activity(std::mem::take(&mut selection.updates))
            .await;
        let mut changed = self
            .process_queue(planner, &pools, &snapshot, &mut selection)
            .await;
        changed.extend(retiring_updates);
        for reason in strategy::ORDER {
            let mut candidates = selection.take(reason);
            candidates.retain(|pool, _| !changed.contains(*pool));
            if candidates.is_empty() {
                continue;
            }
            let plans =
                match strategy::plan(reason, planner, self, &pools, &snapshot, candidates).await {
                    Ok(plans) => plans,
                    Err(error) => {
                        tracing::warn!(?reason, %error, "Disruption planning deferred");
                        continue;
                    }
                };
            for (pool, plan) in plans {
                let name = pool.name_any();
                // Never overwrite a pool reservation from an earlier plan in this scan.
                if !changed.insert(name.clone()) {
                    continue;
                }
                if let Err(error) = self
                    .execute_plan(pool, &snapshot, plan, waiting, planner)
                    .await
                {
                    if error.is_conflict() {
                        tracing::debug!(
                            pool = name,
                            ?reason,
                            "Disruption state changed, retrying on the next scan"
                        );
                    } else {
                        tracing::warn!(pool = name, ?reason, %error, "Disruption deferred");
                    }
                }
            }
        }
        self.publish_notices(selection.notices).await;
        Some(())
    }

    async fn sync_retiring_taints(
        &self,
        pools: &[Arc<NodePool>],
        snapshot: &Snapshot<'_>,
    ) -> HashSet<String> {
        let mut changed = HashSet::new();
        let updates: Vec<_> = snapshot
            .managed_nodes(pools)
            .filter_map(|(pool, _, node)| {
                if pool.metadata.deletion_timestamp.is_some() {
                    return None;
                }
                let taints = retiring_taints(node, pool.spec.lifecycle == PoolLifecycle::Retiring)?;
                // Defer planning until the next snapshot, including failed updates.
                changed.insert(pool.name_any());
                Some((node, taints))
            })
            .collect();
        stream::iter(updates)
            .for_each_concurrent(MAX_STATUS_UPDATES, |(node, taints)| async move {
                let mut updated = node.clone();
                updated.spec.get_or_insert_default().taints = Some(taints);
                if let Err(error) = replace_versioned(&self.node_api, &updated).await {
                    if error.is_conflict() {
                        tracing::debug!(node = node.name_any(), "Node changed while updating retiring taint");
                    } else {
                        tracing::warn!(node = node.name_any(), %error, "Failed to update Node retiring taint");
                    }
                }
            })
            .await;
        changed
    }

    async fn sync_activity(&self, updates: Vec<(&NodeInstance, Timestamp)>) {
        stream::iter(updates)
            .for_each_concurrent(MAX_STATUS_UPDATES, |(ni, last)| {
                self.record_activity(ni, last)
            })
            .await;
    }

    async fn record_activity(&self, ni: &NodeInstance, last: Timestamp) {
        let mut updated = ni.clone();
        updated.status.get_or_insert_default().last_pod_event_time = Some(Time(last));
        if let Err(error) = self
            .instance_api
            .replace_status(&ni.name_any(), &PostParams::default(), &updated)
            .await
        {
            if error.is_conflict() {
                tracing::debug!(
                    instance = ni.name_any(),
                    "NodeInstance changed, retrying Pod activity on the next scan"
                );
            } else {
                tracing::warn!(instance = ni.name_any(), %error, "Failed to record Pod activity");
            }
        }
    }
}

#[cfg(test)]
mod tests;
