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

//! Evaluate Empty disruptions per pool, leaving drain and instance cleanup to the finalizer.

mod activity;
mod budget;
mod candidate;
mod empty;
mod execution;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{StreamExt, stream};
use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::node_pool::{DisruptionReason, DisruptionRecord, PoolLifecycle};
use kaptain_api::v1alpha1::{NodeInstance, NodePool};
use kube::api::{Patch, PatchParams};
use kube::{Api, Client, ResourceExt};
use serde_json::json;
use tokio::time::sleep;

pub(super) use self::activity::Activity;
use self::candidate::{Candidate, Snapshot};
use self::empty::Empty;
use super::node_template::NodeTemplate;
use crate::runtime::{ErrorPolicy, Manager, SharedStore};

const MAX_STATUS_UPDATES: usize = 8;
const REASON: &str = "kaptain.sh/disruption-reason";
const SCAN_INTERVAL: Duration = Duration::from_secs(5);
const VALIDATION_DELAY: Duration = Duration::from_secs(15);

fn elapsed(start: Timestamp, now: Timestamp, duration: Duration) -> bool {
    now >= start && now.duration_since(start).unsigned_abs() >= duration
}

/// Strategies select candidates. The controller owns observation and revalidation.
trait Strategy: Sized {
    const REASON: DisruptionReason;

    fn for_pool(pool: &NodePool) -> Option<Self>;
    fn should_disrupt(&self, candidate: &Candidate<'_>, now: Timestamp) -> bool;
}

fn enabled(pool: &NodePool, reason: DisruptionReason) -> bool {
    let spec = &pool.spec;
    pool.metadata.deletion_timestamp.is_none()
        && matches!(spec.lifecycle, PoolLifecycle::Active)
        && !spec.coordinated_disruption
        && duration(&spec.reuse_ttl).is_some_and(|ttl| ttl.is_zero())
        && spec
            .disruption_rules
            .iter()
            .any(|rule| rule.reasons.contains(&reason))
}

fn active_pools<S: Strategy>(pools: &[Arc<NodePool>]) -> HashMap<&str, (&NodePool, S)> {
    let mut active = HashMap::new();
    for pool in pools {
        if enabled(pool, S::REASON)
            && let (Some(name), Some(strategy)) = (pool.metadata.name.as_deref(), S::for_pool(pool))
        {
            active.insert(name, (pool.as_ref(), strategy));
        }
    }
    active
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
    kind: String,
}

pub(super) fn register<T: NodeTemplate>(manager: &mut Manager, client: Client) -> Activity {
    let pool_api = Api::all(client.clone());
    let instance_api = Api::all(client.clone());
    let node_api = Api::all(client.clone());
    let pod_api = Api::all(client);
    let activity = Activity::default();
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
        activity: activity.clone(),
        kind: T::kind(&()).into_owned(),
    };
    manager.add(controller.run());
    activity
}

impl Controller {
    async fn run(self) {
        let mut waiting = HashMap::new();
        loop {
            if self.scan(&mut waiting).await.is_none() {
                waiting.clear();
                tracing::debug!("Deferring empty node evaluation until caches are synchronized");
            }
            sleep(SCAN_INTERVAL).await;
        }
    }

    async fn scan(&self, waiting: &mut HashMap<String, Timestamp>) -> Option<()> {
        let pools = self
            .pools
            .ready()
            .await
            .ok()?
            .state_filter(|p| p.spec.template_ref.kind == self.kind);
        let active = active_pools::<Empty>(&pools);
        let nodes = self.nodes.ready().await.ok()?.state();
        self.activity.prune(&nodes, Timestamp::now());
        let pods = if active.is_empty() {
            waiting.clear();
            // Disabled pools may still have interrupted reservations to recover.
            if pools.iter().all(|pool| history(pool).is_empty()) {
                return Some(());
            }
            Vec::new()
        } else {
            self.pods.ready().await.ok()?.state()
        };
        let instances = self.instances.ready().await.ok()?.state();
        let snapshot = Snapshot::new(&instances, &nodes, &pods);
        let mut selection = snapshot.select(&active, &self.activity, waiting, Timestamp::now());
        self.sync_activity(selection.updates).await;
        for pool in &pools {
            let name = pool.name_any();
            let candidates = selection.by_pool.remove(name.as_str()).unwrap_or_default();
            if candidates.is_empty() && history(pool).is_empty() {
                continue;
            }
            if let Err(error) = self.reconcile(pool, &snapshot, candidates, waiting).await {
                if error.is_conflict() {
                    tracing::debug!(
                        pool = name,
                        "Disruption state changed, retrying on the next scan"
                    );
                } else {
                    tracing::warn!(pool = name, %error, "Empty node evaluation failed");
                }
            }
        }
        Some(())
    }

    async fn sync_activity(&self, updates: Vec<(&NodeInstance, Timestamp)>) {
        stream::iter(updates)
            .for_each_concurrent(MAX_STATUS_UPDATES, |(ni, last)| {
                self.record_activity(ni, last)
            })
            .await;
    }

    async fn record_activity(&self, ni: &NodeInstance, last: Timestamp) {
        let patch = json!({
            "metadata": {"resourceVersion": ni.resource_version()},
            "status": {"lastPodEventTime": Time(last)}
        });
        if let Err(error) = self
            .instance_api
            .patch_status(
                &ni.name_any(),
                &PatchParams::default(),
                &Patch::Merge(patch),
            )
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

    async fn reconcile(
        &self,
        pool: &NodePool,
        snapshot: &Snapshot<'_>,
        candidates: Vec<Candidate<'_>>,
        waiting: &mut HashMap<String, Timestamp>,
    ) -> Result<(), kube::Error> {
        let records = self.recover_reservations(pool, snapshot).await?;
        let plan = budget::plan(pool, Empty::REASON, records, candidates, snapshot);
        if plan.records == history(pool) {
            return Ok(());
        }
        // A conflicting writer must recompute from the winning pool status.
        let updated = self.save(pool, &plan.records).await?;
        // An older CRD may silently prune unknown status fields.
        if history(&updated) != plan.records {
            tracing::warn!(
                pool = pool.name_any(),
                "NodePool disruption records were not persisted"
            );
            return Ok(());
        }
        self.execute_plan(&updated, plan, waiting).await
    }

    async fn save(
        &self,
        pool: &NodePool,
        records: &[DisruptionRecord],
    ) -> Result<NodePool, kube::Error> {
        let patch = json!({
            "metadata": {"resourceVersion": pool.resource_version()},
            "status": {"disruptions": records}
        });
        self.pool_api
            .patch_status(
                &pool.name_any(),
                &PatchParams::default(),
                &Patch::Merge(patch),
            )
            .await
    }
}

#[cfg(test)]
mod tests;
