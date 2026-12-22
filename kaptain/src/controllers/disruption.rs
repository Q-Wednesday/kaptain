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

//! Track Pod activity and identify empty nodes in active pools.

mod activity;
mod candidate;
mod empty;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{StreamExt, stream};
use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::node_pool::{DisruptionReason, PoolLifecycle};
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

fn active_pools<S: Strategy>(pools: &[Arc<NodePool>]) -> HashMap<&str, (&NodePool, S)> {
    let mut active = HashMap::new();
    for pool in pools {
        let spec = &pool.spec;
        if pool.metadata.deletion_timestamp.is_some()
            || !matches!(spec.lifecycle, PoolLifecycle::Active)
            || !spec
                .disruption_rules
                .iter()
                .any(|rule| rule.reasons.contains(&S::REASON))
        {
            continue;
        }
        if let (Some(name), Some(strategy)) = (pool.metadata.name.as_deref(), S::for_pool(pool)) {
            active.insert(name, (pool.as_ref(), strategy));
        }
    }
    active
}

fn duration(value: &str) -> Option<Duration> {
    let value = value.parse::<kube::core::Duration>().ok()?;
    (!value.is_negative()).then(|| value.into())
}

struct Controller {
    pools: SharedStore<NodePool>,
    instances: SharedStore<NodeInstance>,
    nodes: SharedStore<Node>,
    pods: SharedStore<Pod>,
    instance_api: Api<NodeInstance>,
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
        instance_api,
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
        if active.is_empty() {
            waiting.clear();
            return Some(());
        }

        let instances = self.instances.ready().await.ok()?.state();
        let pods = self.pods.ready().await.ok()?.state();
        let snapshot = Snapshot::new(&instances, &nodes, &pods);
        let selection = snapshot.select(&active, &self.activity, waiting, Timestamp::now());
        self.sync_activity(selection.updates).await;
        if !selection.candidates.is_empty() {
            tracing::debug!(
                count = selection.candidates.len(),
                "Validated empty node candidates"
            );
        }
        for candidate in selection.candidates {
            tracing::trace!(
                node = candidate.node.name_any(),
                instance = candidate.ni.name_any(),
                provider_id = candidate.id,
                idle_since = %candidate.idle,
                "Validated empty node candidate"
            );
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
}

#[cfg(test)]
mod tests;
