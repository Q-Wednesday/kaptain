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

//! Reserve in NodePool status first. A failed or interrupted attempt is reversible until DELETE.

mod deletion;
mod queue;
mod recovery;
mod replacement;

use std::time::Duration;

use k8s_openapi::api::core::v1::{Node, Pod};
use kaptain_api::core::v1alpha1::node_pool::DisruptionRecord;
use kaptain_api::core::v1alpha1::{NodeInstance, NodePool};
use kube::ResourceExt;
use kube::api::{DeleteParams, PostParams, Preconditions};

use super::candidate::{Snapshot, eligible_since, id};
use super::planner::{Plan, Planner};
use super::{Controller, REASON, Waiting, budget, history, protection, strategy, workload};
use crate::controllers::ops::replace_versioned;
use crate::controllers::provisioning::{ReplacementWriter, Simulator};
use crate::model::node::{disrupting, disruption_taints};
use crate::providers::drift::DriftProvider;

/// One in-flight command per NodePool UID. Only the budget records survive a restart.
pub(super) struct Command {
    reservations: Vec<DisruptionRecord>,
    replacements: Vec<String>,
}

enum CommandState {
    Waiting,
    Completed,
}

const RESERVATION_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, PartialEq)]
enum Reservation {
    Keep,
    Refund,
}

fn marked(node: &Node, reason: &str) -> bool {
    node.annotations().get(REASON).is_some_and(|v| v == reason)
}

fn still_valid(
    ni: &NodeInstance,
    node: &Node,
    live: &NodeInstance,
    source: &Node,
    pods: &[Pod],
    reason: &str,
) -> bool {
    live.uid() == ni.uid()
        && live.resource_version() == ni.resource_version()
        && id(live) == id(ni)
        && source.uid() == node.uid()
        && marked(source, reason)
        && !protection::blocked(source, pods, reason)
        && disrupting(source)
        && eligible_since(live, source).is_some()
}

impl Controller {
    pub(super) async fn execute_plan(
        &mut self,
        pool: &NodePool,
        snapshot: &Snapshot<'_>,
        plan: Plan<'_>,
        waiting: &mut Waiting,
        planner: &mut Planner<impl DriftProvider, impl Simulator + ReplacementWriter>,
    ) -> Result<(), kube::Error> {
        let Plan {
            reason,
            remove,
            create,
        } = plan;
        let marker = strategy::marker(reason);
        if !strategy::independent(reason)
            && pool
                .metadata
                .uid
                .as_ref()
                .is_none_or(|uid| self.queue.contains_key(uid))
        {
            return Ok(());
        }
        let batch = budget::plan(pool, reason, remove, snapshot);
        if batch.reservations.is_empty() {
            return Ok(());
        }
        let Some(updated) = self.reserve(pool, &batch.reservations).await? else {
            return Ok(());
        };
        if strategy::independent(reason) {
            self.execute_empty_batch(
                &updated,
                snapshot,
                batch,
                waiting.entry(reason).or_default(),
                marker,
            )
            .await
        } else {
            self.start_replacement(planner, &updated, snapshot, batch, create, marker)
                .await
        }
    }

    // A conflicting writer must recompute from the winning pool status.
    async fn reserve(
        &self,
        pool: &NodePool,
        reservations: &[DisruptionRecord],
    ) -> Result<Option<NodePool>, kube::Error> {
        let mut records = history(pool).to_vec();
        records.extend_from_slice(reservations);
        let updated = self.save(pool, &records).await?;
        // An older CRD may silently prune unknown status fields.
        if history(&updated) != records {
            tracing::warn!(
                pool = pool.name_any(),
                "NodePool disruption records were not persisted"
            );
            return Ok(None);
        }
        Ok(Some(updated))
    }

    async fn save(
        &self,
        pool: &NodePool,
        records: &[DisruptionRecord],
    ) -> Result<NodePool, kube::Error> {
        let mut updated = pool.clone();
        updated.status.get_or_insert_default().disruptions = records.to_vec();
        self.pool_api
            .replace_status(&pool.name_any(), &PostParams::default(), &updated)
            .await
    }

    async fn caches_ready(&self) -> bool {
        self.pods.ready().await.is_ok()
            && self.nodes.ready().await.is_ok()
            && self.instances.ready().await.is_ok()
            && self.pools.ready().await.is_ok()
    }

    async fn mark(&self, node: &Node, reason: Option<&str>) -> Result<(), kube::Error> {
        let mut updated = node.clone();
        if let Some(reason) = reason {
            updated
                .annotations_mut()
                .insert(REASON.into(), reason.into());
        } else {
            updated.annotations_mut().remove(REASON);
        }
        updated.spec.get_or_insert_default().taints =
            Some(disruption_taints(node, reason.is_some()));
        replace_versioned(&self.node_api, &updated).await?;
        Ok(())
    }

    async fn delete(&self, ni: &NodeInstance) -> Result<(), kube::Error> {
        let params = DeleteParams::default().preconditions(Preconditions {
            uid: ni.uid(),
            resource_version: ni.resource_version(),
        });
        self.instance_api.delete(&ni.name_any(), &params).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
