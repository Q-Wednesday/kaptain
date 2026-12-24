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

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use k8s_openapi::api::core::v1::Node;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::node_pool::DisruptionRecord;
use kaptain_api::v1alpha1::{NodeInstance, NodePool};
use kube::ResourceExt;
use kube::api::{DeleteParams, ListParams, Patch, PatchParams, Preconditions};
use serde_json::json;

use self::Reservation::{Keep, Refund};
use super::budget::Plan;
use super::candidate::{Candidate, Snapshot, eligible_since, id, owned_by};
use super::{Controller, Empty, REASON, Strategy, elapsed, history};
use crate::controllers::patch_node;
use crate::model::node::{disrupting, disruption_taints, provider_id};
use crate::model::pod::bound;

const CANCELLED: &str = "kaptain.sh/cancelled-disruption";
const EMPTY: &str = "Empty";
pub(super) const RESERVATION_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, PartialEq)]
pub(super) enum Reservation {
    Keep,
    Refund,
}

fn marked(node: &Node) -> bool {
    node.annotations().get(REASON).is_some_and(|v| v == EMPTY)
}

impl Candidate<'_> {
    fn still_valid(&self, ni: &NodeInstance, node: &Node) -> bool {
        ni.uid() == self.ni.uid()
            && ni.resource_version() == self.ni.resource_version()
            && id(ni) == Some(self.id)
            && marked(node)
            && disrupting(node)
            && eligible_since(ni, node).is_some()
    }
}

impl Controller {
    pub(super) async fn caches_ready(&self) -> bool {
        self.pods.ready().await.is_ok()
            && self.nodes.ready().await.is_ok()
            && self.instances.ready().await.is_ok()
            && self.pools.ready().await.is_ok()
    }

    pub(super) async fn mark(&self, node: &Node, reason: Option<&str>) -> Result<(), kube::Error> {
        let changes = json!({
            "metadata": {"annotations": {REASON: reason}},
            "spec": {"taints": disruption_taints(node, reason.is_some())}
        });
        patch_node(&self.node_api, node, changes).await
    }

    async fn rollback(&self, node: &Node, id: &str) -> Result<Reservation, kube::Error> {
        if node.metadata.deletion_timestamp.is_none()
            && provider_id(node) == Some(id)
            && marked(node)
        {
            self.mark(node, None).await?;
        }
        Ok(Refund)
    }

    pub(super) async fn execute_plan(
        &self,
        pool: &NodePool,
        mut plan: Plan<'_>,
        waiting: &mut HashMap<String, Timestamp>,
    ) -> Result<(), kube::Error> {
        let mut cancelled = HashSet::new();
        for candidate in plan.candidates {
            match self.execute(pool, &candidate, plan.started_at).await {
                Ok(Keep) => {}
                Ok(Refund) => {
                    // Revalidate this node before it competes for the next slot.
                    if let Some(uid) = &candidate.ni.metadata.uid {
                        waiting.remove(uid);
                    }
                    cancelled.insert(candidate.id);
                }
                Err(error) => {
                    tracing::warn!(instance = candidate.ni.name_any(), %error, "Empty node deletion failed");
                }
            }
        }
        if !cancelled.is_empty() {
            plan.records
                .retain(|r| !cancelled.contains(r.provider_id.as_str()));
            self.save(pool, &plan.records).await?;
        }
        Ok(())
    }

    pub(super) async fn execute(
        &self,
        pool: &NodePool,
        candidate: &Candidate<'_>,
        reserved_at: Timestamp,
    ) -> Result<Reservation, kube::Error> {
        let name = candidate.node.name_any();
        let instance = candidate.ni.name_any();
        let cancelled = || {
            elapsed(reserved_at, Timestamp::now(), RESERVATION_TIMEOUT)
                || self.activity.quiet_since(&name) > candidate.validating_since
        };
        if cancelled() {
            return Ok(Refund);
        }
        match self.mark(candidate.node, Some(EMPTY)).await {
            Ok(()) => {}
            Err(kube::Error::Api(status)) if status.is_conflict() || status.is_not_found() => {
                return Ok(Refund);
            }
            Err(kube::Error::Api(status)) if status.is_forbidden() || status.is_invalid() => {
                tracing::warn!(node = name, %status, "Node disruption taint rejected");
                return Ok(Refund);
            }
            Err(error) => return Err(error),
        }
        let params = ListParams::default().fields(&format!("spec.nodeName={name}"));
        let pool_name = pool.name_any();
        let (ni, node, pods, current) = tokio::try_join!(
            self.instance_api.get(&instance),
            self.node_api.get(&name),
            self.pod_api.list(&params),
            self.pool_api.get(&pool_name),
        )?;
        if ni.metadata.deletion_timestamp.is_some()
            || node.metadata.deletion_timestamp.is_some()
            || node.uid() != candidate.node.uid()
        {
            return Ok(Keep);
        }
        if current.resource_version() != pool.resource_version()
            || !candidate.still_valid(&ni, &node)
            || pods.items.iter().any(|pod| bound(pod).is_some())
            || !self.caches_ready().await
            || cancelled()
        {
            return self.rollback(&node, candidate.id).await;
        }
        self.delete(&ni).await?;
        tracing::info!(
            pool = pool_name,
            node = name,
            instance,
            "Reclaiming empty node"
        );
        Ok(Keep)
    }

    pub(super) async fn delete(&self, ni: &NodeInstance) -> Result<(), kube::Error> {
        let params = DeleteParams::default().preconditions(Preconditions {
            uid: ni.uid(),
            resource_version: ni.resource_version(),
        });
        self.instance_api.delete(&ni.name_any(), &params).await?;
        Ok(())
    }

    pub(super) async fn recover_reservations(
        &self,
        pool: &NodePool,
        snapshot: &Snapshot<'_>,
    ) -> Result<Vec<DisruptionRecord>, kube::Error> {
        let mut records = Vec::new();
        for record in history(pool) {
            if self.recover(pool, snapshot, record).await? == Keep {
                records.push(record.clone());
            }
        }
        Ok(records)
    }

    pub(super) async fn recover(
        &self,
        pool: &NodePool,
        snapshot: &Snapshot<'_>,
        record: &DisruptionRecord,
    ) -> Result<Reservation, kube::Error> {
        if record.reason != Empty::REASON
            || !elapsed(record.started_at.0, Timestamp::now(), RESERVATION_TIMEOUT)
        {
            return Ok(Keep);
        }
        self.cancel(pool, snapshot, record).await
    }

    pub(super) async fn cancel(
        &self,
        pool: &NodePool,
        snapshot: &Snapshot<'_>,
        record: &DisruptionRecord,
    ) -> Result<Reservation, kube::Error> {
        let Some(instance) = snapshot.instances.get(record.provider_id.as_str()) else {
            return Ok(Keep);
        };
        let Some(ni) = *instance else {
            tracing::warn!(
                pool = pool.name_any(),
                provider_id = record.provider_id,
                "Multiple NodeInstances match the reservation"
            );
            return Ok(Keep);
        };
        if ni.metadata.deletion_timestamp.is_some() {
            return Ok(Keep);
        }
        if !owned_by(pool, ni) {
            tracing::warn!(
                pool = pool.name_any(),
                instance = ni.name_any(),
                "Reservation owner no longer matches the NodeInstance"
            );
            return Ok(Keep);
        }

        // Race a delayed DELETE on the same resourceVersion. Only the winner can
        // commit. A retry after an interrupted rollback reuses the same marker.
        let Some(version) = ni.resource_version() else {
            return Ok(Keep);
        };
        let cancelled = record.started_at.0.to_string();
        let patch = json!({"metadata": {
            "resourceVersion": version,
            "annotations": {CANCELLED: cancelled}
        }});
        let updated = self
            .instance_api
            .patch(
                &ni.name_any(),
                &PatchParams::default(),
                &Patch::Merge(patch),
            )
            .await?;
        if updated.metadata.deletion_timestamp.is_some()
            || !owned_by(pool, &updated)
            || updated.uid() != ni.uid()
            || id(&updated) != Some(&record.provider_id)
            || updated.annotations().get(CANCELLED) != Some(&cancelled)
        {
            return Ok(Keep);
        }
        if let Some(name) = updated.status.as_ref().and_then(|s| s.node_name.as_deref())
            && let Some(node) = self.node_api.get_opt(name).await?
        {
            return self.rollback(&node, &record.provider_id).await;
        }
        Ok(Refund)
    }
}
