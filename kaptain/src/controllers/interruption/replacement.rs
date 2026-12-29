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

//! Pre-replacement workflow and deadline fallback for interrupted nodes.

use std::time::Duration;

use k8s_openapi::api::core::v1::Node;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::interruption::InterruptionNotice;
use kaptain_api::v1alpha1::NodeInstance;
use kube::ResourceExt;
use kube::api::{ListParams, Patch, PatchParams};
use kube::runtime::controller::Action;
use serde_json::json;

use super::Controller;
use crate::controllers::conditions::{FAILED, RELEASED, ready_status};
use crate::controllers::ops::{
    ReplacementProgress, cordon_node, replacement_progress, versioned_patch,
};
use crate::controllers::provisioning::{ReplacementWriter, Simulator};
use crate::model::node::{disrupting, interrupted, unschedulable};
use crate::model::pod::{bound, movable};
use crate::providers::catalog::InstanceCatalog;

const DRAIN_FALLBACK_LEAD: Duration = Duration::from_secs(30);
pub(super) const RECHECK_INTERVAL: Duration = Duration::from_secs(5);
pub(super) const REPLACEMENTS_ANNOTATION: &str = "kaptain.sh/interruption-replacements";

impl<C, S> Controller<C, S>
where
    C: InstanceCatalog,
    S: Simulator + ReplacementWriter,
{
    pub(super) async fn replace_before_drain(
        &self,
        node: &Node,
        ni: &NodeInstance,
        node_name: &str,
        notice: &InterruptionNotice,
        now: Timestamp,
    ) -> Result<Action, kube::Error> {
        let remaining = time_until_fallback(notice, now);
        if remaining.is_zero() {
            return self.retire(ni, node_name, "deadline-fallback").await;
        }
        cordon_node(&self.node_api, node).await?;
        if let Some(raw_names) = ni.annotations().get(REPLACEMENTS_ANNOTATION) {
            return self
                .wait_for_replacements(ni, node_name, raw_names, remaining)
                .await;
        }
        self.start_replacements(ni, node_name, remaining).await
    }

    async fn wait_for_replacements(
        &self,
        ni: &NodeInstance,
        node_name: &str,
        raw_names: &str,
        remaining: Duration,
    ) -> Result<Action, kube::Error> {
        let names: Vec<_> = raw_names.split(',').filter(|s| !s.is_empty()).collect();
        if names.is_empty() {
            return self.retire(ni, node_name, "replacement-failed").await;
        }
        match replacement_progress(
            &self.instance_api,
            &self.node_api,
            &self.pools,
            &self.activity,
            &names,
            &[FAILED, RELEASED],
            healthy_destination,
        )
        .await?
        {
            ReplacementProgress::Waiting => Ok(Action::requeue(remaining.min(RECHECK_INTERVAL))),
            ReplacementProgress::Ready => self.retire(ni, node_name, "replacement-ready").await,
            ReplacementProgress::Failed => self.retire(ni, node_name, "replacement-failed").await,
        }
    }

    async fn start_replacements(
        &self,
        ni: &NodeInstance,
        node_name: &str,
        remaining: Duration,
    ) -> Result<Action, kube::Error> {
        let params = ListParams::default().fields(&format!("spec.nodeName={node_name}"));
        let mut workloads = self.pod_api.list(&params).await?.items;
        // Do not filter by PDB so replacement capacity is prepared for PDB-protected Pods too.
        workloads.retain(|pod| bound(pod).is_some() && movable(pod));
        if workloads.is_empty() {
            return self.retire(ni, node_name, "no-movable-workloads").await;
        }

        // Hold the scheduler lock across simulation and submission so concurrent
        // interruptions account for each other's newly created replacements.
        let mut scheduler = self.scheduler.lock().await;
        let Some(replacements) = scheduler.simulate(&[node_name], workloads).await else {
            drop(scheduler);
            return self.retire(ni, node_name, "replacement-unavailable").await;
        };
        if replacements.is_empty() {
            drop(scheduler);
            return self
                .retire(ni, node_name, "existing-capacity-sufficient")
                .await;
        }

        let names: Vec<_> = replacements.iter().map(ResourceExt::name_any).collect();
        let patch = versioned_patch(
            ni,
            json!({"metadata": {"annotations": {REPLACEMENTS_ANNOTATION: names.join(",")}}}),
        )?;
        self.instance_api
            .patch(
                &ni.name_any(),
                &PatchParams::default(),
                &Patch::Merge(patch),
            )
            .await?;
        let submitted = scheduler
            .submit_replacements(&[node_name], replacements)
            .await;
        drop(scheduler);

        if !submitted {
            return self
                .retire(ni, node_name, "replacement-submit-failed")
                .await;
        }
        tracing::info!(
            node = node_name,
            instance = ni.name_any(),
            ?names,
            "Launched replacement NodeInstances for interrupted node"
        );
        Ok(Action::requeue(remaining.min(RECHECK_INTERVAL)))
    }
}

fn healthy_destination(_: &NodeInstance, dest: &Node) -> bool {
    dest.metadata.deletion_timestamp.is_none()
        && ready_status(dest).is_some()
        && !disrupting(dest)
        && !unschedulable(dest)
        && !interrupted(dest)
}

fn time_until_fallback(notice: &InterruptionNotice, now: Timestamp) -> Duration {
    notice
        .time
        .as_ref()
        .and_then(|t| t.0.checked_sub(DRAIN_FALLBACK_LEAD).ok())
        .filter(|&deadline| deadline > now)
        .map_or(Duration::ZERO, |deadline| {
            deadline.duration_since(now).unsigned_abs()
        })
}
