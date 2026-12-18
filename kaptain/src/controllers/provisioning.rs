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

//! Collect unschedulable pods into batches for provisioning.

mod batcher;
mod nomination;
mod pod;

use std::sync::Arc;
use std::time::Instant;

use k8s_openapi::api::core::v1::Pod;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::NodeInstance;
use kube::runtime::reflector::ObjectRef;
use kube::{Api, Client};
use tokio::sync::mpsc;

use super::instance_type::{Candidates, ResolvedCandidates};
use crate::runtime::{Manager, SharedStore};
use crate::scheduling::{Eligibility, PodConstraints};

const TRIGGER_BUFFER: usize = 128;
const CHECKS_PER_YIELD: usize = 1_024;

pub(super) fn register(manager: &mut Manager, kube_client: Client, candidates: Candidates) {
    let (tx, rx) = mpsc::channel(TRIGGER_BUFFER);
    let pod_store = pod::register(manager, kube_client.clone(), tx);
    let node_instance_store = manager.store(&Api::<NodeInstance>::all(kube_client));
    manager.add(run(rx, pod_store, node_instance_store, candidates));
}

async fn run(
    mut rx: mpsc::Receiver<ObjectRef<Pod>>,
    pod_store: SharedStore<Pod>,
    node_instance_store: SharedStore<NodeInstance>,
    mut candidates: Candidates,
) {
    while let Some(batch) = batcher::next(&mut rx).await {
        let Ok(instances) = node_instance_store.ready().await else {
            tracing::debug!("Deferring provisioning until the NodeInstance cache is synchronized");
            continue;
        };
        let Ok(pods) = pod_store.ready().await else {
            tracing::debug!("Deferring provisioning until the Pod cache is synchronized");
            continue;
        };
        let selection = nomination::select(pods, instances, batch, Timestamp::now());
        if selection.pending.is_empty() && selection.nominated.is_empty() {
            continue;
        }
        let (templates, pools, offerings) = if selection.pending.is_empty() {
            (0, 0, 0)
        } else {
            let Some(resolved) = candidates.resolve().await else {
                tracing::debug!(
                    "Deferring provisioning until instance type and template caches are ready"
                );
                continue;
            };
            if tracing::enabled!(tracing::Level::DEBUG) {
                report_matches(&selection.pending, resolved).await;
            }
            let mut pools = 0;
            let mut offerings = 0;
            for pool in resolved.pools.values() {
                let count = pool.offerings().len();
                pools += usize::from(count > 0);
                offerings += count;
            }
            (resolved.templates.len(), pools, offerings)
        };
        tracing::debug!(
            pods = selection.pending.len(),
            nominated = selection.nominated.len(),
            templates,
            pools,
            offerings,
            "Provisioning batch ready"
        );
    }
}

// Until packing consumes the full candidate sets, stop at the first conclusive match.
async fn report_matches(pods: &[Arc<Pod>], resolved: &ResolvedCandidates) {
    let start = Instant::now();
    let (mut matched, mut deferred, mut rejected, mut checks) = (0usize, 0usize, 0usize, 0usize);
    for spec in pods.iter().filter_map(|pod| pod.spec.as_ref()) {
        let constraints = PodConstraints::new(spec);
        let mut best = Eligibility::Rejected;
        'pools: for pool in resolved.pools.values() {
            // Taints can reject a pool without checking any offerings.
            tokio::task::consume_budget().await;
            for (_, result) in constraints.scan(pool.node_pool(), pool.offerings()) {
                checks += 1;
                if checks.is_multiple_of(CHECKS_PER_YIELD) {
                    tokio::task::yield_now().await;
                }
                best = best.max(result);
                if best == constraints.best_possible {
                    break 'pools;
                }
            }
        }
        match best {
            Eligibility::Matched => matched += 1,
            Eligibility::Deferred => deferred += 1,
            Eligibility::Rejected => rejected += 1,
        }
    }
    tracing::debug!(
        matched,
        deferred,
        rejected,
        checks,
        elapsed_us = start.elapsed().as_micros(),
        "Evaluated pod placement constraints"
    );
}

#[cfg(test)]
mod tests;
