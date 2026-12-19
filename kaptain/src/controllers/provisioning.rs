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
mod capacity;
mod nomination;
mod pod;

use std::time::Instant;

use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::NodeInstance;
use kube::runtime::reflector::ObjectRef;
use kube::{Api, Client};
use tokio::sync::mpsc;

use self::capacity::{Capacity, PodRequests};
use super::instance_type::{Candidates, ResolvedCandidates};
use crate::runtime::{Manager, SharedStore};
use crate::scheduling::{BatchMatches, Demand, Eligibility, place};

const TRIGGER_BUFFER: usize = 128;
const MATCH_CACHE_BYTES: usize = 16 * 1024 * 1024;

pub(super) fn register(manager: &mut Manager, kube_client: Client, candidates: Candidates) {
    let (tx, rx) = mpsc::channel(TRIGGER_BUFFER);
    let pod_store = pod::register(manager, kube_client.clone(), tx);
    let nodes = manager.store(&Api::<Node>::all(kube_client.clone()));
    let node_instance_store = manager.store(&Api::<NodeInstance>::all(kube_client));
    manager.add(run(rx, pod_store, nodes, node_instance_store, candidates));
}

async fn run(
    mut rx: mpsc::Receiver<ObjectRef<Pod>>,
    pod_store: SharedStore<Pod>,
    node_store: SharedStore<Node>,
    node_instance_store: SharedStore<NodeInstance>,
    mut candidates: Candidates,
) {
    let mut requests = PodRequests::default();
    while let Some(batch) = batcher::next(&mut rx).await {
        let Ok(instances) = node_instance_store.ready().await else {
            tracing::debug!("Deferring provisioning until the NodeInstance cache is synchronized");
            continue;
        };
        let Ok(pods) = pod_store.ready().await else {
            tracing::debug!("Deferring provisioning until the Pod cache is synchronized");
            continue;
        };
        let Ok(nodes) = node_store.ready().await else {
            tracing::debug!("Deferring provisioning until the Node cache is synchronized");
            continue;
        };
        // Binding replaces the unbound pod in this snapshot, so it can never be charged twice.
        let pods = pods.state();
        let now = Timestamp::now();
        let instances = instances.state();
        let selection = nomination::select(&pods, &instances, batch, now);
        if selection.pending.is_empty() && selection.nominated == 0 {
            continue;
        }
        let Some(daemon_sets) = candidates.daemon_sets().await else {
            tracing::debug!("Deferring provisioning until the DaemonSet cache is synchronized");
            continue;
        };
        let nodes = nodes.state();
        let mut capacity = Capacity::snapshot(
            &nodes,
            &instances,
            &selection,
            now,
            &daemon_sets,
            &mut requests,
        )
        .await;
        let placement = place(
            &selection.pending,
            &nodes,
            &instances,
            &mut capacity.nodes,
            &mut capacity.in_flight,
            &capacity.anti_affinity,
            MATCH_CACHE_BYTES,
        )
        .await;
        let unplaced = placement.unplaced.len();
        let (templates, pools, offerings) = if unplaced == 0 {
            (0, 0, 0)
        } else {
            let Some(resolved) = candidates.resolve(&capacity.pools, daemon_sets).await else {
                tracing::debug!("Deferring provisioning until candidate caches are ready");
                continue;
            };
            if tracing::enabled!(tracing::Level::DEBUG) {
                report_matches(placement.unplaced, resolved).await;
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
            nominated = selection.nominated,
            placed_on_nodes = placement.ready,
            placed_in_flight = placement.in_flight,
            deferred = placement.deferred,
            invalid_requests = placement.invalid_requests,
            unplaced,
            ready_nodes = capacity.nodes.len(),
            node_free = ?capacity::total_free(&capacity.nodes),
            in_flight = capacity.in_flight.len(),
            in_flight_free = ?capacity::total_free(&capacity.in_flight),
            templates,
            pools,
            offerings,
            "Provisioning batch ready"
        );
    }
}

async fn report_matches(pods: Vec<(&Pod, Demand<'_>)>, resolved: &ResolvedCandidates) {
    let start = Instant::now();
    let pools: Vec<_> = resolved.pools.values().map(|pool| pool.view()).collect();
    let mut batch = BatchMatches::new(&pools, MATCH_CACHE_BYTES);
    let (mut matched, mut deferred, mut rejected) = (0usize, 0usize, 0usize);
    for (pod, demand) in pods {
        let Some(spec) = &pod.spec else { continue };
        match batch.match_demand(spec, demand).await.eligibility {
            Eligibility::Matched => matched += 1,
            Eligibility::Deferred => deferred += 1,
            Eligibility::Rejected => rejected += 1,
        }
    }
    let stats = batch.stats();
    tracing::debug!(
        matched,
        deferred,
        rejected,
        cached_groups = batch.cached_groups(),
        cache_hits = stats.hits,
        cache_bytes = stats.cache_bytes,
        cache_fallbacks = stats.fallbacks,
        checks = stats.checks,
        fit_scans = stats.fit_scans,
        elapsed_us = start.elapsed().as_micros(),
        "Evaluated pod placement constraints"
    );
}

#[cfg(test)]
mod tests;
