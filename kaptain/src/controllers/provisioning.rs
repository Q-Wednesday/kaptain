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

//! Plan and submit NodeInstances for batches of unschedulable pods.

mod batcher;
mod capacity;
mod pod;
mod relocation;
mod selection;
mod submission;
mod volume;

use std::sync::Arc;
use std::time::Instant;

use k8s_openapi::api::apps::v1::DaemonSet;
use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::jiff::Timestamp;
use kaptain_api::core::v1alpha1::{NodeInstance, NodePool};
use kube::runtime::reflector::ObjectRef;
use kube::{Api, Client};
use tokio::sync::{Mutex, mpsc};

use self::capacity::{Capacity, PodRequests};
use self::relocation::Scheduler;
pub(super) use self::relocation::{ReplacementWriter, Simulator};
use self::selection::PlacementMode;
use self::submission::Writer;
use self::volume::VolumeStores;
use super::disruption::Activity;
use super::instance_type::CandidateResolver;
use crate::model::instance_type::HourlyPrice;
use crate::providers::catalog::InstanceCatalog;
use crate::runtime::{Manager, SharedStore};
use crate::scheduling::{
    BatchMatches, Demand, Placement, Plan, PodHosts, PoolView, needs_topology,
};

const TRIGGER_BUFFER: usize = 128;
const MATCH_CACHE_BYTES: usize = 16 * 1024 * 1024;

struct Provisioner {
    cpu_baseline: Option<String>,
    pods: SharedStore<Pod>,
    volumes: VolumeStores,
    nodes: SharedStore<Node>,
    daemon_sets: SharedStore<DaemonSet>,
    pools: SharedStore<NodePool>,
    instances: SharedStore<NodeInstance>,
    activity: Activity,
    // Serialize the quota check and POSTs, leaving scheduling outside the lock.
    writer: Mutex<Writer>,
}

pub(super) fn register<C: InstanceCatalog>(
    manager: &mut Manager,
    kube_client: Client,
    catalog: Arc<C>,
    templates: SharedStore<C::Template>,
    activity: Activity,
    cpu_baseline: Option<String>,
) -> (
    impl Simulator + ReplacementWriter,
    impl Simulator + ReplacementWriter,
) {
    let (tx, rx) = mpsc::channel(TRIGGER_BUFFER);
    let api = Api::all(kube_client.clone());
    let provisioner = Arc::new(Provisioner {
        cpu_baseline,
        pods: pod::register(manager, kube_client.clone(), tx),
        volumes: VolumeStores::register(manager, &kube_client, C::VOLUME_TOPOLOGY_ALIASES),
        nodes: manager.store(&Api::all(kube_client.clone())),
        daemon_sets: manager.store(&Api::all(kube_client.clone())),
        pools: manager.store(&Api::all(kube_client)),
        instances: manager.store(&api),
        activity,
        writer: Mutex::new(Writer::new(api)),
    });
    let candidates = CandidateResolver::new(catalog.clone(), templates.clone());
    manager.add(run(rx, provisioner.clone(), candidates));
    let scheduler = || Scheduler {
        resolver: CandidateResolver::new(catalog.clone(), templates.clone()),
        provisioner: provisioner.clone(),
    };
    (scheduler(), scheduler())
}

#[derive(Default)]
struct ScheduleResult<'a, 'r> {
    capacity: Capacity,
    placement: Placement<'a>,
    plan: Plan<'a>,
    pools: Vec<PoolView<'r>>,
    template_count: usize,
    source_price: Option<HourlyPrice>,
}

impl Provisioner {
    async fn schedule<'a, 'r, C: InstanceCatalog>(
        &self,
        selection: &selection::Selection<'a>,
        workloads: &'a [volume::Workload<'a>],
        hosts: &PodHosts<'_>,
        requests: &mut PodRequests,
        resolver: &'r mut CandidateResolver<C>,
        cheaper_sources: Option<&[&NodeInstance]>,
    ) -> Option<ScheduleResult<'a, 'r>> {
        let daemon_sets = self
            .daemon_sets
            .ready()
            .await
            .ok()?
            .state_filter(|ds| ds.metadata.deletion_timestamp.is_none());
        let capacity = Capacity::snapshot(hosts, selection, &daemon_sets, requests).await;
        let topology = workloads
            .iter()
            .any(|w| w.pod.spec.as_ref().is_some_and(needs_topology));
        let mut result = ScheduleResult {
            capacity,
            ..Default::default()
        };
        if !topology {
            let (earlier, current) = workloads.split_at(selection.reserved);
            if !earlier.is_empty() {
                let placed = result.capacity.place(earlier, hosts).await;
                if placed.ready != earlier.len() {
                    return None;
                }
                self.activity.nominate(placed.ready_nodes);
            }
            result.placement = result.capacity.place(current, hosts).await;
            if result.placement.unplaced.is_empty() {
                return Some(result);
            }
        }
        // Spread needs empty provisionable domains even when all pods fit on existing nodes.
        let Some(resolved) = resolver
            .resolve(
                &self.pools,
                &result.capacity.pools,
                daemon_sets,
                self.cpu_baseline.as_deref(),
            )
            .await
        else {
            if !topology && matches!(selection.mode, PlacementMode::Provision) {
                self.activity.nominate(result.placement.ready_nodes);
            }
            return None;
        };
        result.pools = resolved.pools.values().map(|p| p.view()).collect();
        result.template_count = resolved.template_count;
        result.source_price = match selection.mode {
            PlacementMode::Provision => None,
            PlacementMode::Relocate { sources } => match cheaper_sources {
                Some(machines) => resolved.total_price(machines),
                None => relocation::source_instances(hosts.instances, sources)
                    .and_then(|machines| resolved.total_price(&machines)),
            },
        };
        if topology {
            // Without a source quote only a move to existing capacity is valid.
            let cheaper_than =
                cheaper_sources.map(|_| result.source_price.unwrap_or(HourlyPrice(0)));
            (result.placement, result.plan) = result
                .capacity
                .batch(hosts, selection.reserved)
                .place_with_topology(
                    workloads.iter().map(|w| (w.pod, w.volumes.as_ref())),
                    selection.residents().map(|(pod, ni)| (pod.as_ref(), ni)),
                    &result.pools,
                    MATCH_CACHE_BYTES,
                    cheaper_than,
                    &selection.excluded_nodes().collect::<Vec<_>>(),
                )
                .await
                .inspect_err(|error| tracing::error!(%error, "Inconsistent topology snapshot"))
                .ok()
                .flatten()?;
            return Some(result);
        }
        let pods = std::mem::take(&mut result.placement.unplaced);
        result.plan = if cheaper_sources.is_some() {
            BatchMatches::new(&result.pools, MATCH_CACHE_BYTES)
                .pack_cheaper(pods, &result.capacity.anti_affinity, result.source_price?)
                .await?
        } else {
            plan_nodes(pods, &result.pools, &result.capacity).await
        };
        Some(result)
    }
}

async fn run(
    mut rx: mpsc::Receiver<ObjectRef<Pod>>,
    provisioner: Arc<Provisioner>,
    mut candidates: CandidateResolver<impl InstanceCatalog>,
) {
    let mut requests = PodRequests::default();
    while let Some(batch) = batcher::next(&mut rx).await {
        let Some(instances) = provisioner.instances().await else {
            tracing::debug!("Deferring provisioning until the NodeInstance cache is synchronized");
            continue;
        };
        let Ok(pods) = provisioner.pods.ready().await else {
            tracing::debug!("Deferring provisioning until the Pod cache is synchronized");
            continue;
        };
        // Binding replaces the unbound pod in this snapshot, so it can never be charged twice.
        let pods = pods.state();
        let Ok(pools) = provisioner.pools.ready().await else {
            tracing::debug!("Deferring provisioning until the NodePool cache is synchronized");
            continue;
        };
        let selection = selection::select(&pods, &instances, pools, batch, Timestamp::now());
        if selection.pending.is_empty() && selection.nominated == 0 {
            continue;
        }
        let Ok(nodes) = provisioner.nodes.ready().await else {
            continue;
        };
        let nodes = nodes.state();
        let hosts = PodHosts::new(&nodes, &instances);
        let workloads = provisioner.volumes.resolve(&selection.pending).await;
        let Some(result) = provisioner
            .schedule(
                &selection,
                &workloads,
                &hosts,
                &mut requests,
                &mut candidates,
                None,
            )
            .await
        else {
            tracing::debug!("Deferring provisioning until scheduling caches are synchronized");
            continue;
        };
        let placement = result.placement;
        let capacity = result.capacity;
        let mut plan = result.plan;
        if !plan.nodes.is_empty()
            && let Err(error) = plan
                .prefer_spread(
                    &result.pools,
                    &hosts,
                    &placement,
                    selection.residents().map(|(pod, ni)| (pod.as_ref(), ni)),
                )
                .await
        {
            tracing::warn!(%error, "Skipping inconsistent topology preferences");
        }
        provisioner.activity.nominate(placement.ready_nodes);
        if !plan.nodes.is_empty() {
            provisioner.submit(&plan.nodes, &result.pools).await;
        }
        tracing::debug!(
            pods = selection.pending.len(),
            nominated = selection.nominated,
            placed_on_nodes = placement.ready,
            placed_in_flight = placement.in_flight,
            deferred = placement.deferred,
            invalid_requests = placement.invalid_requests,
            unplaced = plan.nodes.iter().map(|node| node.pods.len()).sum::<usize>() + plan.deferred + plan.rejected,
            ready_nodes = capacity.nodes.len(),
            node_free = ?capacity::total_free(&capacity.nodes),
            in_flight = capacity.in_flight.len(),
            in_flight_free = ?capacity::total_free(&capacity.in_flight),
            templates = result.template_count,
            pools = result.pools.iter().filter(|p| !p.indices.is_empty()).count(),
            offerings = result.pools.iter().map(|p| p.offerings().len()).sum::<usize>(),
            "Provisioning batch ready"
        );
    }
}

async fn plan_nodes<'a>(
    pods: Vec<(&'a Pod, Demand<'a>)>,
    pools: &[PoolView<'_>],
    capacity: &Capacity,
) -> Plan<'a> {
    let start = Instant::now();
    let mut batch = BatchMatches::new(pools, MATCH_CACHE_BYTES);
    let plan = batch.pack(pods, &capacity.anti_affinity).await;
    let stats = batch.stats();
    tracing::debug!(
        planned_nodes = plan.nodes.len(),
        planned_pods = plan.nodes.iter().map(|node| node.pods.len()).sum::<usize>(),
        deferred = plan.deferred,
        rejected = plan.rejected,
        cached_groups = batch.cached_groups(),
        cache_hits = stats.hits,
        cache_bytes = stats.cache_bytes,
        cache_fallbacks = stats.fallbacks,
        checks = stats.checks,
        plan_attempts = stats.plan_attempts,
        fit_scans = stats.fit_scans,
        elapsed_us = start.elapsed().as_micros(),
        "Planned new nodes"
    );
    plan
}

#[cfg(test)]
pub(super) use tests::test_simulator;
#[cfg(test)]
mod tests;
