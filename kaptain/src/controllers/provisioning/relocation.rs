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

//! Simulate moving workloads off one or more nodes without changing the live Pods.

use std::collections::HashSet;
use std::sync::Arc;

use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::NodeInstance;
use kube::ResourceExt;

use super::volume::VolumeStores;
use super::{
    Capacity, MATCH_CACHE_BYTES, PlacementMode, PodRequests, Provisioner, plan_nodes, selection,
    submission,
};
use crate::controllers::instance_type::CandidateResolver;
use crate::model::pod::bound;
use crate::providers::catalog::InstanceCatalog;
use crate::scheduling::{BatchMatches, PlannedNode, PoolView};

pub(in crate::controllers) trait Simulator: Send + 'static {
    /// Return all required NodeInstances, an empty list if the Pods fit on Ready nodes,
    /// or None if a complete placement cannot be proven.
    fn simulate(
        &mut self,
        sources: &[&str],
        workloads: Vec<Pod>,
    ) -> impl Future<Output = Option<Vec<NodeInstance>>> + Send;

    /// Return cheaper replacement NodeInstances (empty if existing Ready nodes fit),
    /// or None if placement cannot be proven or no strictly cheaper plan exists.
    fn simulate_cheaper(
        &mut self,
        sources: &[(&NodeInstance, &str)],
        workloads: Vec<Pod>,
    ) -> impl Future<Output = Option<Vec<NodeInstance>>> + Send;
}

pub(in crate::controllers) trait ReplacementWriter {
    /// Recheck pool limits and nominations after the caller persists the plan.
    fn submit_replacements(
        &mut self,
        sources: &[&str],
        replacements: Vec<NodeInstance>,
    ) -> impl Future<Output = bool> + Send;
}

pub(super) struct Scheduler<C: InstanceCatalog> {
    pub(super) resolver: CandidateResolver<C>,
    pub(super) provisioner: Arc<Provisioner>,
}

impl<C: InstanceCatalog> Scheduler<C> {
    async fn plan_relocation(
        &mut self,
        sources: &[&str],
        mut workloads: Vec<Pod>,
        cheaper_sources: Option<&[&NodeInstance]>,
    ) -> Option<Vec<NodeInstance>> {
        if sources.is_empty() {
            return None;
        }
        if workloads.is_empty() {
            return Some(Vec::new());
        }
        for pod in &mut workloads {
            // A bound Pod carries the scheduler's decision, not a constraint on its successor.
            pod.spec.as_mut()?.node_name = None;
        }
        let provisioner = &self.provisioner;
        let instances = provisioner.instances().await?;
        let pools = provisioner.pools.ready().await.ok()?;
        let mut selection = selection::reservations(&instances, pools, Timestamp::now());
        // A partially submitted earlier rotation can still be launching for these Pods.
        if workloads.iter().any(|pod| selection.has_nomination(pod)) {
            return None;
        }
        let pods = provisioner.pods.ready().await.ok()?.state();
        selection.mode = PlacementMode::Relocate { sources };
        selection.pods = &pods;
        selection.pending = workloads.iter().collect();
        let workloads = provisioner.volumes.resolve(&selection.pending).await;
        let (capacity, daemon_sets, placement) = provisioner
            .schedule(
                &selection,
                &workloads,
                &instances,
                &mut PodRequests::default(),
            )
            .await?;
        if placement.deferred != 0 || placement.invalid_requests != 0 {
            return None;
        }
        if placement.unplaced.is_empty() {
            provisioner.activity.nominate(placement.ready_nodes);
            return Some(Vec::new());
        }
        let resolved = self
            .resolver
            .resolve(
                &provisioner.pools,
                &capacity.pools,
                daemon_sets,
                provisioner.cpu_baseline.as_deref(),
            )
            .await?;
        let pools: Vec<_> = resolved.pools.values().map(|pool| pool.view()).collect();
        let (plan, source_price) = match cheaper_sources {
            Some(source_instances) => {
                let source_price = resolved.total_price(source_instances)?;
                let mut batch = BatchMatches::new(&pools, MATCH_CACHE_BYTES);
                let plan = batch
                    .pack_cheaper(placement.unplaced, &capacity.anti_affinity, source_price)
                    .await?;
                (plan, Some(source_price))
            }
            None => {
                let plan = plan_nodes(placement.unplaced, &pools, &capacity).await;
                if plan.rejected != 0 || plan.deferred != 0 {
                    return None;
                }
                let source_price = source_instances(&instances, sources)
                    .and_then(|matched| resolved.total_price(&matched));
                (plan, source_price)
            }
        };
        tracing::debug!(
            ?sources,
            ?source_price,
            replacements = plan.nodes.len(),
            "Simulated replacement nodes"
        );
        build_replacements(
            &plan.nodes,
            &pools,
            &instances,
            provisioner.cpu_baseline.as_ref(),
        )
    }
}

fn source_instances<'a>(
    instances: &'a [Arc<NodeInstance>],
    sources: &[&str],
) -> Option<Vec<&'a NodeInstance>> {
    let mut matched = Vec::with_capacity(sources.len());
    for &name in sources {
        let mut live = instances.iter().filter(|ni| {
            ni.metadata.deletion_timestamp.is_none()
                && ni.status.as_ref().and_then(|s| s.node_name.as_deref()) == Some(name)
        });
        let ni = live.next()?;
        if live.next().is_some() {
            return None;
        }
        matched.push(ni.as_ref());
    }
    Some(matched)
}

fn build_replacements(
    nodes: &[PlannedNode<'_>],
    pools: &[PoolView<'_>],
    instances: &[Arc<NodeInstance>],
    cpu_baseline: Option<&String>,
) -> Option<Vec<NodeInstance>> {
    let mut existing: HashSet<String> = instances
        .iter()
        .filter_map(|ni| ni.metadata.name.clone())
        .collect();
    let mut replacements = Vec::with_capacity(nodes.len());
    for node in nodes {
        let mut names = Vec::with_capacity(node.pods.len());
        for pod in &node.pods {
            names.push(format!("{}/{}", pod.namespace()?, pod.name_any()));
        }
        names.sort_unstable();
        let mut instance =
            submission::build(node, pools, names.join(","), |name| existing.contains(name));
        // Launch retries must use the CPU units in which this plan was made.
        instance.spec.cpu_normalization_baseline = cpu_baseline.cloned();
        existing.insert(instance.name_any());
        replacements.push(instance);
    }
    Some(replacements)
}

impl<C: InstanceCatalog> Simulator for Scheduler<C> {
    async fn simulate(
        &mut self,
        sources: &[&str],
        workloads: Vec<Pod>,
    ) -> Option<Vec<NodeInstance>> {
        self.plan_relocation(sources, workloads, None).await
    }

    async fn simulate_cheaper(
        &mut self,
        sources: &[(&NodeInstance, &str)],
        workloads: Vec<Pod>,
    ) -> Option<Vec<NodeInstance>> {
        let names: Vec<_> = sources.iter().map(|&(_, name)| name).collect();
        let instances: Vec<_> = sources.iter().map(|&(ni, _)| ni).collect();
        self.plan_relocation(&names, workloads, Some(&instances))
            .await
    }
}

impl<C: InstanceCatalog> ReplacementWriter for Scheduler<C> {
    async fn submit_replacements(
        &mut self,
        sources: &[&str],
        replacements: Vec<NodeInstance>,
    ) -> bool {
        self.provisioner
            .submit_replacements::<C::Template>(sources, replacements)
            .await
    }
}

impl Capacity {
    // Earlier drains have first claim on Ready nodes. A partial placement
    // cannot establish that there is spare capacity for another rotation.
    pub(super) async fn reserve_draining(
        &mut self,
        nodes: &[Arc<Node>],
        pods: &[Arc<Pod>],
        volumes: &VolumeStores,
    ) -> Option<HashSet<String>> {
        if self.draining.is_empty() {
            return Some(HashSet::new());
        }
        for name in &self.draining {
            self.nodes.remove(name);
        }
        let moving: Vec<_> = pods
            .iter()
            .filter_map(|pod| {
                if !self.draining.contains(bound(pod)?) {
                    return None;
                }
                let mut workload = pod.as_ref().clone();
                workload.spec.as_mut()?.node_name = None;
                Some(workload)
            })
            .collect();
        let pods: Vec<_> = moving.iter().collect();
        let workloads = volumes.resolve(&pods).await;
        let placed = self.place(&workloads, nodes, &[]).await;
        (placed.ready == pods.len()).then_some(placed.ready_nodes)
    }
}
