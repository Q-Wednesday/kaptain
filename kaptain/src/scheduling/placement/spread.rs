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

//! Resolve hard topology spread constraints once for existing capacity and new-node packing.

mod assignment;
mod domains;

use k8s_openapi::api::core::v1::Pod;
use kaptain_topology::SnapshotMismatch;

use self::assignment::Assignment;
pub(in crate::scheduling) use self::domains::Launch;
use self::domains::{Domains, Host};
use super::{Placement, PlacementBatch, Target, Targets, VolumeTopology};
use crate::model::instance_type::HourlyPrice;
use crate::model::node::NodeIndex;
use crate::scheduling::packing::Packer;
use crate::scheduling::{BatchMatches, Plan, PoolView, hard_spread};

impl PlacementBatch<'_> {
    pub(crate) async fn place_with_spread<'a, 'p>(
        self,
        pods: impl Iterator<Item = (&'a Pod, Option<&'a VolumeTopology>)>,
        residents: impl Iterator<Item = (&'p Pod, Option<&'p str>)> + Clone,
        pools: &[PoolView<'_>],
        budget: usize,
        cheaper_than: Option<HourlyPrice>,
        sources: &[&str],
    ) -> Result<Option<(Placement<'a>, Plan<'a>)>, SnapshotMismatch> {
        let mut domains = Domains::default();
        let mut result = Placement::default();
        let mut items = Vec::new();
        let snapshot = NodeIndex::new(self.nodes);
        let nodes = self.nodes.iter().map(|n| Target::Ready(n));
        let launching = self.instances.iter().filter_map(|i| {
            self.in_flight
                .contains_key(i.metadata.name.as_ref()?)
                .then_some(Target::InFlight(i))
        });
        let offerings = pools
            .iter()
            .flat_map(|&pool| (0..pool.indices.len()).map(move |id| Host::Offering(pool, id)));
        let hosts = nodes
            .chain(launching)
            .map(|target| Host::existing(target, &snapshot))
            .chain(offerings);
        'pods: for (pod, volumes) in pods {
            tokio::task::consume_budget().await;
            let Some(item) = result.prepare(pod, volumes, true, self.anti_affinity) else {
                continue;
            };
            let mut rules = Vec::new();
            for rule in hard_spread(item.spec) {
                let Some(rule) = domains
                    .rule(pod, item.spec, rule, hosts.clone(), sources)
                    .await?
                else {
                    result.deferred += 1;
                    continue 'pods;
                };
                rules.push(rule);
            }
            items.push((item, rules));
        }
        let instances = self.instances;
        let targets = Targets::new(self, budget);
        domains
            .index_hosts(&snapshot, &targets.ordered, pools)
            .await;
        Assignment {
            hosts: snapshot,
            targets,
            batch: BatchMatches::new(pools, budget),
            packer: Packer::new(pools),
            result,
            cheaper_than,
        }
        .assign(items, &mut domains, residents, instances)
        .await
    }
}

#[cfg(test)]
mod tests;
