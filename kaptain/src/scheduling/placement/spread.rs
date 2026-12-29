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

//! Resolve hard zone constraints once for existing capacity and new-node packing.

mod assignment;
mod domains;

use k8s_openapi::api::core::v1::{NodeSelector, Pod, TopologySpreadConstraint};
use kaptain_topology::SnapshotMismatch;

use self::assignment::Assignment;
pub(in crate::scheduling) use self::domains::Launch;
use self::domains::{Domains, Host};
use super::{Placement, PlacementBatch, Target, Targets};
use crate::labels::LABEL_ZONE;
use crate::model::instance_type::HourlyPrice;
use crate::scheduling::packing::Packer;
use crate::scheduling::{BatchMatches, DO_NOT_SCHEDULE, Plan, PoolView};

// Kubernetes requires each (topologyKey, whenUnsatisfiable) pair to be unique.
pub(crate) fn zone_spread(pod: &Pod) -> Option<&TopologySpreadConstraint> {
    let rules = pod.spec.as_ref()?.topology_spread_constraints.as_ref()?;
    rules
        .iter()
        .find(|r| r.when_unsatisfiable == DO_NOT_SCHEDULE && r.topology_key == LABEL_ZONE)
}

impl PlacementBatch<'_> {
    pub(crate) async fn place_with_spread<'a, 'p>(
        self,
        pods: impl Iterator<Item = (&'a Pod, Option<&'a [NodeSelector]>)>,
        residents: impl Iterator<Item = (&'p Pod, Option<&'p str>)>,
        pools: &[PoolView<'_>],
        budget: usize,
        cheaper_than: Option<HourlyPrice>,
    ) -> Result<Option<(Placement<'a>, Plan<'a>)>, SnapshotMismatch> {
        let mut domains = Domains::default();
        let mut result = Placement::default();
        let mut items = Vec::new();
        let nodes = self.nodes.iter().map(|n| Target::Ready(n));
        let launching = self.instances.iter().filter_map(|i| {
            self.in_flight
                .contains_key(i.metadata.name.as_ref()?)
                .then_some(Target::InFlight(i))
        });
        let offerings = pools
            .iter()
            .flat_map(|&pool| (0..pool.indices.len()).map(move |id| Host::Offering(pool, id)));
        let hosts = nodes.chain(launching).map(Host::Existing).chain(offerings);
        for (pod, volumes) in pods {
            tokio::task::consume_budget().await;
            let Some(item) = result.prepare(pod, volumes, true, self.anti_affinity) else {
                continue;
            };
            let rule = if let Some(rule) = zone_spread(pod) {
                let Some(rule) = domains.rule(pod, item.spec, rule, hosts.clone()).await? else {
                    result.deferred += 1;
                    continue;
                };
                Some(rule)
            } else {
                None
            };
            items.push((item, rule));
        }
        domains.count(residents, self.nodes, self.instances).await?;
        Assignment {
            targets: Targets::new(self, budget),
            batch: BatchMatches::new(pools, budget),
            packer: Packer::new(pools),
            result,
            cheaper_than,
        }
        .assign(items, &domains)
        .await
    }
}

#[cfg(test)]
mod tests;
