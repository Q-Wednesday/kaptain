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

//! Evaluate hard zone constraints on ready and in-flight capacity.

mod domains;

use k8s_openapi::api::core::v1::{NodeSelector, Pod, TopologySpreadConstraint};
use kaptain_topology::SnapshotMismatch;

use self::domains::{Domains, Host};
use super::{Placement, PlacementBatch, Search, Target, Targets};
use crate::labels::LABEL_ZONE;
use crate::scheduling::{DO_NOT_SCHEDULE, PoolView};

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
    ) -> Result<Placement<'a>, SnapshotMismatch> {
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
        let all = domains.topology.mask(domains.zones.values().copied())?;
        let mut sim = domains.topology.simulate();
        let mut targets = Targets::new(self, budget);
        // Give replicas with hard spread rules first choice of existing capacity.
        items.sort_by_key(|(_, rule)| rule.is_none());
        for (mut item, rule) in items {
            tokio::task::consume_budget().await;
            if rule.is_some() {
                let matches = domains.matching(item.pod, None);
                item.key.allowed = Some(sim.allowed(&all, rule.as_slice(), &matches)?);
            }
            match targets
                .place(&item, &mut result, |target, mask| {
                    domains
                        .zone(Host::Existing(target))
                        .is_some_and(|zone| mask.contains(zone))
                })
                .await
            {
                Search::Placed(target) => {
                    let host = Host::Existing(target);
                    if let Some(zone) = domains.zone(host) {
                        sim.record(zone, &domains.matching(item.pod, Some(host)))?;
                    }
                }
                Search::Deferred => {}
                Search::Unplaced if rule.is_none() => {
                    result.unplaced.push((item.pod, item.key.demand))
                }
                Search::Unplaced => result.deferred += 1,
            }
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests;
