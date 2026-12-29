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

//! Assign replicas to zones before packing unrelated Pods into the remaining capacity.

use std::collections::HashMap;
use std::sync::Arc;

use kaptain_topology::{Constraint, Matches, Simulation, SnapshotMismatch, ZoneMask};

use super::domains::{Domains, Host};
use crate::model::Eligibility;
use crate::model::instance_type::HourlyPrice;
use crate::scheduling::packing::Packer;
use crate::scheduling::placement::{CursorKey, Placement, Prepared, Search, Target, Targets};
use crate::scheduling::{BatchMatches, CHECKS_PER_YIELD, Plan};

struct Candidates {
    launches: Arc<[(usize, usize)]>,
    // Only reusable when the original CSI selectors do not need checking.
    zones: Option<ZoneMask>,
}

struct Pending<'a> {
    item: Prepared<'a>,
    rule: Option<Constraint>,
    matches: Matches,
    launches: Arc<[(usize, usize)]>,
}

pub(super) struct Assignment<'h, 'p, 'a> {
    pub(super) targets: Targets<'h, 'a>,
    pub(super) batch: BatchMatches<'p, 'a>,
    pub(super) packer: Packer<'a>,
    pub(super) result: Placement<'a>,
    pub(super) cheaper_than: Option<HourlyPrice>,
}

impl<'a> Assignment<'_, '_, 'a> {
    pub(super) async fn assign(
        mut self,
        items: Vec<(Prepared<'a>, Option<Constraint>)>,
        domains: &Domains<'a>,
    ) -> Result<Option<(Placement<'a>, Plan<'a>)>, SnapshotMismatch> {
        let mut pending = Vec::new();
        let mut masks = Vec::new();
        let mut ordinary = Vec::new();
        let mut cached: HashMap<CursorKey<'a>, Candidates> = HashMap::new();
        for (item, rule) in items {
            tokio::task::consume_budget().await;
            let matches = domains.matching(item.pod, None);
            if rule.is_none() && matches.is_empty() {
                ordinary.push(item);
                continue;
            }
            let demand = &item.key.demand;
            let cached_choice = cached
                .get(&item.key)
                .filter(|_| !demand.deferred(item.spec));
            let launches: Arc<[(usize, usize)]> = if let Some(choice) = cached_choice {
                Arc::clone(&choice.launches)
            } else if demand.deferred(item.spec) {
                Arc::default()
            } else {
                self.batch
                    .launch_zones(
                        item.pod,
                        item.spec,
                        demand,
                        self.targets.anti_affinity,
                        self.cheaper_than,
                    )
                    .await
                    .into()
            };
            let zones = match cached_choice.and_then(|c| c.zones.as_ref()) {
                Some(zones) if item.volumes.is_empty() => zones.clone(),
                _ => self.candidates(&item, &launches, domains).await?,
            };
            if cached_choice.is_none() && !demand.constraints.needs_identity(item.spec) {
                let bytes = size_of::<(CursorKey<'_>, Candidates)>()
                    + demand.heap_bytes()
                    + size_of_val(launches.as_ref());
                if self.batch.stats.reserve(bytes) {
                    cached.insert(
                        item.key.clone(),
                        Candidates {
                            launches: Arc::clone(&launches),
                            zones: item.volumes.is_empty().then(|| zones.clone()),
                        },
                    );
                }
            }
            masks.push(zones);
            pending.push(Pending {
                item,
                rule,
                matches,
                launches,
            });
        }
        let mut sim = domains.topology.simulate();
        let mut queue = sim.first_fail_queue(&masks)?;
        while let Some(i) = queue.current() {
            tokio::task::consume_budget().await;
            let placed = self
                .attempt(&mut pending[i], &masks[i], domains, &mut sim)
                .await?;
            queue.finish(placed);
        }
        self.result.deferred += queue.into_pending().len();
        // Unrelated pods have no spread mask. Give constrained replicas first
        // choice of capacity, then use the ordinary placement path.
        for item in ordinary {
            tokio::task::consume_budget().await;
            if let Search::Unplaced = self
                .targets
                .place(&item, &mut self.result, |_, _| true)
                .await
            {
                if self.cheaper_than.is_some() {
                    self.result.unplaced.push((item.pod, item.key.demand));
                } else {
                    self.packer
                        .pack_one(
                            &mut self.batch,
                            item.pod,
                            item.key.demand,
                            self.targets.anti_affinity,
                        )
                        .await;
                }
            }
        }
        let plan = if let Some(limit) = self.cheaper_than {
            let pods = std::mem::take(&mut self.result.unplaced);
            self.batch
                .pack_cheaper(pods, self.targets.anti_affinity, limit)
                .await
        } else {
            Some(self.packer.plan)
        };
        Ok(plan.map(|plan| (self.result, plan)))
    }

    async fn attempt(
        &mut self,
        pending: &mut Pending<'a>,
        mask: &ZoneMask,
        domains: &Domains<'a>,
        sim: &mut Simulation<'_>,
    ) -> Result<bool, SnapshotMismatch> {
        let item = &mut pending.item;
        if pending.rule.is_some() {
            let allowed = sim.allowed(mask, pending.rule.as_slice(), &pending.matches)?;
            if allowed.is_empty() {
                return Ok(false);
            }
            item.key.allowed = Some(allowed);
        }
        let eligible = |host: Host<'_>, mask: &ZoneMask| {
            domains.zone(host).is_some_and(|zone| mask.contains(zone))
        };
        match self
            .targets
            .place(item, &mut self.result, |target, mask| {
                eligible(Host::Existing(target), mask)
            })
            .await
        {
            Search::Placed(target) => {
                let host = Host::Existing(target);
                if let Some(zone) = domains.zone(host) {
                    sim.record(zone, &domains.matching(item.pod, Some(host)))?;
                }
                return Ok(true);
            }
            Search::Deferred => return Ok(true),
            Search::Unplaced => {}
        }
        for &(pool, id) in pending.launches.iter() {
            let pool = self.batch.pools[pool];
            if item
                .key
                .allowed
                .as_ref()
                .is_some_and(|m| !eligible(Host::Offering(pool, id), m))
            {
                continue;
            }
            let (launch, matches) = domains.launch(item.pod, pool, id);
            let zone = domains.zones.get(&launch.zone);
            let mut demand = item.key.demand.clone();
            demand.launch = Some(Arc::new(launch));
            // Cheaper validates its entire replacement set atomically. Ordinary
            // packing must prove this replica fits before it affects later pods.
            if self.cheaper_than.is_some() {
                self.result.unplaced.push((item.pod, demand));
            } else if self
                .packer
                .add(
                    &mut self.batch,
                    item.pod,
                    demand,
                    self.targets.anti_affinity,
                )
                .await
                != Eligibility::Matched
            {
                continue;
            }
            if let Some(zone) = zone {
                sim.record(*zone, &matches)?;
            }
            return Ok(true);
        }
        Ok(false)
    }

    async fn candidates(
        &self,
        item: &Prepared<'_>,
        launches: &[(usize, usize)],
        domains: &Domains<'_>,
    ) -> Result<ZoneMask, SnapshotMismatch> {
        let mut zones = Vec::new();
        for &(pool, id) in launches {
            if let Some(zone) = domains.zone(Host::Offering(self.batch.pools[pool], id)) {
                zones.push(zone);
            }
        }
        for (i, &(name, target)) in self.targets.ordered.iter().enumerate() {
            if zones.len() == domains.zones.len() {
                break;
            }
            if i > 0 && i.is_multiple_of(CHECKS_PER_YIELD) {
                tokio::task::yield_now().await;
            }
            let Some(zone) = domains.zone(Host::Existing(target)) else {
                continue;
            };
            if zones.contains(&zone) {
                continue;
            }
            let free = match target {
                Target::Ready(_) => self.targets.ready.get(name),
                Target::InFlight(_) => self.targets.in_flight.get(name),
            };
            if free.is_some_and(|f| {
                target.check(item, f, self.targets.anti_affinity) == Eligibility::Matched
            }) {
                zones.push(zone);
            }
        }
        domains.topology.mask(zones)
    }
}
