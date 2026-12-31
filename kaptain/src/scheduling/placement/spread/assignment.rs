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

//! Assign replicas to real domain combinations before packing unrelated Pods into the remaining capacity.

use std::collections::HashMap;
use std::sync::Arc;

use kaptain_topology::{DomainId, FirstFail, SnapshotMismatch};

use super::domains::{Domains, Host, Rules, Selection};
use crate::model::Eligibility;
use crate::model::instance_type::HourlyPrice;
use crate::scheduling::packing::Packer;
use crate::scheduling::placement::{Allowed, Placement, Prepared, Search, Target, Targets};
use crate::scheduling::{BatchMatches, CHECKS_PER_YIELD, Plan};

#[derive(Clone, Default)]
struct Candidates {
    launches: Arc<[(usize, usize)]>,
    count: usize,
}

struct Pending<'a> {
    item: Prepared<'a>,
    selections: Vec<Selection<'a>>,
    candidates: Candidates,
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
        items: Vec<(Prepared<'a>, Rules)>,
        domains: &mut Domains<'a>,
        reserved: usize,
    ) -> Result<Option<(Placement<'a>, Plan<'a>)>, SnapshotMismatch> {
        let mut pending = Vec::new();
        let mut ordinary = Vec::new();
        for (i, (item, rules)) in items.into_iter().enumerate() {
            tokio::task::consume_budget().await;
            let selections = domains.selections(item.pod, rules)?;
            if selections.iter().any(|s| domains.keys[s.key].unresolved(s)) {
                if i < reserved {
                    return Ok(None);
                }
                self.result.deferred += 1;
                continue;
            }
            if i >= reserved && selections.is_empty() {
                ordinary.push(item);
                continue;
            }
            pending.push(Pending {
                item,
                selections,
                candidates: Candidates::default(),
            });
        }
        // Earlier drains must fit on Ready capacity before any new launch.
        let (earlier, current) = pending.split_at_mut(reserved);
        if self.place(earlier, domains, true).await? != 0 {
            return Ok(None);
        }
        self.prepare_candidates(current, domains).await?;
        self.result.deferred += self.place(current, domains, false).await?;
        self.place_ordinary(&ordinary).await;
        let pools = self.batch.pools;
        let plan = if let Some(limit) = self.cheaper_than {
            let pods = std::mem::take(&mut self.result.unplaced);
            let anti = self.targets.anti_affinity;
            self.batch
                .pack_cheaper_checked(pods, anti, limit, |plan, moves| {
                    domains.validate(pools, plan, Some(moves))
                })
                .await?
        } else {
            let mut plan = self.packer.plan;
            if domains.relocating && !domains.validate(pools, &mut plan, None)? {
                return Ok(None);
            }
            Some(plan)
        };
        Ok(plan.map(|plan| (self.result, plan)))
    }

    // Resident and reserved anti-affinity exclusions cannot reopen within a pass.
    // Affinity and spread can open new domains after another pod lands.
    async fn prepare_candidates(
        &mut self,
        pending: &mut [Pending<'a>],
        domains: &Domains<'_>,
    ) -> Result<(), SnapshotMismatch> {
        let mut cached = HashMap::new();
        for pod in pending {
            tokio::task::consume_budget().await;
            let item = &mut pod.item;
            for s in &pod.selections {
                item.key.allowed.push(domains.projection(s)?);
            }
            let reusable = item.reusable();
            if let Some(choice) = cached.get(&item.key).filter(|_| reusable) {
                pod.candidates = Candidates::clone(choice);
            } else {
                pod.candidates = self.candidates(item, domains).await;
                let bytes = size_of_val(&item.key)
                    + size_of::<Candidates>()
                    + item.key.heap_bytes()
                    + size_of_val(pod.candidates.launches.as_ref());
                if reusable && self.batch.stats.reserve(bytes) {
                    cached.insert(item.key.clone(), pod.candidates.clone());
                }
            }
            // The cursor key is rebuilt at placement. Do not retain a bitmap per pod.
            item.key.allowed.clear();
        }
        Ok(())
    }

    async fn place(
        &mut self,
        pending: &mut [Pending<'a>],
        domains: &mut Domains<'a>,
        ready_only: bool,
    ) -> Result<usize, SnapshotMismatch> {
        let mut queue = FirstFail::by_count(pending, |p| p.candidates.count);
        while let Some(i) = queue.current() {
            tokio::task::consume_budget().await;
            let pod = &mut pending[i];
            let placed = self.attempt(pod, domains, ready_only).await?;
            pod.item.key.allowed.clear();
            queue.finish(placed);
        }
        Ok(queue.into_pending().len())
    }

    async fn place_ordinary(&mut self, ordinary: &[Prepared<'a>]) {
        // Unrelated pods have no spread mask. Give constrained replicas first
        // choice of capacity, then use the ordinary placement path.
        for item in ordinary {
            tokio::task::consume_budget().await;
            if let Search::Unplaced = self
                .targets
                .place(item, &mut self.result, |_, _| true)
                .await
            {
                if self.cheaper_than.is_some() {
                    self.result
                        .unplaced
                        .push((item.pod, item.key.demand.clone()));
                } else {
                    self.packer
                        .pack_one(
                            &mut self.batch,
                            item.pod,
                            item.key.demand.clone(),
                            self.targets.anti_affinity,
                        )
                        .await;
                }
            }
        }
    }

    async fn attempt(
        &mut self,
        pending: &mut Pending<'a>,
        domains: &mut Domains<'a>,
        ready_only: bool,
    ) -> Result<bool, SnapshotMismatch> {
        let item = &mut pending.item;
        let pod = item.pod;
        let selections = &mut pending.selections;
        let replacement = self.cheaper_than.is_some();
        for selection in selections.iter_mut() {
            let key = &domains.keys[selection.key];
            let filter = domains.allowed(selection)?;
            if filter.mask.is_none() && filter.allow_missing {
                continue;
            }
            if filter.mask.as_ref().is_some_and(|m| m.is_empty())
                && (!filter.allow_new_host || (key.fixed() && !filter.allow_missing))
            {
                return Ok(false);
            }
            item.key.allowed.push(filter);
        }
        let allowed = &item.key.allowed;
        match self
            .targets
            .place(item, &mut self.result, |i, target| {
                if ready_only && !matches!(target, Target::Ready(_)) {
                    return false;
                }
                allowed.iter().all(|a| {
                    let domain = domains.keys[a.key].targets[i];
                    // A missing label on a registered node defines no common domain.
                    // A launching instance can still acquire a conflicting label.
                    if domain.is_none() && matches!(target.registered(), Target::InFlight(..)) {
                        return false;
                    }
                    a.permits(domain)
                })
            })
            .await
        {
            Search::Placed(target) => {
                let host = Host::Existing(target.registered());
                domains.record(pod, host, None, selections)?;
                return Ok(true);
            }
            Search::Deferred => return Ok(!ready_only),
            Search::Unplaced if ready_only => return Ok(false),
            Search::Unplaced => {}
        }
        // A peer on a full Ready host cannot satisfy affinity on a replacement.
        if replacement && allowed.iter().any(|a| !a.allow_new_host) {
            return Ok(false);
        }
        let pools = self.batch.pools;
        let launches = &pending.candidates.launches;
        let mut choices = launches.iter().copied().filter_map(|(pool, id)| {
            for a in allowed {
                let key = &domains.keys[a.key];
                if key.fixed() && !a.permits(key.offerings[pool][id]) {
                    return None;
                }
            }
            let host = Host::Offering(pools[pool], id);
            let launch = domains.launch(host, selections, replacement, domains.profile(pool, id));
            let mut demand = item.key.demand.clone();
            demand.launch = Some(Arc::new(launch));
            Some(((pool, id), demand))
        });
        let ((pool, id), plan) = if replacement {
            let Some((choice, demand)) = choices.next() else {
                return Ok(false);
            };
            self.result.unplaced.push((pod, demand));
            (choice, None)
        } else {
            let policy = domains.packing_policy(allowed);
            let anti = self.targets.anti_affinity;
            let Ok((choice, index)) = self
                .packer
                .add(&mut self.batch, pod, choices, anti, policy)
                .await
            else {
                return Ok(false);
            };
            (choice, Some(index))
        };
        let host = Host::Offering(pools[pool], id);
        if let Some(i) = plan {
            domains.reserve(i, pool, id)?;
        }
        domains.record(pod, host, plan, selections)?;
        Ok(true)
    }

    async fn candidates(&mut self, item: &Prepared<'a>, domains: &Domains<'_>) -> Candidates {
        let selections = &item.key.allowed;
        // Count actual combinations only. Reuse the scratch row across offerings.
        let mut seen = HashMap::new();
        let mut row = (Vec::with_capacity(selections.len()), None);
        let fixed = selections.iter().filter(|s| domains.keys[s.key].fixed());
        let demand = &item.key.demand;
        let launches = if demand.deferred(item.spec) {
            Vec::new()
        } else {
            self.batch
                .launch_choices(
                    item.pod,
                    item.spec,
                    demand,
                    self.targets.anti_affinity,
                    self.cheaper_than,
                    |pool, id| {
                        if !project(fixed.clone(), &mut row.0, |k| {
                            domains.keys[k].offerings[pool][id]
                        }) {
                            return None;
                        }
                        row.1 = domains.profile(pool, id);
                        if let Some(&index) = seen.get(&row) {
                            return Some(index);
                        }
                        let next = seen.len();
                        seen.insert(row.clone(), next);
                        Some(next)
                    },
                )
                .await
        };
        // Cheaper should reserve scarce Ready capacity before considering replacements.
        if self.cheaper_than.is_some() && !self.targets.ready.is_empty() {
            seen.clear();
        }
        row.1 = None;
        for (i, &(name, target)) in self.targets.ordered.iter().enumerate() {
            if i > 0 && i.is_multiple_of(CHECKS_PER_YIELD) {
                tokio::task::yield_now().await;
            }
            if !project(selections.iter(), &mut row.0, |k| {
                domains.keys[k].targets[i]
            }) || seen.contains_key(&row)
            {
                continue;
            }
            let free = match target {
                Target::Ready(_) => self.targets.ready.get(name),
                Target::InFlight(..) => self.targets.in_flight.get(name),
            };
            if free.is_some_and(|f| {
                target.check(item, f, self.targets.anti_affinity) == Eligibility::Matched
            }) {
                seen.insert(row.clone(), seen.len());
            }
        }
        Candidates {
            launches: launches.into(),
            count: seen.len(),
        }
    }
}

// A missing label blocks a declared rule, but a pod merely selected by another
// group's rule may still land there without incrementing that group's counts.
fn project<'s>(
    selections: impl Iterator<Item = &'s Allowed>,
    row: &mut Vec<Option<DomainId>>,
    value: impl Fn(usize) -> Option<DomainId>,
) -> bool {
    row.clear();
    for selection in selections {
        let domain = value(selection.key);
        if !selection.permits(domain) {
            return false;
        }
        row.push(domain);
    }
    true
}
