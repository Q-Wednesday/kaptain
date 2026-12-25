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

//! Pack unplaced pods into batch-local node plans. IDs stay paired with their pool snapshot.

mod cheaper;
mod quota;
mod spec;

use std::cmp::Reverse;
use std::collections::{HashMap, hash_map::Entry};
use std::sync::Arc;

use bit_set::BitSet;
use k8s_openapi::api::core::v1::{Pod, PodSpec};

pub(crate) use self::quota::PoolBudget;
use self::quota::{Options, Quota};
use super::batch::PodMatches;
use super::placement::PodScope;
use super::{AntiAffinity, BatchMatches, CHECKS_PER_YIELD, Demand, Eligibility, PoolView};
use crate::model::resources::Requests;

#[derive(Default)]
pub(crate) struct Plan<'a> {
    pub(crate) nodes: Vec<PlannedNode<'a>>,
    pub(crate) deferred: usize,
    pub(crate) rejected: usize,
}

pub(crate) struct PlannedNode<'a> {
    pub(crate) pool: usize,
    pub(crate) pods: Vec<&'a Pod>,
    // Workload only. Each remaining offering has its own DaemonSet overhead.
    requests: Requests<'a>,
    options: Arc<Options>,
}

// All plans before the cursor already failed this demand. Their choices can only shrink.
#[derive(Default)]
struct Group {
    choices: Vec<(usize, Arc<Options>)>,
    cursor: usize,
    deferred: bool,
}

impl Group {
    async fn new(
        pools: &[PoolView<'_>],
        pod: &Pod,
        matches: PodMatches,
        anti_affinity: &AntiAffinity,
    ) -> Self {
        let mut group = Self {
            deferred: matches.eligibility == Eligibility::Deferred,
            ..Self::default()
        };
        if matches.eligibility != Eligibility::Matched {
            return group;
        }
        for matched in matches.pools.iter() {
            let pool = pools[matched.index];
            let (mut ids, mut deferred) = matched.selection.confirmed_ids(pool.indices.len());
            if !anti_affinity.is_empty() {
                let mut accepted = BitSet::new();
                for (i, id) in ids.iter().enumerate() {
                    if i > 0 && i.is_multiple_of(CHECKS_PER_YIELD) {
                        tokio::task::yield_now().await;
                    }
                    match anti_affinity.evaluate(pod, |key| pool.label(id, key), false) {
                        Eligibility::Matched => {
                            accepted.insert(id);
                        }
                        Eligibility::Deferred => deferred = true,
                        Eligibility::Rejected => {}
                    }
                }
                ids = accepted;
            }
            group.deferred |= deferred;
            if !ids.is_empty() {
                let options = Options::new(pool, ids, matched.couples_zones || deferred);
                group.choices.push((matched.index, Arc::new(options)));
            }
        }
        group
    }

    fn heap_bytes(&self) -> usize {
        size_of::<Self>()
            + self.choices.capacity() * size_of::<(usize, Arc<Options>)>()
            + self
                .choices
                .iter()
                .map(|(_, choice)| {
                    size_of::<Options>()
                        + 2 * size_of::<usize>()
                        + choice.ids.capacity() / u8::BITS as usize
                })
                .sum::<usize>()
    }

    async fn try_place<'a>(
        &mut self,
        batch: &mut BatchMatches<'a>,
        nodes: &mut [PlannedNode<'a>],
        quotas: &mut [Quota],
        pod: &'a Pod,
        requests: &Requests<'a>,
    ) -> bool {
        while !self.choices.is_empty() && self.cursor < nodes.len() {
            tokio::task::consume_budget().await;
            batch.stats.plan_attempts += 1;
            let node = &mut nodes[self.cursor];
            if let Some((_, choices)) = self.choices.iter().find(|(pool, _)| *pool == node.pool)
                && node
                    .try_add(batch, requests, choices, &mut quotas[node.pool])
                    .await
            {
                node.pods.push(pod);
                return true;
            }
            self.cursor += 1;
        }
        false
    }

    fn best(&self, pools: &[PoolView<'_>], quotas: &[Quota]) -> Option<(usize, Arc<Options>)> {
        self.choices
            .iter()
            .filter_map(|(i, options)| {
                quotas[*i]
                    .fit(pools[*i], options)
                    .map(|choice| (*i, choice))
            })
            .min_by_key(|(i, options)| {
                let pool = pools[*i].pool;
                (
                    Reverse(pool.spec.priority),
                    options.price.is_none(),
                    options.price,
                    pool.metadata.name.as_deref(),
                )
            })
    }
}

#[derive(Default)]
struct Groups<'a, 'd> {
    cached: HashMap<(&'d Demand<'a>, PodScope<'a>), Group>,
    uncached: Group,
}

impl<'a, 'd> Groups<'a, 'd> {
    async fn get(
        &mut self,
        batch: &mut BatchMatches<'a>,
        pod: &'a Pod,
        spec: &PodSpec,
        demand: &'d Demand<'a>,
        anti_affinity: &AntiAffinity,
    ) -> &mut Group {
        let entry = match self.cached.entry((demand, anti_affinity.scope(pod))) {
            Entry::Occupied(entry) => {
                batch.stats.hits += 1;
                return entry.into_mut();
            }
            Entry::Vacant(entry) => entry,
        };
        let matches = batch.match_demand(spec, demand).await;
        let group = Group::new(batch.pools, pod, matches, anti_affinity).await;
        let bytes = size_of_val(entry.key()) + entry.key().1.heap_bytes() + group.heap_bytes();
        if !demand.constraints.needs_identity(spec) && batch.stats.reserve(bytes) {
            return entry.insert(group);
        }
        self.uncached = group;
        &mut self.uncached
    }
}

impl<'a> BatchMatches<'a> {
    pub(crate) async fn pack(
        &mut self,
        pods: Vec<(&'a Pod, Demand<'a>)>,
        anti_affinity: &AntiAffinity,
    ) -> Plan<'a> {
        let mut plan = Plan::default();
        let mut quotas: Vec<_> = self
            .pools
            .iter()
            .map(|pool| Quota::new(pool.budget))
            .collect();
        let mut groups = Groups::default();
        for (pod, demand) in &pods {
            tokio::task::consume_budget().await;
            let Some(spec) = pod
                .spec
                .as_ref()
                .filter(|spec| !super::needs_hostname(spec))
            else {
                plan.deferred += 1;
                continue;
            };
            let group = groups.get(self, pod, spec, demand, anti_affinity).await;
            if group
                .try_place(self, &mut plan.nodes, &mut quotas, pod, &demand.requests)
                .await
            {
                continue;
            }
            if let Some((pool, options)) = group.best(self.pools, &quotas) {
                quotas[pool]
                    .open(self.pools[pool], &mut plan.nodes, &options)
                    .await;
                plan.nodes.push(PlannedNode {
                    pool,
                    pods: vec![*pod],
                    requests: demand.requests.clone(),
                    options,
                });
            } else if group.deferred {
                plan.deferred += 1;
            } else {
                plan.rejected += 1;
            }
        }
        plan
    }
}

impl<'a> PlannedNode<'a> {
    async fn try_add(
        &mut self,
        batch: &mut BatchMatches<'a>,
        requests: &Requests<'a>,
        choices: &Options,
        quota: &mut Quota,
    ) -> bool {
        if self.options.ids.is_disjoint(&choices.ids) {
            return false;
        }
        let Some(sum) = self.requests.combined(requests) else {
            return false;
        };
        let mut ids = self.options.ids.clone();
        ids.intersect_with(&choices.ids);
        batch.fit_plan(self.pool, &sum, &mut ids).await;
        if ids.is_empty() {
            return false;
        }
        // Equal IDs can still imply different constraints on future offerings.
        let couples_zones = self.options.couples_zones || choices.couples_zones;
        if ids != self.options.ids || couples_zones != self.options.couples_zones {
            let next = Options::new(batch.pools[self.pool], ids, couples_zones);
            quota.replace(&self.options, &next);
            self.options = Arc::new(next);
        }
        self.requests = sum;
        true
    }
}

#[cfg(test)]
mod tests;
