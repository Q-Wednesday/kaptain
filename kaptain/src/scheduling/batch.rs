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

//! Reuse label matches and resource fits within one batch and its immutable pool snapshot.

mod cache;
mod fit;

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use bit_set::BitSet;
use k8s_openapi::api::core::v1::PodSpec;

use self::cache::{FitCache, Group};
use self::fit::Fit;
pub(in crate::scheduling) use self::fit::offering_fit;
use super::constraints::{MatchResult, PodConstraints};
use super::{CHECKS_PER_YIELD, Demand, Eligibility, OfferingIndex, PoolView};
use crate::model::resources::Requests;

pub(crate) struct BatchMatches<'p, 'a> {
    pub(super) pools: &'p [PoolView<'p>],
    groups: HashMap<PodConstraints<'a>, Group<'a>>,
    fits: Vec<FitCache<'a>>,
    pub(super) stats: MatchStats,
}

#[derive(Default)]
pub(crate) struct MatchStats {
    budget: usize,
    pub(crate) fit_scans: usize,
    pub(crate) cache_bytes: usize,
    pub(crate) hits: usize,
    pub(crate) fallbacks: usize,
    /// Individual candidate evaluations after index filtering, excluding bitmap operations.
    pub(crate) checks: usize,
    pub(crate) plan_attempts: usize,
}

#[derive(Clone)]
pub(crate) struct PodMatches {
    /// Upper bound for every candidate after accounting for this pod's dynamic constraints.
    pub(crate) eligibility: Eligibility,
    pub(super) pools: Arc<[MatchedPool]>,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct MatchedPool {
    pub(super) index: usize,
    pub(super) selection: PoolMatch,
    // An OR branch can disappear after resolving this pool's fixed labels.
    pub(super) couples_zones: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum PoolMatch {
    All,
    Indexed(BitSet),
    Selected {
        matched: Vec<usize>,
        deferred: Vec<usize>,
    },
}

impl<'p, 'a> BatchMatches<'p, 'a> {
    pub(crate) fn new(pools: &'p [PoolView<'p>], budget: usize) -> Self {
        Self {
            pools,
            groups: HashMap::new(),
            fits: (0..pools.len()).map(|_| FitCache::default()).collect(),
            stats: MatchStats {
                budget,
                ..Default::default()
            },
        }
    }

    /// Recheck aggregate workload requests against the per-offering daemon reservation.
    pub(super) async fn fit_plan(
        &mut self,
        pool: usize,
        requests: &Requests<'a>,
        ids: &mut BitSet,
    ) {
        self.fits[pool]
            .apply(self.pools[pool], requests, &mut self.stats, |fit| {
                ids.intersect_with(&fit.possible);
                ids.difference_with(&fit.deferred);
            })
            .await;
    }

    pub(crate) fn stats(&self) -> &MatchStats {
        &self.stats
    }

    pub(crate) fn cached_groups(&self) -> usize {
        self.groups.len()
    }

    pub(crate) async fn match_demand(&mut self, spec: &PodSpec, demand: &Demand<'a>) -> PodMatches {
        // Long runs of cache hits must also cooperate with the controller runtime.
        tokio::task::consume_budget().await;
        let mut result = self
            .match_requests(&demand.constraints, &demand.requests)
            .await;
        result.eligibility = result.eligibility.for_pod(demand.deferred(spec));
        result
    }
}

impl PodMatches {
    async fn scan(
        constraints: &PodConstraints<'_>,
        pools: &[PoolView<'_>],
        stats: &mut MatchStats,
    ) -> Self {
        let mut results = Vec::new();
        for (index, &pool) in pools.iter().enumerate() {
            tokio::task::consume_budget().await;
            if let Some(remaining) = constraints.for_pool(pool)
                && let Some(selection) = PoolMatch::select(pool, &remaining, stats).await
            {
                results.push(MatchedPool {
                    index,
                    selection,
                    couples_zones: remaining.couples_zones(),
                });
            }
        }
        Self::from_pools(results)
    }

    fn from_pools(results: Vec<MatchedPool>) -> Self {
        let eligibility = results
            .iter()
            .map(|pool| match &pool.selection {
                PoolMatch::Selected { matched, .. } if matched.is_empty() => Eligibility::Deferred,
                _ => Eligibility::Matched,
            })
            .max()
            .unwrap_or(Eligibility::Rejected);
        Self {
            eligibility,
            pools: results.into(),
        }
    }

    async fn filter<'a>(
        &self,
        requests: &Requests<'a>,
        pools: &[PoolView<'_>],
        fits: &mut [FitCache<'a>],
        stats: &mut MatchStats,
    ) -> Self {
        let mut filtered = None;
        for (pos, pool) in self.pools.iter().enumerate() {
            let index = pool.index;
            let result = pool
                .selection
                .fit(pools[index], requests, &mut fits[index], stats)
                .await;
            // Copy the shared prefix only when an offering actually changes.
            if filtered.is_none() && matches!(result, Some(Cow::Borrowed(_))) {
                continue;
            }
            let results = filtered.get_or_insert_with(|| self.pools[..pos].to_vec());
            if let Some(result) = result {
                results.push(MatchedPool {
                    selection: result.into_owned(),
                    ..*pool
                });
            }
        }
        filtered.map_or_else(|| self.clone(), Self::from_pools)
    }

    fn heap_bytes(&self) -> usize {
        let mut total = size_of_val(self.pools.as_ref()) + 2 * size_of::<usize>();
        for pool in self.pools.iter() {
            total += match &pool.selection {
                PoolMatch::All => 0,
                PoolMatch::Indexed(mask) => mask.capacity() / u8::BITS as usize,
                PoolMatch::Selected { matched, deferred } => {
                    (matched.capacity() + deferred.capacity()) * size_of::<usize>()
                }
            };
        }
        total
    }
}

impl PoolMatch {
    /// Return confirmed offering IDs and whether any other IDs still need a check.
    pub(super) fn confirmed_ids(&self, count: usize) -> (BitSet, bool) {
        match self {
            Self::All => {
                let mut ids = BitSet::new();
                ids.get_mut().grow(count, true);
                (ids, false)
            }
            Self::Indexed(ids) => (ids.clone(), false),
            Self::Selected { matched, deferred } => {
                (matched.iter().copied().collect(), !deferred.is_empty())
            }
        }
    }

    async fn fit<'a>(
        &self,
        pool: PoolView<'_>,
        requests: &Requests<'a>,
        cache: &mut FitCache<'a>,
        stats: &mut MatchStats,
    ) -> Option<Cow<'_, Self>> {
        let Self::Selected { matched, deferred } = self else {
            return cache
                .apply(pool, requests, stats, |fit| {
                    self.intersect(fit, pool.indices.len())
                })
                .await;
        };
        // Sparse matches already identify the only offerings worth checking.
        let mut accepted = Vec::new();
        let mut pending = Vec::new();
        for (i, &id) in matched.iter().chain(deferred).enumerate() {
            if i > 0 && i.is_multiple_of(CHECKS_PER_YIELD) {
                tokio::task::yield_now().await;
            }
            match offering_fit(pool, id, requests) {
                Eligibility::Rejected => {}
                Eligibility::Matched if i < matched.len() => accepted.push(id),
                _ => pending.push(id),
            }
        }
        if accepted.len() == matched.len() && pending.len() == deferred.len() {
            return Some(Cow::Borrowed(self));
        }
        pending.sort_unstable();
        Self::selected(accepted, pending).map(Cow::Owned)
    }

    fn intersect(&self, fit: &Fit, count: usize) -> Option<Cow<'_, Self>> {
        if fit.possible.len() == count && fit.deferred.is_empty() {
            return Some(Cow::Borrowed(self));
        }
        let mut mask = fit.possible.clone();
        if let Self::Indexed(labels) = self {
            mask.intersect_with(labels);
        }
        if mask.is_empty() {
            return None;
        }
        if fit.deferred.is_empty() || mask.is_disjoint(&fit.deferred) {
            return Some(Cow::Owned(Self::Indexed(mask)));
        }
        let deferred = mask.intersection(&fit.deferred).collect();
        mask.difference_with(&fit.deferred);
        Self::selected(mask.iter().collect(), deferred).map(Cow::Owned)
    }

    fn selected(matched: Vec<usize>, deferred: Vec<usize>) -> Option<Self> {
        (!matched.is_empty() || !deferred.is_empty())
            .then_some(Self::Selected { matched, deferred })
    }

    /// The caller has resolved taints and fixed labels with `for_pool`.
    pub(super) async fn select(
        pool: PoolView<'_>,
        constraints: &PodConstraints<'_>,
        stats: &mut MatchStats,
    ) -> Option<Self> {
        let count = pool.indices.len();
        if count == 0 {
            return None;
        }
        if constraints.unrestricted() {
            return Some(Self::All);
        }
        let index = pool.index.get_or_init(|| OfferingIndex::build(pool)).await;
        if let Some(ids) = constraints.shortest_list(index) {
            return Self::check_ids(pool, constraints, ids.iter().copied(), stats).await;
        }
        match constraints.narrow(index, count) {
            MatchResult::Exact(mask) => match mask.len() {
                0 => None,
                n if n == count => Some(Self::All),
                // A rare label can also yield a short list. Store IDs when they fit
                // in the space of the bitmap and skip the full capacity scan.
                n if n <= count / usize::BITS as usize => {
                    Self::selected(mask.iter().collect(), Vec::new())
                }
                _ => Some(Self::Indexed(mask)),
            },
            MatchResult::NeedsCheck(mask) => {
                Self::check_ids(pool, constraints, mask.iter(), stats).await
            }
        }
    }

    async fn check_ids(
        pool: PoolView<'_>,
        constraints: &PodConstraints<'_>,
        ids: impl Iterator<Item = usize>,
        stats: &mut MatchStats,
    ) -> Option<Self> {
        let mut matched = Vec::new();
        let mut deferred = Vec::new();
        for id in ids {
            stats.checks += 1;
            if stats.checks.is_multiple_of(CHECKS_PER_YIELD) {
                tokio::task::yield_now().await;
            }
            match constraints.evaluate(pool, id) {
                Eligibility::Matched => matched.push(id),
                Eligibility::Deferred => deferred.push(id),
                Eligibility::Rejected => {}
            }
        }
        if matched.len() == pool.indices.len() {
            Some(Self::All)
        } else {
            Self::selected(matched, deferred)
        }
    }
}
