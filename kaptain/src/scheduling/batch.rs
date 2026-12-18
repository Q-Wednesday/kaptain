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

//! Share static matches only within one batch and its immutable pool snapshot.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use bit_set::BitSet;
use k8s_openapi::api::core::v1::PodSpec;

use super::constraints::{MatchResult, PodConstraints};
use super::{CHECKS_PER_YIELD, Eligibility, OfferingIndex, PoolView};

pub(crate) struct BatchMatches<'a> {
    pools: &'a [PoolView<'a>],
    cache: HashMap<PodConstraints<'a>, PodMatches>,
    budget: usize,
    stats: MatchStats,
}

#[derive(Default)]
pub(crate) struct MatchStats {
    pub(crate) cache_bytes: usize,
    pub(crate) hits: usize,
    pub(crate) fallbacks: usize,
    /// Individual candidate evaluations after index filtering, excluding bitmap operations.
    pub(crate) checks: usize,
}

#[derive(Clone)]
pub(crate) struct PodMatches {
    /// Upper bound for every candidate after accounting for this pod's dynamic constraints.
    pub(crate) eligibility: Eligibility,
    /// Sparse (pool index, static matches) pairs. IDs refer to the pool's offering order.
    pub(super) pools: Arc<[(usize, PoolMatch)]>,
}

#[derive(Debug, PartialEq)]
pub(super) enum PoolMatch {
    All,
    Indexed(BitSet),
    Selected {
        matched: Vec<usize>,
        deferred: Vec<usize>,
    },
}

impl<'a> BatchMatches<'a> {
    pub(crate) fn new(pools: &'a [PoolView<'a>], budget: usize) -> Self {
        Self {
            pools,
            cache: HashMap::new(),
            budget,
            stats: MatchStats::default(),
        }
    }

    pub(crate) fn stats(&self) -> &MatchStats {
        &self.stats
    }

    pub(crate) fn cached_groups(&self) -> usize {
        self.cache.len()
    }

    pub(crate) async fn match_pod(&mut self, spec: &'a PodSpec) -> PodMatches {
        // Long runs of cache hits must also cooperate with the controller runtime.
        tokio::task::consume_budget().await;
        let mut result = match self.cache.entry(PodConstraints::new(spec)) {
            Entry::Occupied(entry) => {
                self.stats.hits += 1;
                entry.get().clone()
            }
            Entry::Vacant(entry) => {
                let result = PodMatches::scan(entry.key(), self.pools, &mut self.stats).await;
                // Budget retained keys and results, including empty results. Borrowed strings
                // and the shared pool snapshot are already owned by the caller.
                let bytes = size_of::<(PodConstraints<'_>, PodMatches)>()
                    + entry.key().heap_bytes()
                    + result.heap_bytes();
                if bytes <= self.budget - self.stats.cache_bytes {
                    self.stats.cache_bytes += bytes;
                    entry.insert(result.clone());
                } else {
                    self.stats.fallbacks += 1;
                }
                result
            }
        };
        result.eligibility = result.eligibility.for_pod(spec);
        result
    }
}

impl PodMatches {
    async fn scan(
        constraints: &PodConstraints<'_>,
        pools: &[PoolView<'_>],
        stats: &mut MatchStats,
    ) -> Self {
        let mut eligibility = Eligibility::Rejected;
        let mut results = Vec::new();
        for (index, &pool) in pools.iter().enumerate() {
            tokio::task::consume_budget().await;
            if let Some(result) = PoolMatch::select(pool, constraints, stats).await {
                let state = match &result {
                    PoolMatch::Selected { matched, .. } if matched.is_empty() => {
                        Eligibility::Deferred
                    }
                    _ => Eligibility::Matched,
                };
                eligibility = eligibility.max(state);
                results.push((index, result));
            }
        }
        Self {
            eligibility,
            pools: results.into(),
        }
    }

    fn heap_bytes(&self) -> usize {
        let mut total = size_of_val(self.pools.as_ref()) + 2 * size_of::<usize>();
        for (_, pool) in self.pools.iter() {
            total += match pool {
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
    async fn select(
        pool: PoolView<'_>,
        constraints: &PodConstraints<'_>,
        stats: &mut MatchStats,
    ) -> Option<Self> {
        let count = pool.indices.len();
        if count == 0 {
            return None;
        }
        let constraints = constraints.for_pool(pool)?;
        if constraints.unrestricted() {
            return Some(Self::All);
        }
        let index = pool.index.get_or_init(|| OfferingIndex::build(pool)).await;
        if let Some(ids) = constraints.shortest_list(index) {
            return Self::check_ids(pool, &constraints, ids.iter().copied(), stats).await;
        }
        match constraints.narrow(index, count) {
            MatchResult::Exact(mask) if mask.is_empty() => None,
            MatchResult::Exact(mask) if mask.len() == count => Some(Self::All),
            MatchResult::Exact(mask) => Some(Self::Indexed(mask)),
            MatchResult::NeedsCheck(mask) => {
                Self::check_ids(pool, &constraints, mask.iter(), stats).await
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
        } else if matched.is_empty() && deferred.is_empty() {
            None
        } else {
            Some(Self::Selected { matched, deferred })
        }
    }
}
