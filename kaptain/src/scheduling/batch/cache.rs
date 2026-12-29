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

//! A single batch budget covers constraint groups, capacity masks and their intersections.

use std::collections::HashMap;
use std::sync::Arc;

use super::{BatchMatches, Fit, MatchStats, PodConstraints, PodMatches, PoolView, Requests};

pub(super) struct Group<'a> {
    labels: PodMatches,
    by_request: HashMap<Requests<'a>, PodMatches>,
}

#[derive(Default)]
pub(super) struct FitCache<'a>(HashMap<Requests<'a>, Fit>);

impl MatchStats {
    pub(in crate::scheduling) fn reserve(&mut self, bytes: usize) -> bool {
        if bytes > self.budget - self.cache_bytes {
            return false;
        }
        self.cache_bytes += bytes;
        true
    }

    // Count at most one fallback per pod, regardless of how many pools it touches.
    fn retain_result(&mut self, bytes: usize) -> bool {
        let retained = self.reserve(bytes);
        self.fallbacks += usize::from(!retained);
        retained
    }
}

impl<'a> BatchMatches<'_, 'a> {
    pub(super) async fn match_requests(
        &mut self,
        constraints: &PodConstraints<'a>,
        requests: &Requests<'a>,
    ) -> PodMatches {
        let stats = &mut self.stats;
        let pools = self.pools;
        let group = if let Some(group) = self.groups.get_mut(constraints) {
            stats.hits += 1;
            group
        } else {
            let labels = PodMatches::scan(constraints, pools, stats).await;
            let bytes = size_of::<(PodConstraints<'_>, Group<'_>)>()
                + constraints.heap_bytes()
                + labels.heap_bytes();
            if !stats.retain_result(bytes) {
                return labels.filter(requests, pools, &mut self.fits, stats).await;
            }
            self.groups.entry(constraints.clone()).or_insert(Group {
                labels,
                by_request: HashMap::new(),
            })
        };
        if group.labels.pools.is_empty() {
            return group.labels.clone();
        }
        if let Some(result) = group.by_request.get(requests) {
            return result.clone();
        }
        let result = group
            .labels
            .filter(requests, pools, &mut self.fits, stats)
            .await;
        let mut bytes = size_of::<(Requests<'_>, PodMatches)>() + requests.heap_bytes();
        if !Arc::ptr_eq(&result.pools, &group.labels.pools) {
            bytes += result.heap_bytes();
        }
        if stats.retain_result(bytes) {
            group.by_request.insert(requests.clone(), result.clone());
        }
        result
    }
}

impl<'a> FitCache<'a> {
    pub(super) async fn apply<T>(
        &mut self,
        pool: PoolView<'_>,
        requests: &Requests<'a>,
        stats: &mut MatchStats,
        apply: impl FnOnce(&Fit) -> T,
    ) -> T {
        if let Some(fit) = self.0.get(requests) {
            return apply(fit);
        }
        stats.fit_scans += 1;
        let fit = Fit::for_pool(pool, requests).await;
        let result = apply(&fit);
        let bytes = size_of::<(Requests<'_>, Fit)>() + requests.heap_bytes() + fit.heap_bytes();
        if stats.reserve(bytes) {
            self.0.insert(requests.clone(), fit);
        }
        result
    }
}
