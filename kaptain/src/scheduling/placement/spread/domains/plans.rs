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

//! Preserve topology choices through packing and validate the resulting node plans.

use std::borrow::Cow;
use std::sync::Arc;

use bit_set::BitSet;
use kaptain_topology::{FirstFail, SnapshotMismatch, Topology};

use super::{Domains, DynamicDomains, Host, Predicate, Selection};
use crate::model::requirements::{DOES_NOT_EXIST, IN};
use crate::scheduling::constraints::PodConstraints;
use crate::scheduling::{Demand, OfferingIndex, Plan, PoolView};

/// Packing may change the machine or pool after domain assignment. Preserve
/// membership in every overlapping spread group that counted this placement.
#[derive(Default, PartialEq, Eq, Hash)]
pub(in crate::scheduling) struct Launch<'a> {
    // Cheaper must distinguish pods with different topology constraints.
    dynamic: Vec<Selection<'a>>,
    labels: Vec<(&'a str, Option<String>)>,
    scopes: Vec<(Arc<PodConstraints<'a>>, bool)>,
}

impl Launch<'_> {
    pub(in crate::scheduling) fn compatible(&self, pool: PoolView<'_>, id: usize) -> bool {
        let host = Host::Offering(pool, id);
        self.labels
            .iter()
            .all(|(key, value)| host.label(key).as_deref() == value.as_deref())
            && self
                .scopes
                .iter()
                .all(|(scope, included)| host.included(scope) == *included)
    }

    /// Apply the pool index first. Only unindexed labels and scope policies
    /// require a per-offering check.
    pub(in crate::scheduling) async fn restrict(
        &self,
        pool: PoolView<'_>,
        ids: &mut BitSet,
    ) -> Option<&Self> {
        let mut check = !self.scopes.is_empty();
        for (key, value) in &self.labels {
            if let Some(fixed) = pool.pool_label(key) {
                if Some(fixed) != value.as_deref() {
                    ids.clear();
                    return None;
                }
                continue;
            }
            let index = pool.index.get_or_init(|| OfferingIndex::build(pool)).await;
            let indexed = match value {
                Some(value) => index.restrict(ids, key, IN, &[value]),
                None => index.restrict(ids, key, DOES_NOT_EXIST, &[]),
            };
            check |= !indexed;
        }
        check.then_some(self)
    }

    pub(in crate::scheduling) fn heap_bytes(&self) -> usize {
        size_of::<Self>()
            + size_of_val(self.dynamic.as_slice())
            + size_of_val(self.labels.as_slice())
            + size_of_val(self.scopes.as_slice())
            + self
                .labels
                .iter()
                .filter_map(|(_, v)| v.as_ref())
                .map(String::capacity)
                .sum::<usize>()
    }
}

impl DynamicDomains {
    fn register(
        &mut self,
        topology: &mut Topology<Predicate<'_>>,
        index: usize,
        included: impl Fn(usize) -> bool,
    ) -> Result<(), SnapshotMismatch> {
        if index == self.plans.len() {
            self.plans.push(topology.domain(&format!("plan/{index}")));
        }
        for (&group, &scope) in &self.groups {
            topology.set_eligible(group, self.plans[index], included(scope))?;
        }
        Ok(())
    }
}

impl<'a> Domains<'a> {
    pub(in super::super) fn profile(&self, pool: usize, id: usize) -> Option<&BitSet> {
        self.profiles.get(pool).map(|ids| &ids[id])
    }

    pub(in super::super) fn launch(
        &self,
        host: Host<'_>,
        selections: &[Selection<'a>],
        replacement: bool,
        profile: Option<&BitSet>,
    ) -> Launch<'a> {
        let mut launch = Launch {
            labels: Vec::with_capacity(selections.len()),
            ..Default::default()
        };
        for selection in selections {
            let key = &self.keys[selection.key];
            if !key.fixed() {
                if replacement {
                    launch.dynamic.push(selection.clone());
                }
                continue;
            }
            launch
                .labels
                .push((key.name, host.label(key.name).map(Cow::into_owned)));
            launch.scopes.extend(
                selection
                    .scopes
                    .iter()
                    .map(|s| (Arc::clone(s), host.included(s))),
            );
        }
        if !replacement && let Some(profile) = profile {
            // Reuse the existing fallback check for all relevant inclusion policies.
            launch.scopes.extend(
                self.scopes
                    .iter()
                    .filter(|(s, _)| !s.includes_all())
                    .map(|(scope, &id)| (Arc::clone(scope), profile.contains(id))),
            );
        }
        launch
    }

    /// Check a relocation against its final hosts. Cheaper can repack each quote.
    pub(in super::super) fn validate(
        &mut self,
        pools: &[PoolView<'_>],
        plan: &mut Plan<'_>,
        placements: Option<&mut dyn Iterator<Item = (usize, &Demand<'_>, usize)>>,
    ) -> Result<bool, SnapshotMismatch> {
        if self.scopes.is_empty() || plan.nodes.is_empty() {
            return Ok(true);
        }
        let replacement = placements.is_some();
        let mut moves = Vec::new();
        for (pod, demand, node) in placements.into_iter().flatten() {
            if let Some(launch) = &demand.launch {
                moves.extend(
                    launch
                        .dynamic
                        .iter()
                        .map(|selection| (pod, selection, node)),
                );
            }
        }
        // Reordering across fixed and dynamic affinity keys can hide a dependency cycle.
        if self.fixed_affinity {
            moves.sort_unstable_by_key(|&(pod, _, _)| pod);
        }
        for (index, key) in self.keys.iter_mut().enumerate() {
            let Some(state) = &mut key.dynamic else {
                continue;
            };
            // Only Cheaper can replace existing plans or shrink a previous quote.
            let start = if replacement { 0 } else { state.plans.len() };
            for i in start..state.plans.len().max(plan.nodes.len()) {
                let Some(node) = plan.nodes.get_mut(i) else {
                    state.register(&mut key.topology, i, |_| false)?;
                    continue;
                };
                let profile = self
                    .profiles
                    .get(node.pool)
                    .map(|rows| node.pin_profile(pools[node.pool], rows));
                state.register(&mut key.topology, i, |scope| {
                    profile.is_none_or(|p| p.contains(scope))
                })?;
            }
            let mut simulation = key.topology.simulate();
            let mut checks = Cow::Borrowed(&state.checks);
            let mut queue = FirstFail::in_order(moves.len());
            while let Some(next) = queue.current() {
                let (_, selection, i) = moves[next];
                if selection.key != index {
                    queue.finish(true);
                    continue;
                }
                let domain = state.plans[i];
                if !selection.first_replica
                    && !selection.require.is_empty()
                    && !simulation.has_match_in(&selection.require, domain)?
                {
                    if self.fixed_affinity {
                        return Ok(false);
                    }
                    // Repacking may put the pod with a different peer later in this quote.
                    queue.finish(false);
                    continue;
                }
                for &group in &selection.avoid {
                    if !simulation.is_empty_in(group, domain)? {
                        return Ok(false);
                    }
                }
                simulation.record(domain, &selection.matches)?;
                if let Some(rule) = selection.rule {
                    checks.to_mut().entry(rule).or_default().push(domain);
                }
                queue.finish(true);
            }
            if !queue.into_pending().is_empty() {
                return Ok(false);
            }
            for (rule, domains) in checks.iter() {
                let allowed = simulation.current_domains(rule)?;
                if domains.iter().any(|&id| !allowed.contains(id)) {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    // An unrelated selector can still introduce an empty eligible domain.
    pub(in super::super) fn reserve(
        &mut self,
        index: usize,
        pool: usize,
        id: usize,
    ) -> Result<(), SnapshotMismatch> {
        let profile = self.profiles.get(pool).map(|ids| &ids[id]);
        for key in &mut self.keys {
            if let Some(state) = &mut key.dynamic
                && state.plans.len() == index
            {
                state.register(&mut key.topology, index, |scope| {
                    profile.is_none_or(|p| p.contains(scope))
                })?;
            }
        }
        Ok(())
    }
}
