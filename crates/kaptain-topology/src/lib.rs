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

//! Hard topology constraints for one topology key in a scheduling snapshot.
//!
//! Register the groups needed by the batch, count existing pods once, then
//! start an independent simulation for each placement or migration attempt.
//! The caller resolves Kubernetes selectors and node inclusion policies.
//!
//! ```
//! use std::collections::BTreeMap;
//! use kaptain_topology::{Constraint, SnapshotMismatch, Topology};
//!
//! let mut topology = Topology::new();
//! let [a, b] = ["az-a", "az-b"].map(|name| topology.domain(name));
//! let both = topology.mask([a, b])?;
//! let group = topology.group("default", "web", Some(("app", "web")), &both)?;
//! let labels = BTreeMap::from([("app".to_owned(), "web".to_owned())]);
//! let web = topology.matching("default", &labels, |app| labels["app"] == *app);
//! topology.record(a, &web)?;
//!
//! let rules = [Constraint { group, max_skew: 1, min_domains: 1 }];
//! let mut simulation = topology.simulate();
//! // The pod pinned to A must wait until the flexible pod lands in B.
//! let candidates = [topology.mask([a])?, both];
//! let mut placements = Vec::new();
//! let pending = simulation.first_fail(&candidates, |sim, i, domains| {
//!     let allowed = sim.allowed(domains, &rules, &web)?;
//!     let Some(domain) = [a, b].into_iter().find(|&z| allowed.contains(z)) else {
//!         return Ok(false);
//!     };
//!     sim.record(domain, &web)?;
//!     placements.push((i, domain));
//!     Ok(true)
//! })?;
//! assert!(pending.is_empty());
//! assert_eq!(placements, [(1, b), (0, a)]);
//! # Ok::<(), SnapshotMismatch>(())
//! ```

mod index;
mod snapshot;

use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;
use std::sync::Arc;

use bit_set::BitSet;

use self::index::Namespace;
use self::snapshot::SnapshotId;
pub use self::snapshot::{DomainId, DomainMask, GroupId, SnapshotMismatch};

/// A selector registered here also matches pods outside its owner's namespace.
pub const ALL_NAMESPACES: &str = "*";

/// All groups that count a pod, including groups whose rules the pod does not declare.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Matches {
    snapshot: SnapshotId,
    groups: Vec<usize>,
}

impl Matches {
    /// A pod without rules still affects every group that selects it.
    pub fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = GroupId> + '_ {
        self.groups.iter().map(|&index| GroupId {
            snapshot: self.snapshot,
            index,
        })
    }

    /// Include an explicit membership, such as the owners of an anti-affinity rule.
    pub fn insert(&mut self, group: GroupId) -> Result<(), SnapshotMismatch> {
        self.snapshot.check(group.snapshot)?;
        if !self.groups.contains(&group.index) {
            self.groups.push(group.index);
        }
        Ok(())
    }

    fn in_domain<'a>(
        &'a self,
        groups: &'a [Group],
        domain: DomainId,
    ) -> impl Iterator<Item = usize> + Clone + 'a {
        self.groups
            .iter()
            .copied()
            .filter(move |&id| groups[id].domains.contains(domain))
    }
}

/// A validated DoNotSchedule rule. Both limits are positive and min_domains defaults to 1.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct Constraint {
    pub group: GroupId,
    pub max_skew: usize,
    pub min_domains: usize,
}

struct Group {
    domains: DomainMask,
    counts: Vec<usize>,
    occupied: BitSet,
}

impl Group {
    fn new(domains: &DomainMask, count: usize) -> Self {
        Self {
            domains: domains.clone(),
            counts: vec![0; count],
            occupied: BitSet::new(),
        }
    }
}

/// Shared counts for equivalent selectors and node inclusion scopes.
pub struct Topology<K> {
    snapshot: SnapshotId,
    names: Vec<Arc<str>>,
    ids: HashMap<Arc<str>, DomainId>,
    namespaces: HashMap<String, Namespace<K>>,
    groups: Vec<Group>,
}

impl<K> Default for Topology<K> {
    fn default() -> Self {
        Self {
            snapshot: SnapshotId::new(),
            names: Vec::new(),
            ids: HashMap::new(),
            namespaces: HashMap::new(),
            groups: Vec::new(),
        }
    }
}

impl<K: Eq + Hash> Topology<K> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Intern a domain name once across all pools in this snapshot.
    pub fn domain(&mut self, name: &str) -> DomainId {
        if let Some(id) = self.lookup(name) {
            return id;
        }
        let id = DomainId {
            snapshot: self.snapshot,
            index: self.names.len(),
        };
        let name = Arc::<str>::from(name);
        self.names.push(Arc::clone(&name));
        self.ids.insert(name, id);
        id
    }

    pub fn lookup(&self, name: &str) -> Option<DomainId> {
        self.ids.get(name).copied()
    }

    /// Build a mask from domains in this snapshot.
    pub fn mask(
        &self,
        domains: impl IntoIterator<Item = DomainId>,
    ) -> Result<DomainMask, SnapshotMismatch> {
        let mut bits = BitSet::new();
        for domain in domains {
            self.snapshot.check(domain.snapshot)?;
            bits.insert(domain.index);
        }
        Ok(DomainMask {
            snapshot: self.snapshot,
            bits,
        })
    }

    /// Pass these names to a domain In filter on a copy of the pool's static candidates.
    pub fn names<'a>(
        &'a self,
        mask: &DomainMask,
    ) -> Result<impl Iterator<Item = &'a str>, SnapshotMismatch> {
        self.snapshot.check(mask.snapshot)?;
        Ok(mask.bits.iter().map(|id| self.names[id].as_ref()))
    }

    /// Register before recording any pods. The key identifies the full selector and
    /// node inclusion policy. Pick one consistent required label equality as an
    /// index hint, or None for selectors without one. Include empty eligible domains
    /// in domains, even if a volume or resource limit prevents placement there.
    pub fn group(
        &mut self,
        namespace: &str,
        key: K,
        required: Option<(&str, &str)>,
        domains: &DomainMask,
    ) -> Result<GroupId, SnapshotMismatch> {
        self.snapshot.check(domains.snapshot)?;
        let bucket = self
            .namespaces
            .entry(namespace.to_owned())
            .or_default()
            .bucket(required);
        let index = *bucket.entry((key, domains.clone())).or_insert_with(|| {
            let id = self.groups.len();
            self.groups.push(Group::new(domains, self.names.len()));
            id
        });
        Ok(GroupId {
            snapshot: self.snapshot,
            index,
        })
    }

    /// Allocate a group populated explicitly through [Matches::insert].
    pub fn unindexed_group(&mut self, domains: &DomainMask) -> Result<GroupId, SnapshotMismatch> {
        self.snapshot.check(domains.snapshot)?;
        let index = self.groups.len();
        self.groups.push(Group::new(domains, self.names.len()));
        Ok(GroupId {
            snapshot: self.snapshot,
            index,
        })
    }

    /// Check the full selector for each indexed candidate. For accounting on a
    /// specific node, also check that node against the group's inclusion policy.
    pub fn matching(
        &self,
        namespace: &str,
        labels: &BTreeMap<String, String>,
        mut matches: impl FnMut(&K) -> bool,
    ) -> Matches {
        let mut groups = self
            .namespaces
            .get(namespace)
            .map_or_else(Vec::new, |index| index.matching(labels, &mut matches));
        if namespace != ALL_NAMESPACES
            && let Some(all) = self.namespaces.get(ALL_NAMESPACES)
        {
            groups.extend(all.matching(labels, matches));
        }
        Matches {
            snapshot: self.snapshot,
            groups,
        }
    }

    /// Update a group's eligible domains after group registration. A domain
    /// interned after the initial scan starts with zero matching pods.
    pub fn set_eligible(
        &mut self,
        group: GroupId,
        domain: DomainId,
        eligible: bool,
    ) -> Result<(), SnapshotMismatch> {
        self.snapshot.check(group.snapshot)?;
        self.snapshot.check(domain.snapshot)?;
        let group = &mut self.groups[group.index];
        if eligible {
            group.domains.bits.insert(domain.index);
            if group.counts.len() <= domain.index {
                group.counts.resize(domain.index + 1, 0);
            } else if group.counts[domain.index] > 0 {
                group.occupied.insert(domain.index);
            }
        } else {
            group.domains.bits.remove(domain.index);
            group.occupied.remove(domain.index);
        }
        Ok(())
    }

    /// Count one resident or committed placement in this snapshot.
    pub fn record(&mut self, domain: DomainId, matches: &Matches) -> Result<(), SnapshotMismatch> {
        self.snapshot.check(domain.snapshot)?;
        self.snapshot.check(matches.snapshot)?;
        for &id in &matches.groups {
            let group = &mut self.groups[id];
            if group.domains.contains(domain) {
                group.counts[domain.index] += 1;
                group.occupied.insert(domain.index);
            }
        }
        Ok(())
    }

    /// Union the occupied domains of a single affinity term across its namespaces.
    pub fn occupied_domains(&self, groups: &[GroupId]) -> Result<DomainMask, SnapshotMismatch> {
        let mut mask = self.mask([])?;
        for group in groups {
            self.snapshot.check(group.snapshot)?;
            mask.bits.union_with(&self.groups[group.index].occupied);
        }
        Ok(mask)
    }

    /// Intersect the empty domains of all excluded groups, using one bitmap.
    /// No exclusions leave the candidate set unrestricted.
    pub fn empty_domains(
        &self,
        groups: &[GroupId],
    ) -> Result<Option<DomainMask>, SnapshotMismatch> {
        let Some((&first, rest)) = groups.split_first() else {
            return Ok(None);
        };
        self.snapshot.check(first.snapshot)?;
        let group = &self.groups[first.index];
        let mut mask = group.domains.clone();
        mask.bits.difference_with(&group.occupied);
        for &id in rest {
            self.snapshot.check(id.snapshot)?;
            let group = &self.groups[id.index];
            mask.bits.intersect_with(&group.domains.bits);
            mask.bits.difference_with(&group.occupied);
        }
        Ok(Some(mask))
    }

    pub fn simulate(&self) -> Simulation<'_> {
        Simulation {
            snapshot: self.snapshot,
            groups: &self.groups,
            changed: HashMap::new(),
            assume_empty: false,
        }
    }
}

/// Copy a group's counts only on its first change. Drop the simulation to roll back.
pub struct Simulation<'a> {
    snapshot: SnapshotId,
    groups: &'a [Group],
    changed: HashMap<usize, Vec<usize>>,
    assume_empty: bool,
}

/// First-fail scheduling state for callers that must yield between attempts.
pub struct FirstFail {
    pending: Vec<usize>,
    cursor: usize,
    blocked: usize,
}

impl FirstFail {
    /// Retry blocked placements in the supplied order when every destination is fixed.
    pub fn in_order(len: usize) -> Self {
        Self {
            pending: (0..len).collect(),
            cursor: 0,
            blocked: 0,
        }
    }

    /// Order by the number of distinct feasible choices, preserving ties.
    /// With multiple keys, count actual combinations on hosts, not their product.
    pub fn by_count<T>(items: &[T], count: impl Fn(&T) -> usize) -> Self {
        let mut queue = Self::in_order(items.len());
        queue.pending.sort_by_key(|&i| count(&items[i]));
        queue
    }

    pub fn current(&self) -> Option<usize> {
        self.pending.get(self.cursor).copied()
    }

    /// A blocked pod is retried only after a pass that made progress.
    pub fn finish(&mut self, placed: bool) {
        let Some(index) = self.current() else { return };
        if !placed {
            self.pending[self.blocked] = index;
            self.blocked += 1;
        }
        self.cursor += 1;
        if self.cursor == self.pending.len() && self.blocked < self.cursor {
            self.pending.truncate(self.blocked);
            self.cursor = 0;
            self.blocked = 0;
        }
    }

    /// Return blocked and unattempted indices, including when a caller stops early.
    pub fn into_pending(mut self) -> Vec<usize> {
        self.pending.drain(self.blocked..self.cursor);
        self.pending
    }
}

impl Simulation<'_> {
    /// A later placement can introduce an empty domain. Use zero as the
    /// spread minimum without adding a fictitious candidate to the mask.
    pub fn with_empty_domain(mut self) -> Self {
        self.assume_empty = true;
        self
    }

    fn counts(&self, id: usize) -> &[usize] {
        self.changed.get(&id).unwrap_or(&self.groups[id].counts)
    }

    fn counts_mut(&mut self, id: usize) -> &mut [usize] {
        self.changed
            .entry(id)
            .or_insert_with(|| self.groups[id].counts.clone())
    }

    /// Try pods with fewer static domains first, preserving ties. The callback
    /// must record a successful placement and return true, or leave the
    /// simulation unchanged and return false. Retry blocked pods after progress.
    /// Return the original indices still pending after a pass without progress.
    /// This heuristic never backtracks. Discard the simulation on callback error.
    pub fn first_fail(
        &mut self,
        candidates: &[DomainMask],
        mut try_place: impl FnMut(&mut Self, usize, &DomainMask) -> Result<bool, SnapshotMismatch>,
    ) -> Result<Vec<usize>, SnapshotMismatch> {
        let mut queue = self.first_fail_queue(candidates)?;
        while let Some(i) = queue.current() {
            queue.finish(try_place(self, i, &candidates[i])?);
        }
        Ok(queue.into_pending())
    }

    /// Use the same ordering as [Self::first_fail] with asynchronous placement checks.
    pub fn first_fail_queue(
        &self,
        candidates: &[DomainMask],
    ) -> Result<FirstFail, SnapshotMismatch> {
        for mask in candidates {
            self.snapshot.check(mask.snapshot)?;
        }
        Ok(FirstFail::by_count(candidates, DomainMask::len))
    }

    /// Matching pods including tentative placements, or None for an ineligible domain.
    pub fn count_in(
        &self,
        group: GroupId,
        domain: DomainId,
    ) -> Result<Option<usize>, SnapshotMismatch> {
        self.snapshot.check(group.snapshot)?;
        self.snapshot.check(domain.snapshot)?;
        Ok(self.groups[group.index]
            .domains
            .contains(domain)
            .then(|| self.counts(group.index)[domain.index]))
    }

    /// Check a single proposed destination, including tentative placements.
    pub fn is_empty_in(&self, group: GroupId, domain: DomainId) -> Result<bool, SnapshotMismatch> {
        Ok(self.count_in(group, domain)? == Some(0))
    }

    /// Check for a peer in any namespace of an affinity term, including tentative placements.
    pub fn has_match_in(
        &self,
        groups: &[GroupId],
        domain: DomainId,
    ) -> Result<bool, SnapshotMismatch> {
        for &group in groups {
            if self.count_in(group, domain)?.is_some_and(|n| n > 0) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Filter this key independently. The caller checks all keys on the same host.
    pub fn allowed_domains(
        &self,
        rule: &Constraint,
        matches: &Matches,
    ) -> Result<DomainMask, SnapshotMismatch> {
        self.snapshot.check(rule.group.snapshot)?;
        self.allowed(
            &self.groups[rule.group.index].domains,
            std::slice::from_ref(rule),
            matches,
        )
    }

    /// Intersect static placement candidates with all hard rules. Re-evaluate
    /// from the original candidates after each change, as domains can reopen.
    /// Pass selector matches for the incoming pod, before any node-specific filtering.
    pub fn allowed(
        &self,
        candidates: &DomainMask,
        rules: &[Constraint],
        matches: &Matches,
    ) -> Result<DomainMask, SnapshotMismatch> {
        self.snapshot.check(candidates.snapshot)?;
        self.snapshot.check(matches.snapshot)?;
        let mut allowed = candidates.clone();
        for rule in rules {
            self.snapshot.check(rule.group.snapshot)?;
            if allowed.is_empty() {
                continue;
            }
            let domains = &self.groups[rule.group.index].domains;
            allowed.bits.intersect_with(&domains.bits);
            let counts = self.counts(rule.group.index);
            let minimum = if self.assume_empty || domains.len() < rule.min_domains {
                0
            } else {
                domains
                    .bits
                    .iter()
                    .map(|domain| counts[domain])
                    .min()
                    .unwrap_or(0)
            };
            let increment = usize::from(matches.groups.contains(&rule.group.index));
            for domain in domains.bits.iter() {
                if counts[domain] + increment - minimum > rule.max_skew {
                    allowed.bits.remove(domain);
                }
            }
        }
        Ok(allowed)
    }

    /// Domains within skew after all placements have already been counted.
    pub fn current_domains(&self, rule: &Constraint) -> Result<DomainMask, SnapshotMismatch> {
        let incoming = Matches {
            snapshot: self.snapshot,
            groups: Vec::new(),
        };
        self.allowed_domains(rule, &incoming)
    }

    /// Apply a successful placement using matches for the destination node.
    pub fn record(&mut self, domain: DomainId, matches: &Matches) -> Result<(), SnapshotMismatch> {
        self.snapshot.check(domain.snapshot)?;
        self.snapshot.check(matches.snapshot)?;
        for id in matches.in_domain(self.groups, domain) {
            self.counts_mut(id)[domain.index] += 1;
        }
        Ok(())
    }

    /// Exclude a pod using matches for the source node. Return false
    /// without changing any group if a matching count would go below zero.
    pub fn remove(
        &mut self,
        domain: DomainId,
        matches: &Matches,
    ) -> Result<bool, SnapshotMismatch> {
        self.snapshot.check(domain.snapshot)?;
        self.snapshot.check(matches.snapshot)?;
        let affected = matches.in_domain(self.groups, domain);
        if affected
            .clone()
            .any(|id| self.counts(id)[domain.index] == 0)
        {
            return Ok(false);
        }
        for id in affected {
            self.counts_mut(id)[domain.index] -= 1;
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
