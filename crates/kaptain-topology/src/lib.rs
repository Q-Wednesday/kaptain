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

//! Hard zone spread constraints for a single scheduling snapshot.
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
//! let [a, b] = ["az-a", "az-b"].map(|name| topology.zone(name));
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
//! let pending = simulation.first_fail(&candidates, |sim, i, zones| {
//!     let allowed = sim.allowed(zones, &rules, &web)?;
//!     let Some(zone) = [a, b].into_iter().find(|&z| allowed.contains(z)) else {
//!         return Ok(false);
//!     };
//!     sim.record(zone, &web)?;
//!     placements.push((i, zone));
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

use bit_set::BitSet;

use self::index::Namespace;
use self::snapshot::SnapshotId;
pub use self::snapshot::{GroupId, SnapshotMismatch, Zone, ZoneMask};

/// All groups that count a pod, including groups whose rules the pod does not declare.
#[derive(Debug)]
pub struct Matches {
    snapshot: SnapshotId,
    groups: Vec<usize>,
}

impl Matches {
    /// A pod without rules still affects every group that selects it.
    pub fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    fn in_zone<'a>(
        &'a self,
        groups: &'a [Group],
        zone: Zone,
    ) -> impl Iterator<Item = usize> + Clone + 'a {
        self.groups
            .iter()
            .copied()
            .filter(move |&id| groups[id].domains.contains(zone))
    }
}

/// A validated DoNotSchedule rule. Both limits are positive and min_domains defaults to 1.
#[derive(Clone, Copy, Debug)]
pub struct Constraint {
    pub group: GroupId,
    pub max_skew: usize,
    pub min_domains: usize,
}

struct Group {
    domains: ZoneMask,
    counts: Vec<usize>,
}

/// Shared counts for equivalent selectors and node inclusion scopes.
pub struct Topology<K> {
    snapshot: SnapshotId,
    zones: Vec<String>,
    namespaces: HashMap<String, Namespace<K>>,
    groups: Vec<Group>,
}

impl<K> Default for Topology<K> {
    fn default() -> Self {
        Self {
            snapshot: SnapshotId::new(),
            zones: Vec::new(),
            namespaces: HashMap::new(),
            groups: Vec::new(),
        }
    }
}

impl<K: Eq + Hash> Topology<K> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Intern a zone name once across all pools in this snapshot.
    pub fn zone(&mut self, name: &str) -> Zone {
        let index = self
            .zones
            .iter()
            .position(|zone| zone == name)
            .unwrap_or_else(|| {
                self.zones.push(name.to_owned());
                self.zones.len() - 1
            });
        Zone {
            snapshot: self.snapshot,
            index,
        }
    }

    /// Build a mask from zones in this snapshot.
    pub fn mask(
        &self,
        zones: impl IntoIterator<Item = Zone>,
    ) -> Result<ZoneMask, SnapshotMismatch> {
        let mut bits = BitSet::new();
        for zone in zones {
            self.snapshot.check(zone.snapshot)?;
            bits.insert(zone.index);
        }
        Ok(ZoneMask {
            snapshot: self.snapshot,
            bits,
        })
    }

    /// Pass these names to a zone In filter on a copy of the pool's static candidates.
    pub fn names<'a>(
        &'a self,
        mask: &ZoneMask,
    ) -> Result<impl Iterator<Item = &'a str>, SnapshotMismatch> {
        self.snapshot.check(mask.snapshot)?;
        Ok(mask.bits.iter().map(|id| self.zones[id].as_str()))
    }

    /// Register before recording any pods. The key identifies the full selector and
    /// node inclusion policy. Pick one consistent required label equality as an
    /// index hint, or None for selectors without one. Include empty eligible zones
    /// in domains, even if a volume or resource limit prevents placement there.
    pub fn group(
        &mut self,
        namespace: &str,
        key: K,
        required: Option<(&str, &str)>,
        domains: &ZoneMask,
    ) -> Result<GroupId, SnapshotMismatch> {
        self.snapshot.check(domains.snapshot)?;
        let bucket = self
            .namespaces
            .entry(namespace.to_owned())
            .or_default()
            .bucket(required);
        let index = *bucket.entry((key, domains.clone())).or_insert_with(|| {
            let id = self.groups.len();
            self.groups.push(Group {
                domains: domains.clone(),
                counts: vec![0; self.zones.len()],
            });
            id
        });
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
        matches: impl FnMut(&K) -> bool,
    ) -> Matches {
        let groups = self
            .namespaces
            .get(namespace)
            .map_or_else(Vec::new, |index| index.matching(labels, matches));
        Matches {
            snapshot: self.snapshot,
            groups,
        }
    }

    /// Count one resident pod during the initial scan.
    pub fn record(&mut self, zone: Zone, matches: &Matches) -> Result<(), SnapshotMismatch> {
        self.snapshot.check(zone.snapshot)?;
        self.snapshot.check(matches.snapshot)?;
        for &id in &matches.groups {
            let group = &mut self.groups[id];
            if group.domains.contains(zone) {
                group.counts[zone.index] += 1;
            }
        }
        Ok(())
    }

    pub fn simulate(&self) -> Simulation<'_> {
        Simulation {
            snapshot: self.snapshot,
            groups: &self.groups,
            changed: HashMap::new(),
        }
    }
}

/// Copy a group's counts only on its first change. Drop the simulation to roll back.
pub struct Simulation<'a> {
    snapshot: SnapshotId,
    groups: &'a [Group],
    changed: HashMap<usize, Vec<usize>>,
}

/// First-fail scheduling state for callers that must yield between attempts.
pub struct FirstFail {
    pending: Vec<usize>,
    cursor: usize,
    blocked: usize,
}

impl FirstFail {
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
    fn counts(&self, id: usize) -> &[usize] {
        self.changed.get(&id).unwrap_or(&self.groups[id].counts)
    }

    fn counts_mut(&mut self, id: usize) -> &mut [usize] {
        self.changed
            .entry(id)
            .or_insert_with(|| self.groups[id].counts.clone())
    }

    /// Try pods with fewer static zones first, preserving ties. The callback
    /// must record a successful placement and return true, or leave the
    /// simulation unchanged and return false. Retry blocked pods after progress.
    /// Return the original indices still pending after a pass without progress.
    /// This heuristic never backtracks. Discard the simulation on callback error.
    pub fn first_fail(
        &mut self,
        candidates: &[ZoneMask],
        mut try_place: impl FnMut(&mut Self, usize, &ZoneMask) -> Result<bool, SnapshotMismatch>,
    ) -> Result<Vec<usize>, SnapshotMismatch> {
        let mut queue = self.first_fail_queue(candidates)?;
        while let Some(i) = queue.current() {
            queue.finish(try_place(self, i, &candidates[i])?);
        }
        Ok(queue.into_pending())
    }

    /// Use the same ordering as [Self::first_fail] with asynchronous placement checks.
    pub fn first_fail_queue(&self, candidates: &[ZoneMask]) -> Result<FirstFail, SnapshotMismatch> {
        for mask in candidates {
            self.snapshot.check(mask.snapshot)?;
        }
        let mut pending: Vec<_> = (0..candidates.len()).collect();
        pending.sort_by_key(|&i| candidates[i].len());
        Ok(FirstFail {
            pending,
            cursor: 0,
            blocked: 0,
        })
    }

    /// Intersect static placement candidates with all hard rules. Re-evaluate
    /// from the original candidates after each change, as zones can reopen.
    /// Pass selector matches for the incoming pod, before any node-specific filtering.
    pub fn allowed(
        &self,
        candidates: &ZoneMask,
        rules: &[Constraint],
        matches: &Matches,
    ) -> Result<ZoneMask, SnapshotMismatch> {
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
            let minimum = if domains.len() < rule.min_domains {
                0
            } else {
                domains
                    .bits
                    .iter()
                    .map(|zone| counts[zone])
                    .min()
                    .unwrap_or(0)
            };
            let increment = usize::from(matches.groups.contains(&rule.group.index));
            for zone in domains.bits.iter() {
                if counts[zone] + increment - minimum > rule.max_skew {
                    allowed.bits.remove(zone);
                }
            }
        }
        Ok(allowed)
    }

    /// Apply a successful placement using matches for the destination node.
    pub fn record(&mut self, zone: Zone, matches: &Matches) -> Result<(), SnapshotMismatch> {
        self.snapshot.check(zone.snapshot)?;
        self.snapshot.check(matches.snapshot)?;
        for id in matches.in_zone(self.groups, zone) {
            self.counts_mut(id)[zone.index] += 1;
        }
        Ok(())
    }

    /// Exclude a pod using matches for the source node. Return false
    /// without changing any group if a matching count would go below zero.
    pub fn remove(&mut self, zone: Zone, matches: &Matches) -> Result<bool, SnapshotMismatch> {
        self.snapshot.check(zone.snapshot)?;
        self.snapshot.check(matches.snapshot)?;
        let affected = matches.in_zone(self.groups, zone);
        if affected.clone().any(|id| self.counts(id)[zone.index] == 0) {
            return Ok(false);
        }
        for id in affected {
            self.counts_mut(id)[zone.index] -= 1;
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
