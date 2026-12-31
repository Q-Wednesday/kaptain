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

//! A domain can be eligible for counting even when a particular pod cannot fit there.

mod plans;
mod preferences;

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, HashSet, hash_map::Entry};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use bit_set::BitSet;
use k8s_openapi::api::core::v1::{Pod, PodAffinityTerm, PodSpec, TopologySpreadConstraint};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::LabelSelector;
use kaptain_api::core::v1alpha1::NodeInstance;
use kaptain_topology::{
    ALL_NAMESPACES, Constraint, DomainId, DomainMask, GroupId, Matches, SnapshotMismatch, Topology,
};
use kube::ResourceExt;
use kube::core::{Selector, SelectorExt};

pub(in crate::scheduling) use self::plans::Launch;
use super::{PodHosts, Target};
use crate::labels::LABEL_HOSTNAME;
use crate::model::Eligibility;
use crate::model::pod::completed;
use crate::scheduling::constraints::PodConstraints;
use crate::scheduling::packing::PackingPolicy;
use crate::scheduling::placement::Allowed;
use crate::scheduling::placement::anti_affinity::{Rule, label_values, selector};
use crate::scheduling::{
    CHECKS_PER_YIELD, PoolView, hard_spread, required_affinity, required_anti_affinity,
};

#[derive(PartialEq, Eq)]
struct Predicate<'a> {
    selector: Option<Arc<Selector>>,
    scope: Arc<PodConstraints<'a>>,
    // Relocation cannot rely on an unbound peer, even when its nomination pins a zone.
    require_binding: bool,
}

impl Hash for Predicate<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.selector
            .as_deref()
            .map(Selector::to_string)
            .hash(state);
        self.scope.hash(state);
        self.require_binding.hash(state);
    }
}

#[derive(Clone, Copy)]
pub(super) enum Host<'a> {
    Existing(Target<'a>),
    Offering(PoolView<'a>, usize),
}

impl<'a> Host<'a> {
    fn label(self, key: &str) -> Option<Cow<'a, str>> {
        match self {
            Self::Existing(target) => target.label(key),
            Self::Offering(pool, id) => pool.label(id, key).map(Cow::Borrowed),
        }
    }

    fn included(self, scope: &PodConstraints<'_>) -> bool {
        match self {
            Self::Existing(Target::Ready(node)) => {
                node.spec
                    .iter()
                    .flat_map(|s| s.taints.iter().flatten())
                    .all(|t| scope.tolerates(t))
                    && scope.evaluate_labels(|key| node.labels().get(key).map(String::as_str))
                        == Eligibility::Matched
            }
            Self::Existing(Target::InFlight(instance, _)) => scope.accepts_instance(instance),
            Self::Offering(pool, id) => {
                pool.pool
                    .spec
                    .node
                    .iter()
                    .flat_map(|n| &n.taints)
                    .all(|t| scope.tolerates(t))
                    && scope.evaluate(pool, id) == Eligibility::Matched
            }
        }
    }
}

/// Each key has its own domain IDs, selector index, and inclusion scopes.
#[derive(Default)]
pub(super) struct Domains<'a> {
    pub(super) relocating: bool,
    fixed_affinity: bool,
    indices: HashMap<&'a str, usize>,
    pub(super) keys: Vec<Dimension<'a>>,
    // Each profile groups offerings that contribute the same empty domains.
    scopes: HashMap<Arc<PodConstraints<'a>>, usize>,
    profiles: Vec<Vec<BitSet>>,
}

#[derive(Default)]
pub(super) struct Dimension<'a> {
    name: &'a str,
    topology: Topology<Predicate<'a>>,
    // A selector and its rule owners must avoid one another in either placement order.
    owners: HashMap<GroupId, GroupId>,
    // Nominations that cannot establish a matching domain.
    unresolved: HashSet<GroupId>,
    // Nominations outside the candidate set still prevent a second first replica.
    outside: HashSet<GroupId>,
    by_scope: HashMap<Arc<PodConstraints<'a>>, DomainMask>,
    pub(super) targets: Vec<Option<DomainId>>,
    pub(super) offerings: Vec<Vec<Option<DomainId>>>,
    dynamic: Option<DynamicDomains>,
}

#[derive(Default)]
struct DynamicDomains {
    groups: HashMap<GroupId, usize>,
    plans: Vec<DomainId>,
    checks: HashMap<Constraint, Vec<DomainId>>,
    // Peers queued for replacement, before Cheaper assigns their final hosts.
    proposed: HashSet<GroupId>,
}

#[derive(Default)]
pub(super) struct Rules {
    spread: Vec<(usize, Constraint)>,
    affinity: Vec<(usize, GroupId)>,
    anti: Vec<(usize, GroupId)>,
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct Selection<'a> {
    pub(super) key: usize,
    pub(super) rule: Option<Constraint>,
    matches: Matches,
    require: Vec<GroupId>,
    first_replica: bool,
    avoid: Vec<GroupId>,
    scopes: Vec<Arc<PodConstraints<'a>>>,
}

fn hint<'a>(
    pod: &'a Pod,
    labels: Option<&'a LabelSelector>,
    keys: Option<&'a [String]>,
) -> Option<(&'a str, &'a str)> {
    labels?
        .match_labels
        .as_ref()
        .and_then(|m| m.first_key_value())
        .or_else(|| label_values(pod, keys).next())
        .map(|(k, v)| (k.as_str(), v.as_str()))
}

impl<'a> Dimension<'a> {
    pub(super) fn fixed(&self) -> bool {
        self.dynamic.is_none()
    }

    pub(super) fn unresolved(&self, selection: &Selection<'_>) -> bool {
        selection.avoid.iter().any(|g| self.unresolved.contains(g))
    }

    fn domain(&self, host: Host<'_>) -> Option<DomainId> {
        self.topology.lookup(&host.label(self.name)?)
    }

    async fn eligible<'h>(
        &mut self,
        scope: &PodConstraints<'_>,
        hosts: impl Iterator<Item = Host<'h>>,
        sources: &[&str],
    ) -> Result<DomainMask, SnapshotMismatch> {
        let mut eligible = HashSet::new();
        for (i, host) in hosts.enumerate() {
            if i > 0 && i.is_multiple_of(CHECKS_PER_YIELD) {
                tokio::task::yield_now().await;
            }
            if !self.fixed() {
                if let Host::Offering(..) = host {
                    break;
                }
                if let Host::Existing(Target::Ready(node)) = host
                    && let Some(name) = node.metadata.name.as_deref()
                    && sources.contains(&name)
                {
                    continue;
                }
            }
            let Some(value) = host.label(self.name) else {
                continue;
            };
            let domain = self.topology.domain(&value);
            if !eligible.contains(&domain) && host.included(scope) {
                eligible.insert(domain);
            }
        }
        self.topology.mask(eligible)
    }

    fn select(&self, pod: &Pod, mut include: impl FnMut(&Predicate<'a>) -> bool) -> Matches {
        self.topology.matching(
            pod.metadata.namespace.as_deref().unwrap_or_default(),
            pod.labels(),
            |key| {
                key.selector
                    .as_ref()
                    .is_some_and(|s| s.matches(pod.labels()))
                    && include(key)
            },
        )
    }
}

// Keep the same pool and offering order for both domain IDs and inclusion profiles.
async fn index_offerings<T>(pools: &[PoolView<'_>], value: impl Fn(Host<'_>) -> T) -> Vec<Vec<T>> {
    let mut index = Vec::with_capacity(pools.len());
    for &pool in pools {
        let mut row = Vec::with_capacity(pool.indices.len());
        for id in 0..pool.indices.len() {
            if id > 0 && id.is_multiple_of(CHECKS_PER_YIELD) {
                tokio::task::yield_now().await;
            }
            row.push(value(Host::Offering(pool, id)));
        }
        index.push(row);
    }
    index
}

#[derive(Clone, Copy)]
enum GroupKind {
    Spread { max_skew: usize, min_domains: usize },
    Affinity,
    AntiAffinity,
}

struct GroupSpec<'a> {
    name: &'a str,
    namespace: Cow<'a, str>,
    selector: Option<Arc<Selector>>,
    hint: Option<(&'a str, &'a str)>,
    scope: PodConstraints<'a>,
    kind: GroupKind,
}

fn spread_group<'a>(
    pod: &'a Pod,
    spec: &'a PodSpec,
    rule: &'a TopologySpreadConstraint,
) -> Option<GroupSpec<'a>> {
    let min_domains = rule.min_domains.unwrap_or(1);
    if rule.topology_key.is_empty() || rule.max_skew < 1 || min_domains < 1 {
        return None;
    }
    let keys = rule.match_label_keys.as_deref();
    let selector = rule
        .label_selector
        .as_ref()
        .map(|labels| selector(pod, labels, keys, None))
        .transpose()
        .ok()?;
    Some(GroupSpec {
        name: &rule.topology_key,
        namespace: Cow::Borrowed(pod.metadata.namespace.as_deref()?),
        selector: selector.map(Arc::new),
        hint: hint(pod, rule.label_selector.as_ref(), keys),
        scope: PodConstraints::for_spread(spec, rule)?,
        kind: GroupKind::Spread {
            max_skew: rule.max_skew as usize,
            min_domains: min_domains as usize,
        },
    })
}

// Resolve the whole pod before registering any selectors in the shared index.
fn resolve_groups<'a>(pod: &'a Pod, spec: &'a PodSpec) -> Option<Vec<GroupSpec<'a>>> {
    let mut groups = Vec::new();
    for rule in hard_spread(spec) {
        groups.push(spread_group(pod, spec, rule)?);
    }

    let terms = required_affinity(spec);
    if !terms.is_empty() {
        add_affinity(&mut groups, pod, terms, GroupKind::Affinity)?;
    }
    for term in required_anti_affinity(spec) {
        // A null selector matches nothing, so it excludes no peers.
        if term.label_selector.is_some() {
            add_affinity(
                &mut groups,
                pod,
                std::slice::from_ref(term),
                GroupKind::AntiAffinity,
            )?;
        }
    }
    Some(groups)
}

// One peer must match all positive terms. Each anti-affinity term is independent.
fn add_affinity<'a>(
    groups: &mut Vec<GroupSpec<'a>>,
    pod: &'a Pod,
    terms: &'a [PodAffinityTerm],
    kind: GroupKind,
) -> Option<()> {
    let mut keys = BTreeSet::new();
    let mut index_hint = None;
    let mut selector = Selector::default();
    let mut namespaces = Vec::new();
    for term in terms {
        if term.topology_key.is_empty() {
            return None;
        }
        keys.insert(term.topology_key.as_str());
        let labels = term.label_selector.as_ref()?;
        index_hint =
            index_hint.or_else(|| hint(pod, Some(labels), term.match_label_keys.as_deref()));
        let (part, mut scope) = Rule::new(pod, term, labels).resolve()?;
        selector.extend(part);
        if namespaces.is_empty() || namespaces == [ALL_NAMESPACES] {
            namespaces = scope;
        } else if scope != [ALL_NAMESPACES] {
            scope.sort_unstable();
            namespaces.retain(|ns| scope.binary_search(ns).is_ok());
            if namespaces.is_empty() {
                return None;
            }
        }
    }
    let selector = Arc::new(selector);
    for name in keys {
        for namespace in &namespaces {
            groups.push(GroupSpec {
                name,
                namespace: Cow::Owned(namespace.clone()),
                selector: Some(Arc::clone(&selector)),
                hint: index_hint,
                scope: PodConstraints::for_pod_affinity(),
                kind,
            });
        }
    }
    Some(())
}

impl<'a> Domains<'a> {
    pub(super) fn new(relocating: bool) -> Self {
        Self {
            relocating,
            ..Default::default()
        }
    }

    // Only anti-affinity exclusions are stable while ranking candidates.
    pub(super) fn projection(
        &self,
        selection: &Selection<'_>,
    ) -> Result<Allowed, SnapshotMismatch> {
        let key = &self.keys[selection.key];
        Ok(Allowed {
            key: selection.key,
            mask: key.topology.empty_domains(&selection.avoid)?,
            allow_missing: selection.rule.is_none() && selection.require.is_empty(),
            allow_new_host: true,
        })
    }

    pub(super) fn allowed(
        &self,
        selections: &mut [Selection<'_>],
        filters: &mut Vec<Allowed>,
    ) -> Result<bool, SnapshotMismatch> {
        let mut first_replica = None;
        for selection in selections {
            let filter = self.allowed_for_key(selection)?;
            // Self-affinity can bootstrap only when every required key has no peer.
            if !selection.require.is_empty() {
                if first_replica.is_some_and(|first| first != selection.first_replica) {
                    return Ok(false);
                }
                first_replica = Some(selection.first_replica);
            }
            if filter.mask.is_none() && filter.allow_missing {
                continue;
            }
            if filter.mask.as_ref().is_some_and(DomainMask::is_empty)
                && (!filter.allow_new_host
                    || (self.keys[selection.key].fixed() && !filter.allow_missing))
            {
                return Ok(false);
            }
            filters.push(filter);
        }
        Ok(true)
    }

    fn allowed_for_key(&self, selection: &mut Selection<'_>) -> Result<Allowed, SnapshotMismatch> {
        let key = &self.keys[selection.key];
        let mut filter = self.projection(selection)?;
        let require = &selection.require;
        if !require.is_empty() {
            let mut occupied = key.topology.occupied_domains(require)?;
            let proposed = key
                .dynamic
                .as_ref()
                .is_some_and(|state| require.iter().any(|g| state.proposed.contains(g)));
            // A self-matching first replica can start only if there is no match
            // anywhere, even in domains excluded by this pod's other constraints.
            selection.first_replica = !proposed
                && occupied.is_empty()
                && selection.matches.iter().any(|g| require.contains(&g))
                && !require
                    .iter()
                    .any(|g| key.unresolved.contains(g) || key.outside.contains(g));
            if !selection.first_replica {
                if let Some(mask) = &filter.mask {
                    occupied.intersect_with(mask)?;
                }
                filter.mask = Some(occupied);
                filter.allow_new_host = key.fixed() || proposed;
            }
        }
        if let Some(rule) = &selection.rule {
            let mut simulation = key.topology.simulate();
            // Provisioning may open another hostname later in this batch.
            if !self.relocating && !key.fixed() {
                simulation = simulation.with_empty_domain();
            }
            filter.mask = Some(match &filter.mask {
                Some(domains) => {
                    simulation.allowed(domains, std::slice::from_ref(rule), &selection.matches)?
                }
                None => simulation.allowed_domains(rule, &selection.matches)?,
            });
        }
        Ok(filter)
    }

    // Fixed labels are pinned by Launch. Only the virtual hostname depends on the plan index.
    pub(super) fn packing_policy(
        &self,
        allowed: &[Allowed],
    ) -> PackingPolicy<impl Fn(usize) -> bool> {
        let hostname = allowed.iter().find_map(|filter| {
            let state = self.keys[filter.key].dynamic.as_ref()?;
            Some((filter, &state.plans))
        });
        let eligible =
            move |i: usize| hostname.is_none_or(|(filter, plans)| filter.permits(Some(plans[i])));
        match hostname {
            Some((filter, _)) if !filter.allow_new_host => PackingPolicy::ReuseOnly(eligible),
            Some((filter, _)) if filter.mask.as_ref().is_some_and(DomainMask::is_empty) => {
                PackingPolicy::NewOnly
            }
            _ => PackingPolicy::ReuseOrCreate(eligible),
        }
    }

    pub(super) async fn rules<'h>(
        &mut self,
        pod: &'a Pod,
        spec: &'a PodSpec,
        hosts: impl Iterator<Item = Host<'h>> + Clone,
        sources: &[&str],
    ) -> Result<Option<Rules>, SnapshotMismatch> {
        let Some(groups) = resolve_groups(pod, spec) else {
            return Ok(None);
        };
        let mut rules = Rules::default();
        for spec in groups {
            let kind = spec.kind;
            let (key, group) = self.group(spec, hosts.clone(), sources).await?;
            match kind {
                GroupKind::Spread {
                    max_skew,
                    min_domains,
                } => {
                    rules.spread.push((
                        key,
                        Constraint {
                            group,
                            max_skew,
                            min_domains,
                        },
                    ));
                }
                GroupKind::Affinity => {
                    self.fixed_affinity |= self.keys[key].fixed();
                    rules.affinity.push((key, group));
                }
                GroupKind::AntiAffinity => rules.anti.push((key, group)),
            }
        }
        Ok(Some(rules))
    }

    async fn group<'h>(
        &mut self,
        spec: GroupSpec<'a>,
        hosts: impl Iterator<Item = Host<'h>>,
        sources: &[&str],
    ) -> Result<(usize, GroupId), SnapshotMismatch> {
        let name = spec.name;
        let scope = spec.scope;
        let index = *self.indices.entry(name).or_insert_with(|| {
            let index = self.keys.len();
            self.keys.push(Dimension {
                name,
                dynamic: (name == LABEL_HOSTNAME).then(DynamicDomains::default),
                ..Default::default()
            });
            index
        });
        let key = &mut self.keys[index];
        let (scope, mask) = if let Some((scope, mask)) = key.by_scope.get_key_value(&scope) {
            (Arc::clone(scope), mask)
        } else {
            let mask = key.eligible(&scope, hosts, sources).await?;
            let scope = Arc::new(scope);
            let mask: &DomainMask = key.by_scope.entry(Arc::clone(&scope)).or_insert(mask);
            (scope, mask)
        };
        let predicate = Predicate {
            selector: spec.selector,
            scope: Arc::clone(&scope),
            require_binding: self.relocating && matches!(spec.kind, GroupKind::Affinity),
        };
        let group = key
            .topology
            .group(&spec.namespace, predicate, spec.hint, mask)?;
        if matches!(spec.kind, GroupKind::AntiAffinity)
            && let Entry::Vacant(entry) = key.owners.entry(group)
        {
            entry.insert(key.topology.unindexed_group(mask)?);
        }
        if let Some(state) = &mut key.dynamic {
            let next = self.scopes.len();
            let id = *self.scopes.entry(scope).or_insert(next);
            state.groups.insert(group, id);
            if let Some(&owners) = key.owners.get(&group) {
                state.groups.insert(owners, id);
            }
        }
        Ok((index, group))
    }

    /// Resolve label strings once per batch. Target and offering order stays fixed.
    pub(super) async fn index_hosts<'h>(
        &mut self,
        targets: impl Iterator<Item = Target<'h>> + Clone,
        pools: &[PoolView<'_>],
    ) {
        for key in &mut self.keys {
            for target in targets.clone() {
                tokio::task::consume_budget().await;
                key.targets
                    .push(key.domain(Host::Existing(target.registered())));
            }
            if key.fixed() {
                key.offerings = index_offerings(pools, |host| key.domain(host)).await;
            }
        }
        if self.scopes.keys().any(|scope| !scope.includes_all()) {
            self.profiles = index_offerings(pools, |host| {
                self.scopes
                    .iter()
                    .filter_map(|(scope, &id)| host.included(scope).then_some(id))
                    .collect()
            })
            .await;
        }
    }

    pub(super) fn selections(
        &self,
        pod: &Pod,
        rules: Rules,
    ) -> Result<Vec<Selection<'a>>, SnapshotMismatch> {
        let mut selections = Vec::new();
        for (key, dimension) in self.keys.iter().enumerate() {
            // Kubernetes permits one hard spread constraint per topology key.
            let rule = rules
                .spread
                .iter()
                .find_map(|&(i, rule)| (i == key).then_some(rule));
            let mut scopes = Vec::new();
            let mut matches = dimension.select(pod, |predicate| {
                if dimension.fixed() && !predicate.scope.includes_all() {
                    scopes.push(Arc::clone(&predicate.scope));
                }
                true
            });
            let require: Vec<_> = rules
                .affinity
                .iter()
                .filter_map(|&(i, group)| (i == key).then_some(group))
                .collect();
            let mut avoid: Vec<_> = matches
                .iter()
                .filter_map(|id| dimension.owners.get(&id).copied())
                .collect();
            for &(_, group) in rules.anti.iter().filter(|(i, _)| *i == key) {
                avoid.push(group);
                matches.insert(dimension.owners[&group])?;
            }
            if rule.is_some() || !require.is_empty() || !matches.is_empty() {
                selections.push(Selection {
                    key,
                    rule,
                    matches,
                    require,
                    first_replica: false,
                    avoid,
                    scopes,
                });
            }
        }
        Ok(selections)
    }

    pub(super) fn record(
        &mut self,
        pod: &Pod,
        host: Host<'_>,
        plan: Option<usize>,
        selections: &[Selection<'_>],
    ) -> Result<(), SnapshotMismatch> {
        for selection in selections {
            let key = &mut self.keys[selection.key];
            let domain = match (host, &mut key.dynamic) {
                (Host::Offering(..), Some(state)) => {
                    let Some(i) = plan else {
                        state.proposed.extend(selection.matches.iter());
                        continue;
                    };
                    Some(state.plans[i])
                }
                _ => key.domain(host),
            };
            let Some(domain) = domain else { continue };
            let mut filtered;
            let matches = if selection.scopes.iter().all(|scope| host.included(scope)) {
                &selection.matches
            } else {
                filtered = key.select(pod, |predicate| host.included(&predicate.scope));
                for group in &selection.avoid {
                    if let Some(&owners) = key.owners.get(group) {
                        filtered.insert(owners)?;
                    }
                }
                &filtered
            };
            key.topology.record(domain, matches)?;
            if self.relocating
                && let (Some(state), Some(rule)) = (&mut key.dynamic, selection.rule)
            {
                state.checks.entry(rule).or_default().push(domain);
            }
        }
        Ok(())
    }

    pub(super) async fn count<'p>(
        &mut self,
        pods: impl Iterator<Item = (&'p Pod, Option<&'p NodeInstance>)>,
        hosts: &PodHosts<'_>,
    ) -> Result<(), SnapshotMismatch> {
        for (pod, nomination) in pods {
            tokio::task::consume_budget().await;
            if completed(pod) || pod.metadata.deletion_timestamp.is_some() {
                continue;
            }
            let Some(target) = hosts.get(pod, nomination) else {
                continue;
            };
            self.count_on(pod, target, nomination.is_some())?;
        }
        Ok(())
    }

    fn count_on(
        &mut self,
        pod: &Pod,
        target: Target<'_>,
        nominated: bool,
    ) -> Result<(), SnapshotMismatch> {
        let host = Host::Existing(target);
        for key in &mut self.keys {
            if self.relocating && nominated {
                // A nomination can prevent a second first replica, but cannot satisfy affinity.
                let pending = key.select(pod, |p| p.require_binding);
                key.unresolved.extend(pending.iter());
            }
            let value = target.label(key.name);
            if let Some(domain) = value.as_deref().and_then(|v| key.topology.lookup(v)) {
                let matches = key.select(pod, |p| {
                    (!nominated || !p.require_binding) && host.included(&p.scope)
                });
                key.topology.record(domain, &matches)?;
            } else if matches!(target, Target::InFlight(..)) {
                let matches = key.select(pod, |p| p.scope.includes_all());
                if value.is_none() {
                    key.unresolved.extend(matches.iter());
                } else {
                    // A known, unreachable domain cannot conflict with anti-affinity.
                    key.outside.extend(matches.iter());
                }
            }
        }
        Ok(())
    }
}
