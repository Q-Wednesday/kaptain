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

use std::borrow::Cow;
use std::collections::{HashMap, HashSet, hash_map::Entry};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use bit_set::BitSet;
use k8s_openapi::api::core::v1::{Pod, PodSpec};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::LabelSelector;
use kaptain_api::core::v1alpha1::NodeInstance;
use kaptain_topology::{
    Constraint, DomainId, DomainMask, GroupId, Matches, SnapshotMismatch, Topology,
};
use kube::ResourceExt;
use kube::core::{Selector, SelectorExt};

pub(in crate::scheduling) use self::plans::Launch;
use super::{PodHosts, Target};
use crate::labels::LABEL_HOSTNAME;
use crate::model::Eligibility;
use crate::model::pod::completed;
use crate::scheduling::constraints::PodConstraints;
use crate::scheduling::placement::Allowed;
use crate::scheduling::placement::anti_affinity::{Rule, label_values, selector};
use crate::scheduling::{CHECKS_PER_YIELD, PoolView, hard_spread, required_anti_affinity};

#[derive(PartialEq, Eq)]
struct Predicate<'a> {
    selector: Option<Selector>,
    scope: Arc<PodConstraints<'a>>,
}

impl Hash for Predicate<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.selector.as_ref().map(Selector::to_string).hash(state);
        self.scope.hash(state);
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
    // Selected nominations whose provider has not pinned a domain yet.
    unresolved: HashSet<GroupId>,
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
}

#[derive(Default)]
pub(super) struct Rules {
    spread: Vec<(usize, Constraint)>,
    anti: Vec<(usize, GroupId)>,
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct Selection<'a> {
    pub(super) key: usize,
    pub(super) rule: Option<Constraint>,
    matches: Matches,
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

    pub(super) fn permits(&self, filter: &Allowed, i: usize) -> bool {
        self.dynamic
            .as_ref()
            .is_none_or(|state| filter.permits(Some(state.plans[i])))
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

    fn select(
        &self,
        pod: &Pod,
        mut include: impl FnMut(&Arc<PodConstraints<'a>>) -> bool,
    ) -> Matches {
        self.topology.matching(
            pod.metadata.namespace.as_deref().unwrap_or_default(),
            pod.labels(),
            |key| {
                key.selector
                    .as_ref()
                    .is_some_and(|s| s.matches(pod.labels()))
                    && include(&key.scope)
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

struct GroupSpec<'s> {
    namespace: &'s str,
    selector: Option<Selector>,
    hint: Option<(&'s str, &'s str)>,
    anti: bool,
}

impl<'a> Domains<'a> {
    pub(super) fn new(relocating: bool) -> Self {
        Self {
            relocating,
            ..Default::default()
        }
    }

    // Rank by stable anti-affinity exclusions. Spread skew can change after every placement.
    pub(super) fn allowed(
        &self,
        selection: &Selection<'_>,
        spread: Option<&Constraint>,
    ) -> Result<Allowed, SnapshotMismatch> {
        let key = &self.keys[selection.key];
        let mut mask = key.topology.empty_domains(&selection.avoid)?;
        if let Some(rule) = spread {
            let mut simulation = key.topology.simulate();
            // Provisioning may open another hostname later in this batch.
            if !self.relocating && !key.fixed() {
                simulation = simulation.with_empty_domain();
            }
            mask = Some(match &mask {
                Some(domains) => {
                    simulation.allowed(domains, std::slice::from_ref(rule), &selection.matches)?
                }
                None => simulation.allowed_domains(rule, &selection.matches)?,
            });
        }
        Ok(Allowed {
            key: selection.key,
            mask,
            allow_missing: selection.rule.is_none(),
        })
    }

    pub(super) async fn rules<'h>(
        &mut self,
        pod: &'a Pod,
        spec: &'a PodSpec,
        hosts: impl Iterator<Item = Host<'h>> + Clone,
        sources: &[&str],
    ) -> Result<Option<Rules>, SnapshotMismatch> {
        let mut rules = Rules::default();
        for rule in hard_spread(spec) {
            let keys = rule.match_label_keys.as_deref();
            let (Some(namespace), Some(scope), Ok(selector)) = (
                pod.metadata.namespace.as_deref(),
                PodConstraints::for_spread(spec, rule),
                rule.label_selector
                    .as_ref()
                    .map(|l| selector(pod, l, keys, None))
                    .transpose(),
            ) else {
                return Ok(None);
            };
            let min_domains = rule.min_domains.unwrap_or(1);
            if rule.topology_key.is_empty() || rule.max_skew < 1 || min_domains < 1 {
                return Ok(None);
            }
            let spec = GroupSpec {
                namespace,
                selector,
                hint: hint(pod, rule.label_selector.as_ref(), keys),
                anti: false,
            };
            let (key, group) = self
                .group(&rule.topology_key, scope, spec, hosts.clone(), sources)
                .await?;
            rules.spread.push((
                key,
                Constraint {
                    group,
                    max_skew: rule.max_skew as usize,
                    min_domains: min_domains as usize,
                },
            ));
        }
        for term in required_anti_affinity(spec) {
            let Some(labels) = &term.label_selector else {
                continue;
            };
            let Some((selector, namespaces)) = Rule::new(pod, term, labels).resolve() else {
                return Ok(None);
            };
            if term.topology_key.is_empty() {
                return Ok(None);
            }
            let hint = hint(pod, Some(labels), term.match_label_keys.as_deref());
            for ns in namespaces {
                let spec = GroupSpec {
                    namespace: &ns,
                    selector: Some(selector.clone()),
                    hint,
                    anti: true,
                };
                let scope = PodConstraints::for_anti_affinity();
                rules.anti.push(
                    self.group(&term.topology_key, scope, spec, hosts.clone(), sources)
                        .await?,
                );
            }
        }
        Ok(Some(rules))
    }

    async fn group<'h>(
        &mut self,
        name: &'a str,
        scope: PodConstraints<'a>,
        spec: GroupSpec<'_>,
        hosts: impl Iterator<Item = Host<'h>>,
        sources: &[&str],
    ) -> Result<(usize, GroupId), SnapshotMismatch> {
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
        };
        let group = key
            .topology
            .group(spec.namespace, predicate, spec.hint, mask)?;
        if spec.anti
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
        targets: &[(&str, Target<'h>)],
        pools: &[PoolView<'_>],
    ) {
        for key in &mut self.keys {
            for &(_, target) in targets {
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
        rules: &Rules,
    ) -> Result<Vec<Selection<'a>>, SnapshotMismatch> {
        let mut selections = Vec::new();
        for (key, dimension) in self.keys.iter().enumerate() {
            // Kubernetes permits one hard spread constraint per topology key.
            let rule = rules
                .spread
                .iter()
                .find_map(|&(i, rule)| (i == key).then_some(rule));
            let mut scopes = Vec::new();
            let mut matches = dimension.select(pod, |scope| {
                if dimension.fixed() && !scope.includes_all() {
                    scopes.push(Arc::clone(scope));
                }
                true
            });
            let mut avoid: Vec<_> = matches
                .iter()
                .filter_map(|id| dimension.owners.get(&id).copied())
                .collect();
            for &(_, group) in rules.anti.iter().filter(|(i, _)| *i == key) {
                avoid.push(group);
                matches.insert(dimension.owners[&group])?;
            }
            if rule.is_some() || !matches.is_empty() {
                selections.push(Selection {
                    key,
                    rule,
                    matches,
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
            let domain = match (host, &key.dynamic) {
                (Host::Offering(..), Some(state)) => plan.map(|i| state.plans[i]),
                _ => key.domain(host),
            };
            let Some(domain) = domain else { continue };
            let mut filtered;
            let matches = if selection.scopes.iter().all(|scope| host.included(scope)) {
                &selection.matches
            } else {
                filtered = key.select(pod, |scope| host.included(scope));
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
            let host = Host::Existing(target);
            for key in &mut self.keys {
                let value = target.label(key.name);
                if let Some(domain) = value.as_deref().and_then(|v| key.topology.lookup(v)) {
                    let matches = key.select(pod, |scope| host.included(scope));
                    key.topology.record(domain, &matches)?;
                } else if value.is_none()
                    && key.fixed()
                    && !key.owners.is_empty()
                    && matches!(target, Target::InFlight(..))
                {
                    let matches = key.select(pod, |_| true);
                    key.unresolved
                        .extend(matches.iter().filter(|g| key.owners.contains_key(g)));
                }
            }
        }
        Ok(())
    }
}
