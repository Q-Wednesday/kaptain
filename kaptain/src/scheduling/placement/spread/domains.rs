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

use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use bit_set::BitSet;
use k8s_openapi::api::core::v1::{Pod, PodSpec, TopologySpreadConstraint};
use kaptain_api::core::v1alpha1::NodeInstance;
use kaptain_api::core::v1alpha1::node_pool::RequirementOperator;
use kaptain_topology::{
    Constraint, DomainId, DomainMask, Matches, Simulation, SnapshotMismatch, Topology,
};
use kube::ResourceExt;
use kube::core::{Expression, ParseExpressionError, Selector, SelectorExt};

use super::Target;
use crate::model::Eligibility;
use crate::model::node::NodeIndex;
use crate::model::pod::{completed, node_name};
use crate::model::requirements::{DOES_NOT_EXIST, IN};
use crate::scheduling::constraints::PodConstraints;
use crate::scheduling::{CHECKS_PER_YIELD, OfferingIndex, PoolView};

#[derive(PartialEq, Eq)]
pub(super) struct Predicate<'a> {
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
    // A nominated pod and its placement target must see the same registered node.
    pub(super) fn existing(target: Target<'a>, nodes: &NodeIndex<'a>) -> Self {
        match target {
            Target::InFlight(ni) if let Some(node) = nodes.registered(ni) => {
                Self::Existing(Target::Ready(node))
            }
            _ => Self::Existing(target),
        }
    }

    fn label(self, key: &str) -> Option<&'a str> {
        match self {
            Self::Existing(Target::Ready(node)) => node.labels().get(key).map(String::as_str),
            Self::Existing(Target::InFlight(instance)) => {
                if let Some(value) = instance.labels().get(key) {
                    return Some(value);
                }
                instance.spec.requirements.iter().find_map(|r| {
                    (r.key == key
                        && matches!(r.operator, RequirementOperator::In)
                        && r.values.len() == 1)
                        .then(|| r.values[0].as_str())
                })
            }
            Self::Offering(pool, id) => pool.label(id, key),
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
            Self::Existing(Target::InFlight(instance)) => scope.accepts_instance(instance),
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

/// Packing may change the machine or pool after domain assignment. Preserve
/// membership in every overlapping spread group that counted this placement.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(in crate::scheduling) struct Launch<'a> {
    labels: Vec<(&'a str, Option<String>)>,
    scopes: Vec<(Arc<PodConstraints<'a>>, bool)>,
}

impl Launch<'_> {
    pub(in crate::scheduling) fn compatible(&self, pool: PoolView<'_>, id: usize) -> bool {
        let host = Host::Offering(pool, id);
        self.labels
            .iter()
            .all(|(key, value)| host.label(key) == value.as_deref())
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

/// Each key has its own domain IDs, selector index, and inclusion scopes.
#[derive(Default)]
pub(super) struct Domains<'a> {
    indices: HashMap<&'a str, usize>,
    pub(super) keys: Vec<Dimension<'a>>,
}

#[derive(Default)]
pub(super) struct Dimension<'a> {
    name: &'a str,
    pub(super) topology: Topology<Predicate<'a>>,
    by_scope: HashMap<Arc<PodConstraints<'a>>, DomainMask>,
    pub(super) targets: Vec<Option<DomainId>>,
    pub(super) offerings: Vec<Vec<Option<DomainId>>>,
}

pub(super) struct Selection<'a> {
    pub(super) key: usize,
    pub(super) rule: Option<Constraint>,
    pub(super) matches: Matches,
    scopes: Vec<Arc<PodConstraints<'a>>>,
}

fn selector(
    pod: &Pod,
    rule: &TopologySpreadConstraint,
) -> Result<Option<Selector>, ParseExpressionError> {
    let Some(labels) = &rule.label_selector else {
        return Ok(None);
    };
    let mut selector = Selector::try_from(labels.clone())?;
    for key in rule.match_label_keys.iter().flatten() {
        if let Some(value) = pod.labels().get(key) {
            selector.extend(Expression::Equal(key.clone(), value.clone()));
        }
    }
    Ok(Some(selector))
}

impl<'a> Dimension<'a> {
    fn domain(&self, host: Host<'_>) -> Option<DomainId> {
        self.topology.lookup(host.label(self.name)?)
    }

    async fn eligible<'h>(
        &mut self,
        scope: &PodConstraints<'_>,
        hosts: impl Iterator<Item = Host<'h>>,
    ) -> Result<DomainMask, SnapshotMismatch> {
        let mut eligible = HashSet::new();
        for (i, host) in hosts.enumerate() {
            if i > 0 && i.is_multiple_of(CHECKS_PER_YIELD) {
                tokio::task::yield_now().await;
            }
            let Some(value) = host.label(self.name) else {
                continue;
            };
            let domain = self.topology.domain(value);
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

impl<'a> Domains<'a> {
    pub(super) async fn rule<'h>(
        &mut self,
        pod: &'a Pod,
        spec: &'a PodSpec,
        rule: &'a TopologySpreadConstraint,
        hosts: impl Iterator<Item = Host<'h>>,
    ) -> Result<Option<(usize, Constraint)>, SnapshotMismatch> {
        let (Some(namespace), Some(scope), Ok(selector)) = (
            pod.metadata.namespace.as_deref(),
            PodConstraints::for_spread(spec, rule),
            selector(pod, rule),
        ) else {
            return Ok(None);
        };
        let min_domains = rule.min_domains.unwrap_or(1);
        if rule.topology_key.is_empty() || rule.max_skew < 1 || min_domains < 1 {
            return Ok(None);
        }
        let index = *self.indices.entry(&rule.topology_key).or_insert_with(|| {
            let index = self.keys.len();
            self.keys.push(Dimension {
                name: &rule.topology_key,
                ..Default::default()
            });
            index
        });
        let key = &mut self.keys[index];
        let (scope, domains) = if let Some((scope, mask)) = key.by_scope.get_key_value(&scope) {
            (Arc::clone(scope), mask)
        } else {
            let mask = key.eligible(&scope, hosts).await?;
            let scope = Arc::new(scope);
            let mask: &DomainMask = key.by_scope.entry(Arc::clone(&scope)).or_insert(mask);
            (scope, mask)
        };
        let hint = rule
            .label_selector
            .as_ref()
            .and_then(|labels| {
                labels
                    .match_labels
                    .as_ref()
                    .and_then(|m| m.first_key_value())
                    .or_else(|| {
                        rule.match_label_keys
                            .iter()
                            .flatten()
                            .find_map(|k| pod.labels().get_key_value(k))
                    })
            })
            .map(|(k, v)| (k.as_str(), v.as_str()));
        let group = key
            .topology
            .group(namespace, Predicate { selector, scope }, hint, domains)?;
        Ok(Some((
            index,
            Constraint {
                group,
                max_skew: rule.max_skew as usize,
                min_domains: min_domains as usize,
            },
        )))
    }

    /// Resolve label strings once per batch. Target and offering order stays fixed.
    pub(super) async fn index_hosts<'h>(
        &mut self,
        nodes: &NodeIndex<'h>,
        targets: &[(&str, Target<'h>)],
        pools: &[PoolView<'_>],
    ) {
        for key in &mut self.keys {
            for &(_, target) in targets {
                tokio::task::consume_budget().await;
                key.targets.push(key.domain(Host::existing(target, nodes)));
            }
            for &pool in pools {
                let mut values = Vec::with_capacity(pool.indices.len());
                for id in 0..pool.indices.len() {
                    if id > 0 && id.is_multiple_of(CHECKS_PER_YIELD) {
                        tokio::task::yield_now().await;
                    }
                    values.push(key.domain(Host::Offering(pool, id)));
                }
                key.offerings.push(values);
            }
        }
    }

    pub(super) fn selections(
        &self,
        pod: &Pod,
        rules: &[(usize, Constraint)],
    ) -> Vec<Selection<'a>> {
        self.keys
            .iter()
            .enumerate()
            .filter_map(|(key, dimension)| {
                // Kubernetes permits one hard constraint per topology key.
                let rule = rules.iter().find(|(i, _)| *i == key).map(|&(_, rule)| rule);
                let mut scopes = Vec::new();
                let matches = dimension.select(pod, |scope| {
                    if !scope.includes_all() {
                        scopes.push(Arc::clone(scope));
                    }
                    true
                });
                (rule.is_some() || !matches.is_empty()).then_some(Selection {
                    key,
                    rule,
                    matches,
                    scopes,
                })
            })
            .collect()
    }

    pub(super) fn launch(&self, host: Host<'_>, selections: &[Selection<'a>]) -> Launch<'a> {
        let mut scopes = Vec::new();
        let mut labels = Vec::with_capacity(selections.len());
        for selection in selections {
            let key = &self.keys[selection.key];
            labels.push((key.name, host.label(key.name).map(str::to_owned)));
            scopes.extend(
                selection
                    .scopes
                    .iter()
                    .map(|s| (Arc::clone(s), host.included(s))),
            );
        }
        Launch { labels, scopes }
    }

    pub(super) fn record(
        &self,
        pod: &Pod,
        host: Host<'_>,
        selections: &[Selection<'_>],
        simulations: &mut [Simulation<'_>],
    ) -> Result<(), SnapshotMismatch> {
        for selection in selections {
            let key = &self.keys[selection.key];
            if let Some(domain) = key.domain(host) {
                // Most placements can reuse the indexed match, including on retries.
                let filtered;
                let matches = if selection.scopes.iter().all(|scope| host.included(scope)) {
                    &selection.matches
                } else {
                    filtered = key.select(pod, |scope| host.included(scope));
                    &filtered
                };
                simulations[selection.key].record(domain, matches)?;
            }
        }
        Ok(())
    }

    pub(super) async fn count<'h, 'p>(
        &mut self,
        pods: impl Iterator<Item = (&'p Pod, Option<&'p str>)>,
        nodes: &NodeIndex<'h>,
        instances: &'h [Arc<NodeInstance>],
    ) -> Result<(), SnapshotMismatch> {
        let nominations: HashMap<_, _> = instances
            .iter()
            .filter_map(|ni| Some((ni.metadata.name.as_deref()?, Target::InFlight(ni))))
            .collect();
        for (pod, nomination) in pods {
            tokio::task::consume_budget().await;
            if completed(pod) || pod.metadata.deletion_timestamp.is_some() {
                continue;
            }
            let host = match node_name(pod) {
                Some(name) => nodes.get(name).map(Target::Ready),
                None => nomination.and_then(|name| nominations.get(name)).copied(),
            };
            if let Some(host) = host.map(|t| Host::existing(t, nodes)) {
                for key in &mut self.keys {
                    if let Some(domain) = key.domain(host) {
                        let matches = key.select(pod, |scope| host.included(scope));
                        key.topology.record(domain, &matches)?;
                    }
                }
            }
        }
        Ok(())
    }
}
