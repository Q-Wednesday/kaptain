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

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use k8s_openapi::api::core::v1::{Node, Pod, PodSpec, TopologySpreadConstraint};
use kaptain_api::v1alpha1::NodeInstance;
use kaptain_api::v1alpha1::node_pool::RequirementOperator;
use kaptain_topology::{Constraint, Matches, SnapshotMismatch, Topology, Zone, ZoneMask};
use kube::ResourceExt;
use kube::core::{Expression, ParseExpressionError, Selector, SelectorExt};

use super::Target;
use crate::labels::LABEL_ZONE;
use crate::model::Eligibility;
use crate::model::pod::{completed, node_name};
use crate::scheduling::constraints::PodConstraints;
use crate::scheduling::{CHECKS_PER_YIELD, PoolView};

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
    fn zone(self) -> Option<&'a str> {
        match self {
            Self::Existing(Target::Ready(node)) => {
                node.labels().get(LABEL_ZONE).map(String::as_str)
            }
            Self::Existing(Target::InFlight(instance)) => {
                if let Some(zone) = instance.labels().get(LABEL_ZONE) {
                    return Some(zone);
                }
                instance.spec.requirements.iter().find_map(|r| {
                    (r.key == LABEL_ZONE
                        && matches!(r.operator, RequirementOperator::In)
                        && r.values.len() == 1)
                        .then(|| r.values[0].as_str())
                })
            }
            Self::Offering(pool, id) => Some(&pool.offering(id).1.zone),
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

/// Packing may change the machine or pool after zone assignment. Preserve
/// membership in every overlapping spread group that counted this placement.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(in crate::scheduling) struct Launch<'a> {
    pub(in crate::scheduling) zone: String,
    scopes: Vec<(Arc<PodConstraints<'a>>, bool)>,
}

impl Launch<'_> {
    pub(in crate::scheduling) fn compatible(&self, pool: PoolView<'_>, id: usize) -> bool {
        let host = Host::Offering(pool, id);
        self.scopes
            .iter()
            .all(|(scope, included)| host.included(scope) == *included)
    }

    pub(in crate::scheduling) fn constrained(&self) -> bool {
        !self.scopes.is_empty()
    }
}

#[derive(Default)]
pub(super) struct Domains<'a> {
    pub(super) topology: Topology<Predicate<'a>>,
    pub(super) zones: HashMap<String, Zone>,
    by_scope: HashMap<Arc<PodConstraints<'a>>, ZoneMask>,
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

impl<'a> Domains<'a> {
    pub(super) async fn rule<'h>(
        &mut self,
        pod: &'a Pod,
        spec: &'a PodSpec,
        rule: &TopologySpreadConstraint,
        hosts: impl Iterator<Item = Host<'h>>,
    ) -> Result<Option<Constraint>, SnapshotMismatch> {
        let (Some(namespace), Some(scope), Ok(selector)) = (
            pod.metadata.namespace.as_deref(),
            PodConstraints::for_spread(spec, rule),
            selector(pod, rule),
        ) else {
            return Ok(None);
        };
        let min_domains = rule.min_domains.unwrap_or(1);
        if rule.max_skew < 1 || min_domains < 1 {
            return Ok(None);
        }
        let (scope, domains) = if let Some((key, mask)) = self.by_scope.get_key_value(&scope) {
            (Arc::clone(key), mask)
        } else {
            let mask = self.eligible_zones(&scope, hosts).await?;
            let scope = Arc::new(scope);
            let mask: &ZoneMask = self.by_scope.entry(Arc::clone(&scope)).or_insert(mask);
            (scope, mask)
        };
        let hint = rule
            .label_selector
            .as_ref()
            .and_then(|s| s.match_labels.as_ref()?.first_key_value())
            .map(|(k, v)| (k.as_str(), v.as_str()));
        let group = self
            .topology
            .group(namespace, Predicate { selector, scope }, hint, domains)?;
        Ok(Some(Constraint {
            group,
            max_skew: rule.max_skew as usize,
            min_domains: min_domains as usize,
        }))
    }

    async fn eligible_zones<'h>(
        &mut self,
        scope: &PodConstraints<'_>,
        hosts: impl Iterator<Item = Host<'h>>,
    ) -> Result<ZoneMask, SnapshotMismatch> {
        let mut eligible = Vec::new();
        for (i, host) in hosts.enumerate() {
            if i > 0 && i.is_multiple_of(CHECKS_PER_YIELD) {
                tokio::task::yield_now().await;
            }
            let Some(name) = host.zone() else { continue };
            let known = self.zones.get(name).copied();
            if known.is_some_and(|zone| eligible.contains(&zone)) || !host.included(scope) {
                continue;
            }
            let zone = known.unwrap_or_else(|| {
                let zone = self.topology.zone(name);
                self.zones.insert(name.to_owned(), zone);
                zone
            });
            eligible.push(zone);
        }
        self.topology.mask(eligible)
    }

    pub(super) fn zone(&self, host: Host<'_>) -> Option<Zone> {
        self.zones.get(host.zone()?).copied()
    }

    pub(super) fn matching(&self, pod: &Pod, host: Option<Host<'_>>) -> Matches {
        self.select(pod, |scope| host.is_none_or(|h| h.included(scope)))
    }

    pub(super) fn launch(&self, pod: &Pod, pool: PoolView<'_>, id: usize) -> (Launch<'a>, Matches) {
        let mut scopes = Vec::new();
        let host = Host::Offering(pool, id);
        let matches = self.select(pod, |scope| {
            let included = host.included(scope);
            if !scope.includes_all() {
                scopes.push((Arc::clone(scope), included));
            }
            included
        });
        (
            Launch {
                zone: pool.offering(id).1.zone.clone(),
                scopes,
            },
            matches,
        )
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

    pub(super) async fn count<'p>(
        &mut self,
        pods: impl Iterator<Item = (&'p Pod, Option<&'p str>)>,
        nodes: &[Arc<Node>],
        instances: &[Arc<NodeInstance>],
    ) -> Result<(), SnapshotMismatch> {
        let nodes: HashMap<_, _> = nodes
            .iter()
            .filter_map(|n| Some((n.metadata.name.as_deref()?, Target::Ready(n))))
            .collect();
        let nominations: HashMap<_, _> = instances
            .iter()
            .filter_map(|ni| {
                let name = ni.metadata.name.as_deref()?;
                let node = ni
                    .status
                    .as_ref()
                    .and_then(|s| nodes.get(s.node_name.as_deref()?));
                Some((name, node.copied().unwrap_or(Target::InFlight(ni))))
            })
            .collect();
        for (pod, nomination) in pods {
            tokio::task::consume_budget().await;
            if completed(pod) || pod.metadata.deletion_timestamp.is_some() {
                continue;
            }
            let host = match node_name(pod) {
                Some(name) => nodes.get(name),
                None => nomination.and_then(|name| nominations.get(name)),
            };
            if let Some(host) = host.copied().map(Host::Existing)
                && let Some(zone) = self.zone(host)
            {
                let matches = self.matching(pod, Some(host));
                self.topology.record(zone, &matches)?;
            }
        }
        Ok(())
    }
}
