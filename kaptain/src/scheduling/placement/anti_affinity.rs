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

//! Required anti-affinity on resident pods also constrains incoming pods.

use std::collections::{HashMap, HashSet};

use k8s_openapi::api::core::v1::{Pod, PodAffinityTerm};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::LabelSelector;
use kaptain_api::core::v1alpha1::NodeInstance;
use kaptain_topology::ALL_NAMESPACES;
use kube::ResourceExt;
use kube::core::{Expression, ParseExpressionError, Selector, SelectorExt};

use super::{PodHosts, Target};
use crate::model::Eligibility;
use crate::scheduling::required_anti_affinity;

#[derive(Default)]
pub(crate) struct AntiAffinity {
    label_keys: HashSet<String>,
    unresolved: Vec<Rule>,
    // topology key -> domain value -> resident pod rules
    domains: HashMap<String, HashMap<String, Vec<Rule>>>,
}

#[derive(Clone, Default, Eq, Hash, PartialEq)]
pub(in crate::scheduling) struct PodScope<'a> {
    namespace: Option<&'a str>,
    labels: Vec<(&'a str, &'a str)>,
}

impl PodScope<'_> {
    pub(in crate::scheduling) fn heap_bytes(&self) -> usize {
        self.labels.capacity() * size_of::<(&str, &str)>()
    }
}

pub(super) struct Rule {
    selector: Option<Selector>,
    namespaces: Vec<String>,
    // Explicit names still apply when namespace labels are unavailable.
    unresolved: bool,
}

impl AntiAffinity {
    pub(crate) fn record(
        &mut self,
        owner: &Pod,
        hosts: &PodHosts<'_>,
        nomination: Option<&NodeInstance>,
    ) {
        let Some(spec) = &owner.spec else { return };
        let terms = required_anti_affinity(spec);
        if terms.is_empty() {
            return;
        }
        let Some(host) = hosts.get(owner, nomination) else {
            return;
        };
        for term in terms {
            let Some(labels) = &term.label_selector else {
                continue;
            };
            let rules = match host.label(&term.topology_key) {
                Some(value) => {
                    let domains = self.domains.entry(term.topology_key.clone()).or_default();
                    domains.entry(value.into_owned()).or_default()
                }
                None if matches!(host, Target::InFlight(..)) => &mut self.unresolved,
                None => continue,
            };
            if let Some(map) = &labels.match_labels {
                self.label_keys.extend(map.keys().cloned());
            }
            for expr in labels.match_expressions.iter().flatten() {
                self.label_keys.insert(expr.key.clone());
            }
            for keys in [&term.match_label_keys, &term.mismatch_label_keys] {
                self.label_keys
                    .extend(label_values(owner, keys.as_deref()).map(|(k, _)| k.clone()));
            }
            rules.push(Rule::new(owner, term, labels));
        }
    }

    pub(in crate::scheduling) fn is_empty(&self) -> bool {
        self.domains.is_empty() && self.unresolved.is_empty()
    }

    // Only labels read by resident selectors can change placement for the same demand.
    pub(in crate::scheduling) fn scope<'a>(&self, pod: &'a Pod) -> PodScope<'a> {
        if self.is_empty() {
            return PodScope::default();
        }
        let labels = pod
            .labels()
            .iter()
            .filter(|(key, _)| self.label_keys.contains(*key))
            .map(|(key, value)| (key.as_str(), value.as_str()))
            .collect();
        PodScope {
            namespace: pod.metadata.namespace.as_deref(),
            labels,
        }
    }

    pub(super) fn check(&self, pod: &Pod, host: Target<'_>) -> Eligibility {
        self.evaluate(
            pod,
            |key| host.label(key),
            matches!(host.registered(), Target::InFlight(..)),
        )
    }

    pub(in crate::scheduling) fn evaluate<V: AsRef<str>>(
        &self,
        pod: &Pod,
        label: impl Fn(&str) -> Option<V>,
        launching: bool,
    ) -> Eligibility {
        let uncertain = |rule: &Rule| rule.check(pod) != Eligibility::Matched;
        let mut state = Eligibility::Matched;
        for (key, domains) in &self.domains {
            if let Some(value) = label(key) {
                for rule in domains.get(value.as_ref()).into_iter().flatten() {
                    state = state.min(rule.check(pod));
                    if state == Eligibility::Rejected {
                        return state;
                    }
                }
            } else if launching && domains.values().flatten().any(uncertain) {
                // A launch may still acquire a conflicting label.
                state = Eligibility::Deferred;
            }
        }
        if self.unresolved.iter().any(uncertain) {
            return Eligibility::Deferred;
        }
        state
    }
}

// Only keys present on the rule owner participate in matching and the cache key.
pub(super) fn label_values<'a>(
    owner: &'a Pod,
    keys: Option<&'a [String]>,
) -> impl Iterator<Item = (&'a String, &'a String)> {
    keys.into_iter()
        .flatten()
        .filter_map(|key| owner.labels().get_key_value(key))
}

pub(super) fn selector(
    owner: &Pod,
    labels: &LabelSelector,
    match_keys: Option<&[String]>,
    mismatch_keys: Option<&[String]>,
) -> Result<Selector, ParseExpressionError> {
    let mut selector = Selector::try_from(labels.clone())?;
    selector.extend(
        label_values(owner, match_keys).map(|(k, v)| Expression::Equal(k.clone(), v.clone())),
    );
    selector.extend(
        label_values(owner, mismatch_keys).map(|(k, v)| Expression::NotEqual(k.clone(), v.clone())),
    );
    Ok(selector)
}

impl Rule {
    pub(super) fn new(owner: &Pod, term: &PodAffinityTerm, labels: &LabelSelector) -> Self {
        let selector = selector(
            owner,
            labels,
            term.match_label_keys.as_deref(),
            term.mismatch_label_keys.as_deref(),
        )
        .ok();
        let mut namespaces = term.namespaces.clone().unwrap_or_default();
        if namespaces.is_empty() && term.namespace_selector.is_none() {
            namespaces.extend(owner.namespace());
        }
        let unresolved = match &term.namespace_selector {
            None => false,
            Some(ns) if Selector::try_from(ns.clone()).is_ok_and(|s| s.selects_all()) => {
                namespaces = vec![ALL_NAMESPACES.into()];
                false
            }
            Some(_) => true,
        };
        Self {
            selector,
            namespaces,
            unresolved,
        }
    }

    pub(super) fn resolve(self) -> Option<(Selector, Vec<String>)> {
        (!self.unresolved && !self.namespaces.is_empty())
            .then_some((self.selector?, self.namespaces))
    }

    fn check(&self, pod: &Pod) -> Eligibility {
        let Some(selector) = &self.selector else {
            return Eligibility::Deferred;
        };
        if !selector.matches(pod.labels()) {
            return Eligibility::Matched;
        }
        let namespace = pod.metadata.namespace.as_ref();
        if self
            .namespaces
            .iter()
            .any(|ns| ns == ALL_NAMESPACES || Some(ns) == namespace)
        {
            Eligibility::Rejected
        } else if self.unresolved {
            Eligibility::Deferred
        } else {
            Eligibility::Matched
        }
    }
}
