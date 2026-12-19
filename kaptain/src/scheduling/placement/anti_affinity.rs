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

use std::collections::{BTreeMap, HashMap, HashSet};

use k8s_openapi::api::core::v1::{Node, Pod, PodAffinityTerm};
use kube::ResourceExt;
use kube::core::{Expression, ParseExpressionError, Selector, SelectorExt};

use crate::scheduling::Eligibility;

#[derive(Default)]
pub(crate) struct AntiAffinity {
    label_keys: HashSet<String>,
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

struct Rule {
    selector: Result<Selector, ParseExpressionError>,
    namespaces: Vec<String>,
    other_namespaces: Eligibility,
}

impl AntiAffinity {
    pub(crate) fn record(&mut self, owner: &Pod, node: &Node, terms: &[PodAffinityTerm]) {
        for term in terms {
            let Some(value) = node.labels().get(&term.topology_key) else {
                continue;
            };
            let Some(labels) = &term.label_selector else {
                continue; // A null labelSelector selects no pods.
            };
            let mut selector = Selector::try_from(labels.clone());
            if let Ok(selector) = &mut selector {
                if let Some(keys) = &labels.match_labels {
                    self.label_keys.extend(keys.keys().cloned());
                }
                for expr in labels.match_expressions.iter().flatten() {
                    self.label_keys.insert(expr.key.clone());
                }
                for key in term.match_label_keys.iter().flatten() {
                    if let Some(value) = owner.labels().get(key) {
                        self.label_keys.insert(key.clone());
                        selector.extend(Expression::Equal(key.clone(), value.clone()));
                    }
                }
                for key in term.mismatch_label_keys.iter().flatten() {
                    if let Some(value) = owner.labels().get(key) {
                        self.label_keys.insert(key.clone());
                        selector.extend(Expression::NotEqual(key.clone(), value.clone()));
                    }
                }
            }
            let mut namespaces = term.namespaces.clone().unwrap_or_default();
            if namespaces.is_empty() && term.namespace_selector.is_none() {
                namespaces.extend(owner.namespace());
            }
            // A nonempty namespace selector needs namespace labels outside this snapshot.
            let other_namespaces = match &term.namespace_selector {
                None => Eligibility::Matched,
                Some(ns) if Selector::try_from(ns.clone()).is_ok_and(|s| s.selects_all()) => {
                    Eligibility::Rejected
                }
                Some(_) => Eligibility::Deferred,
            };
            let domains = self.domains.entry(term.topology_key.clone()).or_default();
            domains.entry(value.clone()).or_default().push(Rule {
                selector,
                namespaces,
                other_namespaces,
            });
        }
    }

    pub(in crate::scheduling) fn is_empty(&self) -> bool {
        self.domains.is_empty()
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

    pub(super) fn check(
        &self,
        pod: &Pod,
        labels: &BTreeMap<String, String>,
        launching: bool,
    ) -> Eligibility {
        self.evaluate(pod, |key| labels.get(key).map(String::as_str), launching)
    }

    pub(in crate::scheduling) fn evaluate<'a>(
        &self,
        pod: &Pod,
        label: impl Fn(&str) -> Option<&'a str>,
        launching: bool,
    ) -> Eligibility {
        let mut state = Eligibility::Matched;
        for (key, domains) in &self.domains {
            if let Some(value) = label(key) {
                for rule in domains.get(value).into_iter().flatten() {
                    state = state.min(rule.check(pod));
                }
            } else if launching
                && domains
                    .values()
                    .flatten()
                    .any(|r| r.check(pod) != Eligibility::Matched)
            {
                // The provider has not confirmed the instance's topology yet.
                state = state.min(Eligibility::Deferred);
            }
        }
        state
    }
}

impl Rule {
    fn check(&self, pod: &Pod) -> Eligibility {
        let Ok(selector) = &self.selector else {
            return Eligibility::Deferred;
        };
        if !selector.matches(pod.labels()) {
            return Eligibility::Matched;
        }
        let namespace = pod.metadata.namespace.as_ref();
        if namespace.is_some_and(|ns| self.namespaces.contains(ns)) {
            return Eligibility::Rejected;
        }
        self.other_namespaces
    }
}
