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

//! Normalize static constraints once for both cache lookup and candidate matching.

use k8s_openapi::api::core::v1::{NodeSelectorTerm, PodSpec, Taint};

use super::{Eligibility, PoolView, requirements};
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_HOSTNAME, LABEL_NODE_POOL, LABEL_ZONE};

#[derive(Eq, Hash, PartialEq)]
pub(super) struct PodConstraints<'a> {
    selector: Vec<(&'a str, &'a str)>,
    required: Option<Vec<Term<'a>>>,
    tolerations: Vec<Toleration<'a>>,
}

#[derive(Eq, Hash, Ord, PartialEq, PartialOrd)]
struct Term<'a> {
    deferred: bool,
    expressions: Vec<(&'a str, &'a str, Vec<&'a str>)>,
}

#[derive(Eq, Hash, Ord, PartialEq, PartialOrd)]
struct Toleration<'a> {
    key: &'a str,
    effect: &'a str,
    /// Exists accepts any value. Equal can explicitly require an empty value.
    value: Option<&'a str>,
}

impl<'a> PodConstraints<'a> {
    pub(super) fn new(spec: &'a PodSpec) -> Self {
        // nodeSelector is already ordered by key. Check hostname on the original pod.
        let selector = spec
            .node_selector
            .iter()
            .flatten()
            .filter(|(k, _)| k.as_str() != LABEL_HOSTNAME)
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let required = spec
            .affinity
            .as_ref()
            .and_then(|a| a.node_affinity.as_ref())
            .and_then(|a| {
                a.required_during_scheduling_ignored_during_execution
                    .as_ref()
            })
            .map(|selector| {
                sorted_unique(
                    selector
                        .node_selector_terms
                        .iter()
                        .filter_map(Term::from_selector),
                )
            });
        let tolerations = sorted_unique(spec.tolerations.iter().flatten().filter_map(|t| {
            let effect = t.effect.as_deref().unwrap_or_default();
            if !matches!(effect, "" | "NoSchedule" | "NoExecute") {
                return None;
            }
            let value = match t.operator.as_deref().unwrap_or_default() {
                "" | "Equal" => Some(t.value.as_deref().unwrap_or_default()),
                "Exists" => None,
                _ => return None,
            };
            Some(Toleration {
                key: t.key.as_deref().unwrap_or_default(),
                effect,
                value,
            })
        }));
        Self {
            selector,
            required,
            tolerations,
        }
    }

    pub(super) fn unrestricted(&self) -> bool {
        self.selector.is_empty() && self.required.is_none()
    }

    /// Reject the entire pool before iterating any offerings if a hard taint is not tolerated.
    pub(super) fn scan(
        &self,
        view: PoolView<'_>,
    ) -> Option<impl Iterator<Item = (usize, Eligibility)>> {
        let node = view.pool.spec.node.as_ref();
        if node.is_some_and(|n| n.taints.iter().any(|t| !self.tolerates(t))) {
            return None;
        }
        let offerings = view.offerings();
        Some(offerings.enumerate().map(move |(id, (machine, offering))| {
            let label = |key: &str| match key {
                LABEL_NODE_POOL => view.pool.metadata.name.as_deref(),
                LABEL_ZONE => Some(offering.zone.as_str()),
                LABEL_CAPACITY_TYPE => Some(offering.capacity_type.as_str()),
                _ => machine
                    .labels
                    .get(key)
                    .or_else(|| node?.labels.get(key))
                    .map(String::as_str),
            };
            (id, self.evaluate(label))
        }))
    }

    fn tolerates(&self, taint: &Taint) -> bool {
        if !matches!(taint.effect.as_str(), "NoSchedule" | "NoExecute") {
            return true;
        }
        self.tolerations.iter().any(|t| {
            if !t.effect.is_empty() && t.effect != taint.effect {
                return false;
            }
            match t.value {
                None => t.key.is_empty() || t.key == taint.key,
                Some(value) => {
                    t.key == taint.key && value == taint.value.as_deref().unwrap_or_default()
                }
            }
        })
    }

    fn evaluate<'b>(&self, label: impl Fn(&str) -> Option<&'b str>) -> Eligibility {
        if self
            .selector
            .iter()
            .any(|&(key, value)| label(key) != Some(value))
        {
            return Eligibility::Rejected;
        }
        let Some(terms) = &self.required else {
            return Eligibility::Matched;
        };
        let mut best = Eligibility::Rejected;
        for term in terms {
            if !term
                .expressions
                .iter()
                .all(|(key, op, values)| requirements::matches(op, values, label(key)))
            {
                continue;
            }
            if term.deferred {
                best = Eligibility::Deferred;
            } else {
                return Eligibility::Matched;
            }
        }
        best
    }

    pub(super) fn heap_bytes(&self) -> usize {
        fn bytes<T>(items: &Vec<T>) -> usize {
            items.capacity() * size_of::<T>()
        }
        let mut total = bytes(&self.selector) + bytes(&self.tolerations);
        if let Some(terms) = &self.required {
            total += bytes(terms);
            for term in terms {
                total += bytes(&term.expressions);
                for (_, _, values) in &term.expressions {
                    total += bytes(values);
                }
            }
        }
        total
    }
}

impl<'a> Term<'a> {
    fn from_selector(term: &'a NodeSelectorTerm) -> Option<Self> {
        // Keep unknowns on their own OR branch. Their actual values are rechecked per pod.
        let mut deferred = term
            .match_fields
            .as_ref()
            .is_some_and(|fields| !fields.is_empty());
        let expressions = sorted_unique(term.match_expressions.iter().flatten().filter_map(|r| {
            if r.key == LABEL_HOSTNAME {
                deferred = true;
                return None;
            }
            let values = r.values.iter().flatten().map(String::as_str);
            let values = match r.operator.as_str() {
                "In" | "NotIn" => sorted_unique(values),
                _ => values.collect(),
            };
            Some((r.key.as_str(), r.operator.as_str(), values))
        }));
        // An empty term cannot match. A term containing only unknowns is still viable.
        (deferred || !expressions.is_empty()).then_some(Self {
            deferred,
            expressions,
        })
    }
}

fn sorted_unique<T: Ord>(items: impl Iterator<Item = T>) -> Vec<T> {
    let mut values: Vec<_> = items.collect();
    values.sort_unstable();
    values.dedup();
    values
}
