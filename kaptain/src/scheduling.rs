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

//! Evaluate hard pod constraints against a snapshot of new-node offerings.

pub(crate) mod requirements;

use k8s_openapi::api::core::v1::{NodeSelector, NodeSelectorTerm, PodSpec, Taint, Toleration};
use kaptain_api::v1alpha1::NodePool;

use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_HOSTNAME, LABEL_NODE_POOL, LABEL_ZONE};
use crate::providers::instance_type::{InstanceType, Offering};

/// AND takes the minimum, OR takes the maximum. A static match still needs a capacity check.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum Eligibility {
    Rejected,
    Deferred,
    Matched,
}

pub(crate) struct PodConstraints<'a> {
    spec: &'a PodSpec,
    required: Option<&'a NodeSelector>,
    pub(crate) best_possible: Eligibility,
}

impl<'a> PodConstraints<'a> {
    pub(crate) fn new(spec: &'a PodSpec) -> Self {
        let required = spec
            .affinity
            .as_ref()
            .and_then(|a| a.node_affinity.as_ref())
            .and_then(|n| {
                n.required_during_scheduling_ignored_during_execution
                    .as_ref()
            });
        let best_possible = if needs_cluster_state(spec) {
            Eligibility::Deferred
        } else {
            Eligibility::Matched
        };
        Self {
            spec,
            required,
            best_possible,
        }
    }

    /// IDs are offsets into this pool's offering snapshot. An untolerated taint rejects the pool.
    pub(crate) fn scan<'b>(
        &'b self,
        pool: &'b NodePool,
        offerings: impl Iterator<Item = (&'b InstanceType, &'b Offering)> + 'b,
    ) -> impl Iterator<Item = (usize, Eligibility)> + 'b {
        let node = pool.spec.node.as_ref();
        let tolerations = self.spec.tolerations.as_deref().unwrap_or_default();
        let allowed = node.is_none_or(|n| n.taints.iter().all(|t| tolerates(tolerations, t)));
        allowed
            .then_some(offerings)
            .into_iter()
            .flatten()
            .enumerate()
            .map(move |(id, (machine, offering))| {
                let label = |key: &str| match key {
                    LABEL_NODE_POOL => pool.metadata.name.as_deref(),
                    LABEL_ZONE => Some(offering.zone.as_str()),
                    LABEL_CAPACITY_TYPE => Some(offering.capacity_type.as_str()),
                    _ => machine
                        .labels
                        .get(key)
                        .or_else(|| node?.labels.get(key))
                        .map(String::as_str),
                };
                (id, self.evaluate(&label))
            })
    }

    fn evaluate<'b>(&self, label: &impl Fn(&str) -> Option<&'b str>) -> Eligibility {
        if let Some(selector) = &self.spec.node_selector {
            for (key, expected) in selector {
                if key != LABEL_HOSTNAME && label(key) != Some(expected.as_str()) {
                    return Eligibility::Rejected;
                }
            }
        }
        let Some(required) = self.required else {
            return self.best_possible;
        };
        let mut best = Eligibility::Rejected;
        for term in &required.node_selector_terms {
            best = best.max(match_term(term, label));
            if best >= self.best_possible {
                return self.best_possible;
            }
        }
        best
    }
}

fn match_term<'a>(
    term: &NodeSelectorTerm,
    label: &impl Fn(&str) -> Option<&'a str>,
) -> Eligibility {
    let expressions = term.match_expressions.as_deref().unwrap_or_default();
    let fields = term.match_fields.as_deref().unwrap_or_default();
    if expressions.is_empty() && fields.is_empty() {
        return Eligibility::Rejected;
    }
    // The name and hostname of a future node are unknown until registration.
    let mut deferred = !fields.is_empty();
    for req in expressions {
        if req.key == LABEL_HOSTNAME {
            deferred = true;
        } else if !requirements::matches(req, label(&req.key)) {
            return Eligibility::Rejected;
        }
    }
    if deferred {
        Eligibility::Deferred
    } else {
        Eligibility::Matched
    }
}

fn tolerates(tolerations: &[Toleration], taint: &Taint) -> bool {
    if !matches!(taint.effect.as_str(), "NoSchedule" | "NoExecute") {
        return true;
    }
    tolerations.iter().any(|t| {
        let effect = t.effect.as_deref().unwrap_or_default();
        if !effect.is_empty() && effect != taint.effect {
            return false;
        }
        let key = t.key.as_deref().unwrap_or_default();
        match t.operator.as_deref().unwrap_or_default() {
            "Exists" => key.is_empty() || key == taint.key,
            "" | "Equal" => {
                key == taint.key
                    && t.value.as_deref().unwrap_or_default()
                        == taint.value.as_deref().unwrap_or_default()
            }
            _ => false,
        }
    })
}

fn needs_cluster_state(spec: &PodSpec) -> bool {
    let affinity = spec.affinity.as_ref();
    let required = affinity
        .and_then(|a| a.pod_affinity.as_ref())
        .and_then(|a| {
            a.required_during_scheduling_ignored_during_execution
                .as_ref()
        });
    let anti = affinity
        .and_then(|a| a.pod_anti_affinity.as_ref())
        .and_then(|a| {
            a.required_during_scheduling_ignored_during_execution
                .as_ref()
        });
    spec.node_selector
        .as_ref()
        .is_some_and(|s| s.contains_key(LABEL_HOSTNAME))
        || required.is_some_and(|terms| !terms.is_empty())
        || anti.is_some_and(|terms| !terms.is_empty())
        || spec
            .topology_spread_constraints
            .iter()
            .flatten()
            .any(|t| t.when_unsatisfiable == "DoNotSchedule")
        || spec
            .volumes
            .iter()
            .flatten()
            .any(|v| v.persistent_volume_claim.is_some() || v.ephemeral.is_some())
        || spec
            .resource_claims
            .as_ref()
            .is_some_and(|claims| !claims.is_empty())
}

#[cfg(test)]
mod tests;
