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

mod batch;
mod constraints;
pub(crate) mod requirements;

use k8s_openapi::api::core::v1::PodSpec;
use kaptain_api::v1alpha1::NodePool;

pub(crate) use self::batch::BatchMatches;
use crate::labels::LABEL_HOSTNAME;
use crate::providers::instance_type::{InstanceType, Offering};

/// AND takes the minimum, OR takes the maximum. A static match still needs a capacity check.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum Eligibility {
    Rejected,
    Deferred,
    Matched,
}

/// Borrow one pool's filtered snapshot. The order of the index pairs defines its offering IDs.
#[derive(Clone, Copy)]
pub(crate) struct PoolView<'a> {
    pub(crate) pool: &'a NodePool,
    pub(crate) types: &'a [InstanceType],
    pub(crate) indices: &'a [(usize, usize)],
}

impl<'a> PoolView<'a> {
    pub(crate) fn offerings(
        self,
    ) -> impl ExactSizeIterator<Item = (&'a InstanceType, &'a Offering)> {
        self.indices.iter().map(move |&(machine, offering)| {
            let instance = &self.types[machine];
            (instance, &instance.offerings[offering])
        })
    }
}

impl Eligibility {
    fn for_pod(self, spec: &PodSpec) -> Self {
        if self == Self::Matched && needs_cluster_state(spec) {
            Self::Deferred
        } else {
            self
        }
    }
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
