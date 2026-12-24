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

//! Select one drifted node per scan across eligible pools.

use std::sync::Arc;

use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use kaptain_api::v1alpha1::NodePool;
use kube::{Api, Client};

use super::candidate::ByPool;
use super::drifted::Drifted;
use super::workload::EvictionLimits;
use super::{Candidate, Snapshot, Strategy, budget};

pub(super) struct Rotation {
    cursor: String,
    budgets: Api<PodDisruptionBudget>,
}

impl Rotation {
    pub(super) fn new(client: Client) -> Self {
        Self {
            cursor: String::new(),
            budgets: Api::all(client),
        }
    }

    pub(super) async fn next<'a>(
        &mut self,
        pools: &'a [Arc<NodePool>],
        snapshot: &Snapshot<'_>,
        mut candidates: ByPool<'a>,
    ) -> Result<Option<Candidate<'a>>, kube::Error> {
        let mut eligible = Vec::new();
        for pool in pools {
            if let Some(name) = pool.metadata.name.as_deref()
                && let Some(nodes) = candidates.remove(name)
                && budget::available(pool, Drifted::REASON, snapshot)
            {
                eligible.extend(nodes.into_iter().map(|node| (pool.as_ref(), node)));
            }
        }
        if eligible.iter().any(|(_, c)| c.busy) {
            let limits = EvictionLimits::load(&self.budgets).await?;
            limits.filter_candidates(&mut eligible, snapshot.pods);
        }
        // Rotate across all eligible nodes, even when the candidate set stays unchanged.
        let next = eligible
            .into_iter()
            .min_by_key(|(_, c)| (c.id <= self.cursor.as_str(), c.id));
        let Some((_, candidate)) = next else {
            return Ok(None);
        };
        self.cursor = candidate.id.into();
        Ok(Some(candidate))
    }
}

#[cfg(test)]
mod tests;
