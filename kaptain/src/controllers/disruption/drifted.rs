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

//! Select drifted instances in Ready pools.

use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::NodePool;
use kaptain_api::v1alpha1::node_pool::DisruptionReason;

use super::{Candidate, Strategy};
use crate::controllers::conditions::{READY, STATUS_TRUE, condition_status, has_condition};
use crate::providers::drift::DRIFTED;

pub(super) struct Drifted;

impl Strategy for Drifted {
    const REASON: DisruptionReason = DisruptionReason::Drifted;

    fn for_pool(pool: &NodePool) -> Option<Self> {
        let status = pool.status.as_ref()?;
        (condition_status(&status.conditions, READY, pool.metadata.generation) == STATUS_TRUE)
            .then_some(Self)
    }

    fn should_disrupt(&self, candidate: &Candidate<'_>, _: Timestamp) -> bool {
        has_condition(candidate.ni, DRIFTED)
    }
}
