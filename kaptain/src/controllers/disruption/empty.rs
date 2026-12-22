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

//! Reclaim nodes with no bound workloads or pending scheduling demand.

use std::time::Duration;

use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::NodePool;
use kaptain_api::v1alpha1::node_pool::DisruptionReason;

use super::{Candidate, Strategy, duration, elapsed};

pub(super) struct Empty {
    delay: Duration,
}

impl Strategy for Empty {
    const REASON: DisruptionReason = DisruptionReason::Empty;

    fn for_pool(pool: &NodePool) -> Option<Self> {
        let spec = &pool.spec;
        if spec.coordinated_disruption || !duration(&spec.reuse_ttl)?.is_zero() {
            return None;
        }
        Some(Self {
            delay: duration(&spec.consolidate_after)?,
        })
    }

    fn should_disrupt(&self, candidate: &Candidate<'_>, now: Timestamp) -> bool {
        !candidate.busy && elapsed(candidate.last_activity, now, self.delay)
    }
}
