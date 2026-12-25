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

//! Check workload requests against each offering after reserving its DaemonSets.

use bit_set::BitSet;

use super::{CHECKS_PER_YIELD, Eligibility, PoolView, Requests};
use crate::model::resources::check_fit;

pub(in crate::scheduling) fn offering_fit(
    pool: PoolView<'_>,
    id: usize,
    requests: &Requests<'_>,
) -> Eligibility {
    let available = &pool.types[pool.indices[id].0].allocatable;
    let (reserved, state) = match pool.overhead.and_then(|o| o.get(id)) {
        Some((reserved, state)) => (Some(reserved), state),
        None => (None, Eligibility::Matched),
    };
    state.min(check_fit(available, reserved, requests.iter()))
}

/// IDs are local to a pool. Deferred IDs are a subset of the possible IDs.
pub(super) struct Fit {
    pub(super) possible: BitSet,
    pub(super) deferred: BitSet,
}

impl Fit {
    pub(super) async fn for_pool(pool: PoolView<'_>, requests: &Requests<'_>) -> Self {
        let mut possible = BitSet::with_capacity(pool.indices.len());
        let mut deferred = BitSet::new();
        // Zones of one machine may run different DaemonSets. Reuse only identical fits.
        let mut previous = None;
        let mut state = Eligibility::Rejected;
        for (id, &(machine, _)) in pool.indices.iter().enumerate() {
            if id > 0 && id.is_multiple_of(CHECKS_PER_YIELD) {
                tokio::task::yield_now().await;
            }
            let key = (machine, pool.overhead.and_then(|o| o.profile(id)));
            if previous != Some(key) {
                state = offering_fit(pool, id, requests);
                previous = Some(key);
            }
            if state != Eligibility::Rejected {
                possible.insert(id);
            }
            if state == Eligibility::Deferred {
                deferred.insert(id);
            }
        }
        Self { possible, deferred }
    }

    pub(super) fn heap_bytes(&self) -> usize {
        (self.possible.capacity() + self.deferred.capacity()) / u8::BITS as usize
    }
}
