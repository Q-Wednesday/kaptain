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

//! Temporarily unavailable offerings shared across cloud providers.
//!
//! Only a change in membership invalidates cached scheduler candidates.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use crate::model::instance_type::CapacityType;

const SHORTAGE_TTL: Duration = Duration::from_hours(6);

type ZonalShortages = HashMap<(String, CapacityType), Instant>;

#[derive(Clone, Default)]
pub(crate) struct UnavailableOfferings {
    by_type: Arc<HashMap<String, ZonalShortages>>,
    next_expiry: Option<Instant>,
    revision: u64,
}

impl UnavailableOfferings {
    pub(crate) fn revision(&self) -> u64 {
        self.revision
    }

    pub(crate) fn contains(&self, machine: &str, zone: &str, capacity: CapacityType) -> bool {
        self.by_type
            .get(machine)
            .is_some_and(|zones| zones.contains_key(&(zone.into(), capacity)))
    }

    fn due(&self, now: Instant) -> bool {
        self.next_expiry.is_some_and(|expiry| expiry <= now)
    }

    pub(crate) fn is_due(&self) -> bool {
        self.due(Instant::now())
    }

    pub(crate) fn expire(&mut self) {
        let now = Instant::now();
        // Another reader may have expired the entries while we waited for the write lock.
        if !self.due(now) {
            return;
        }
        let mut changed = false;
        let types = Arc::make_mut(&mut self.by_type);
        types.retain(|_, zones| {
            let previous = zones.len();
            zones.retain(|_, expiry| *expiry > now);
            changed |= zones.len() != previous;
            !zones.is_empty()
        });
        self.next_expiry = types
            .values()
            .flat_map(|zones| zones.values())
            .copied()
            .min();
        self.revision += u64::from(changed);
    }

    pub(crate) fn record(
        &mut self,
        capacity: CapacityType,
        offerings: impl IntoIterator<Item = (String, String)>,
    ) {
        let mut offerings = offerings.into_iter().peekable();
        if offerings.peek().is_none() {
            return;
        }
        let expires_at = Instant::now() + SHORTAGE_TTL;
        self.next_expiry.get_or_insert(expires_at);
        let types = Arc::make_mut(&mut self.by_type);
        for (machine, zone) in offerings {
            let zones = types.entry(machine).or_default();
            if zones.insert((zone, capacity), expires_at).is_none() {
                self.revision += 1;
            }
        }
    }
}

#[cfg(test)]
mod tests;
