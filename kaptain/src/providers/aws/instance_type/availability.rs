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

//! Regional EC2 shortages. Only a change in membership invalidates scheduler candidates.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::{AWSProvider, InstanceTypeCatalog};
use crate::model::instance_type::CapacityType;

const SHORTAGE_TTL: Duration = Duration::from_hours(6);

type ZonalShortages = HashMap<(String, CapacityType), Instant>;

#[derive(Clone, Default)]
pub(super) struct UnavailableOfferings {
    by_type: Arc<HashMap<String, ZonalShortages>>,
    next_expiry: Option<Instant>,
    pub(super) revision: u64,
}

impl UnavailableOfferings {
    fn due(&self, now: Instant) -> bool {
        self.next_expiry.is_some_and(|expiry| expiry <= now)
    }

    fn expire(&mut self, now: Instant) {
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
}

impl InstanceTypeCatalog {
    pub(in crate::providers::aws) fn is_unavailable(
        &self,
        machine: &str,
        zone: &str,
        capacity: CapacityType,
    ) -> bool {
        self.unavailable
            .by_type
            .get(machine)
            .is_some_and(|zones| zones.contains_key(&(zone.into(), capacity)))
    }
}

impl AWSProvider {
    pub(in crate::providers::aws) async fn instance_types(&self) -> Option<InstanceTypeCatalog> {
        let catalog = self.instance_types.read().await;
        if catalog.types.is_empty() {
            return None;
        }
        if !catalog.unavailable.due(Instant::now()) {
            return Some(catalog.clone());
        }
        drop(catalog);
        let mut catalog = self.instance_types.write().await;
        catalog.unavailable.expire(Instant::now());
        Some(catalog.clone())
    }

    pub(in crate::providers::aws) async fn record_shortages(
        &self,
        capacity: CapacityType,
        offerings: Vec<(String, String)>,
    ) {
        if offerings.is_empty() {
            return;
        }
        let mut catalog = self.instance_types.write().await;
        let cache = &mut catalog.unavailable;
        let expires_at = Instant::now() + SHORTAGE_TTL;
        cache.next_expiry.get_or_insert(expires_at);
        let types = Arc::make_mut(&mut cache.by_type);
        for (machine, zone) in offerings {
            let zones = types.entry(machine).or_default();
            if zones.insert((zone, capacity), expires_at).is_none() {
                cache.revision += 1;
            }
        }
    }
}
