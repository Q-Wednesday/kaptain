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

//! Effective Pod requests and the offerings that can fit them on an empty node.

use std::collections::BTreeMap;

use bigdecimal::{BigDecimal, RoundingMode, ToPrimitive};
use bit_set::BitSet;
use k8s_openapi::api::core::v1::{Container, PodSpec};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_quantity::Quantity as Amount;
use thiserror::Error;

use super::{CHECKS_PER_YIELD, Eligibility, PoolView};
use crate::providers::instance_type::{
    Allocatable, RESOURCE_CPU, RESOURCE_EPHEMERAL_STORAGE, RESOURCE_MEMORY, RESOURCE_PODS,
    ResourceList,
};

const RESTART_ALWAYS: &str = "Always";
const HUGE_PAGES_PREFIX: &str = "hugepages-";

type Totals<'a> = BTreeMap<&'a str, Amount>;

#[derive(Debug, Error)]
pub(crate) enum ResourceError {
    #[error("invalid {resource} request: {source}")]
    InvalidQuantity {
        resource: String,
        source: k8s_quantity::QuantityParseError,
    },
    #[error("negative {0} request")]
    Negative(String),
    #[error("{0} request exceeds the scheduler's numeric range")]
    Overflow(String),
}

/// Sorted, nonzero requests in the same units as Allocatable.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct ResourceRequests<K>(Vec<(K, i64)>);

pub(crate) type Requests<'a> = ResourceRequests<&'a str>;

impl<K: AsRef<str>> ResourceRequests<K> {
    pub(crate) fn subtract_from(&self, free: &mut Allocatable) {
        for (key, request) in &self.0 {
            if let Some(units) = free.get_mut(key.as_ref()) {
                *units = units.saturating_sub(*request).max(0);
            }
        }
    }
}

impl<'a> Requests<'a> {
    pub(crate) fn from_list(requests: &'a ResourceList) -> Result<Self, ResourceError> {
        let mut values = Vec::with_capacity(requests.len());
        for (key, quantity) in requests {
            let value = units(key, quantity)?;
            if value > 0 {
                values.push((key.as_str(), value));
            }
        }
        Ok(Self(values))
    }

    pub(crate) fn from_pod(spec: &'a PodSpec) -> Result<Self, ResourceError> {
        // Restartable init containers stay alive for later init stages and application containers.
        let mut running = Totals::new();
        let mut peak = Totals::new();
        for init in spec.init_containers.iter().flatten() {
            if init.restart_policy.as_deref() == Some(RESTART_ALWAYS) {
                add_container(&mut running, init)?;
            } else {
                let mut stage = running.clone();
                add_container(&mut stage, init)?;
                take_max(&mut peak, stage);
            }
        }
        for container in &spec.containers {
            add_container(&mut running, container)?;
        }
        take_max(&mut running, peak);

        // Pod-level requests replace container totals per supported resource, before overhead.
        if let Some(requests) = spec.resources.as_ref().and_then(|r| r.requests.as_ref()) {
            for (key, value) in requests {
                if matches!(key.as_str(), RESOURCE_CPU | RESOURCE_MEMORY)
                    || key.starts_with(HUGE_PAGES_PREFIX)
                {
                    running.insert(key, parse(key, value)?);
                }
            }
        }
        for (key, value) in spec.overhead.iter().flatten() {
            add(&mut running, key, value)?;
        }
        running.insert(RESOURCE_PODS, Amount::from(1));
        let mut values = Vec::with_capacity(running.len());
        for (key, amount) in running {
            // Round once after aggregation, as for kube-scheduler's MilliValue and Value.
            let units = scheduler_units(key, amount)?;
            if units > 0 {
                values.push((key, units));
            }
        }
        Ok(Self(values))
    }

    pub(super) fn heap_bytes(&self) -> usize {
        self.0.capacity() * size_of::<(&str, i64)>()
    }

    pub(crate) fn into_owned(self) -> ResourceRequests<String> {
        ResourceRequests(
            self.0
                .into_iter()
                .map(|(key, value)| (key.to_owned(), value))
                .collect(),
        )
    }

    pub(super) fn combined(&self, other: &Self) -> Option<Self> {
        let mut sum: BTreeMap<_, _> = self.0.iter().copied().collect();
        for &(key, value) in &other.0 {
            let amount = sum.entry(key).or_default();
            *amount = amount.checked_add(value)?;
        }
        Some(Self(sum.into_iter().collect()))
    }

    pub(super) fn add_to(&self, reserved: &mut Allocatable) {
        for &(key, request) in &self.0 {
            let units = reserved.entry(key.into()).or_default();
            *units = units.saturating_add(request);
        }
    }

    pub(super) fn fits_free(&self, free: &Allocatable) -> bool {
        check_fit(free, None, self.0.iter().copied()) == Eligibility::Matched
    }

    pub(super) fn fits(&self, pool: PoolView<'_>, id: usize) -> Eligibility {
        let available = &pool.types[pool.indices[id].0].allocatable;
        let (reserved, state) = match pool.overhead.and_then(|o| o.get(id)) {
            Some((reserved, state)) => (Some(reserved), state),
            None => (None, Eligibility::Matched),
        };
        state.min(check_fit(available, reserved, self.0.iter().copied()))
    }
}

pub(super) fn check_fit<'a>(
    available: &Allocatable,
    reserved: Option<&Allocatable>,
    requests: impl Iterator<Item = (&'a str, i64)>,
) -> Eligibility {
    let mut state = Eligibility::Matched;
    for (key, request) in requests {
        let used = reserved
            .and_then(|r| r.get(key))
            .copied()
            .unwrap_or_default();
        match available.get(key) {
            Some(&units) if units.saturating_sub(used) >= request => {}
            // A template may size the kubelet disk from the final set of pods.
            None if key == RESOURCE_EPHEMERAL_STORAGE => state = Eligibility::Deferred,
            _ => return Eligibility::Rejected,
        }
    }
    state
}

pub(crate) fn units(key: &str, quantity: &Quantity) -> Result<i64, ResourceError> {
    scheduler_units(key, parse(key, quantity)?)
}

fn scheduler_units(key: &str, amount: Amount) -> Result<i64, ResourceError> {
    let mut value = BigDecimal::from(amount);
    if key == RESOURCE_CPU {
        value *= 1000;
    }
    // Check the bound before expanding a large positive decimal exponent.
    if value > i64::MAX {
        return Err(ResourceError::Overflow(key.into()));
    }
    value
        .with_scale_round(0, RoundingMode::Up)
        .to_i64()
        .ok_or_else(|| ResourceError::Overflow(key.into()))
}

fn parse(key: &str, value: &Quantity) -> Result<Amount, ResourceError> {
    let amount = Amount::try_from(value).map_err(|source| ResourceError::InvalidQuantity {
        resource: key.into(),
        source,
    })?;
    if amount < Amount::default() {
        return Err(ResourceError::Negative(key.into()));
    }
    Ok(amount)
}

fn add<'a>(totals: &mut Totals<'a>, key: &'a str, value: &Quantity) -> Result<(), ResourceError> {
    let total = totals.entry(key).or_default();
    *total = std::mem::take(total)
        .checked_add(parse(key, value)?)
        .ok_or_else(|| ResourceError::Overflow(key.into()))?;
    Ok(())
}

fn add_container<'a>(
    totals: &mut Totals<'a>,
    container: &'a Container,
) -> Result<(), ResourceError> {
    let Some(resources) = &container.resources else {
        return Ok(());
    };
    for (key, value) in resources.requests.iter().flatten() {
        add(totals, key, value)?;
    }
    // API defaulting copies a limit only if the corresponding request is absent.
    for (key, value) in resources.limits.iter().flatten() {
        if resources
            .requests
            .as_ref()
            .is_none_or(|r| !r.contains_key(key))
        {
            add(totals, key, value)?;
        }
    }
    Ok(())
}

fn take_max<'a>(totals: &mut Totals<'a>, stage: Totals<'a>) {
    for (key, value) in stage {
        let total = totals.entry(key).or_default();
        if value > *total {
            *total = value;
        }
    }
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
                state = requests.fits(pool, id);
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

#[cfg(test)]
mod tests;
