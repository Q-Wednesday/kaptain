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

//! Account for each unreleased machine once against its pool's supply limits.

use bigdecimal::{BigDecimal, ToPrimitive};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_quantity::Quantity as ParsedQuantity;
use kaptain_api::v1alpha1::node_pool::PoolLimits;

use super::PoolError;
use crate::providers::instance_type::{Capacity, RESOURCE_CPU, RESOURCE_MEMORY, ResourceList};
use crate::scheduling::resources::units;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PoolResources {
    nodes: u32,
    cpu_millis: i64,
    memory_bytes: i64,
}

impl PoolResources {
    pub(crate) fn charge(&mut self, instance: Option<&ResourceList>, node: Option<&ResourceList>) {
        // A request is a lower bound, never a substitute for unknown whole-machine capacity.
        // Block only the unknown dimension if the pool limits it.
        let capacity = |key: &str| {
            instance
                .and_then(|r| r.get(key))
                .or_else(|| node?.get(key))
                .and_then(|q| {
                    units(key, q)
                        .inspect_err(|error| tracing::warn!(%error, "Invalid machine capacity"))
                        .ok()
                })
                .unwrap_or(i64::MAX)
        };
        self.nodes = self.nodes.saturating_add(1);
        self.cpu_millis = self.cpu_millis.saturating_add(capacity(RESOURCE_CPU));
        self.memory_bytes = self.memory_bytes.saturating_add(capacity(RESOURCE_MEMORY));
    }

    // A node ceiling changes the candidate set only when crossing the ceiling.
    pub(super) fn equivalent(self, other: Self, limits: Option<&PoolLimits>) -> bool {
        let Some(limits) = limits else { return true };
        limits
            .nodes
            .is_none_or(|n| (self.nodes < n) == (other.nodes < n))
            && (limits.cpu.is_none() || self.cpu_millis == other.cpu_millis)
            && (limits.memory.is_none() || self.memory_bytes == other.memory_bytes)
    }

    pub(super) fn remaining(limits: &PoolLimits, used: Self) -> Result<Self, PoolError> {
        Ok(Self {
            nodes: limits
                .nodes
                .map_or(u32::MAX, |n| n.saturating_sub(used.nodes)),
            cpu_millis: remaining(limits.cpu.as_ref(), RESOURCE_CPU, used.cpu_millis)?,
            memory_bytes: remaining(limits.memory.as_ref(), RESOURCE_MEMORY, used.memory_bytes)?,
        })
    }

    pub(super) fn allows(&self, capacity: &Capacity) -> bool {
        self.nodes > 0
            && i64::from(capacity.cpu_cores) * 1000 <= self.cpu_millis
            && capacity.memory_mib <= self.memory_bytes >> 20
    }
}

fn remaining(
    value: Option<&Quantity>,
    resource: &'static str,
    used: i64,
) -> Result<i64, PoolError> {
    let Some(value) = value else {
        return Ok(i64::MAX);
    };
    let quantity = ParsedQuantity::try_from(value)
        .map_err(|source| PoolError::InvalidLimit { resource, source })?;
    let mut amount = BigDecimal::from(quantity);
    if resource == RESOURCE_CPU {
        amount *= 1000;
    }
    // Round the ceiling down and avoid expanding large decimal exponents.
    let limit = amount
        .clamp(BigDecimal::from(0), BigDecimal::from(i64::MAX))
        .to_i64()
        .expect("clamped quantity fits in i64");
    Ok(limit.saturating_sub(used).max(0))
}
