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

//! Static ceilings for a single new machine. Remaining pool capacity is batch-specific.

use bigdecimal::{BigDecimal, ToPrimitive};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_quantity::Quantity as ParsedQuantity;
use kaptain_api::v1alpha1::node_pool::PoolLimits;

use super::PoolError;
use crate::providers::instance_type::{Capacity, RESOURCE_CPU, RESOURCE_MEMORY};

pub(super) struct Limits {
    cpu_cores: i64,
    memory_mib: i64,
}

impl Limits {
    pub(super) fn from_pool(limits: &PoolLimits) -> Result<Self, PoolError> {
        Ok(Self {
            cpu_cores: ceiling(limits.cpu.as_ref(), RESOURCE_CPU, 1)?,
            memory_mib: ceiling(limits.memory.as_ref(), RESOURCE_MEMORY, 1 << 20)?,
        })
    }

    pub(super) fn allows(&self, capacity: &Capacity) -> bool {
        i64::from(capacity.cpu_cores) <= self.cpu_cores && capacity.memory_mib <= self.memory_mib
    }
}

// Machines have whole cores and MiB. Round down only after converting the pool limit.
fn ceiling(value: Option<&Quantity>, resource: &'static str, unit: i64) -> Result<i64, PoolError> {
    let Some(value) = value else {
        return Ok(i64::MAX);
    };
    let quantity = ParsedQuantity::try_from(value)
        .map_err(|source| PoolError::InvalidLimit { resource, source })?;
    // Cap before integer conversion to avoid expanding large decimal exponents.
    let amount = BigDecimal::from(quantity).clamp(BigDecimal::from(0), BigDecimal::from(i64::MAX));
    Ok(amount.to_i64().expect("clamped quantity fits in i64") / unit)
}
