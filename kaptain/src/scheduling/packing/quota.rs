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

//! Whole-machine quota for a pool and the real offerings that each plan can still use.

use std::sync::{Arc, OnceLock};

use bit_set::BitSet;

use super::PlannedNode;
use super::launch::LaunchOptions;
use crate::model::instance_type::{Capacity, HourlyPrice};
use crate::scheduling::PoolView;

/// Whole-machine quota remaining after registered and in-flight capacity.
#[derive(Clone, Copy, Default)]
pub(crate) struct PoolBudget {
    pub(crate) nodes: u32,
    pub(crate) cores: i64,
    pub(crate) memory_mib: i64,
}

impl PoolBudget {
    /// A node ceiling changes the offering index only when crossing the ceiling.
    pub(crate) fn equivalent(self, other: Self) -> bool {
        (self.nodes == 0) == (other.nodes == 0)
            && self.cores == other.cores
            && self.memory_mib == other.memory_mib
    }

    pub(crate) fn allows(self, capacity: &Capacity) -> bool {
        self.fits(capacity.into())
    }

    fn reserve(&mut self, size: Size) {
        self.nodes -= 1;
        self.cores -= size.cores;
        self.memory_mib -= size.memory_mib;
    }

    fn replace(&mut self, old: Size, new: Size) {
        self.cores += old.cores - new.cores;
        self.memory_mib += old.memory_mib - new.memory_mib;
    }

    fn fits(self, size: Size) -> bool {
        self.nodes > 0 && self.cores >= size.cores && self.memory_mib >= size.memory_mib
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
struct Size {
    cores: i64,
    memory_mib: i64,
}

impl From<&Capacity> for Size {
    fn from(capacity: &Capacity) -> Self {
        Self {
            cores: capacity.cpu_cores.into(),
            memory_mib: capacity.memory_mib,
        }
    }
}

pub(super) struct Options {
    pub(super) ids: BitSet,
    pub(super) couples_zones: bool,
    pub(super) launch: OnceLock<LaunchOptions>,
    // The maximum covers any provider choice. Each fallback is a real machine size.
    maximum: Size,
    min_cpu: Size,
    min_memory: Size,
    pub(super) price: Option<HourlyPrice>,
}

impl PlannedNode<'_> {
    pub(crate) fn try_reserve(&self, budget: &mut PoolBudget) -> bool {
        if !budget.fits(self.options.maximum) {
            return false;
        }
        budget.reserve(self.options.maximum);
        true
    }
}

impl Options {
    pub(super) fn new(pool: PoolView<'_>, ids: BitSet, couples_zones: bool) -> Self {
        let mut maximum = Size::default();
        let mut min_cpu = Size {
            cores: i64::MAX,
            memory_mib: i64::MAX,
        };
        let mut min_memory = min_cpu;
        let mut price: Option<HourlyPrice> = None;
        for id in ids.iter() {
            let (machine, offering) = pool.offering(id);
            let size = Size::from(&machine.capacity);
            min_cpu = min_cpu.min(size);
            if (size.memory_mib, size.cores) < (min_memory.memory_mib, min_memory.cores) {
                min_memory = size;
            }
            maximum.cores = maximum.cores.max(size.cores);
            maximum.memory_mib = maximum.memory_mib.max(size.memory_mib);
            if let Some(quote) = offering.price {
                price = Some(price.map_or(quote, |old| old.min(quote)));
            }
        }
        Self {
            ids,
            couples_zones,
            launch: OnceLock::new(),
            maximum,
            min_cpu,
            min_memory,
            price,
        }
    }

    fn within(self: &Arc<Self>, pool: PoolView<'_>, budget: PoolBudget) -> Option<Arc<Self>> {
        if budget.nodes == 0
            || budget.cores < self.min_cpu.cores
            || budget.memory_mib < self.min_memory.memory_mib
        {
            return None;
        }
        if budget.fits(self.maximum) {
            return Some(self.clone());
        }
        let ids: BitSet = self
            .ids
            .iter()
            .filter(|&id| budget.allows(&pool.types[pool.indices[id].0].capacity))
            .collect();
        (!ids.is_empty()).then(|| Arc::new(Self::new(pool, ids, self.couples_zones)))
    }
}

// Track two feasible fallbacks per pool without rescanning earlier plans on every miss.
// A CPU-minimal offering need not also be the memory-minimal one.
pub(super) struct Quota {
    free: PoolBudget,
    by_cpu: PoolBudget,
    by_memory: PoolBudget,
    flexible: Vec<usize>,
}

impl Quota {
    pub(super) fn new(budget: PoolBudget) -> Self {
        Self {
            free: budget,
            by_cpu: budget,
            by_memory: budget,
            flexible: Vec::new(),
        }
    }

    pub(super) fn fit(&self, pool: PoolView<'_>, options: &Arc<Options>) -> Option<Arc<Options>> {
        if let Some(choices) = options.within(pool, self.free) {
            return Some(choices);
        }
        if self.flexible.is_empty() {
            return None;
        }
        options
            .within(pool, self.by_cpu)
            .or_else(|| options.within(pool, self.by_memory))
    }

    pub(super) fn replace(&mut self, old: &Options, new: &Options) {
        self.free.replace(old.maximum, new.maximum);
        self.by_cpu.replace(old.min_cpu, new.min_cpu);
        self.by_memory.replace(old.min_memory, new.min_memory);
    }

    // Only tighten plans in the winning pool, at most once per flexible plan.
    pub(super) async fn open(
        &mut self,
        pool: PoolView<'_>,
        nodes: &mut [PlannedNode<'_>],
        options: &Options,
    ) {
        let by_cpu = self.by_cpu.fits(options.maximum);
        while !self.free.fits(options.maximum) {
            tokio::task::consume_budget().await;
            let i = self
                .flexible
                .pop()
                .expect("selected options fit a fallback budget");
            let current = &mut nodes[i].options;
            let size = if by_cpu {
                current.min_cpu
            } else {
                current.min_memory
            };
            let limit = PoolBudget {
                nodes: 1,
                cores: size.cores,
                memory_mib: size.memory_mib,
            };
            let next = current
                .within(pool, limit)
                .expect("fallback size belongs to these options");
            self.replace(current, &next);
            *current = next;
        }
        // The upper bound equals the CPU-first minimum only if all sizes agree.
        if options.maximum != options.min_cpu {
            self.flexible.push(nodes.len());
        }
        self.free.reserve(options.maximum);
        self.by_cpu.reserve(options.min_cpu);
        self.by_memory.reserve(options.min_memory);
    }
}
