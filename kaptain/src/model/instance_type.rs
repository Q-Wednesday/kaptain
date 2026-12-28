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

//! Template-specific instance types shared by cloud providers and the scheduler.

use std::collections::BTreeMap;

use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use serde::{Deserialize, Serialize};

use super::resources::{Allocatable, RESOURCE_CPU, RESOURCE_MEMORY, ResourceList};

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct InstanceType {
    pub name: String,
    /// Properties common to all offerings of this instance type.
    pub labels: BTreeMap<String, String>,
    pub capacity: Capacity,
    /// Capacity after system reservations, before DaemonSet and workload requests.
    pub allocatable: Allocatable,
    pub offerings: Vec<Offering>,
}

/// Resource estimates for one resolved machine, including its optional CPU multiplier.
pub(crate) struct InstanceResources {
    pub capacity: Capacity,
    pub allocatable: Allocatable,
    pub cpu_ratio: Option<kaptain_api::cpu::CpuRatio>,
}

/// Keep whole-machine limits comparable without parsing Kubernetes quantities per pool.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Capacity {
    pub cpu_cores: i32,
    pub memory_mib: i64,
    pub resources: ResourceList,
}

impl Capacity {
    pub(crate) fn new(cpu_cores: i32, memory_mib: i64) -> Self {
        Self {
            cpu_cores,
            memory_mib,
            resources: ResourceList::from([
                (RESOURCE_CPU.into(), Quantity(cpu_cores.to_string())),
                (RESOURCE_MEMORY.into(), Quantity(format!("{memory_mib}Mi"))),
            ]),
        }
    }
}

/// A zone and capacity type the provider can attempt to launch together.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Offering {
    pub zone: String,
    pub capacity_type: CapacityType,
    /// A missing quote does not indicate a capacity shortage.
    pub price: Option<HourlyPrice>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum CapacityType {
    Spot,
    OnDemand,
}

impl CapacityType {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::OnDemand => "on-demand",
        }
    }
}

/// Hourly cost in millionths of a US dollar.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct HourlyPrice(pub u64);
