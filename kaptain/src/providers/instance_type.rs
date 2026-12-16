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

pub(crate) type ResourceList = BTreeMap<String, Quantity>;

#[expect(dead_code, reason = "pending instance type resolution")]
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct InstanceType {
    pub name: String,
    /// Properties common to all offerings of this instance type.
    pub labels: BTreeMap<String, String>,
    pub capacity: ResourceList,
    /// Capacity after system reservations, before DaemonSet and workload requests.
    pub allocatable: ResourceList,
    pub offerings: Vec<Offering>,
}

/// A zone and capacity type the provider can attempt to launch together.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Offering {
    pub zone: String,
    pub capacity_type: CapacityType,
    /// A missing quote does not indicate a capacity shortage.
    pub price: Option<HourlyPrice>,
}

#[expect(dead_code, reason = "pending capacity type discovery")]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum CapacityType {
    Spot,
    OnDemand,
}

/// Hourly cost in millionths of a US dollar.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct HourlyPrice(pub u64);
