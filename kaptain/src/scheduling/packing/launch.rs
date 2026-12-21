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

//! Project the final offerings into NodeInstance requirements and a separate pool reservation.

use std::collections::{BTreeMap, BTreeSet};

use bit_set::BitSet;
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use kaptain_api::v1alpha1::NodeInstanceSpec;
use kaptain_api::v1alpha1::node_pool::{Requirement, RequirementOperator};

use super::{Options, PlannedNode};
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_INSTANCE_TYPE, LABEL_ZONE};
use crate::model::instance_type::{InstanceType, Offering};
use crate::model::resources::{Allocatable, RESOURCE_CPU, RESOURCE_MEMORY, ResourceList};
use crate::scheduling::PoolView;

// Each In list in the CRD allows up to 100 values.
const MAX_VALUES: usize = 100;

// Instance type names by (zone, capacity type), all with the same DaemonSet overhead.
type Availability<'a> = BTreeMap<(&'a str, &'static str), BTreeSet<&'a str>>;

pub(super) struct LaunchOptions {
    requirements: Vec<Requirement>,
    overhead: Allocatable,
    planned_capacity: ResourceList,
}

impl PlannedNode<'_> {
    pub(crate) fn launch(&self, pools: &[PoolView<'_>]) -> (NodeInstanceSpec, &ResourceList) {
        let pool = pools[self.pool];
        // Replicas share the same options, but each node has its own workload sum.
        let launch = self
            .options
            .launch
            .get_or_init(|| LaunchOptions::new(pool, &self.options));
        let mut total = launch.overhead.clone();
        self.requests.add_to(&mut total);
        let requests = total
            .into_iter()
            .map(|(key, units)| {
                let value = if key == RESOURCE_CPU {
                    format!("{units}m")
                } else {
                    units.to_string()
                };
                (key, Quantity(value))
            })
            .collect();
        let node = pool.pool.spec.node.as_ref();
        let spec = NodeInstanceSpec {
            template_ref: pool.pool.spec.template_ref.clone(),
            requirements: launch.requirements.clone(),
            preferred_requirements: Vec::new(),
            requests,
            taints: node.map(|n| n.taints.clone()).unwrap_or_default(),
            startup_taints: node.map(|n| n.startup_taints.clone()).unwrap_or_default(),
        };
        (spec, &launch.planned_capacity)
    }
}

impl LaunchOptions {
    fn new(pool: PoolView<'_>, options: &Options) -> Self {
        let first = Self::cheapest_offering(pool, &options.ids);
        let overhead = pool
            .overhead
            .and_then(|ds| ds.get(first))
            .map(|(requests, _)| requests.clone())
            .unwrap_or_default();

        let (requirements, planned_capacity) = Self::project_offerings(pool, options, first);
        Self {
            requirements,
            overhead,
            planned_capacity,
        }
    }

    fn cheapest_offering(pool: PoolView<'_>, ids: &BitSet) -> usize {
        ids.iter()
            .min_by_key(|&id| {
                let (machine, offer) = pool.offering(id);
                (
                    offer.price.is_none(),
                    offer.price,
                    &machine.name,
                    &offer.zone,
                    offer.capacity_type.as_str(),
                )
            })
            .expect("a planned node has at least one confirmed offering")
    }

    fn project_offerings(
        pool: PoolView<'_>,
        options: &Options,
        first: usize,
    ) -> (Vec<Requirement>, ResourceList) {
        let (_, offer) = pool.offering(first);
        let first_key = (offer.zone.as_str(), offer.capacity_type.as_str());
        let couples_zones = options.couples_zones
            || pool.overhead.is_some_and(|ds| ds.couples_zones)
            || options
                .ids
                .iter()
                .any(|id| pool.offering(id).1.capacity_type != offer.capacity_type);
        let profile = |id| pool.overhead.and_then(|ds| ds.profile(id));
        let selected_profile = profile(first);
        let mut available = Availability::new();
        let mut candidates = BTreeMap::new();
        for id in options
            .ids
            .iter()
            .filter(|&id| profile(id) == selected_profile)
        {
            let (machine, candidate) = pool.offering(id);
            let key = (candidate.zone.as_str(), candidate.capacity_type.as_str());
            available
                .entry(key)
                .or_default()
                .insert(machine.name.as_str());
            // For coupled choices, start with types available at the cheapest location.
            if couples_zones && key != first_key {
                continue;
            }
            let price = (candidate.price.is_none(), candidate.price);
            let (_, best) = candidates
                .entry(machine.name.as_str())
                .or_insert((machine, price));
            *best = (*best).min(price);
        }
        let mut ranked: Vec<_> = candidates.into_values().collect();
        ranked.sort_unstable_by_key(|(machine, price)| (*price, &machine.name));
        let mut types: Vec<_> = ranked
            .into_iter()
            .take(MAX_VALUES)
            .map(|(machine, _)| machine)
            .collect();
        let (zones, kinds) = if couples_zones {
            compatible_offerings(&available, &types, offer)
        } else {
            independent_offerings(&available, &mut types, offer)
        };

        let planned_capacity = planned_capacity(pool, &types);
        let types = types
            .into_iter()
            .map(|machine| machine.name.as_str())
            .collect();
        let mut requirements = Self::pool_requirements(pool);
        for (key, values) in [
            (LABEL_INSTANCE_TYPE, types),
            (LABEL_ZONE, zones),
            (LABEL_CAPACITY_TYPE, kinds),
        ] {
            requirements.push(Requirement {
                key: key.into(),
                operator: RequirementOperator::In,
                values: values.into_iter().map(String::from).collect(),
            });
        }
        (requirements, planned_capacity)
    }

    fn pool_requirements(pool: PoolView<'_>) -> Vec<Requirement> {
        pool.pool
            .spec
            .requirements
            .iter()
            .filter(|r| {
                !matches!(
                    r.key.as_str(),
                    LABEL_INSTANCE_TYPE | LABEL_ZONE | LABEL_CAPACITY_TYPE
                )
            })
            .cloned()
            .collect()
    }
}

// The provider rechecks each type's actual offerings. Keep zones reachable
// from at least one of the selected types after applying the CRD limit.
fn independent_offerings<'a>(
    available: &Availability<'a>,
    types: &mut Vec<&InstanceType>,
    first: &'a Offering,
) -> (Vec<&'a str>, Vec<&'static str>) {
    let kind = first.capacity_type.as_str();
    let mut zones = vec![first.zone.as_str()];
    for (&(zone, _), names) in available {
        if zone != first.zone && types.iter().any(|m| names.contains(m.name.as_str())) {
            zones.push(zone);
        }
    }
    if zones.len() > MAX_VALUES {
        zones.truncate(MAX_VALUES);
        types.retain(|m| {
            zones
                .iter()
                .any(|&z| available[&(z, kind)].contains(m.name.as_str()))
        });
    }
    (zones, vec![kind])
}

// Mixed capacity or coupled constraints require every combination to be valid.
fn compatible_offerings<'a>(
    available: &Availability<'a>,
    types: &[&InstanceType],
    first: &'a Offering,
) -> (Vec<&'a str>, Vec<&'static str>) {
    let zone = first.zone.as_str();
    let kind = first.capacity_type.as_str();
    let supports = |az, capacity| {
        available
            .get(&(az, capacity))
            .is_some_and(|names| types.iter().all(|m| names.contains(m.name.as_str())))
    };
    let mut zones = vec![zone];
    for &(az, capacity) in available.keys() {
        if capacity == kind && az != zone && zones.len() < MAX_VALUES && supports(az, kind) {
            zones.push(az);
        }
    }
    let kinds = available
        .keys()
        .filter_map(|&(az, capacity)| {
            (az == zone && zones.iter().all(|&z| supports(z, capacity))).then_some(capacity)
        })
        .collect();
    (zones, kinds)
}

// Reserve each limited dimension across the final types. Node capacity can
// differ from the provider's raw instance labels, e.g. after VM overhead.
fn planned_capacity(pool: PoolView<'_>, machines: &[&InstanceType]) -> ResourceList {
    let mut reserved = ResourceList::new();
    let Some(limits) = &pool.pool.spec.limits else {
        return reserved;
    };
    let (mut cores, mut memory) = (0, 0);
    for machine in machines {
        cores = cores.max(machine.capacity.cpu_cores);
        memory = memory.max(machine.capacity.memory_mib);
    }
    if limits.cpu.is_some() {
        reserved.insert(RESOURCE_CPU.into(), Quantity(cores.to_string()));
    }
    if limits.memory.is_some() {
        reserved.insert(RESOURCE_MEMORY.into(), Quantity(format!("{memory}Mi")));
    }
    reserved
}
