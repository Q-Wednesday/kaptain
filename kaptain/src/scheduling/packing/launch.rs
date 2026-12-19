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

//! Convert the final offering IDs to the AND-only requirements supported by NodeInstance.

use std::collections::{BTreeMap, BTreeSet};

use bit_set::BitSet;
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use kaptain_api::v1alpha1::NodeInstanceSpec;
use kaptain_api::v1alpha1::node_pool::{Requirement, RequirementOperator};

use super::PlannedNode;
use crate::labels::{
    LABEL_CAPACITY_TYPE, LABEL_INSTANCE_CPU, LABEL_INSTANCE_MEMORY, LABEL_INSTANCE_TYPE, LABEL_ZONE,
};
use crate::providers::instance_type::{Allocatable, InstanceType, RESOURCE_CPU};
use crate::scheduling::PoolView;

// Each In list in the CRD allows up to 100 values.
const MAX_VALUES: usize = 100;

pub(super) struct LaunchOptions {
    requirements: Vec<Requirement>,
    overhead: Allocatable,
}

impl PlannedNode<'_> {
    pub(crate) fn spec(&self, pools: &[PoolView<'_>]) -> NodeInstanceSpec {
        let pool = pools[self.pool];
        // Replicas share the same options, but each node has its own workload sum.
        let launch = self
            .options
            .launch
            .get_or_init(|| LaunchOptions::new(pool, &self.options.ids));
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
        NodeInstanceSpec {
            template_ref: pool.pool.spec.template_ref.clone(),
            requirements: launch.requirements.clone(),
            preferred_requirements: Vec::new(),
            requests,
            taints: node.map(|n| n.taints.clone()).unwrap_or_default(),
            startup_taints: node.map(|n| n.startup_taints.clone()).unwrap_or_default(),
        }
    }
}

impl LaunchOptions {
    fn new(pool: PoolView<'_>, ids: &BitSet) -> Self {
        let first = ids
            .iter()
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
            .expect("a planned node has at least one confirmed offering");
        let overhead = pool
            .overhead
            .and_then(|ds| ds.get(first))
            .map(|(requests, _)| requests.clone())
            .unwrap_or_default();
        Self {
            requirements: Self::requirements(pool, ids, first),
            overhead,
        }
    }

    // Start with the cheapest real offering. Expand only if every combination
    // remains valid with the same DaemonSet requests.
    fn requirements(pool: PoolView<'_>, ids: &BitSet, first: usize) -> Vec<Requirement> {
        let (_, offer) = pool.offering(first);
        let zone = offer.zone.as_str();
        let kind = offer.capacity_type.as_str();
        let profile = |id| pool.overhead.and_then(|ds| ds.profile(id));
        let selected_profile = profile(first);
        let mut available = BTreeMap::<_, BTreeSet<_>>::new();
        let mut types = Vec::new();
        for id in ids.iter().filter(|&id| profile(id) == selected_profile) {
            let (machine, offer) = pool.offering(id);
            let key = (offer.zone.as_str(), offer.capacity_type.as_str());
            let names = available.entry(key).or_default();
            if names.insert(machine.name.as_str()) && key == (zone, kind) {
                types.push((machine, offer));
            }
        }
        types.sort_unstable_by_key(|(machine, offer)| {
            (offer.price.is_none(), offer.price, &machine.name)
        });
        types.truncate(MAX_VALUES);
        let mut requirements =
            Self::pool_requirements(pool, types.iter().map(|(machine, _)| *machine));
        let types: Vec<_> = types
            .into_iter()
            .map(|(machine, _)| machine.name.as_str())
            .collect();
        let supports = |az, capacity| {
            available
                .get(&(az, capacity))
                .is_some_and(|names| types.iter().all(|name| names.contains(name)))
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
        requirements
    }

    // Persist whole-machine upper bounds so a restarted controller can account for
    // unlaunched instances without confusing workload requests with machine capacity.
    fn pool_requirements<'a>(
        pool: PoolView<'_>,
        machines: impl Iterator<Item = &'a InstanceType>,
    ) -> Vec<Requirement> {
        let mut requirements: Vec<_> = pool
            .pool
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
            .collect();
        let Some(limits) = &pool.pool.spec.limits else {
            return requirements;
        };
        let (mut cores, mut memory) = (0, 0);
        for machine in machines {
            let size = &machine.capacity;
            cores = cores.max(size.cpu_cores);
            memory = memory.max(size.memory_mib);
        }
        for (key, limit, maximum) in [
            (LABEL_INSTANCE_CPU, &limits.cpu, i64::from(cores)),
            (LABEL_INSTANCE_MEMORY, &limits.memory, memory),
        ] {
            if limit.is_some() {
                requirements.push(Requirement {
                    key: key.into(),
                    operator: RequirementOperator::Lte,
                    values: vec![maximum.to_string()],
                });
            }
        }
        requirements
    }
}
