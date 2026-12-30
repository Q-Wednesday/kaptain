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

//! Whole-machine pool usage accounting for NodePool.spec.limits.

use std::collections::HashMap;
use std::sync::Arc;

use k8s_openapi::api::core::v1::Node;
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use kaptain_api::core::v1alpha1::NodeInstance;
use kaptain_api::core::v1alpha1::node_instance::PowerState;
use kube::ResourceExt;

use crate::controllers::conditions::{RELEASED, has_condition};
use crate::controllers::instance_type::PoolResources;
use crate::labels::LABEL_NODE_POOL;
use crate::model::node::{NodeIndex, provider_id};
use crate::model::resources::{RESOURCE_CPU, RESOURCE_MEMORY, ResourceList};

pub(in crate::controllers::provisioning) const PLANNED_CAPACITY: &str =
    "kaptain.sh/planned-capacity";

// Cache parsed annotation values across submission snapshot rebuilds.
#[derive(Default)]
pub(in crate::controllers::provisioning) struct ReservationCache(HashMap<String, PoolResources>);

impl ReservationCache {
    fn get(&mut self, name: &str, value: &str) -> PoolResources {
        if let Some(&machine) = self.0.get(value) {
            return machine;
        }
        let planned = match serde_json::from_str::<ResourceList>(value) {
            Ok(resources) => Some(resources),
            Err(error) => {
                tracing::warn!(instance = name, %error, "Invalid planned capacity annotation");
                None
            }
        };
        let machine = PoolResources::from_machine(name, planned.as_ref(), None);
        self.0.insert(value.to_owned(), machine);
        machine
    }
}

pub(in crate::controllers::provisioning) async fn pool_usage(
    nodes: &[Arc<Node>],
    instances: &[Arc<NodeInstance>],
    reservations: &mut ReservationCache,
) -> HashMap<String, PoolResources> {
    account_machines(nodes, instances, reservations, |_, _| {}).await
}

pub(in crate::controllers::provisioning) fn released(instance: &NodeInstance) -> bool {
    has_condition(instance, RELEASED)
        || instance.status.as_ref().and_then(|s| s.power_state) == Some(PowerState::Terminated)
}

// Pair each registered node with its instance once. Only the scheduling snapshot
// needs to parse allocatable resources and track registration for nominated pods.
pub(super) async fn account_machines<'a>(
    nodes: &'a [Arc<Node>],
    instances: &'a [Arc<NodeInstance>],
    reservations: &mut ReservationCache,
    mut visit: impl FnMut(Option<&'a NodeInstance>, Option<&'a Node>),
) -> HashMap<String, PoolResources> {
    let mut pools = HashMap::new();
    let mut index = NodeIndex::new(nodes);
    for instance in instances {
        tokio::task::consume_budget().await;
        let node = index.take(instance);
        if released(instance) {
            continue;
        }
        charge(&mut pools, reservations, Some(instance), node);
        visit(Some(instance), node);
    }
    for node in index.remaining() {
        charge(&mut pools, reservations, None, Some(node));
        visit(None, Some(node));
    }
    pools
}

pub(in crate::controllers::provisioning) fn charge(
    pools: &mut HashMap<String, PoolResources>,
    reservations: &mut ReservationCache,
    instance: Option<&NodeInstance>,
    node: Option<&Node>,
) {
    let Some(pool) = instance
        .and_then(|i| i.labels().get(LABEL_NODE_POOL))
        .or_else(|| node?.labels().get(LABEL_NODE_POOL))
    else {
        return;
    };
    let name = instance
        .and_then(|i| i.metadata.name.as_deref())
        .or_else(|| node?.metadata.name.as_deref())
        .unwrap_or_default();
    let actual = instance
        .and_then(|i| i.status.as_ref())
        .map(|s| &s.capacity);
    let registered = node.and_then(|n| n.status.as_ref()?.capacity.as_ref());
    let machine = if actual.is_none_or(ResourceList::is_empty)
        && registered.is_none_or(ResourceList::is_empty)
        && let Some(value) = instance.and_then(|i| i.annotations().get(PLANNED_CAPACITY))
    {
        reservations.get(name, value)
    } else {
        PoolResources::from_machine(name, actual, registered)
    };
    pools.entry(pool.clone()).or_default().charge(machine);
}

pub(in crate::controllers::provisioning) fn same_node_usage(before: &Node, after: &Node) -> bool {
    // An empty capacity falls back to the NodeInstance's planned reservation.
    fn quota(node: &Node) -> Option<(Option<&Quantity>, Option<&Quantity>)> {
        let resources = node.status.as_ref()?.capacity.as_ref()?;
        (!resources.is_empty())
            .then(|| (resources.get(RESOURCE_CPU), resources.get(RESOURCE_MEMORY)))
    }
    provider_id(before) == provider_id(after)
        && before.labels().get(LABEL_NODE_POOL) == after.labels().get(LABEL_NODE_POOL)
        && quota(before) == quota(after)
}
