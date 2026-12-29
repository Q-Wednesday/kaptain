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

//! Compute free scheduling resources and pair whole-machine pool usage from one batch.

mod quota;

use std::collections::{HashMap, HashSet, hash_map::Entry};
use std::sync::{Arc, Weak};

use k8s_openapi::Resource;
use k8s_openapi::api::apps::v1::DaemonSet;
use k8s_openapi::api::core::v1::{Node, Pod, PodSpec};
use kaptain_api::core::v1alpha1::NodeInstance;
use kaptain_api::core::v1alpha1::node_instance::PowerState;
use kube::ResourceExt;
use kube::runtime::reflector::ObjectRef;

use self::quota::account_machines;
pub(super) use self::quota::{
    PLANNED_CAPACITY, ReservationCache, charge, pool_usage, same_node_usage,
};
use super::MATCH_CACHE_BYTES;
use super::selection::{PlacementMode, Selection};
use super::volume::Workload;
use crate::controllers::conditions::{FAILED, READY, has_condition, ready_status};
use crate::controllers::instance_type::PoolResources;
use crate::controllers::node_instance::initialization_blocker;
use crate::controllers::node_pool::in_retiring_pool;
use crate::controllers::nomination::active_until;
use crate::model::node::{disrupting, unregistered, unschedulable};
use crate::model::pod::{self, completed};
use crate::model::resources::{
    Allocatable, Requests, ResourceError, ResourceList, ResourceRequests, units,
};
use crate::scheduling::{
    AntiAffinity, DaemonPod, Placement, PlacementBatch, required_anti_affinity,
};

#[derive(Default)]
pub(super) struct PodRequests(HashMap<ObjectRef<Pod>, (Weak<Pod>, ResourceRequests<String>)>);

impl PodRequests {
    fn get(
        &mut self,
        pod: &Arc<Pod>,
        spec: &PodSpec,
    ) -> Result<&ResourceRequests<String>, ResourceError> {
        let current = Arc::downgrade(pod);
        let entry = match self.0.entry(ObjectRef::from_obj(pod.as_ref())) {
            Entry::Occupied(old) if old.get().0.ptr_eq(&current) => return Ok(&old.into_mut().1),
            entry => entry,
        };
        let requests = Requests::from_pod(spec)?.into_owned();
        Ok(&entry.insert_entry((current, requests)).into_mut().1)
    }
}

#[derive(Default)]
pub(super) struct Capacity {
    pub(super) draining: HashSet<String>,
    pub(super) nodes: HashMap<String, Allocatable>,
    pub(super) in_flight: HashMap<String, Allocatable>,
    pub(super) pools: HashMap<String, PoolResources>,
    pub(super) anti_affinity: AntiAffinity,
}

impl Capacity {
    pub(super) async fn snapshot(
        nodes: &[Arc<Node>],
        instances: &[Arc<NodeInstance>],
        selection: &Selection<'_>,
        sets: &[Arc<DaemonSet>],
        cache: &mut PodRequests,
    ) -> Self {
        let mut result = Self::default();
        let relocating = matches!(selection.mode, PlacementMode::Relocate { .. });
        let mut registered = HashMap::new();
        let mut reservations = ReservationCache::default();
        result.pools = account_machines(nodes, instances, &mut reservations, |instance, node| {
            if let Some(ni) = instance
                && ni.metadata.deletion_timestamp.is_some()
            {
                if relocating
                    && let Some(name) = node
                        .and_then(|n| n.metadata.name.as_ref())
                        .or_else(|| ni.status.as_ref()?.node_name.as_ref())
                {
                    result.draining.insert(name.clone());
                }
                return;
            }
            // account_machines has already charged quota, including instances still launching.
            if in_retiring_pool(selection.pools, instance, node) || node.is_some_and(unplaceable) {
                return;
            }
            if let Some(instance) = instance {
                if (relocating && !has_condition(instance, READY))
                    || has_condition(instance, FAILED)
                    || !matches!(
                        instance.status.as_ref().and_then(|s| s.power_state),
                        None | Some(PowerState::Running | PowerState::Starting)
                    )
                {
                    return;
                }
                let initializing = !has_condition(instance, READY)
                    && node.is_none_or(|n| {
                        unregistered(n)
                            || instance.spec.cpu_normalization_baseline.is_some()
                            || initialization_blocker(instance, n).is_some()
                    });
                if initializing {
                    if !relocating && active_until(instance, selection.now).is_some() {
                        result.launching(instance);
                    }
                    return;
                }
            }
            if let Some(node) = node {
                result.registered(node);
                if let (Some(id), Some(name)) = (
                    instance.and_then(|i| i.metadata.name.as_deref()),
                    node.metadata.name.as_deref(),
                ) {
                    registered.insert(id, name);
                }
            }
        })
        .await;
        // Exclude every source from placement while still charging its full quota.
        if let PlacementMode::Relocate { sources } = selection.mode {
            for &source in sources {
                result.nodes.remove(source);
            }
        }
        result
            .reserve_pods(nodes, selection, &registered, sets, cache)
            .await;
        result
    }

    pub(super) fn batch<'a>(
        &'a mut self,
        nodes: &'a [Arc<Node>],
        instances: &'a [Arc<NodeInstance>],
    ) -> PlacementBatch<'a> {
        PlacementBatch {
            nodes,
            instances,
            ready: &mut self.nodes,
            in_flight: &mut self.in_flight,
            anti_affinity: &self.anti_affinity,
        }
    }

    pub(super) async fn place<'a>(
        &mut self,
        workloads: &'a [Workload<'a>],
        nodes: &[Arc<Node>],
        instances: &[Arc<NodeInstance>],
    ) -> Placement<'a> {
        self.batch(nodes, instances)
            .place(
                workloads.iter().map(|w| (w.pod, w.selectors.as_deref())),
                MATCH_CACHE_BYTES,
            )
            .await
    }

    async fn reserve_pods(
        &mut self,
        nodes: &[Arc<Node>],
        selection: &Selection<'_>,
        registered: &HashMap<&str, &str>,
        sets: &[Arc<DaemonSet>],
        cache: &mut PodRequests,
    ) {
        // The reflector replaces the Arc on every update. Do not keep deleted pods alive.
        cache.0.retain(|_, (pod, _)| pod.strong_count() > 0);
        let mut running = HashSet::new();
        let mut topology = None;
        for pod in selection.pods {
            tokio::task::consume_budget().await;
            let name = pod::node_name(pod)
                .or_else(|| registered.get(selection.reservation(pod)?).copied());
            let Some(name) = name else {
                continue;
            };
            let Some(spec) = &pod.spec else { continue };
            // Terminating pods occupy resources until they finish or disappear.
            if completed(pod) {
                continue;
            }
            // A cordoned node can still constrain other nodes in its topology domain.
            let terms = required_anti_affinity(spec);
            if !terms.is_empty() {
                let hosts = topology.get_or_insert_with(|| {
                    nodes
                        .iter()
                        .filter_map(|n| Some((n.metadata.name.as_deref()?, n.as_ref())))
                        .collect::<HashMap<_, _>>()
                });
                if let Some(node) = hosts.get(name) {
                    self.anti_affinity.record(pod, node, terms);
                }
            }
            let Some(free) = self.nodes.get_mut(name) else {
                continue;
            };
            if let Some(owner) = pod
                .owner_references()
                .iter()
                .find(|o| o.controller == Some(true) && o.kind == DaemonSet::KIND)
            {
                running.insert((name, pod.metadata.namespace.as_deref(), owner.name.as_str()));
            }
            match cache.get(pod, spec) {
                Ok(requests) => requests.subtract_from(free),
                Err(error) => {
                    tracing::warn!(node = name, pod = pod.name_any(), %error, "Invalid scheduled Pod requests");
                    self.nodes.remove(name);
                }
            }
        }

        // Keep reserving each applicable daemon until its actual pod takes over.
        for ds in sets {
            let (Some(daemon), Some(owner)) = (DaemonPod::new(ds), ds.metadata.name.as_deref())
            else {
                continue;
            };
            for node in nodes {
                tokio::task::consume_budget().await;
                let Some(name) = node.metadata.name.as_deref() else {
                    continue;
                };
                let Some(free) = self.nodes.get_mut(name) else {
                    continue;
                };
                if running.contains(&(name, ds.metadata.namespace.as_deref(), owner))
                    || !daemon.matches_node(node)
                {
                    continue;
                }
                match daemon.requests() {
                    Some(requests) => requests.subtract_from(free),
                    None => {
                        self.nodes.remove(name);
                    }
                }
            }
        }
    }

    fn registered(&mut self, node: &Node) {
        let Some(status) = ready_status(node) else {
            return;
        };
        let Some(allocatable) = &status.allocatable else {
            return;
        };
        let name = node.name_any();
        match resources(allocatable) {
            Ok(free) => {
                self.nodes.insert(name, free);
            }
            Err(error) => tracing::warn!(node = name, %error, "Invalid Node allocatable"),
        }
    }

    fn launching(&mut self, instance: &NodeInstance) {
        let Some(status) = &instance.status else {
            return;
        };
        if status.allocatable.is_empty() || instance.spec.requests.is_empty() {
            return;
        }
        // The immutable plan already includes nominated pods and DaemonSet overhead.
        let name = instance.name_any();
        match (
            resources(&status.allocatable),
            Requests::from_list(&instance.spec.requests),
        ) {
            (Ok(mut free), Ok(reserved)) => {
                reserved.subtract_from(&mut free);
                self.in_flight.insert(name, free);
            }
            (Err(error), _) | (_, Err(error)) => {
                tracing::warn!(instance = name, %error, "Invalid NodeInstance resources");
            }
        }
    }
}

fn unplaceable(node: &Node) -> bool {
    node.metadata.deletion_timestamp.is_some() || disrupting(node) || unschedulable(node)
}

fn resources(values: &ResourceList) -> Result<Allocatable, ResourceError> {
    values
        .iter()
        .map(|(key, q)| Ok((key.clone(), units(key, q)?)))
        .collect()
}

pub(super) fn total_free(machines: &HashMap<String, Allocatable>) -> Allocatable {
    let mut total = Allocatable::new();
    for free in machines.values() {
        for (key, value) in free {
            let amount = total.entry(key.clone()).or_default();
            *amount = amount.saturating_add(*value);
        }
    }
    total
}

#[cfg(test)]
mod tests;
