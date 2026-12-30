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
    PLANNED_CAPACITY, ReservationCache, charge, pool_usage, released, same_node_usage,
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
use crate::model::pod;
use crate::model::resources::{
    Allocatable, Requests, ResourceError, ResourceList, ResourceRequests, units,
};
use crate::scheduling::{AntiAffinity, DaemonPod, Placement, PlacementBatch, PodHosts};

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
    pub(super) nodes: HashMap<String, Allocatable>,
    pub(super) in_flight: HashMap<String, Allocatable>,
    pub(super) pools: HashMap<String, PoolResources>,
    pub(super) anti_affinity: AntiAffinity,
}

impl Capacity {
    pub(super) async fn snapshot(
        hosts: &PodHosts<'_>,
        selection: &Selection<'_>,
        sets: &[Arc<DaemonSet>],
        cache: &mut PodRequests,
    ) -> Self {
        let mut result = Self::default();
        let relocating = matches!(selection.mode, PlacementMode::Relocate { .. });
        let mut reservations = ReservationCache::default();
        let (nodes, instances) = (hosts.nodes, hosts.instances);
        result.pools = account_machines(nodes, instances, &mut reservations, |instance, node| {
            if instance.is_some_and(|ni| ni.metadata.deletion_timestamp.is_some()) {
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
            }
        })
        .await;
        // Exclude every source from placement while still charging its full quota.
        for source in selection.excluded_nodes() {
            result.nodes.remove(source);
        }
        result.reserve_pods(hosts, selection, sets, cache).await;
        result
    }

    pub(super) fn batch<'a, 's>(
        &'a mut self,
        hosts: &'a PodHosts<'s>,
        reserved: usize,
    ) -> PlacementBatch<'a, 's> {
        PlacementBatch {
            hosts,
            reserved,
            ready: &mut self.nodes,
            in_flight: &mut self.in_flight,
            anti_affinity: &self.anti_affinity,
        }
    }

    pub(super) async fn place<'a>(
        &mut self,
        workloads: &'a [Workload<'a>],
        hosts: &PodHosts<'_>,
    ) -> Placement<'a> {
        self.batch(hosts, 0)
            .place(
                workloads.iter().map(|w| (w.pod, w.volumes.as_ref())),
                MATCH_CACHE_BYTES,
            )
            .await
    }

    async fn reserve_pods(
        &mut self,
        hosts: &PodHosts<'_>,
        selection: &Selection<'_>,
        sets: &[Arc<DaemonSet>],
        cache: &mut PodRequests,
    ) {
        // The reflector replaces the Arc on every update. Do not keep deleted pods alive.
        cache.0.retain(|_, (pod, _)| pod.strong_count() > 0);
        let mut running = HashSet::new();
        for (pod, reservation) in selection.residents() {
            tokio::task::consume_budget().await;
            let Some(spec) = &pod.spec else { continue };
            // Cordoned nodes and active nominations still constrain their domains.
            self.anti_affinity.record(pod, hosts, reservation);
            // Unregistered nominations are already charged to their immutable launch plan.
            let Some(name) =
                pod::node_name(pod).or_else(|| hosts.index().registered_name(reservation?))
            else {
                continue;
            };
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
            for node in hosts.nodes {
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
