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

//! Simulate first-fit placement against capacity left after binding and reservations.

mod anti_affinity;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use k8s_openapi::api::core::v1::{Node, NodeSelector, Pod, PodSpec};
use kaptain_api::v1alpha1::NodeInstance;
use kube::ResourceExt;

pub(crate) use self::anti_affinity::AntiAffinity;
pub(super) use self::anti_affinity::PodScope;
use super::constraints::{PodConstraints, matches_volumes};
use super::{CHECKS_PER_YIELD, Eligibility, needs_hostname, needs_workload_state};
use crate::model::resources::{Allocatable, Requests, ResourceError};

#[derive(Default)]
pub(crate) struct Placement<'a> {
    pub(crate) ready: usize,
    pub(crate) ready_nodes: HashSet<String>,
    pub(crate) in_flight: usize,
    pub(crate) deferred: usize,
    pub(crate) invalid_requests: usize,
    pub(crate) unplaced: Vec<(&'a Pod, Demand<'a>)>,
}

enum Target<'a> {
    Ready(&'a Node),
    InFlight(&'a NodeInstance),
}

#[derive(Clone, Eq, Hash, PartialEq)]
pub(crate) struct Demand<'a> {
    pub(super) constraints: PodConstraints<'a>,
    unresolved: bool,
    pub(super) requests: Requests<'a>,
}

impl<'a> Demand<'a> {
    pub(super) fn from_pod(
        spec: &'a PodSpec,
        volumes: Option<&'a [NodeSelector]>,
    ) -> Result<Self, ResourceError> {
        let mut constraints = PodConstraints::new(spec);
        if let Some(selectors) = volumes {
            constraints.require_volumes(selectors);
        }
        Ok(Self {
            requests: Requests::from_pod(spec)?,
            constraints,
            unresolved: needs_workload_state(spec, volumes.is_some()),
        })
    }

    // A registered node can satisfy a hostname selector, a new offering cannot.
    pub(super) fn deferred(&self, spec: &PodSpec) -> bool {
        self.unresolved || needs_hostname(spec)
    }
}

impl<'a> Placement<'a> {
    fn prepare(
        &mut self,
        pod: &'a Pod,
        volumes: Option<&'a [NodeSelector]>,
    ) -> Option<(&'a PodSpec, Demand<'a>)> {
        let Some(spec) = pod.spec.as_ref().filter(|s| !uses_host_ports(s)) else {
            self.deferred += 1;
            return None;
        };
        match Demand::from_pod(spec, volumes) {
            Ok(demand) if !demand.unresolved => Some((spec, demand)),
            Ok(_) => {
                self.deferred += 1;
                None
            }
            Err(error) => {
                self.invalid_requests += 1;
                if self.invalid_requests == 1 {
                    tracing::warn!(namespace = pod.metadata.namespace, name = pod.metadata.name, %error, "Invalid Pod resource request in batch");
                }
                None
            }
        }
    }
}

type CursorKey<'a> = (Demand<'a>, PodScope<'a>);

struct CursorCache<'a> {
    positions: HashMap<CursorKey<'a>, usize>,
    budget: usize,
}

impl<'a> CursorCache<'a> {
    // Capacity only decreases. Retry the last success but skip earlier failures.
    fn advance(&mut self, key: &CursorKey<'a>, index: usize) {
        if let Some(position) = self.positions.get_mut(key) {
            *position = index;
            return;
        }
        let bytes = size_of::<(CursorKey<'_>, usize)>()
            + key.0.constraints.heap_bytes()
            + key.0.requests.heap_bytes()
            + key.1.heap_bytes();
        if let Some(left) = self.budget.checked_sub(bytes) {
            self.budget = left;
            self.positions.insert(key.clone(), index);
        }
    }
}

/// The capacity snapshot has already excluded unhealthy or unavailable machines.
pub(crate) async fn place<'a>(
    pods: impl ExactSizeIterator<Item = (&'a Pod, Option<&'a [NodeSelector]>)>,
    nodes: &[Arc<Node>],
    instances: &[Arc<NodeInstance>],
    ready: &mut HashMap<String, Allocatable>,
    in_flight: &mut HashMap<String, Allocatable>,
    anti_affinity: &AntiAffinity,
    budget: usize,
) -> Placement<'a> {
    let mut result = Placement::default();
    if pods.len() == 0 {
        return result;
    }
    let targets = ordered_targets(nodes, instances, ready, in_flight);
    let mut cursors = CursorCache {
        positions: HashMap::new(),
        budget,
    };
    for (pod, volumes) in pods {
        tokio::task::consume_budget().await;
        let Some((spec, demand)) = result.prepare(pod, volumes) else {
            continue;
        };
        let volumes = volumes.unwrap_or_default();
        // Ready nodes must match the original CSI labels. The offering cache
        // folds driver aliases into the zone label, so its key is insufficient here.
        let reusable = volumes.is_empty() && !demand.constraints.needs_identity(spec);
        let key = (demand, anti_affinity.scope(pod));
        let start = if reusable {
            cursors.positions.get(&key).copied().unwrap_or(0)
        } else {
            0
        };
        let mut next = targets.len();
        let mut uncertain = false;
        for (i, &(name, ref host)) in targets.iter().enumerate().skip(start) {
            if i > start && (i - start).is_multiple_of(CHECKS_PER_YIELD) {
                tokio::task::yield_now().await;
            }
            let free = match host {
                Target::Ready(_) => ready.get_mut(name),
                Target::InFlight(_) => in_flight.get_mut(name),
            };
            let Some(free) = free else { continue };
            match host.place(pod, spec, volumes, &key.0, free, anti_affinity) {
                Eligibility::Rejected => continue,
                Eligibility::Deferred => uncertain = true,
                Eligibility::Matched => {
                    next = i;
                    break;
                }
            }
        }
        if reusable && !uncertain && next > start {
            cursors.advance(&key, next);
        }
        match targets.get(next) {
            Some((name, Target::Ready(_))) => {
                result.ready += 1;
                if !result.ready_nodes.contains(*name) {
                    result.ready_nodes.insert((*name).to_owned());
                }
            }
            Some((_, Target::InFlight(_))) => result.in_flight += 1,
            None if uncertain => result.deferred += 1,
            None => result.unplaced.push((pod, key.0)),
        }
    }
    result
}

fn ordered_targets<'a>(
    nodes: &'a [Arc<Node>],
    instances: &'a [Arc<NodeInstance>],
    ready: &HashMap<String, Allocatable>,
    in_flight: &HashMap<String, Allocatable>,
) -> Vec<(&'a str, Target<'a>)> {
    let mut targets = Vec::with_capacity(ready.len() + in_flight.len());
    for node in nodes {
        if let Some(name) = node.metadata.name.as_deref()
            && ready.contains_key(name)
        {
            targets.push((name, Target::Ready(node)));
        }
    }
    for instance in instances {
        if let Some(name) = instance.metadata.name.as_deref()
            && in_flight.contains_key(name)
        {
            targets.push((name, Target::InFlight(instance)));
        }
    }
    // Reflector iteration order is unstable. Prefer registered nodes, then break ties by name.
    targets.sort_unstable_by_key(|(name, host)| (matches!(host, Target::InFlight(_)), *name));
    targets
}

impl Target<'_> {
    fn place(
        &self,
        pod: &Pod,
        spec: &PodSpec,
        volumes: &[NodeSelector],
        demand: &Demand<'_>,
        free: &mut Allocatable,
        anti_affinity: &AntiAffinity,
    ) -> Eligibility {
        if !demand.requests.fits_free(free) {
            return Eligibility::Rejected;
        }
        let state = match self {
            Self::Ready(node)
                if demand.constraints.matches_node(spec, node)
                    && matches_volumes(volumes, node) =>
            {
                anti_affinity.check(pod, node.labels(), false)
            }
            Self::InFlight(instance) if demand.constraints.matches_instance(spec, instance) => {
                anti_affinity.check(pod, instance.labels(), true)
            }
            _ => Eligibility::Rejected,
        };
        if state == Eligibility::Matched {
            demand.requests.subtract_from(free);
        }
        state
    }
}

// Port occupancy is not part of the resource snapshot yet.
fn uses_host_ports(spec: &PodSpec) -> bool {
    spec.containers
        .iter()
        .chain(spec.init_containers.iter().flatten())
        .flat_map(|c| c.ports.iter().flatten())
        .any(|p| p.host_port.is_some_and(|port| port > 0))
}

#[cfg(test)]
mod tests;
