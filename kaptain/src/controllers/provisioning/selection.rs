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

//! Select provisionable Pods and account for nominations from a single cache snapshot.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use k8s_openapi::api::core::v1::Pod;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::core::v1alpha1::{NodeInstance, NodePool};
use kube::runtime::reflector::{ObjectRef, Store};

use super::pod;
use crate::controllers::nomination::{nominated_pods, reservation_until};
use crate::model::pod::{completed, node_name};

pub(super) enum PlacementMode<'a> {
    Provision,
    Relocate { sources: &'a [&'a str] },
}

pub(super) struct Selection<'a> {
    pub(super) pools: &'a Store<NodePool>,
    pub(super) now: Timestamp,
    pub(super) mode: PlacementMode<'a>,
    pub(super) pending: Vec<&'a Pod>,
    pub(super) nominated: usize,
    pub(super) draining: HashSet<String>,
    // The first reserved workloads belong to earlier drains.
    pub(super) reserved: usize,
    // Account for pods outside the trigger batch using the very same snapshot.
    pub(super) pods: &'a [Arc<Pod>],
    reservations: HashMap<(&'a str, &'a str), Option<&'a NodeInstance>>,
}

fn pod_key(pod: &Pod) -> Option<(&str, &str)> {
    Some((
        pod.metadata.namespace.as_deref()?,
        pod.metadata.name.as_deref()?,
    ))
}

impl Selection<'_> {
    fn sources(&self) -> &[&str] {
        match self.mode {
            PlacementMode::Provision => &[],
            PlacementMode::Relocate { sources } => sources,
        }
    }

    pub(super) fn excluded_nodes(&self) -> impl Iterator<Item = &str> {
        self.sources()
            .iter()
            .copied()
            .chain(self.draining.iter().map(String::as_str))
    }

    // Moving pods are counted again only after the simulation finds a destination.
    pub(super) fn residents(
        &self,
    ) -> impl Iterator<Item = (&Arc<Pod>, Option<&NodeInstance>)> + Clone {
        self.pods.iter().filter_map(|pod| {
            if completed(pod) {
                return None;
            }
            match node_name(pod) {
                Some(name) if self.sources().contains(&name) || self.draining.contains(name) => {
                    None
                }
                Some(_) => Some((pod, None)),
                None => Some((pod, Some(self.reservation(pod)?))),
            }
        })
    }

    // Any active nomination blocks creation, even when no single node owns the charge.
    pub(super) fn has_nomination(&self, pod: &Pod) -> bool {
        pod_key(pod).is_some_and(|key| self.reservations.contains_key(&key))
    }

    pub(super) fn reservation(&self, pod: &Pod) -> Option<&NodeInstance> {
        if pod.metadata.deletion_timestamp.is_some() {
            return None;
        }
        self.reservations.get(&pod_key(pod)?).copied().flatten()
    }
}

pub(super) fn select<'a>(
    pods: &'a [Arc<Pod>],
    instances: &'a [Arc<NodeInstance>],
    pools: &'a Store<NodePool>,
    batch: Vec<ObjectRef<Pod>>,
    now: Timestamp,
) -> Selection<'a> {
    let mut result = reservations(instances, pools, now);
    result.pods = pods;
    let unbound: HashMap<_, _> = pods
        .iter()
        .filter_map(|pod| {
            if node_name(pod).is_some() {
                return None;
            }
            Some((pod_key(pod)?, pod.as_ref()))
        })
        .collect();
    for key in batch {
        let Some(ns) = key.namespace.as_deref() else {
            continue;
        };
        let Some(&pod) = unbound.get(&(ns, key.name.as_str())) else {
            continue;
        };
        if !pod::provisionable(pod) {
            continue;
        }
        if result.has_nomination(pod) {
            result.nominated += 1;
        } else {
            result.pending.push(pod);
        }
    }
    result
}

pub(super) fn reservations<'a>(
    instances: &'a [Arc<NodeInstance>],
    pools: &'a Store<NodePool>,
    now: Timestamp,
) -> Selection<'a> {
    let mut result = Selection {
        pools,
        now,
        mode: PlacementMode::Provision,
        pending: Vec::new(),
        nominated: 0,
        draining: HashSet::new(),
        reserved: 0,
        pods: &[],
        reservations: HashMap::new(),
    };
    for instance in instances
        .iter()
        .filter(|instance| reservation_until(instance, pools, now).is_some())
    {
        let Some(name) = instance.metadata.name.as_deref() else {
            continue;
        };
        for key in nominated_pods(instance).filter_map(|entry| entry.split_once('/')) {
            // Keep the key on conflicts, but do not charge a registered node arbitrarily.
            let slot = result.reservations.entry(key).or_insert(Some(instance));
            if slot.and_then(|ni| ni.metadata.name.as_deref()) != Some(name) {
                *slot = None;
            }
        }
    }

    result
}
