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

//! Filter a shared template snapshot without copying machines or rebuilding offerings.

mod limits;

use std::sync::Arc;

use k8s_openapi::api::apps::v1::DaemonSet;
use kaptain_api::v1alpha1::NodePool;
use kaptain_api::v1alpha1::node_pool::Requirement;
use thiserror::Error;
use tokio::sync::OnceCell;

pub(crate) use self::limits::PoolResources;
use crate::labels::{KAPTAIN_LABEL_PREFIX, LABEL_CAPACITY_TYPE, LABEL_NODE_POOL, LABEL_ZONE};
use crate::providers::instance_type::{CapacityType, InstanceType, Offering};
use crate::scheduling::requirements::satisfies;
use crate::scheduling::{DaemonOverhead, DaemonPod, OfferingIndex, PoolBudget, PoolView};

#[derive(Debug, Error)]
pub(in crate::controllers) enum PoolError {
    #[error("spec.limits.{resource} is invalid ({source})")]
    InvalidLimit {
        resource: &'static str,
        source: k8s_quantity::QuantityParseError,
    },
    #[error("reserved label {0:?} in spec.node.labels")]
    ReservedLabel(String),
}

/// Parse templates only if a pool needs new overhead, then reuse them for the batch.
pub(super) struct DaemonSets<'a> {
    changed: bool,
    sets: &'a [Arc<DaemonSet>],
    pods: Option<Vec<DaemonPod<'a>>>,
}

impl<'a> DaemonSets<'a> {
    pub(super) fn new(sets: &'a mut [Arc<DaemonSet>], previous: &[Arc<DaemonSet>]) -> Self {
        // Reflector order can change on relist. Status updates do not affect placement.
        sets.sort_unstable_by(|a, b| {
            (&a.metadata.namespace, &a.metadata.name)
                .cmp(&(&b.metadata.namespace, &b.metadata.name))
        });
        let changed = sets.len() != previous.len()
            || sets
                .iter()
                .zip(previous)
                .any(|(a, b)| !Arc::ptr_eq(a, b) && a.spec != b.spec);
        Self {
            changed,
            sets,
            pods: None,
        }
    }

    fn pods(&mut self) -> &[DaemonPod<'a>] {
        self.pods.get_or_insert_with(|| {
            self.sets
                .iter()
                .filter_map(|ds| DaemonPod::new(ds))
                .collect()
        })
    }
}

pub(crate) struct PoolCandidates {
    pool: Arc<NodePool>,
    budget: PoolBudget,
    types: Arc<[InstanceType]>,
    // Each index pair addresses one actual (machine, offering) in this snapshot.
    matches: Vec<(usize, usize)>,
    // Initialized on the first constrained query and invalidated with this snapshot.
    index: OnceCell<OfferingIndex>,
    overhead: Option<DaemonOverhead>,
}

impl PoolCandidates {
    pub(super) fn resolve(
        pool: Arc<NodePool>,
        types: Arc<[InstanceType]>,
        cached: Option<Self>,
        usage: PoolResources,
    ) -> Self {
        // The reflector replaces a pool on update. A template or catalog refresh
        // replaces the shared types, including when only Spot prices change.
        let budget = usage.remaining(pool.spec.limits.as_ref());
        if let Some(mut entry) = cached
            && Arc::ptr_eq(&entry.pool, &pool)
            && Arc::ptr_eq(&entry.types, &types)
            && let Ok(remaining) = &budget
            && entry.budget.equivalent(*remaining)
        {
            // The same offering index can survive a change in the remaining node count.
            entry.budget = *remaining;
            return entry;
        }
        let (budget, matches) = budget.and_then(|budget| {
            filter(&pool, &types, budget).map(|matches| (budget, matches))
        }).unwrap_or_else(|error| {
            tracing::warn!(pool = pool.metadata.name.as_deref(), %error, "Skipping invalid NodePool");
            Default::default()
        });
        tracing::debug!(
            pool = pool.metadata.name.as_deref(),
            template = pool.spec.template_ref.name,
            offerings = matches.len(),
            "Filtered NodePool candidates"
        );
        Self {
            pool,
            budget,
            types,
            matches,
            index: OnceCell::new(),
            overhead: None,
        }
    }

    pub(super) async fn reserve_daemons(&mut self, daemons: &mut DaemonSets<'_>) {
        if daemons.changed || self.overhead.is_none() {
            self.overhead = Some(DaemonOverhead::for_pool(self.view(), daemons.pods()).await);
        }
    }

    pub(crate) fn view(&self) -> PoolView<'_> {
        PoolView {
            pool: &self.pool,
            budget: self.budget,
            types: &self.types,
            indices: &self.matches,
            index: &self.index,
            overhead: self.overhead.as_ref(),
        }
    }

    pub(crate) fn offerings(&self) -> impl ExactSizeIterator<Item = (&InstanceType, &Offering)> {
        self.view().offerings()
    }
}

fn filter(
    pool: &NodePool,
    types: &[InstanceType],
    budget: PoolBudget,
) -> Result<Vec<(usize, usize)>, PoolError> {
    let spec = &pool.spec;
    let labels = spec.node.as_ref().map(|node| &node.labels);
    // Admission does not revalidate pools stored before a CRD upgrade.
    if let Some(key) =
        labels.and_then(|labels| labels.keys().find(|k| k.starts_with(KAPTAIN_LABEL_PREFIX)))
    {
        return Err(PoolError::ReservedLabel(key.clone()));
    }
    let (offering_rules, type_rules): (Vec<_>, Vec<_>) = spec
        .requirements
        .iter()
        .partition(|r| matches!(r.key.as_str(), LABEL_ZONE | LABEL_CAPACITY_TYPE));
    let default_on_demand = !offering_rules.iter().any(|r| r.key == LABEL_CAPACITY_TYPE);
    let zone = labels.and_then(|l| l.get(LABEL_ZONE));
    let mut matches = Vec::new();
    for (i, machine) in types.iter().enumerate() {
        if !budget.allows(&machine.capacity) || !matches_machine(pool, machine, &type_rules) {
            continue;
        }
        for (j, offering) in machine.offerings.iter().enumerate() {
            if default_on_demand && offering.capacity_type != CapacityType::OnDemand {
                continue;
            }
            if zone.is_some_and(|v| v != &offering.zone) {
                continue;
            }
            if offering_rules.iter().all(|r| {
                let value = match r.key.as_str() {
                    LABEL_ZONE => offering.zone.as_str(),
                    _ => offering.capacity_type.as_str(),
                };
                satisfies(r, Some(value))
            }) {
                matches.push((i, j));
            }
        }
    }
    Ok(matches)
}

fn matches_machine(pool: &NodePool, machine: &InstanceType, rules: &[&Requirement]) -> bool {
    let actual = |key: &str| match key {
        LABEL_NODE_POOL => pool.metadata.name.as_deref(),
        _ => machine.labels.get(key).map(String::as_str),
    };
    let labels = pool.spec.node.as_ref().map(|node| &node.labels);
    if labels.is_some_and(|labels| {
        labels
            .iter()
            .any(|(key, value)| actual(key).is_some_and(|v| v != value))
    }) {
        return false;
    }
    rules.iter().all(|r| {
        let value = actual(&r.key).or_else(|| labels?.get(&r.key).map(String::as_str));
        satisfies(r, value)
    })
}

#[cfg(test)]
mod tests;
