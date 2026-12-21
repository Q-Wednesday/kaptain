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

//! Reserve one pod per applicable DaemonSet on existing nodes and candidate offerings.

use bit_set::BitSet;
use k8s_openapi::api::apps::v1::DaemonSet;
use k8s_openapi::api::core::v1::{Node, PodSpec};

use super::batch::{MatchStats, PoolMatch};
use super::constraints::PodConstraints;
use super::{CHECKS_PER_YIELD, Eligibility, PoolView, needs_cluster_state};
use crate::model::resources::{Allocatable, Requests, check_fit};

pub(crate) struct DaemonPod<'a> {
    spec: &'a PodSpec,
    constraints: PodConstraints<'a>,
    // Unknown placement or invalid requests defer only the affected offerings.
    requests: Option<Requests<'a>>,
}

impl<'a> DaemonPod<'a> {
    pub(crate) fn new(ds: &'a DaemonSet) -> Option<Self> {
        let spec = ds.spec.as_ref()?.template.spec.as_ref()?;
        let requests = Requests::from_pod(spec)
            .inspect_err(|error| {
                tracing::warn!(
                    namespace = ds.metadata.namespace,
                    name = ds.metadata.name,
                    %error,
                    "Invalid DaemonSet requests"
                );
            })
            .ok();
        Some(Self {
            spec,
            constraints: PodConstraints::for_daemon(spec),
            requests,
        })
    }

    fn offering_requests(&self) -> Option<&Requests<'a>> {
        if needs_cluster_state(self.spec)
            || self.spec.node_name.as_ref().is_some_and(|n| !n.is_empty())
        {
            return None;
        }
        self.requests.as_ref()
    }

    pub(crate) fn matches_node(&self, node: &Node) -> bool {
        self.constraints.matches_node(self.spec, node)
    }

    pub(crate) fn requests(&self) -> Option<&Requests<'a>> {
        self.requests.as_ref()
    }
}

/// Offerings with the same DaemonSets share one resource sum, even across instance types.
#[derive(Default)]
pub(crate) struct DaemonOverhead {
    pub(super) couples_zones: bool,
    groups: Vec<Allocatable>,
    offerings: Vec<(usize, Eligibility)>,
}

impl DaemonOverhead {
    pub(crate) async fn for_pool(pool: PoolView<'_>, pods: &[DaemonPod<'_>]) -> Self {
        let count = pool.indices.len();
        if pods.is_empty() || count == 0 {
            return Self::default();
        }

        let mut overhead = Self::default();
        let mut all = BitSet::new();
        all.get_mut().grow(count, true);
        let mut common = Allocatable::new();
        let mut subsets = Vec::new();
        let mut deferred = BitSet::new();
        let mut stats = MatchStats::default();
        for pod in pods {
            tokio::task::consume_budget().await;
            let Some(constraints) = pod.constraints.for_pool(pool) else {
                continue;
            };
            overhead.couples_zones |= constraints.daemon_couples_zones();
            let Some(selection) = PoolMatch::select(pool, &constraints, &mut stats).await else {
                continue;
            };
            match (selection, pod.offering_requests()) {
                (PoolMatch::All, Some(requests)) => requests.add_to(&mut common),
                (PoolMatch::All, None) => deferred.clone_from(&all),
                (PoolMatch::Indexed(ids), Some(requests)) => subsets.push((ids, requests)),
                (PoolMatch::Indexed(ids), None) => deferred.union_with(&ids),
                (
                    PoolMatch::Selected {
                        matched,
                        deferred: pending,
                    },
                    requests,
                ) => {
                    deferred.extend(pending);
                    if let Some(requests) = requests {
                        subsets.push((matched.into_iter().collect(), requests));
                    } else {
                        deferred.extend(matched);
                    }
                }
            }
        }

        if common.is_empty() && subsets.is_empty() && deferred.is_empty() {
            return overhead;
        }
        let groups = group_offerings(all, common, subsets);
        overhead.groups.reserve(groups.len());
        overhead.offerings = vec![(0, Eligibility::Matched); count];
        for (members, sum) in groups {
            for id in members.iter() {
                if id > 0 && id.is_multiple_of(CHECKS_PER_YIELD) {
                    tokio::task::yield_now().await;
                }
                // A daemon can exhaust a resource the workload itself never requests.
                let available = &pool.types[pool.indices[id].0].allocatable;
                let mut state =
                    check_fit(available, None, sum.iter().map(|(k, &v)| (k.as_str(), v)));
                if deferred.contains(id) {
                    state = state.min(Eligibility::Deferred);
                }
                overhead.offerings[id] = (overhead.groups.len(), state);
            }
            overhead.groups.push(sum);
        }
        overhead
    }

    pub(super) fn profile(&self, id: usize) -> Option<(usize, Eligibility)> {
        self.offerings.get(id).copied()
    }

    pub(super) fn get(&self, id: usize) -> Option<(&Allocatable, Eligibility)> {
        let &(group, state) = self.offerings.get(id)?;
        Some((&self.groups[group], state))
    }
}

/// Start with one shared total. Split a group only if the daemon runs on part of it.
fn group_offerings(
    all: BitSet,
    common: Allocatable,
    subsets: Vec<(BitSet, &Requests<'_>)>,
) -> Vec<(BitSet, Allocatable)> {
    let mut groups = vec![(all, common)];
    for (ids, requests) in subsets {
        for i in 0..groups.len() {
            let (members, sum) = &mut groups[i];
            if members.is_disjoint(&ids) {
                continue;
            }
            if members.is_subset(&ids) {
                requests.add_to(sum);
                continue;
            }
            let mut selected = members.clone();
            selected.intersect_with(&ids);
            members.difference_with(&ids);
            let mut extra = sum.clone();
            requests.add_to(&mut extra);
            groups.push((selected, extra));
        }
    }

    groups
}
