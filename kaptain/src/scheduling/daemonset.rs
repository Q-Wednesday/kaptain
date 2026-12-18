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

//! Reserve one pod per applicable DaemonSet on each new node.

use bit_set::BitSet;
use k8s_openapi::api::apps::v1::DaemonSet;

use super::batch::{MatchStats, PoolMatch};
use super::constraints::PodConstraints;
use super::resources::{Requests, check_fit};
use super::{CHECKS_PER_YIELD, Eligibility, PoolView, needs_cluster_state};
use crate::providers::instance_type::Allocatable;

pub(crate) struct DaemonPod<'a> {
    constraints: PodConstraints<'a>,
    // Unknown placement or invalid requests defer only the affected offerings.
    requests: Option<Requests<'a>>,
}

impl<'a> DaemonPod<'a> {
    pub(crate) fn new(ds: &'a DaemonSet) -> Option<Self> {
        let spec = ds.spec.as_ref()?.template.spec.as_ref()?;
        let requests = if needs_cluster_state(spec)
            || spec.node_name.as_ref().is_some_and(|n| !n.is_empty())
        {
            None
        } else {
            Requests::from_pod(spec)
                .inspect_err(|error| {
                    tracing::warn!(
                        namespace = ds.metadata.namespace,
                        name = ds.metadata.name,
                        %error,
                        "Deferring candidates with invalid DaemonSet requests"
                    );
                })
                .ok()
        };
        Some(Self {
            constraints: PodConstraints::for_daemon(spec),
            requests,
        })
    }
}

/// Offerings with the same DaemonSets share one resource sum, even across instance types.
#[derive(Default)]
pub(crate) struct DaemonOverhead {
    groups: Vec<Allocatable>,
    offerings: Vec<(usize, Eligibility)>,
}

impl DaemonOverhead {
    pub(crate) async fn for_pool(pool: PoolView<'_>, pods: &[DaemonPod<'_>]) -> Self {
        let count = pool.indices.len();
        if pods.is_empty() || count == 0 {
            return Self::default();
        }

        let mut all = BitSet::new();
        all.get_mut().grow(count, true);
        let mut common = Allocatable::new();
        let mut subsets = Vec::new();
        let mut deferred = BitSet::new();
        let mut stats = MatchStats::default();
        for pod in pods {
            tokio::task::consume_budget().await;
            let Some(selection) = PoolMatch::select(pool, &pod.constraints, &mut stats).await
            else {
                continue;
            };
            let ids = match selection {
                PoolMatch::All => {
                    match &pod.requests {
                        Some(requests) => requests.add_to(&mut common),
                        None => deferred.clone_from(&all),
                    }
                    continue;
                }
                PoolMatch::Indexed(ids) => ids,
                PoolMatch::Selected {
                    matched,
                    deferred: pending,
                } => {
                    deferred.extend(pending);
                    matched.into_iter().collect()
                }
            };
            match &pod.requests {
                Some(requests) => subsets.push((ids, requests)),
                None => deferred.union_with(&ids),
            }
        }

        if common.is_empty() && subsets.is_empty() && deferred.is_empty() {
            return Self::default();
        }
        let groups = group_offerings(all, common, subsets);
        let mut overhead = Self {
            groups: Vec::with_capacity(groups.len()),
            offerings: vec![(0, Eligibility::Matched); count],
        };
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
