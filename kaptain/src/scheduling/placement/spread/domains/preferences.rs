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

//! Bias the first launch of an already packed node without changing its hard requirements.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use k8s_openapi::api::core::v1::Pod;
use kaptain_api::core::v1alpha1::NodeInstance;
use kaptain_api::core::v1alpha1::node_pool::{Requirement, RequirementOperator};
use kaptain_topology::{GroupId, SnapshotMismatch};

use super::{Dimension, Domains, Host, spread_group};
use crate::scheduling::{Placement, Plan, PlannedNode, PodHosts, PoolView, soft_spread};

struct Preference<'a> {
    key: usize,
    values: BTreeSet<&'a str>,
    groups: Vec<GroupId>,
}

impl Plan<'_> {
    pub(crate) async fn prefer_spread<'p>(
        &mut self,
        pools: &[PoolView<'_>],
        hosts: &PodHosts<'_>,
        placement: &Placement<'_>,
        residents: impl Iterator<Item = (&'p Pod, Option<&'p NodeInstance>)>,
    ) -> Result<(), SnapshotMismatch> {
        if placement.assigned.is_none() {
            return Ok(());
        }
        let mut domains = Domains::default();
        let mut preferences = Vec::new();
        let mut plans_per_group = HashMap::new();
        for (index, node) in self.nodes.iter().enumerate() {
            let Some(preference) = domains.preference(node, pools).await? else {
                continue;
            };
            if let Some(group) = preference.single_group() {
                *plans_per_group.entry(group).or_insert(0) += 1;
            }
            preferences.push((index, preference));
        }
        if preferences.is_empty() {
            return Ok(());
        }

        domains.count(residents, hosts).await?;
        for (pod, target) in placement.assigned(hosts) {
            tokio::task::consume_budget().await;
            domains.count_on(pod, target, false)?;
        }
        // Fixed plans contribute peers even when their pods declare no spread rule.
        for node in &self.nodes {
            tokio::task::consume_budget().await;
            let pool = pools[node.pool];
            let ids = node.projected_ids(pool);
            for key in &mut domains.keys {
                if let Some(&id) = ids.first()
                    && let Some(value) = pool.label(id, key.name)
                    && ids.iter().all(|&i| pool.label(i, key.name) == Some(value))
                {
                    key.record_plan(node, pool, value)?;
                }
            }
        }

        for (index, preference) in preferences {
            tokio::task::consume_budget().await;
            let key = &mut domains.keys[preference.key];
            let split_ties = preference
                .single_group()
                .is_some_and(|g| plans_per_group[&g] > 1);
            let values = preference.choose(key, split_ties)?;
            if values.is_empty() {
                continue;
            }
            let node = &mut self.nodes[index];
            // A set of equally good domains leaves the actual choice to the provider.
            if let [value] = values.as_slice() {
                key.record_plan(node, pools[node.pool], value)?;
            }
            node.preference = Some(Requirement {
                key: key.name.into(),
                operator: RequirementOperator::In,
                values,
            });
        }
        Ok(())
    }
}

impl<'a> Domains<'a> {
    async fn preference<'p>(
        &mut self,
        node: &PlannedNode<'a>,
        pools: &[PoolView<'p>],
    ) -> Result<Option<Preference<'p>>, SnapshotMismatch> {
        let mut rules = BTreeMap::<_, Vec<_>>::new();
        for &pod in &node.pods {
            let Some(spec) = &pod.spec else { continue };
            for rule in soft_spread(spec) {
                if let Some(group) = spread_group(pod, spec, rule) {
                    rules.entry(group.name).or_default().push(group);
                }
            }
        }
        let pool = pools[node.pool];
        let mut choices = rules.into_iter().filter_map(|(name, groups)| {
            let values = node.cheapest_domains(pool, name)?;
            Some((values, groups))
        });
        let Some((values, rules)) = choices.next() else {
            return Ok(None);
        };
        // Independently chosen values for two keys might not exist on one offering.
        if choices.next().is_some() {
            return Ok(None);
        }
        let offers = pools
            .iter()
            .flat_map(|&p| (0..p.indices.len()).map(move |id| Host::Offering(p, id)));
        let mut groups = Vec::with_capacity(rules.len());
        let name = rules[0].name;
        for rule in rules {
            let (_, group) = self.group(rule, offers.clone(), &[]).await?;
            groups.push(group);
        }
        Ok(Some(Preference {
            key: self.indices[name],
            values,
            groups,
        }))
    }
}

impl Preference<'_> {
    fn single_group(&self) -> Option<GroupId> {
        let first = *self.groups.first()?;
        self.groups.iter().all(|&g| g == first).then_some(first)
    }

    fn choose(
        &self,
        key: &Dimension<'_>,
        split_ties: bool,
    ) -> Result<Vec<String>, SnapshotMismatch> {
        let counts = key.topology.simulate();
        let mut best = usize::MAX;
        let mut choices = Vec::new();
        for &value in &self.values {
            let Some(domain) = key.topology.lookup(value) else {
                continue;
            };
            let mut score = 0;
            for &group in &self.groups {
                let Some(count) = counts.count_in(group, domain)? else {
                    return Ok(Vec::new());
                };
                score += count;
            }
            if score < best {
                best = score;
                choices.clear();
            }
            if score == best && (!split_ties || choices.is_empty()) {
                choices.push(value);
            }
        }
        if choices.len() == self.values.len() {
            choices.clear();
        }
        Ok(choices.into_iter().map(String::from).collect())
    }
}

impl Dimension<'_> {
    fn record_plan(
        &mut self,
        node: &PlannedNode<'_>,
        pool: PoolView<'_>,
        value: &str,
    ) -> Result<(), SnapshotMismatch> {
        let Some(domain) = self.topology.lookup(value) else {
            return Ok(());
        };
        for pod in &node.pods {
            let matches = self.select(pod, |p| {
                p.scope.includes_all()
                    || node
                        .projected_ids(pool)
                        .iter()
                        .filter(|&&id| pool.label(id, self.name) == Some(value))
                        .all(|&id| Host::Offering(pool, id).included(&p.scope))
            });
            self.topology.record(domain, &matches)?;
        }
        Ok(())
    }
}
