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

use std::collections::{BTreeMap, BTreeSet};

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
        let [node] = self.nodes.as_mut_slice() else {
            return Ok(());
        };
        // Resident counts alone are sufficient only when the batch has no other destinations.
        if placement.ready != 0 || placement.in_flight != 0 {
            return Ok(());
        }
        let mut domains = Domains::default();
        let Some(preference) = domains.preference(node, pools).await? else {
            return Ok(());
        };
        domains.count(residents, hosts).await?;
        let key = &domains.keys[preference.key];
        let values = preference.choose(key)?;
        if !values.is_empty() {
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
    fn choose(&self, key: &Dimension<'_>) -> Result<Vec<String>, SnapshotMismatch> {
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
            if score == best {
                choices.push(value);
            }
        }
        if choices.len() == self.values.len() {
            choices.clear();
        }
        Ok(choices.into_iter().map(String::from).collect())
    }
}
