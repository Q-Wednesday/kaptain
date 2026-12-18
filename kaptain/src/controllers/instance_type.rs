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

//! Refresh regional data independently and resolve candidates once per batch.

mod pool;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use k8s_openapi::api::apps::v1::DaemonSet;
use kaptain_api::v1alpha1::node_pool::PoolLifecycle;
use kaptain_api::v1alpha1::{AWSNodeTemplate, NodePool};
use kube::runtime::reflector::ObjectRef;
use kube::{Api, Client, Resource, ResourceExt};
use tokio::time::sleep;

pub(super) use self::pool::PoolResources;
use self::pool::{DaemonSets, PoolCandidates};
use super::conditions::{READY, STATUS_TRUE, condition_status};
use super::node_template::NodeTemplate;
use crate::providers::aws::{AWSProvider, DiscoveryError, ResolvedTemplate};
use crate::runtime::{Manager, RETRY_INTERVAL, SharedStore};

const INSTANCE_TYPE_INTERVAL: Duration = Duration::from_hours(12);

pub(super) struct Candidates {
    provider: Arc<AWSProvider>,
    pools: SharedStore<NodePool>,
    daemon_sets: SharedStore<DaemonSet>,
    templates: SharedStore<AWSNodeTemplate>,
    cache: ResolvedCandidates,
}

#[derive(Default)]
pub(super) struct ResolvedCandidates {
    daemon_sets: Vec<Arc<DaemonSet>>,
    pub(super) templates: BTreeMap<String, ResolvedTemplate>,
    pub(super) pools: BTreeMap<String, PoolCandidates>,
}

pub(super) fn register(
    manager: &mut Manager,
    kube_client: Client,
    template_api: &Api<AWSNodeTemplate>,
    provider: Arc<AWSProvider>,
) -> Candidates {
    manager.add(run(
        provider.clone(),
        INSTANCE_TYPE_INTERVAL,
        AWSProvider::refresh_instance_types,
    ));
    manager.add(run(
        provider.clone(),
        INSTANCE_TYPE_INTERVAL,
        AWSProvider::refresh_spot_prices,
    ));
    Candidates {
        provider,
        pools: manager.store(&Api::all(kube_client.clone())),
        daemon_sets: manager.store(&Api::all(kube_client)),
        templates: manager.store(template_api),
        cache: ResolvedCandidates::default(),
    }
}

impl Candidates {
    pub(super) async fn daemon_sets(&self) -> Option<Vec<Arc<DaemonSet>>> {
        Some(
            self.daemon_sets
                .ready()
                .await
                .ok()?
                .state_filter(|ds| ds.metadata.deletion_timestamp.is_none()),
        )
    }

    /// Resolve each referenced template once from the same catalog snapshot.
    pub(super) async fn resolve(
        &mut self,
        usage: &HashMap<String, PoolResources>,
        daemon_sets: Vec<Arc<DaemonSet>>,
    ) -> Option<&ResolvedCandidates> {
        let pools = self.pools.ready().await.ok()?;
        let templates = self.templates.ready().await.ok()?;
        let catalog = self.provider.instance_types().await?;
        let mut by_template = BTreeMap::new();
        for pool in pools.state_filter(active_pool) {
            by_template
                .entry(pool.spec.template_ref.name.clone())
                .or_insert_with(Vec::new)
                .push(pool);
        }

        let mut resolved = ResolvedCandidates {
            daemon_sets,
            ..Default::default()
        };
        let mut daemons = DaemonSets::new(&mut resolved.daemon_sets, &self.cache.daemon_sets);
        for (name, pools) in by_template {
            let Some(template) = templates.get(&ObjectRef::new(&name)) else {
                continue;
            };
            if template.metadata.deletion_timestamp.is_some()
                || condition_status(template.conditions(), READY, template.metadata.generation)
                    != STATUS_TRUE
            {
                continue;
            }
            let entry = match catalog.resolve(&template, self.cache.templates.remove(&name)) {
                Ok(entry) => entry,
                Err(error) => {
                    tracing::warn!(template = name, %error, "Invalid block device mapping");
                    continue;
                }
            };
            for pool in pools {
                let pool_name = pool.name_any();
                let cached = self.cache.pools.remove(&pool_name);
                let used = usage.get(&pool_name).copied().unwrap_or_default();
                let mut candidates =
                    PoolCandidates::resolve(pool, entry.types.clone(), cached, used);
                candidates.reserve_daemons(&mut daemons).await;
                resolved.pools.insert(pool_name, candidates);
            }
            resolved.templates.insert(name, entry);
        }
        // Drop entries for deleted, unready or no longer referenced templates.
        self.cache = resolved;
        Some(&self.cache)
    }
}

fn active_pool(pool: &NodePool) -> bool {
    pool.metadata.deletion_timestamp.is_none()
        && matches!(pool.spec.lifecycle, PoolLifecycle::Active)
        && pool.spec.template_ref.kind == AWSNodeTemplate::kind(&())
        && pool.status.as_ref().is_some_and(|status| {
            condition_status(&status.conditions, READY, pool.metadata.generation) == STATUS_TRUE
        })
}

async fn run(
    provider: Arc<AWSProvider>,
    interval: Duration,
    refresh: impl AsyncFn(&AWSProvider) -> Result<(), DiscoveryError>,
) {
    loop {
        let delay = if let Err(error) = refresh(&provider).await {
            let types_cached = provider.instance_types().await.is_some();
            tracing::warn!(region = provider.region(), %error, types_cached, "EC2 catalog refresh failed");
            RETRY_INTERVAL
        } else {
            interval
        };
        sleep(delay).await;
    }
}
