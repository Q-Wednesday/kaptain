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

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use kaptain_api::v1alpha1::node_pool::PoolLifecycle;
use kaptain_api::v1alpha1::{AWSNodeTemplate, NodePool};
use kube::runtime::reflector::ObjectRef;
use kube::{Api, Client, Resource};
use tokio::time::sleep;

use super::conditions::{READY, STATUS_TRUE, condition_status};
use super::node_template::NodeTemplate;
use crate::providers::aws::{AWSProvider, DiscoveryError, ResolvedTemplate};
use crate::runtime::{Manager, RETRY_INTERVAL, SharedStore};

const INSTANCE_TYPE_INTERVAL: Duration = Duration::from_hours(12);

pub(super) struct Candidates {
    provider: Arc<AWSProvider>,
    pools: SharedStore<NodePool>,
    templates: SharedStore<AWSNodeTemplate>,
    cache: BTreeMap<String, ResolvedTemplate>,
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
        pools: manager.store(&Api::all(kube_client)),
        templates: manager.store(template_api),
        cache: BTreeMap::new(),
    }
}

impl Candidates {
    /// Resolve each referenced template once from the same catalog snapshot.
    pub(super) async fn resolve(&mut self) -> Option<&BTreeMap<String, ResolvedTemplate>> {
        let pools = self.pools.ready().await.ok()?;
        let templates = self.templates.ready().await.ok()?;
        let catalog = self.provider.instance_types().await?;
        let names: BTreeSet<_> = pools
            .state_filter(active_pool)
            .into_iter()
            .map(|pool| pool.spec.template_ref.name.clone())
            .collect();
        let mut candidates = BTreeMap::new();
        for name in names {
            let Some(template) = templates.get(&ObjectRef::new(&name)) else {
                continue;
            };
            if template.metadata.deletion_timestamp.is_some()
                || condition_status(template.conditions(), READY, template.metadata.generation)
                    != STATUS_TRUE
            {
                continue;
            }
            let entry = match catalog.resolve(&template, self.cache.remove(&name)) {
                Ok(entry) => entry,
                Err(error) => {
                    tracing::warn!(template = name, %error, "Invalid block device mapping");
                    continue;
                }
            };
            candidates.insert(name, entry);
        }
        // Drop entries for deleted, unready or no longer referenced templates.
        self.cache = candidates;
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
