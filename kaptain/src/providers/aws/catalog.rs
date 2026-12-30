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

//! Register EC2 catalog refreshes and resolve AWS templates against one regional snapshot.

use std::sync::Arc;
use std::time::Duration;

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition;
use kaptain_api::aws::v1alpha1::AWSNodeTemplate;
use kube::ResourceExt;
use tokio::time::sleep;

use super::{AWSProvider, DiscoveryError, InstanceTypeCatalog, ResolvedTemplate};
use crate::labels::{LABEL_ZONE, VolumeAliases};
use crate::model::instance_type::{CapacityType, HourlyPrice, InstanceType};
use crate::providers::NodeTemplate;
use crate::providers::catalog::InstanceCatalog;
use crate::runtime::{Manager, RETRY_INTERVAL};

const INSTANCE_TYPE_INTERVAL: Duration = Duration::from_hours(12);

impl AWSProvider {
    pub(crate) fn register_catalog(self: Arc<Self>, manager: &mut Manager) {
        manager.add(run(self.clone(), Self::refresh_instance_types));
        manager.add(run(self, Self::refresh_spot_prices));
    }
}

impl NodeTemplate for AWSNodeTemplate {
    fn conditions(&self) -> &[Condition] {
        self.status
            .as_ref()
            .map_or(&[], |status| &status.conditions)
    }
}

impl InstanceCatalog for AWSProvider {
    type Template = AWSNodeTemplate;
    type Snapshot = InstanceTypeCatalog;
    type Cached = ResolvedTemplate;

    const VOLUME_TOPOLOGY_ALIASES: VolumeAliases = &[("topology.ebs.csi.aws.com/zone", LABEL_ZONE)];

    async fn snapshot(&self, cpu_baseline: Option<&str>) -> Option<Self::Snapshot> {
        self.instance_types()
            .await?
            .with_cpu_baseline(cpu_baseline)
            .inspect_err(|error| tracing::warn!(cpu_baseline, %error))
            .ok()
    }

    fn resolve(
        snapshot: &Self::Snapshot,
        template: &Self::Template,
        cached: Option<Self::Cached>,
    ) -> Option<(Self::Cached, Arc<[InstanceType]>)> {
        let entry = match snapshot.resolve(template, cached) {
            Ok(entry) => entry,
            Err(error) => {
                tracing::warn!(template = template.name_any(), %error, "Invalid block device mapping");
                return None;
            }
        };
        let types = entry.types.clone();
        Some((entry, types))
    }

    fn price(
        snapshot: &Self::Snapshot,
        instance_type: &str,
        zone: &str,
        capacity_type: CapacityType,
    ) -> Option<HourlyPrice> {
        snapshot.price(instance_type, zone, capacity_type)
    }

    async fn record_interruption(
        &self,
        instance_type: &str,
        zone: &str,
        capacity_type: CapacityType,
    ) {
        self.record_shortages(
            capacity_type,
            vec![(instance_type.to_owned(), zone.to_owned())],
        )
        .await;
    }
}

async fn run(
    provider: Arc<AWSProvider>,
    refresh: impl AsyncFn(&AWSProvider) -> Result<(), DiscoveryError>,
) {
    loop {
        let delay = if let Err(error) = refresh(&provider).await {
            let types_cached = provider.instance_types().await.is_some();
            tracing::warn!(region = provider.region(), %error, types_cached, "EC2 catalog refresh failed");
            RETRY_INTERVAL
        } else {
            INSTANCE_TYPE_INTERVAL
        };
        sleep(delay).await;
    }
}
