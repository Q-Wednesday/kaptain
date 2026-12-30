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

//! Cloud-agnostic instance catalog contract consumed by scheduling and interruption handling.

use std::sync::Arc;

use super::NodeTemplate;
use crate::labels::VolumeAliases;
use crate::model::instance_type::{CapacityType, HourlyPrice, InstanceType};

pub(crate) trait InstanceCatalog: Send + Sync + 'static {
    type Template: NodeTemplate;
    type Snapshot: Send;
    type Cached: Send;

    /// Applied only when matching volume constraints against catalog or in-flight capacity.
    const VOLUME_TOPOLOGY_ALIASES: VolumeAliases = &[];

    /// A missing catalog defers the batch.
    fn snapshot(
        &self,
        cpu_baseline: Option<&str>,
    ) -> impl Future<Output = Option<Self::Snapshot>> + Send;

    /// Validate any cached result against the snapshot. Failure skips only this template.
    fn resolve(
        snapshot: &Self::Snapshot,
        template: &Self::Template,
        cached: Option<Self::Cached>,
    ) -> Option<(Self::Cached, Arc<[InstanceType]>)>;

    /// Look up the cached hourly price for a running offering from the same snapshot.
    fn price(
        snapshot: &Self::Snapshot,
        instance_type: &str,
        zone: &str,
        capacity_type: CapacityType,
    ) -> Option<HourlyPrice>;

    /// Temporarily mark an interrupted offering unavailable so replacements avoid it.
    fn record_interruption(
        &self,
        instance_type: &str,
        zone: &str,
        capacity_type: CapacityType,
    ) -> impl Future<Output = ()> + Send;
}
