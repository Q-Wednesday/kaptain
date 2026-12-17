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

//! Refresh a single regional catalog independently of template and Pod events.

use std::sync::Arc;
use std::time::Duration;

use tokio::time::sleep;

use crate::providers::aws::{AWSProvider, DiscoveryError};
use crate::runtime::{Manager, RETRY_INTERVAL};

const INSTANCE_TYPE_INTERVAL: Duration = Duration::from_hours(12);

pub(super) fn register(manager: &mut Manager, provider: Arc<AWSProvider>) {
    manager.add(run(
        provider.clone(),
        INSTANCE_TYPE_INTERVAL,
        AWSProvider::refresh_instance_types,
    ));
    manager.add(run(
        provider,
        INSTANCE_TYPE_INTERVAL,
        AWSProvider::refresh_spot_prices,
    ));
}

async fn run(
    provider: Arc<AWSProvider>,
    interval: Duration,
    refresh: impl AsyncFn(&AWSProvider) -> Result<(), DiscoveryError>,
) {
    loop {
        let delay = match refresh(&provider).await {
            Ok(()) => interval,
            Err(error) => {
                let types_cached = provider.instance_types().await.is_some();
                tracing::warn!(region = provider.region(), %error, types_cached, "EC2 catalog refresh failed");
                RETRY_INTERVAL
            }
        };
        sleep(delay).await;
    }
}
