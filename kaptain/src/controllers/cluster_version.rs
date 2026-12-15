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

//! Kubernetes major and minor version shared by concurrent reconciles.

use std::convert::Infallible;
use std::sync::Arc;

use kube::Client;
use tokio::sync::{Mutex, Notify};
use tokio::time::sleep;

use super::defaults::REFRESH_INTERVAL;
use crate::runtime::RETRY_INTERVAL;

type VersionResult = Result<String, Arc<kube::Error>>;

pub(crate) struct ClusterVersion {
    client: Client,
    current: Mutex<Option<VersionResult>>,
    initialized: Notify,
}

impl ClusterVersion {
    pub(crate) fn new(client: Client) -> Self {
        Self {
            client,
            current: Mutex::default(),
            initialized: Notify::new(),
        }
    }

    /// Share the first lookup and skip /version entirely for ID-only templates.
    pub(crate) async fn get(&self) -> VersionResult {
        let mut current = self.current.lock().await;
        if let Some(version) = current.as_ref() {
            return version.clone();
        }
        let version = self.fetch().await;
        *current = Some(version.clone());
        self.initialized.notify_one();
        version
    }

    pub(crate) async fn run_refresh(&self) -> Infallible {
        self.initialized.notified().await;
        loop {
            let interval = match &*self.current.lock().await {
                Some(Ok(_)) => REFRESH_INTERVAL,
                _ => RETRY_INTERVAL,
            };
            sleep(interval).await;
            let version = self.fetch().await;
            *self.current.lock().await = Some(version);
        }
    }

    async fn fetch(&self) -> VersionResult {
        self.client
            .apiserver_version()
            .await
            .map(|info| format!("{}.{}", info.major, info.minor.trim_end_matches('+')))
            .map_err(Arc::new)
    }
}
