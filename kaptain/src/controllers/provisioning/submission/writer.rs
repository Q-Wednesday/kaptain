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

//! Bounded concurrent NodeInstance writes and watch-lag reconciliation.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::{self, StreamExt};
use http::StatusCode;
use kaptain_api::core::v1alpha1::NodeInstance;
use kube::api::PostParams;
use kube::runtime::reflector::{ObjectRef, Store};
use kube::{Api, ResourceExt};
use tokio::time::{Instant, timeout};

use crate::labels::LABEL_NODE_POOL;

pub(super) const MAX_CREATES: usize = 16;
const API_TIMEOUT: Duration = Duration::from_secs(30);
const WATCH_GRACE: Duration = Duration::from_secs(30);

pub(in crate::controllers::provisioning) struct Writer {
    api: Api<NodeInstance>,
    pub(in crate::controllers::provisioning) pending: HashMap<String, Pending>,
}

pub(in crate::controllers::provisioning) enum Pending {
    Created(Arc<NodeInstance>, Instant),
    Uncertain(Arc<NodeInstance>),
}

impl Pending {
    fn created(instance: NodeInstance) -> Self {
        Self::Created(Arc::new(instance), Instant::now())
    }

    fn instance(&self) -> &Arc<NodeInstance> {
        match self {
            Self::Created(instance, _) | Self::Uncertain(instance) => instance,
        }
    }

    fn needs_check(&self) -> bool {
        match self {
            Self::Created(_, at) => at.elapsed() >= WATCH_GRACE,
            Self::Uncertain(_) => true,
        }
    }
}

impl Writer {
    pub(in crate::controllers::provisioning) fn new(api: Api<NodeInstance>) -> Self {
        Self {
            api,
            pending: HashMap::new(),
        }
    }

    pub(super) async fn confirm_missing(&mut self, store: &Store<NodeInstance>) {
        let names: Vec<_> = self
            .pending
            .iter()
            .filter(|(name, pending)| {
                pending.needs_check() && store.get(&ObjectRef::new(name)).is_none()
            })
            .map(|(name, _)| name.clone())
            .collect();
        if names.is_empty() {
            return;
        }
        let api = &self.api;
        let mut checks = stream::iter(names)
            .map(|name| async move {
                let result = timeout(API_TIMEOUT, api.get_opt(&name)).await;
                (name, result)
            })
            .buffer_unordered(MAX_CREATES);
        while let Some((name, result)) = checks.next().await {
            match result {
                Ok(Ok(Some(instance))) => {
                    self.pending.insert(name, Pending::created(instance));
                }
                Ok(Ok(None)) => {
                    self.pending.remove(&name);
                }
                Ok(Err(error)) => {
                    tracing::warn!(instance = name, %error, "Could not confirm NodeInstance creation")
                }
                Err(error) => {
                    tracing::warn!(instance = name, %error, "NodeInstance lookup timed out")
                }
            }
        }
    }

    pub(super) fn with_pending(
        &mut self,
        mut instances: Vec<Arc<NodeInstance>>,
    ) -> Vec<Arc<NodeInstance>> {
        if !self.pending.is_empty() {
            for instance in &instances {
                if let Some(name) = &instance.metadata.name {
                    self.pending.remove(name);
                }
            }
            instances.extend(self.pending.values().map(|p| p.instance().clone()));
        }
        instances
    }

    pub(super) async fn write(
        &mut self,
        requests: Vec<NodeInstance>,
        mut on_accept: impl FnMut(&NodeInstance),
    ) -> bool {
        let mut accepted = true;
        let api = &self.api;
        let mut writes = stream::iter(requests)
            .map(|instance| async move { (instance.name_any(), create(api, instance).await) })
            .buffer_unordered(MAX_CREATES);
        while let Some((name, result)) = writes.next().await {
            match result {
                Ok(pending) => {
                    on_accept(pending.instance());
                    self.pending.insert(name, pending);
                }
                Err(error) => {
                    accepted = false;
                    tracing::warn!(instance = name, %error, "NodeInstance creation rejected")
                }
            }
        }
        accepted
    }
}

pub(in crate::controllers::provisioning) fn acknowledge(
    pending: &mut HashMap<String, Pending>,
    key: &ObjectRef<NodeInstance>,
) -> bool {
    match pending.get(&key.name) {
        Some(Pending::Created(instance, _))
            if key.extra.resource_version.is_some()
                && instance.metadata.resource_version == key.extra.resource_version =>
        {
            pending.remove(&key.name);
            true
        }
        _ => false,
    }
}

async fn create(api: &Api<NodeInstance>, instance: NodeInstance) -> Result<Pending, kube::Error> {
    let name = instance.metadata.name.as_deref();
    let params = PostParams::default();
    match timeout(API_TIMEOUT, api.create(&params, &instance)).await {
        Ok(Ok(created)) => {
            tracing::info!(
                instance = name,
                pool = created.labels().get(LABEL_NODE_POOL),
                "Created NodeInstance"
            );
            return Ok(Pending::created(created));
        }
        Ok(Err(error)) => {
            // A conflict can be our earlier write. Confirm it by name just like a timeout.
            if let kube::Error::Api(status) = &error
                && let Ok(code) = StatusCode::from_u16(status.code)
                && code.is_client_error()
                && !matches!(code, StatusCode::CONFLICT | StatusCode::REQUEST_TIMEOUT)
            {
                return Err(error);
            }
            tracing::warn!(instance = name, %error, "Uncertain NodeInstance creation");
        }
        Err(error) => tracing::warn!(instance = name, %error, "NodeInstance creation timed out"),
    }
    Ok(Pending::Uncertain(Arc::new(instance)))
}
