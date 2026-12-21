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

//! Route Node events and resolve provider IDs from the shared Node watch.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use k8s_openapi::api::core::v1::Node;
use kaptain_api::v1alpha1::NodeInstance;
use kube::Api;
use kube::api::ListParams;
use kube::runtime::reflector::{ObjectRef, Store};
use tokio::sync::Mutex as AsyncMutex;

use super::Error;
use crate::model::node::provider_id;
use crate::runtime::{Changes, SharedStore};

const NODE_PAGE_SIZE: u32 = 500;

pub(super) struct Registrations {
    nodes: SharedStore<Node>,
    // Only uninitialized instances need Node events. The primary watch restores this map.
    pending: Mutex<HashMap<String, ObjectRef<NodeInstance>>>,
    index: Mutex<NodeIndex>,
    confirmation: AsyncMutex<Option<(Instant, HashSet<String>)>>,
}

impl Registrations {
    pub(super) fn new(nodes: SharedStore<Node>) -> Self {
        Self {
            nodes,
            pending: Mutex::default(),
            index: Mutex::default(),
            confirmation: AsyncMutex::default(),
        }
    }

    fn pending(&self) -> MutexGuard<'_, HashMap<String, ObjectRef<NodeInstance>>> {
        self.pending.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn track(&self, id: &str, ni: &NodeInstance) {
        self.pending().insert(id.into(), ObjectRef::from_obj(ni));
    }

    pub(super) fn for_node(&self, node: &Node) -> Vec<ObjectRef<NodeInstance>> {
        let Some(id) = provider_id(node) else {
            return Vec::new();
        };
        self.pending().get(id).cloned().into_iter().collect()
    }

    pub(super) fn remove(&self, ni: &NodeInstance) {
        if let Some(id) = ni.status.as_ref().and_then(|s| s.provider_id.as_deref()) {
            self.pending().remove(id);
        }
    }

    pub(super) async fn matching(&self, id: &str) -> Result<Vec<Arc<Node>>, Error> {
        let store = self
            .nodes
            .ready()
            .await
            .map_err(|_| Error::Invalid("Node cache is unavailable"))?;
        let mut index = self.index.lock().unwrap_or_else(|e| e.into_inner());
        index.refresh(&self.nodes, store);
        Ok(index
            .by_id
            .get(id)
            .into_iter()
            .flatten()
            .filter_map(|key| store.get(key))
            .filter(|node| provider_id(node) == Some(id))
            .collect())
    }

    // Only share a live List with callers already waiting when it began.
    // A later timeout must never reuse an earlier observation of absence.
    pub(super) async fn confirmed_missing(&self, api: &Api<Node>, id: &str) -> Result<bool, Error> {
        let requested = Instant::now();
        let mut batch = self.confirmation.lock().await;
        if batch
            .as_ref()
            .is_none_or(|(started, _)| *started < requested)
        {
            tokio::task::yield_now().await;
            let started = Instant::now();
            *batch = Some((started, live_provider_ids(api).await?));
        }
        let missing = batch.as_ref().is_some_and(|(_, ids)| !ids.contains(id));
        drop(batch);
        Ok(missing && self.matching(id).await?.is_empty())
    }
}

#[derive(Default)]
struct NodeIndex {
    changes: Option<Changes<Node>>,
    by_id: HashMap<String, Vec<ObjectRef<Node>>>,
}

impl NodeIndex {
    fn refresh(&mut self, nodes: &SharedStore<Node>, store: &Store<Node>) {
        fn record(by_id: &mut HashMap<String, Vec<ObjectRef<Node>>>, node: &Node) {
            if let Some(id) = provider_id(node) {
                let keys = by_id.entry(id.to_owned()).or_default();
                let key = ObjectRef::from_obj(node);
                if !keys.contains(&key) {
                    keys.push(key);
                }
            }
        }
        if let Some(changes) = &mut self.changes
            && changes.all_known(|key| {
                let Some(node) = store.get(key) else {
                    return false;
                };
                record(&mut self.by_id, &node);
                true
            })
        {
            return;
        }
        // A delete, relist or missed event invalidates the index. Subscribe before reading.
        self.changes = Some(nodes.changes());
        self.by_id.clear();
        for node in store.state() {
            record(&mut self.by_id, &node);
        }
    }
}

async fn live_provider_ids(api: &Api<Node>) -> Result<HashSet<String>, kube::Error> {
    let mut params = ListParams::default().limit(NODE_PAGE_SIZE);
    let mut ids = HashSet::new();
    loop {
        let page = api.list(&params).await?;
        ids.extend(page.items.iter().filter_map(provider_id).map(str::to_owned));
        let Some(token) = page.metadata.continue_.filter(|t| !t.is_empty()) else {
            return Ok(ids);
        };
        params.continue_token = Some(token);
    }
}
