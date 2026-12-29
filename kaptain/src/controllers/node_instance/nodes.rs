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
use std::fmt::Debug;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use k8s_openapi::api::core::v1::Node;
use kaptain_api::core::v1alpha1::NodeInstance;
use kube::api::ListParams;
use kube::core::FinalizerExt;
use kube::runtime::reflector::{ObjectRef, Store};
use kube::{Api, ResourceExt};
use serde::de::DeserializeOwned;
use tokio::sync::Mutex as AsyncMutex;

use super::{Error, FINALIZER};
use crate::controllers::conditions::{READY, has_condition};
use crate::model::node::provider_id;
use crate::runtime::{Changes, SharedStore};

const LIST_PAGE_SIZE: u32 = 500;

pub(super) struct Registrations {
    nodes: SharedStore<Node>,
    // Keep the reverse lookup after initialization so deleting the Node can also retire its NI.
    instances: Mutex<HashMap<String, ObjectRef<NodeInstance>>>,
    index: Mutex<NodeIndex>,
    confirmation: LiveList,
}

impl Registrations {
    pub(super) fn new(nodes: SharedStore<Node>) -> Self {
        Self {
            nodes,
            instances: Mutex::default(),
            index: Mutex::default(),
            confirmation: LiveList::default(),
        }
    }

    fn instances(&self) -> MutexGuard<'_, HashMap<String, ObjectRef<NodeInstance>>> {
        self.instances.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn track(&self, id: &str, ni: &NodeInstance) {
        self.instances().insert(id.into(), ObjectRef::from_obj(ni));
    }

    pub(super) fn for_node(
        &self,
        store: &Store<NodeInstance>,
        node: &Node,
    ) -> Vec<ObjectRef<NodeInstance>> {
        let Some(id) = provider_id(node) else {
            return Vec::new();
        };
        let Some(key) = self.instances().get(id).cloned() else {
            return Vec::new();
        };
        // Ignore kubelet heartbeats after registration.
        if node.metadata.deletion_timestamp.is_none()
            && node.has_finalizer(FINALIZER)
            && store.get(&key).is_some_and(|ni| has_condition(&ni, READY))
        {
            return Vec::new();
        }
        vec![key]
    }

    pub(super) fn remove(&self, ni: &NodeInstance) {
        if let Some(id) = ni.status.as_ref().and_then(|s| s.provider_id.as_deref()) {
            self.instances().remove(id);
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

    pub(super) async fn confirmed_missing(&self, api: &Api<Node>, id: &str) -> Result<bool, Error> {
        let ids = self.confirmation.keys(api, provider_id).await?;
        Ok(!ids.contains(id) && self.matching(id).await?.is_empty())
    }

    pub(super) async fn resolve_node(
        &self,
        api: &Api<Node>,
        id: &str,
    ) -> Result<Option<Node>, Error> {
        // Names can be reused. Verify the indexed match against the live Node before any writes.
        let matches = self.matching(id).await?;
        match matches.as_slice() {
            [] if self.confirmed_missing(api, id).await? => Ok(None),
            [node] => {
                let live = api.get_opt(&node.name_any()).await?;
                if live.as_ref().and_then(provider_id) != Some(id) {
                    return Err(Error::Draining);
                }
                Ok(live)
            }
            _ => Err(Error::Draining),
        }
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

#[derive(Default)]
pub(super) struct LiveList(AsyncMutex<Option<Snapshot>>);

struct Snapshot {
    started: Instant,
    keys: Arc<HashSet<String>>,
}

impl LiveList {
    // Only callers already waiting when the list began may share its observation of absence.
    pub(super) async fn keys<K: Clone + Debug + DeserializeOwned>(
        &self,
        api: &Api<K>,
        key: fn(&K) -> Option<&str>,
    ) -> Result<Arc<HashSet<String>>, kube::Error> {
        let requested = Instant::now();
        let mut batch = self.0.lock().await;
        if let Some(snapshot) = batch.as_ref()
            && snapshot.started >= requested
        {
            return Ok(snapshot.keys.clone());
        }
        tokio::task::yield_now().await;
        let started = Instant::now();
        let mut params = ListParams::default().limit(LIST_PAGE_SIZE);
        let mut keys = HashSet::new();
        loop {
            let page = api.list(&params).await?;
            keys.extend(page.items.iter().filter_map(key).map(str::to_owned));
            let Some(token) = page.metadata.continue_.filter(|t| !t.is_empty()) else {
                break;
            };
            params.continue_token = Some(token);
        }
        let keys = Arc::new(keys);
        *batch = Some(Snapshot {
            started,
            keys: keys.clone(),
        });
        Ok(keys)
    }
}
