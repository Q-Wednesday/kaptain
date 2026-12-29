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

//! Track the validity of a shared reflector snapshot across watch failures and relists.

use std::sync::{Arc, LazyLock};

use async_stream::stream;
use futures_util::{FutureExt, Stream, StreamExt};
use http::StatusCode;
use kube::Resource;
use kube::runtime::reflector::{ObjectRef, Store};
use kube::runtime::watcher::{self, Event};
use tokio::sync::{broadcast, watch};
use tokio::time::timeout;

use super::RETRY_INTERVAL;

type WatchResult<K> = watcher::Result<Event<K>>;

// A slow reader rebuilds its snapshot instead of blocking the reflector.
const CHANGE_BUFFER: usize = 128;
type Change<K> = Option<ObjectRef<K>>;

#[derive(Clone)]
pub(crate) struct SharedStore<K: Resource<DynamicType = ()> + 'static> {
    pub(super) store: Store<K>,
    healthy: watch::Receiver<bool>,
    changes: Arc<LazyLock<broadcast::Sender<Change<K>>>>,
}

pub(crate) struct Changes<K: Resource<DynamicType = ()>>(broadcast::Receiver<Change<K>>);

impl<K: Resource<DynamicType = ()>> Changes<K> {
    /// A delete, relist, watch error or missed update invalidates the snapshot.
    pub(crate) fn all_known(&mut self, mut known: impl FnMut(&ObjectRef<K>) -> bool) -> bool {
        loop {
            match self.0.try_recv() {
                Ok(Some(key)) if known(&key) => {}
                Err(broadcast::error::TryRecvError::Empty) => return true,
                _ => return false,
            }
        }
    }
}

impl<K: Resource<DynamicType = ()> + Clone + 'static> SharedStore<K> {
    /// Observe events after the reflector has updated the store.
    pub(crate) fn track(store: Store<K>) -> (Self, impl FnMut(&WatchResult<K>)) {
        let (health, healthy) = watch::channel(true);
        let changes = Arc::new(LazyLock::<_>::new(|| broadcast::Sender::new(CHANGE_BUFFER)));
        let updates = changes.clone();
        let mut initialized = false;
        let observe = move |event: &WatchResult<K>| {
            if let Some(updates) = LazyLock::get(&updates)
                && updates.receiver_count() > 0
            {
                let change = match event {
                    Ok(Event::Apply(obj)) => Some(ObjectRef::from_obj(obj)),
                    Ok(Event::InitApply(_)) => return,
                    _ => None,
                };
                let _ = updates.send(change);
            }
            let available = *health.borrow();
            match event {
                Err(_) | Ok(Event::Init) if initialized && available => {
                    health.send_replace(false);
                }
                Ok(Event::Apply(_) | Event::Delete(_)) if !available => {
                    health.send_replace(true);
                }
                Ok(Event::InitDone) => {
                    // A relist can remove objects without sending delete events.
                    if initialized || !available {
                        health.send_replace(true);
                    }
                    initialized = true;
                }
                _ => {}
            }
        };
        (
            Self {
                store,
                healthy,
                changes,
            },
            observe,
        )
    }

    /// Subscribe before reading the snapshot so no intervening changes are missed.
    pub(crate) fn changes(&self) -> Changes<K> {
        Changes(self.changes.subscribe())
    }

    /// Only a synchronized snapshot can distinguish a missing object from a failed lookup.
    pub(crate) async fn ready(&self) -> Result<&Store<K>, CacheUnavailable> {
        match timeout(RETRY_INTERVAL, self.store.wait_until_ready()).await {
            Ok(Ok(())) if *self.healthy.borrow() => Ok(&self.store),
            _ => Err(CacheUnavailable),
        }
    }

    pub(crate) async fn get(&self, key: &ObjectRef<K>) -> Result<Option<Arc<K>>, CacheUnavailable> {
        Ok(self.ready().await?.get(key))
    }

    /// For callers that can retry both missing objects and unsynchronized caches later.
    pub(crate) fn get_if_ready(&self, key: &ObjectRef<K>) -> Option<Arc<K>> {
        self.ready().now_or_never()?.ok()?.get(key)
    }

    /// Notify dependents on watch failure, recovery, or completion of a relist.
    pub(crate) fn resyncs(&self) -> impl Stream<Item = ()> + 'static {
        let mut health = self.healthy.clone();
        stream! {
            while health.changed().await.is_ok() {
                yield ();
            }
        }
    }
}

#[derive(Debug)]
pub(crate) struct CacheUnavailable;

/// kube-rs resumes from the last resource version. A quiet reconnect emits no
/// event, so force a fresh list if recovery cannot be confirmed within one retry.
pub(super) fn recovering_watch<K, S>(
    mut start: impl FnMut() -> S,
) -> impl Stream<Item = WatchResult<K>>
where
    S: Stream<Item = WatchResult<K>>,
{
    stream! {
        let mut watch = Box::pin(start());
        let mut next = watch.next().await;
        while let Some(event) = next {
            let Err(error) = event else {
                yield event;
                next = watch.next().await;
                continue;
            };
            let expired = resource_version_expired(&error);
            yield Err(error);

            if !expired && let Ok(resumed) = timeout(RETRY_INTERVAL, watch.next()).await {
                next = resumed;
                continue;
            }
            watch = Box::pin(start());
            next = watch.next().await;
        }
    }
}

fn resource_version_expired(error: &watcher::Error) -> bool {
    match error {
        watcher::Error::WatchStartFailed(kube::Error::Api(status))
        | watcher::Error::WatchFailed(kube::Error::Api(status))
        | watcher::Error::WatchError(status) => status.code == StatusCode::GONE.as_u16(),
        _ => false,
    }
}

#[cfg(test)]
mod tests;
