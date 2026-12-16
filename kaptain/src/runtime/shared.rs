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

use std::sync::Arc;

use async_stream::stream;
use futures_util::{Stream, StreamExt};
use http::StatusCode;
use kube::Resource;
use kube::runtime::reflector::{ObjectRef, Store};
use kube::runtime::watcher::{self, Event};
use tokio::sync::watch;
use tokio::time::timeout;

use super::RETRY_INTERVAL;

type WatchResult<K> = watcher::Result<Event<K>>;

#[derive(Clone)]
pub(crate) struct SharedStore<K: Resource<DynamicType = ()> + 'static> {
    pub(super) store: Store<K>,
    healthy: watch::Receiver<bool>,
}

impl<K: Resource<DynamicType = ()> + Clone + 'static> SharedStore<K> {
    /// Observe events after the reflector has updated the store.
    pub(crate) fn track(store: Store<K>) -> (Self, impl FnMut(&WatchResult<K>)) {
        let (health, healthy) = watch::channel(true);
        let mut initialized = false;
        let observe = move |event: &WatchResult<K>| {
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
        (Self { store, healthy }, observe)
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
            match event {
                Ok(event) => yield Ok(event),
                Err(error) => {
                    let expired = resource_version_expired(&error);
                    yield Err(error);

                    if !expired && let Ok(resumed) = timeout(RETRY_INTERVAL, watch.next()).await {
                        next = resumed;
                        continue;
                    }
                    watch = Box::pin(start());
                }
            }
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
