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

//! Share one reflector per resource, scope and watch configuration.

use std::sync::{Arc, Mutex, MutexGuard};

use async_broadcast::{InactiveReceiver, Sender, broadcast};
use futures_util::{Stream, StreamExt};
use kube::Api;
use kube::runtime::reflector::{ObjectRef, Store};
use kube::runtime::watcher::Event;
use kube::runtime::{Controller, WatchStreamExt, reflector, watcher};

use super::shared::recovering_watch;
use super::{Manager, Reconciler, SharedStore, WatchedResource};

const EVENT_BUFFER: usize = 128;

#[derive(Clone)]
enum Change<K> {
    Applied(Arc<K>),
    Deleted(Arc<K>),
}

type Observer<K> = Box<dyn Fn(&Store<K>, &watcher::Result<Event<K>>) + Send + Sync>;

struct Watch<K: WatchedResource> {
    url: String,
    config: watcher::Config,
    cache: SharedStore<K>,
    events: InactiveReceiver<Change<K>>,
    observers: Mutex<Vec<Observer<K>>>,
}

impl<K: WatchedResource> Watch<K> {
    fn observers(&self) -> MutexGuard<'_, Vec<Observer<K>>> {
        self.observers.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn applied(&self) -> impl Stream<Item = Arc<K>> + 'static {
        self.events
            .activate_cloned()
            .filter_map(|change| async move {
                match change {
                    Change::Applied(obj) => Some(obj),
                    Change::Deleted(_) => None,
                }
            })
    }

    fn touched(&self) -> impl Stream<Item = Arc<K>> + 'static {
        self.events.activate_cloned().map(|change| match change {
            Change::Applied(obj) | Change::Deleted(obj) => obj,
        })
    }
}

impl Manager {
    fn watch<K: WatchedResource>(
        &mut self,
        api: &Api<K>,
        config: watcher::Config,
    ) -> Arc<Watch<K>> {
        let api = api.clone();
        let url = api.resource_url().to_owned();
        let options = config.clone();
        let source = recovering_watch(move || watcher(api.clone(), options.clone()));
        self.share(url, config, source)
    }

    fn share<K: WatchedResource>(
        &mut self,
        url: String,
        config: watcher::Config,
        source: impl Stream<Item = watcher::Result<Event<K>>> + Send + 'static,
    ) -> Arc<Watch<K>> {
        if let Some(watch) = self
            .watches
            .iter()
            .filter_map(|entry| entry.downcast_ref::<Arc<Watch<K>>>())
            .find(|watch| watch.url == url && watch.config == config)
        {
            return watch.clone();
        }

        // A shared kube-rs writer retains deleted objects until every reader acknowledges
        // them. Use a single writer and publish changes only after it updates the store.
        let (store, writer) = reflector::store();
        let (cache, observe) = SharedStore::track(store.clone());
        let (mut sender, receiver) = broadcast(EVENT_BUFFER);
        sender.set_await_active(false);
        let watch = Arc::new(Watch {
            url,
            config,
            cache,
            events: receiver.deactivate(),
            observers: Mutex::default(),
        });
        self.watches.push(Box::new(watch.clone()));
        let observed = watch.clone();
        self.add(async move {
            // Registration ends when the manager starts. Never lock on the event path.
            let observers = std::mem::take(&mut *observed.observers());
            let previous = store.clone();
            let source = source.inspect(move |event| {
                for update in &observers {
                    update(&previous, event);
                }
            });
            let events = reflector(writer, source).inspect(observe).default_backoff();
            forward_events(events, store, sender).await;
        });
        watch
    }

    pub(crate) fn store<K: WatchedResource>(&mut self, api: &Api<K>) -> SharedStore<K> {
        self.watch(api, watcher::Config::default()).cache.clone()
    }

    /// Compare watch events with the previous object before the reflector replaces it.
    pub(crate) fn observe<K: WatchedResource>(
        &mut self,
        api: &Api<K>,
        update: impl Fn(&Store<K>, &watcher::Result<Event<K>>) + Send + Sync + 'static,
    ) -> SharedStore<K> {
        let watch = self.watch(api, watcher::Config::default());
        watch.observers().push(Box::new(update));
        watch.cache.clone()
    }
}

async fn forward_events<K: WatchedResource>(
    events: impl Stream<Item = watcher::Result<Event<K>>>,
    store: Store<K>,
    sender: Sender<Change<K>>,
) {
    tokio::pin!(events);
    while let Some(event) = events.next().await {
        let change = match event {
            Err(error) => {
                tracing::warn!(kind = %K::kind(&()), %error, "Watch failed");
                continue;
            }
            Ok(_) if sender.receiver_count() == 0 => continue,
            Ok(Event::Apply(obj)) => Change::Applied(Arc::new(obj)),
            Ok(Event::Delete(obj)) => Change::Deleted(Arc::new(obj)),
            Ok(Event::Init | Event::InitApply(_)) => continue,
            Ok(Event::InitDone) => {
                publish_snapshot(&store, &sender).await;
                continue;
            }
        };
        // The cache must keep updating after the last event consumer leaves.
        let _ = sender.broadcast_direct(change).await;
    }
}

// Publish only the committed snapshot, never a partial relist.
async fn publish_snapshot<K: WatchedResource>(store: &Store<K>, sender: &Sender<Change<K>>) {
    for obj in store.state() {
        if sender.broadcast_direct(Change::Applied(obj)).await.is_err() {
            break;
        }
    }
}

#[must_use = "call register to start the controller with the manager"]
pub(crate) struct ControllerBuilder<'a, R: Reconciler> {
    manager: &'a mut Manager,
    reconciler: R,
    controller: Controller<R::Resource>,
    cache: SharedStore<R::Resource>,
}

impl<'a, R: Reconciler> ControllerBuilder<'a, R> {
    pub(super) fn new(manager: &'a mut Manager, reconciler: R) -> Self {
        let watch = manager.watch(reconciler.api(), reconciler.watch_config());
        let cache = watch.cache.clone();
        let applied = watch
            .applied()
            .filter(|obj| std::future::ready(R::should_enqueue(obj)));
        let controller = Controller::for_shared_stream(applied, cache.store.clone());
        Self {
            manager,
            reconciler,
            controller,
            cache,
        }
    }

    /// The mapper selects primary objects from the controller's store for each event.
    pub(crate) fn watch<K: WatchedResource>(
        mut self,
        api: &Api<K>,
        map: impl Fn(&Store<R::Resource>, &K) -> Vec<ObjectRef<R::Resource>> + Send + Sync + 'static,
    ) -> Self {
        let store = self.controller.store();
        let watch = self.manager.watch(api, watcher::Config::default());
        self.controller = self
            .controller
            .reconcile_all_on(watch.cache.resyncs())
            .watches_shared_stream(watch.touched(), move |event| map(&store, &event));
        self
    }

    pub(crate) fn register(self) -> (Arc<R>, SharedStore<R::Resource>) {
        (
            self.manager.register(self.reconciler, self.controller),
            self.cache,
        )
    }
}

#[cfg(test)]
mod tests;
