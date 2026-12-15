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

//! Map changes from multiple resources into one controller's reconcile queue.

use kube::Api;
use kube::runtime::reflector::{ObjectRef, Store};
use kube::runtime::{Controller, watcher};

use super::{Manager, Reconciler, SharedWatch, WatchedResource};

pub(crate) enum Watch<K: WatchedResource> {
    Api(Api<K>),
    Shared(SharedWatch<K>),
}

impl<K: WatchedResource> From<Api<K>> for Watch<K> {
    fn from(api: Api<K>) -> Self {
        Self::Api(api)
    }
}

impl<K: WatchedResource> From<SharedWatch<K>> for Watch<K> {
    fn from(watch: SharedWatch<K>) -> Self {
        Self::Shared(watch)
    }
}

#[must_use = "call register to start the controller with the manager"]
pub(crate) struct ControllerBuilder<'a, R: Reconciler> {
    manager: &'a mut Manager,
    reconciler: R,
    controller: Controller<R::Resource>,
}

impl<'a, R: Reconciler> ControllerBuilder<'a, R> {
    pub(super) fn new(manager: &'a mut Manager, reconciler: R) -> Self {
        let controller = Controller::new(reconciler.api().clone(), watcher::Config::default());
        Self {
            manager,
            reconciler,
            controller,
        }
    }

    /// The mapper selects primary objects from the controller's store for each event.
    pub(crate) fn watch<K: WatchedResource>(
        mut self,
        source: impl Into<Watch<K>>,
        map: impl Fn(&Store<R::Resource>, &K) -> Vec<ObjectRef<R::Resource>> + Send + Sync + 'static,
    ) -> Self {
        let store = self.controller.store();
        self.controller = match source.into() {
            Watch::Api(api) => {
                self.controller
                    .watches(api, watcher::Config::default(), move |event| {
                        map(&store, &event)
                    })
            }
            Watch::Shared(SharedWatch { cache, events }) => self
                .controller
                .reconcile_all_on(cache.resyncs())
                .watches_shared_stream(events, move |event| map(&store, &event)),
        };
        self
    }

    pub(crate) fn register(self) {
        self.manager.register(self.reconciler, self.controller);
    }
}
