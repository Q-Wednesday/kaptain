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

//! Register typed reconcilers and drive their kube-runtime controllers together.

use std::convert::Infallible;
use std::error::Error;
use std::fmt::Debug;
use std::future::pending;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::future::{BoxFuture, join_all};
use kube::core::ApiResource;
use kube::runtime::controller::{Action, Config};
use kube::runtime::reflector::Store;
use kube::runtime::{Controller, watcher};
use kube::{Api, Resource};
use serde::de::DeserializeOwned;

const DEFAULT_MAX_CONCURRENT_RECONCILES: u16 = 100;
pub(crate) const RETRY_INTERVAL: Duration = Duration::from_secs(30);
pub(crate) const CONFLICT_RETRY_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) trait Reconciler: Send + Sync + 'static {
    type Resource: Resource<DynamicType = ()>
        + Clone
        + Debug
        + DeserializeOwned
        + Send
        + Sync
        + 'static;
    type Error: ErrorPolicy;

    fn api(&self) -> &Api<Self::Resource>;

    fn reconcile(
        &self,
        resource: Arc<Self::Resource>,
    ) -> impl Future<Output = Result<Action, Self::Error>> + Send;

    /// Background work runs until the controller stops and drops this future.
    fn background(&self, _store: Store<Self::Resource>) -> impl Future<Output = Infallible> + Send {
        pending()
    }
}

pub(crate) trait ErrorPolicy: Error + Send + 'static {
    fn retry_action(&self) -> Action;
}

impl ErrorPolicy for kube::Error {
    fn retry_action(&self) -> Action {
        match self {
            Self::Api(status) if status.is_not_found() => Action::await_change(),
            Self::Api(status) if status.is_conflict() => Action::requeue(CONFLICT_RETRY_INTERVAL),
            _ => Action::requeue(RETRY_INTERVAL),
        }
    }
}

#[derive(Default)]
pub(crate) struct Manager {
    controllers: Vec<BoxFuture<'static, ()>>,
}

impl Manager {
    pub(crate) fn register<R: Reconciler>(&mut self, reconciler: R) -> ApiResource {
        self.controllers.push(Box::pin(run_controller(reconciler)));
        ApiResource::erase::<R::Resource>(&())
    }

    pub(crate) async fn run(self) {
        join_all(self.controllers).await;
    }
}

async fn run_controller<R: Reconciler>(reconciler: R) {
    let controller = Controller::new(reconciler.api().clone(), watcher::Config::default())
        .with_config(Config::default().concurrency(DEFAULT_MAX_CONCURRENT_RECONCILES))
        .shutdown_on_signal();
    let store = controller.store();
    let reconciler = Arc::new(reconciler);
    let reconciles = controller
        .run(
            |object, ctx| async move { ctx.reconcile(object).await },
            |_, error, _| error.retry_action(),
            reconciler.clone(),
        )
        .for_each(|result| async move {
            if let Err(error) = result {
                tracing::warn!(kind = %R::Resource::kind(&()), %error, "Reconciliation failed");
            }
        });

    tokio::select! {
        () = reconciles => {}
        never = reconciler.background(store) => match never {},
    }
}
