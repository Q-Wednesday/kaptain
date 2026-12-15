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

//! Run typed controllers and their supporting tasks until shutdown.

use std::error::Error;
use std::fmt::Debug;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::future::{BoxFuture, join_all};
use futures_util::stream::FuturesUnordered;
use kube::runtime::controller::{Action, Config};
use kube::runtime::reflector::Store;
use kube::runtime::{Controller, watcher};
use kube::{Api, Resource};
use serde::de::DeserializeOwned;
use tokio::sync::Notify;
use tokio::time::interval;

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
    tasks: FuturesUnordered<BoxFuture<'static, ()>>,
    shutdown: Arc<Notify>,
}

impl Manager {
    /// Return the same reconciler and cache used by the controller.
    pub(crate) fn register<R: Reconciler>(
        &mut self,
        reconciler: R,
    ) -> (Arc<R>, Store<R::Resource>) {
        let controller = Controller::new(reconciler.api().clone(), watcher::Config::default())
            .graceful_shutdown_on(self.shutdown.clone().notified_owned());
        let store = controller.store();
        let reconciler = Arc::new(reconciler);
        self.controllers
            .push(Box::pin(run_controller(controller, reconciler.clone())));
        (reconciler, store)
    }

    pub(crate) fn add(&mut self, task: impl Future<Output = ()> + Send + 'static) {
        self.tasks.push(Box::pin(task));
    }

    /// Wait a full period before the first run and after each completed run.
    pub(crate) fn add_periodic<F>(
        &mut self,
        period: Duration,
        mut task: impl FnMut() -> F + Send + 'static,
    ) where
        F: Future<Output = ()> + Send,
    {
        self.add(async move {
            let mut ticker = interval(period);
            loop {
                ticker.reset();
                ticker.tick().await;
                task().await;
            }
        });
    }

    pub(crate) async fn run(self) -> io::Result<()> {
        self.run_with_signals(shutdown_signal).await
    }

    async fn run_with_signals<F>(self, mut signal: impl FnMut() -> F) -> io::Result<()>
    where
        F: Future<Output = io::Result<()>>,
    {
        let mut controllers = join_all(self.controllers);
        let mut tasks = self.tasks;
        let shutdown = signal();
        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                biased;
                result = &mut shutdown => {
                    result?;
                    break;
                }
                _ = &mut controllers => return Ok(()),
                Some(()) = tasks.next() => {}
            }
        }

        // Stop cache consumers before the controllers stop updating their stores.
        drop(tasks);
        self.shutdown.notify_waiters();
        tracing::info!("Draining controllers");
        tokio::select! {
            _ = controllers => Ok(()),
            result = signal() => {
                result?;
                tracing::warn!("Forcing controller shutdown");
                Ok(())
            }
        }
    }
}

async fn shutdown_signal() -> io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

async fn run_controller<R: Reconciler>(controller: Controller<R::Resource>, reconciler: Arc<R>) {
    controller
        .with_config(Config::default().concurrency(DEFAULT_MAX_CONCURRENT_RECONCILES))
        .run(
            |object, ctx| async move { ctx.reconcile(object).await },
            |_, error, _| error.retry_action(),
            reconciler,
        )
        .for_each(|result| async move {
            if let Err(error) = result {
                tracing::warn!(kind = %R::Resource::kind(&()), %error, "Reconciliation failed");
            }
        })
        .await;
}

#[cfg(test)]
mod tests;
