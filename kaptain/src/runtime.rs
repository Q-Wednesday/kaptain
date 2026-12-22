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

pub(crate) mod conditions;
mod shared;
mod watch;

use std::any::Any;
use std::error::Error;
use std::fmt::Debug;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::future::{BoxFuture, join_all};
use futures_util::stream::FuturesUnordered;
use kube::runtime::controller::{Action, Config, Error as ControllerError};
use kube::runtime::{Controller, watcher};
use kube::{Api, Resource};
use serde::de::DeserializeOwned;
use tokio::sync::Notify;
use tokio::time::interval;

use self::watch::ControllerBuilder;
pub(crate) use shared::{Changes, SharedStore};

const DEFAULT_MAX_CONCURRENT_RECONCILES: u16 = 100;
pub(crate) const RETRY_INTERVAL: Duration = Duration::from_secs(30);
pub(crate) const CONFLICT_RETRY_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) trait WatchedResource:
    Resource<DynamicType = ()> + Clone + Debug + DeserializeOwned + Send + Sync + 'static
{
}

impl<K> WatchedResource for K where
    K: Resource<DynamicType = ()> + Clone + Debug + DeserializeOwned + Send + Sync + 'static
{
}

pub(crate) trait Reconciler: Send + Sync + 'static {
    type Resource: WatchedResource;
    type Error: ErrorPolicy;

    fn api(&self) -> &Api<Self::Resource>;

    fn watch_config(&self) -> watcher::Config {
        watcher::Config::default()
    }

    /// Filter primary events after updating the shared store, before queueing work.
    fn should_enqueue(_resource: &Self::Resource) -> bool {
        true
    }

    fn reconcile(
        &self,
        resource: Arc<Self::Resource>,
    ) -> impl Future<Output = Result<Action, Self::Error>> + Send;
}

pub(crate) trait ErrorPolicy: Error + Send + 'static {
    fn kube_error(&self) -> Option<&kube::Error>;

    fn is_conflict(&self) -> bool {
        matches!(self.kube_error(), Some(kube::Error::Api(status)) if status.is_conflict())
    }

    fn retry_action(&self) -> Action;
}

impl ErrorPolicy for kube::Error {
    fn kube_error(&self) -> Option<&kube::Error> {
        Some(self)
    }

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
    watches: Vec<Box<dyn Any + Send>>,
    controllers: Vec<BoxFuture<'static, ()>>,
    tasks: FuturesUnordered<BoxFuture<'static, ()>>,
    shutdown: Arc<Notify>,
}

impl Manager {
    fn register<R: Reconciler>(
        &mut self,
        reconciler: R,
        controller: Controller<R::Resource>,
    ) -> Arc<R> {
        let controller = controller.graceful_shutdown_on(self.shutdown.clone().notified_owned());
        let reconciler = Arc::new(reconciler);
        self.controllers
            .push(Box::pin(run_controller(controller, reconciler.clone())));
        reconciler
    }

    pub(crate) fn controller<R: Reconciler>(&mut self, reconciler: R) -> ControllerBuilder<'_, R> {
        ControllerBuilder::new(self, reconciler)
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
        drop(self.watches);
        let has_controllers = !self.controllers.is_empty();
        let mut controllers = join_all(self.controllers);
        let mut tasks = self.tasks;
        let shutdown = signal();
        tokio::pin!(shutdown);
        let result = loop {
            tokio::select! {
                biased;
                result = &mut shutdown => break result,
                // An empty join_all is ready immediately, even when stores are still running.
                _ = &mut controllers, if has_controllers || tasks.is_empty() => return Ok(()),
                Some(()) = tasks.next() => {}
            }
        };
        if !has_controllers {
            return result;
        }
        result?;

        // Stop background tasks and watch producers before draining controllers.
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
            let Err(error) = result else { return };
            match &error {
                // A delayed requeue can outlive the object it references.
                ControllerError::ObjectNotFound(_) => {}
                ControllerError::ReconcilerFailed(cause, object) if cause.is_conflict() => {
                    tracing::debug!(%object, "Kubernetes update conflict, retrying reconciliation");
                }
                _ => {
                    tracing::warn!(kind = %R::Resource::kind(&()), %error, "Reconciliation failed")
                }
            }
        })
        .await;
}

#[cfg(test)]
mod tests;
