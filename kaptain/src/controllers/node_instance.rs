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

//! Drive a NodeInstance from an immutable request through node termination.

mod drift;
mod launch;
mod metadata;
mod nodes;
mod registration;
mod status;
mod termination;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::api::storage::v1::VolumeAttachment;
use kaptain_api::core::v1alpha1::{NodeInstance, NodePool};
use kube::runtime::controller::Action;
use kube::runtime::events::Recorder;
use kube::runtime::finalizer::{Error as FinalizerError, Event, finalizer};
use kube::runtime::reflector::ObjectRef;
use kube::{Api, Client};
use thiserror::Error;

pub(super) use self::drift::still_drifted;
use self::launch::Launch;
use self::nodes::{LiveList, Registrations};
pub(super) use self::registration::initialization_blocker;
use super::conditions::{RELEASED, has_condition};
use super::nomination::FINALIZER;
use crate::providers::drift::DriftProvider;
use crate::providers::instance::{InstanceProvider, Termination};
use crate::runtime::{ErrorPolicy, Manager, RETRY_INTERVAL, Reconciler, SharedStore};

struct Controller<P: InstanceProvider> {
    api: Api<NodeInstance>,
    node_api: Api<Node>,
    pod_api: Api<Pod>,
    attachment_api: Api<VolumeAttachment>,
    attachments: LiveList,
    registrations: Arc<Registrations>,
    events: Recorder,
    pools: SharedStore<NodePool>,
    templates: SharedStore<P::Template>,
    // The runtime serializes reconciles for one NI. Never hold this lock across a provider call.
    launches: Mutex<HashMap<String, Launch>>,
    provider: Arc<P>,
}

#[derive(Debug, Error)]
enum Error {
    #[error(transparent)]
    Kubernetes(#[from] kube::Error),
    #[error(transparent)]
    Instance(Box<dyn std::error::Error + Send + Sync>),
    #[error("{0}")]
    Invalid(&'static str),
    #[error("waiting for node drain")]
    Draining,
    #[error("waiting for the provider to confirm termination")]
    Terminating,
}

impl Error {
    fn instance(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Instance(Box::new(error))
    }
}

pub(super) fn register<P: DriftProvider>(
    manager: &mut Manager,
    client: Client,
    template_api: &Api<P::Template>,
    provider: Arc<P>,
) {
    let node_api = Api::all(client.clone());
    let registrations = Arc::new(Registrations::new(manager.store(&node_api)));
    let controller = Controller {
        events: Recorder::new(client.clone(), FINALIZER.into()),
        pod_api: Api::all(client.clone()),
        attachment_api: Api::all(client.clone()),
        attachments: LiveList::default(),
        pools: manager.store(&Api::all(client.clone())),
        api: Api::all(client),
        node_api: node_api.clone(),
        registrations: registrations.clone(),
        templates: manager.store(template_api),
        launches: Mutex::default(),
        provider,
    };
    manager
        .controller(controller)
        .watch(&node_api, move |store, node| {
            registrations.for_node(store, node)
        })
        .register();
}

fn uid(ni: &NodeInstance) -> Result<&str, Error> {
    ni.metadata
        .uid
        .as_deref()
        .ok_or(Error::Invalid("missing NodeInstance UID"))
}

impl<P: DriftProvider> Reconciler for Controller<P> {
    type Resource = NodeInstance;
    type Error = FinalizerError<Error>;

    fn api(&self) -> &Api<NodeInstance> {
        &self.api
    }

    fn should_enqueue(ni: &NodeInstance) -> bool {
        ni.spec.template_ref.is_type::<P::Template>()
    }

    async fn reconcile(&self, ni: Arc<NodeInstance>) -> Result<Action, Self::Error> {
        // Secondary watch events and relists can bypass the primary event filter.
        if !Self::should_enqueue(&ni) {
            return Ok(Action::await_change());
        }
        let result = finalizer(&self.api, FINALIZER, ni, |event| async {
            match event {
                Event::Apply(ni) => self.apply(&ni).await,
                Event::Cleanup(ni) => self.cleanup(&ni).await,
            }
        })
        .await;
        // Cleanup must not return Ok while the instance might still exist.
        match result {
            Err(FinalizerError::CleanupFailed(Error::Draining)) => {
                Ok(Action::requeue(termination::DRAIN_INTERVAL))
            }
            Err(FinalizerError::CleanupFailed(Error::Terminating)) => {
                Ok(Action::requeue(RETRY_INTERVAL))
            }
            other => other,
        }
    }
}

impl ErrorPolicy for FinalizerError<Error> {
    fn kube_error(&self) -> Option<&kube::Error> {
        use FinalizerError::{AddFinalizer, ApplyFailed, CleanupFailed, RemoveFinalizer};
        match self {
            AddFinalizer(e)
            | RemoveFinalizer(e)
            | ApplyFailed(Error::Kubernetes(e))
            | CleanupFailed(Error::Kubernetes(e)) => Some(e),
            _ => None,
        }
    }

    fn retry_action(&self) -> Action {
        match self.kube_error() {
            // A Node can disappear between the live lookup and an update or delete.
            Some(kube::Error::Api(s))
                if matches!(self, Self::CleanupFailed(_)) && s.is_not_found() =>
            {
                Action::requeue(termination::DRAIN_INTERVAL)
            }
            Some(error) => error.retry_action(),
            None => Action::requeue(RETRY_INTERVAL),
        }
    }
}

impl<P: InstanceProvider> Controller<P> {
    async fn template(&self, ni: &NodeInstance) -> Result<Arc<P::Template>, Error> {
        self.templates
            .get(&ObjectRef::new(&ni.spec.template_ref.name))
            .await
            .map_err(|_| Error::Invalid("NodeTemplate cache is unavailable"))?
            .ok_or(Error::Invalid("NodeTemplate not found"))
    }

    fn launches(&self) -> MutexGuard<'_, HashMap<String, Launch>> {
        self.launches.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn launch(&self, ni: &NodeInstance) -> Result<Option<Launch>, Error> {
        if let Some(provider_id) = ni.status.as_ref().and_then(|s| s.provider_id.as_deref()) {
            let id = P::instance_id(provider_id).ok_or(Error::Invalid("invalid providerID"))?;
            return Ok(Some(Launch::Instance {
                id: id.into(),
                observed: true,
            }));
        }
        Ok(self.launches().get(uid(ni)?).cloned())
    }

    async fn cleanup(&self, ni: &NodeInstance) -> Result<Action, Error> {
        self.registrations.remove(ni);
        let uid = uid(ni)?;
        if !has_condition(ni, RELEASED) {
            self.terminate(ni, uid).await?;
        }
        self.launches().remove(uid);
        Ok(Action::await_change())
    }

    async fn terminate(&self, ni: &NodeInstance, uid: &str) -> Result<(), Error> {
        let (id, observed) = match self.launch(ni)? {
            Some(Launch::Instance { id, observed }) => (id, observed),
            launch => match self
                .provider
                .get_instance(uid, None)
                .await
                .map_err(Error::instance)?
            {
                Some(instance) => (instance.id, true),
                None if matches!(launch, Some(Launch::Pending { .. })) => {
                    return Err(Error::Terminating);
                }
                None => return Ok(()),
            },
        };
        let node = self.drain_node(ni).await?;
        match self
            .provider
            .terminate_instance(uid, &id)
            .await
            .map_err(Error::instance)?
        {
            Termination::InProgress => {
                self.launches()
                    .insert(uid.into(), Launch::Instance { id, observed: true });
                Err(Error::Terminating)
            }
            // A new instance ID may not be visible until the provider confirms it.
            Termination::NotFound if !observed => Err(Error::Terminating),
            Termination::Terminated | Termination::NotFound => {
                if let Some(node) = node {
                    self.release_node(node).await?;
                }
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests;
