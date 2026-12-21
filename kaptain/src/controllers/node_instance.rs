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

//! Drive a NodeInstance from an immutable request through node initialization.

mod launch;
mod nodes;
mod registration;
mod status;

use std::sync::Arc;

use k8s_openapi::api::core::v1::Node;
use kaptain_api::v1alpha1::{AWSNodeTemplate, NodeInstance};
use kube::api::PostParams;
use kube::runtime::controller::Action;
use kube::runtime::events::Recorder;
use kube::runtime::finalizer::{Error as FinalizerError, Event, finalizer};
use kube::runtime::reflector::ObjectRef;
use kube::{Api, Client, Resource, ResourceExt};
use thiserror::Error;

use self::launch::Launch;
use self::nodes::Registrations;
use super::conditions::{RELEASED, has_condition};
use crate::providers::aws::AWSProvider;
use crate::providers::aws::instance::{InstanceError, Termination};
use crate::runtime::{ErrorPolicy, Manager, RETRY_INTERVAL, Reconciler, SharedStore};

pub(super) const FINALIZER: &str = "kaptain.sh/nodeinstance";
pub(super) const ATTEMPT: &str = "kaptain.sh/launch-attempt";

struct Controller {
    api: Api<NodeInstance>,
    node_api: Api<Node>,
    registrations: Arc<Registrations>,
    events: Recorder,
    templates: SharedStore<AWSNodeTemplate>,
    provider: Arc<AWSProvider>,
}

#[derive(Debug, Error)]
enum Error {
    #[error(transparent)]
    Kubernetes(#[from] kube::Error),
    #[error(transparent)]
    Instance(#[from] InstanceError),
    #[error("invalid launch record: {0}")]
    Record(#[from] serde_json::Error),
    #[error("{0}")]
    Invalid(&'static str),
    #[error("waiting for EC2 to confirm termination")]
    Terminating,
}

pub(super) fn register(
    manager: &mut Manager,
    client: Client,
    template_api: &Api<AWSNodeTemplate>,
    provider: Arc<AWSProvider>,
) {
    let node_api = Api::all(client.clone());
    let registrations = Arc::new(Registrations::new(manager.store(&node_api)));
    let controller = Controller {
        events: Recorder::new(client.clone(), FINALIZER.into()),
        api: Api::all(client),
        node_api: node_api.clone(),
        registrations: registrations.clone(),
        templates: manager.store(template_api),
        provider,
    };
    manager
        .controller(controller)
        .watch(&node_api, move |_, node| registrations.for_node(node))
        .register();
}

fn uid(ni: &NodeInstance) -> Result<&str, Error> {
    ni.metadata
        .uid
        .as_deref()
        .ok_or(Error::Invalid("missing NodeInstance UID"))
}

impl Reconciler for Controller {
    type Resource = NodeInstance;
    type Error = FinalizerError<Error>;

    fn api(&self) -> &Api<NodeInstance> {
        &self.api
    }

    fn should_enqueue(ni: &NodeInstance) -> bool {
        ni.spec.template_ref.kind == AWSNodeTemplate::kind(&())
    }

    async fn reconcile(&self, ni: Arc<NodeInstance>) -> Result<Action, Self::Error> {
        let result = finalizer(&self.api, FINALIZER, ni, |event| async {
            match event {
                Event::Apply(ni) => self.apply(&ni).await,
                Event::Cleanup(ni) => self.cleanup(&ni).await,
            }
        })
        .await;
        // Cleanup must not return Ok while the instance might still exist.
        match result {
            Err(FinalizerError::CleanupFailed(Error::Terminating)) => {
                Ok(Action::requeue(RETRY_INTERVAL))
            }
            other => other,
        }
    }
}

impl ErrorPolicy for FinalizerError<Error> {
    fn retry_action(&self) -> Action {
        use FinalizerError::{AddFinalizer, ApplyFailed, CleanupFailed, RemoveFinalizer};
        match self {
            AddFinalizer(e)
            | RemoveFinalizer(e)
            | ApplyFailed(Error::Kubernetes(e))
            | CleanupFailed(Error::Kubernetes(e)) => e.retry_action(),
            _ => Action::requeue(RETRY_INTERVAL),
        }
    }
}

impl Controller {
    async fn template(&self, ni: &NodeInstance) -> Result<Arc<AWSNodeTemplate>, Error> {
        self.templates
            .get(&ObjectRef::new(&ni.spec.template_ref.name))
            .await
            .map_err(|_| Error::Invalid("AWSNodeTemplate cache is unavailable"))?
            .ok_or(Error::Invalid("AWSNodeTemplate not found"))
    }

    // Keep resourceVersion: only the winner can submit the recorded attempt.
    async fn record(&self, mut ni: NodeInstance, launch: &Launch) -> Result<NodeInstance, Error> {
        ni.annotations_mut()
            .insert(ATTEMPT.into(), serde_json::to_string(launch)?);
        Ok(self
            .api
            .replace(&ni.name_any(), &PostParams::default(), &ni)
            .await?)
    }

    async fn cleanup(&self, ni: &NodeInstance) -> Result<Action, Error> {
        self.registrations.remove(ni);
        let (id, observed) = match cleanup_target(ni)? {
            Cleanup::Released => return Ok(Action::await_change()),
            Cleanup::Pending => {
                // One empty lookup cannot disprove a launch.
                let instance = self
                    .provider
                    .get_instance(uid(ni)?, None)
                    .await?
                    .ok_or(Error::Terminating)?;
                self.record(ni.clone(), &Launch::Terminating { id: instance.id })
                    .await?;
                return Err(Error::Terminating);
            }
            Cleanup::Instance { id, observed } => (id, observed),
        };
        match self.provider.terminate_instance(uid(ni)?, &id).await? {
            Termination::InProgress => {
                if !observed {
                    self.record(ni.clone(), &Launch::Terminating { id }).await?;
                }
                Err(Error::Terminating)
            }
            // A Fleet ID may not yet be visible. Only trust absence after we saw it in EC2.
            Termination::NotFound if !observed => Err(Error::Terminating),
            Termination::Terminated | Termination::NotFound => Ok(Action::await_change()),
        }
    }
}

enum Cleanup {
    Released,
    Pending,
    Instance { id: String, observed: bool },
}

fn cleanup_target(ni: &NodeInstance) -> Result<Cleanup, Error> {
    if has_condition(ni, RELEASED) {
        return Ok(Cleanup::Released);
    }
    if let Some(provider_id) = ni.status.as_ref().and_then(|s| s.provider_id.as_deref()) {
        let (_, id) = provider_id
            .rsplit_once('/')
            .ok_or(Error::Invalid("invalid providerID"))?;
        return Ok(Cleanup::Instance {
            id: id.to_owned(),
            observed: true,
        });
    }
    Ok(match Launch::read(ni)? {
        None | Some(Launch::Rejected { .. } | Launch::Retry { .. }) => Cleanup::Released,
        Some(Launch::Pending { .. }) => Cleanup::Pending,
        Some(Launch::Created { id }) => Cleanup::Instance {
            id,
            observed: false,
        },
        Some(Launch::Terminating { id }) => Cleanup::Instance { id, observed: true },
    })
}

#[cfg(test)]
mod tests;
