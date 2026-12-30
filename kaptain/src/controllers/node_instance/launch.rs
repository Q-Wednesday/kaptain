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

//! Recover launches by ownership. Retry decisions live only for the lifetime of this controller.

use std::borrow::Cow;
use std::time::Duration;

use k8s_openapi::jiff::Timestamp;
use kaptain_api::core::v1alpha1::NodeInstance;
use kube::ResourceExt;
use kube::core::FinalizerExt;
use kube::runtime::controller::Action;
use tokio::time::Instant;

use super::{Controller, Error, FINALIZER, status, uid};
use crate::controllers::conditions::{FAILED, LAUNCHED, RELEASED, has_condition};
use crate::controllers::nomination;
use crate::controllers::ops::replace_versioned;
use crate::labels::LABEL_CAPACITY_TYPE;
use crate::model::instance_type::CapacityType;
use crate::model::requirements::satisfies;
use crate::providers::drift::DriftProvider;
use crate::providers::instance::{
    CloudInstance, InstanceProvider, LaunchFailure, NODE_TEMPLATE_SNAPSHOT,
};
use crate::runtime::RETRY_INTERVAL;

// Continue looking up older launches by UID, but only resubmit once in this window.
const RESUBMIT_WINDOW: Duration = Duration::from_secs(5 * 60);
// Avoid immediately reprovisioning the same pods when an entire request was rejected.
const REJECTION_DELAY: Duration = Duration::from_secs(3 * 60);
const NOMINATION_EXPIRED: &str = "NodeInstance nomination expired before launch";

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Choice {
    pub(super) capacity: CapacityType,
    pub(super) preferred: bool,
}

#[derive(Clone)]
pub(super) enum Launch {
    Pending {
        // A lost response during fallback must preserve the chosen capacity type.
        retry: Option<Choice>,
        started: Instant,
        replayed: bool,
    },
    Instance {
        id: String,
        observed: bool,
    },
    Backoff {
        // No remaining choice means the NI will be released when the delay expires.
        retry: Option<Choice>,
        until: Instant,
        message: String,
    },
}

fn allows(ni: &NodeInstance, capacity: CapacityType, preferred: bool) -> bool {
    let label = ni.labels().get(LABEL_CAPACITY_TYPE);
    if label.is_some_and(|value| value != capacity.as_str()) {
        return false;
    }
    let preferences = if preferred {
        ni.spec.preferred_requirements.as_slice()
    } else {
        &[]
    };
    let mut explicit = label.is_some();
    for rule in ni.spec.requirements.iter().chain(preferences) {
        if rule.key != LABEL_CAPACITY_TYPE {
            continue;
        }
        explicit = true;
        if !satisfies(rule, Some(capacity.as_str())) {
            return false;
        }
    }
    explicit || capacity == CapacityType::OnDemand
}

fn first_choice(ni: &NodeInstance) -> Result<Choice, Error> {
    let capacity = [CapacityType::Spot, CapacityType::OnDemand]
        .into_iter()
        .find(|&c| allows(ni, c, true))
        .ok_or(Error::Invalid("no allowed capacity type"))?;
    Ok(Choice {
        capacity,
        preferred: true,
    })
}

pub(super) fn retry_choice(
    ni: &NodeInstance,
    current: CapacityType,
    reason: LaunchFailure,
) -> Option<Choice> {
    // Dropping only a capacity preference would repeat the same launch request.
    let has_placement_preference = ni
        .spec
        .preferred_requirements
        .iter()
        .any(|r| r.key != LABEL_CAPACITY_TYPE);
    let (capacity, preferred) = match (reason, current) {
        (LaunchFailure::Retry, _) => (current, true),
        (LaunchFailure::Capacity, _) if has_placement_preference => (current, false),
        (LaunchFailure::Capacity, CapacityType::Spot) => (CapacityType::OnDemand, false),
        (LaunchFailure::Capacity, CapacityType::OnDemand) => (CapacityType::Spot, false),
        (LaunchFailure::Rejected | LaunchFailure::Unknown, _) => return None,
    };
    allows(ni, capacity, preferred).then_some(Choice {
        capacity,
        preferred,
    })
}

impl<P: DriftProvider> Controller<P> {
    pub(super) async fn apply(&self, ni: &NodeInstance) -> Result<Action, Error> {
        if has_condition(ni, RELEASED) {
            self.launches().remove(uid(ni)?);
            if has_condition(ni, FAILED) {
                return status::delete_failed(&self.api, &self.events, ni, LAUNCHED).await;
            }
            return Ok(Action::await_change());
        }
        if has_condition(ni, LAUNCHED) {
            self.launches().remove(uid(ni)?);
            return self.reconcile_node(ni).await;
        }
        self.reconcile_launch(ni).await
    }
}

impl<P: InstanceProvider> Controller<P> {
    pub(super) async fn reconcile_launch(&self, ni: &NodeInstance) -> Result<Action, Error> {
        let mut current = ni.clone();
        match self.recover_or_submit(&mut current).await {
            Err(error @ Error::Kubernetes(_)) => Err(error),
            Err(e) => self.waiting(&current, &e.to_string()).await,
            ok => ok,
        }
    }

    async fn recover_or_submit(&self, ni: &mut NodeInstance) -> Result<Action, Error> {
        let launch = self.launch(ni)?;
        match &launch {
            Some(Launch::Backoff { until, message, .. }) if Instant::now() < *until => {
                return self.waiting(ni, message).await;
            }
            Some(Launch::Backoff {
                retry: None,
                message,
                ..
            }) => {
                return self.rejected(ni, message.clone()).await;
            }
            Some(Launch::Instance { id, .. }) => return self.confirm(ni, id).await,
            _ => {}
        }

        // A fresh controller cannot tell whether a previous CreateFleet response was lost.
        if let Some(instance) = self.lookup(ni, None).await? {
            return self.publish(ni, instance).await;
        }
        match launch {
            Some(Launch::Pending {
                retry,
                started,
                replayed,
            }) => {
                if replayed || !(RETRY_INTERVAL..RESUBMIT_WINDOW).contains(&started.elapsed()) {
                    return self
                        .waiting(ni, "Waiting for the provider to confirm the launch")
                        .await;
                }
                self.submit(ni, retry, true).await
            }
            Some(Launch::Backoff { retry, .. }) => self.submit(ni, retry, false).await,
            _ => self.submit(ni, None, false).await,
        }
    }

    async fn lookup(
        &self,
        ni: &NodeInstance,
        id: Option<&str>,
    ) -> Result<Option<CloudInstance>, Error> {
        let uid = uid(ni)?;
        let instance = self
            .provider
            .get_instance(uid, id)
            .await
            .map_err(Error::instance)?;
        if let Some(found) = &instance {
            self.launches().insert(
                uid.into(),
                Launch::Instance {
                    id: found.id.clone(),
                    observed: true,
                },
            );
        }
        Ok(instance)
    }

    async fn confirm(&self, ni: &NodeInstance, id: &str) -> Result<Action, Error> {
        let instance = self
            .lookup(ni, Some(id))
            .await?
            .ok_or(Error::Invalid("waiting for instance visibility"))?;
        self.publish(ni, instance).await
    }

    async fn plan(
        &self,
        ni: &NodeInstance,
        template: &P::Template,
        choice: Choice,
    ) -> Result<P::Request, P::Error> {
        let mut request = Cow::Borrowed(ni);
        if choice.preferred && !ni.spec.preferred_requirements.is_empty() {
            let spec = &mut request.to_mut().spec;
            spec.requirements.append(&mut spec.preferred_requirements);
        }
        self.provider
            .plan_instance(&request, template, choice.capacity)
            .await
    }

    async fn submit(
        &self,
        ni: &mut NodeInstance,
        mut retry: Option<Choice>,
        mut replayed: bool,
    ) -> Result<Action, Error> {
        if !replayed && Timestamp::now().as_second() >= nomination::deadline(ni) {
            return self.rejected(ni, NOMINATION_EXPIRED.into()).await;
        }
        let template = self.template(ni).await?;
        let mut snapshot = Some(P::template_snapshot(&template));
        loop {
            let choice = match retry {
                Some(choice) => choice,
                None => first_choice(ni)?,
            };
            let (error, started) = match self.plan(ni, &template, choice).await {
                // An unsuccessful plan says nothing about the earlier request.
                Err(error) if replayed => return Err(Error::instance(error)),
                Err(error) => (error, None),
                Ok(plan) => {
                    if !replayed && Timestamp::now().as_second() >= nomination::deadline(ni) {
                        return self.rejected(ni, NOMINATION_EXPIRED.into()).await;
                    }
                    // Use one versioned write for both plans in an immediate fallback.
                    if let Some(value) = snapshot.take() {
                        ni.annotations_mut()
                            .insert(NODE_TEMPLATE_SNAPSHOT.into(), value);
                        *ni = replace_versioned(&self.api, ni).await?;
                        if ni.metadata.deletion_timestamp.is_some() || !ni.has_finalizer(FINALIZER)
                        {
                            return Ok(Action::await_change());
                        }
                    }
                    let started = Instant::now();
                    match self.provider.create_instance(plan).await {
                        Ok(instance) => {
                            self.launches().insert(
                                uid(ni)?.into(),
                                Launch::Instance {
                                    id: instance.id.clone(),
                                    observed: false,
                                },
                            );
                            return self.confirm(ni, &instance.id).await;
                        }
                        Err(error) => (error, Some(started)),
                    }
                }
            };
            let reason = P::launch_failure(&error);
            if reason == LaunchFailure::Unknown {
                if let Some(started) = started {
                    self.launches().insert(
                        uid(ni)?.into(),
                        Launch::Pending {
                            retry,
                            started,
                            replayed,
                        },
                    );
                } else if retry.is_some() {
                    // The fallback failed during preparation. Keep the selected choice.
                    return self.backoff(ni, retry, error.to_string()).await;
                }
                return Err(Error::instance(error));
            }
            let next = if retry.is_none() {
                retry_choice(ni, choice.capacity, reason)
            } else {
                None
            };
            // Only a confirmed Spot shortage can consume the ordinary retry immediately.
            if choice.capacity == CapacityType::Spot
                && next.is_some_and(|c| c.capacity == CapacityType::OnDemand)
            {
                retry = next;
                replayed = false;
                continue;
            }
            return self.backoff(ni, next, error.to_string()).await;
        }
    }

    async fn backoff(
        &self,
        ni: &NodeInstance,
        retry: Option<Choice>,
        message: String,
    ) -> Result<Action, Error> {
        let delay = if retry.is_some() {
            RETRY_INTERVAL
        } else {
            REJECTION_DELAY
        };
        self.launches().insert(
            uid(ni)?.into(),
            Launch::Backoff {
                retry,
                until: Instant::now() + delay,
                message: message.clone(),
            },
        );
        self.waiting(ni, &message).await
    }
}
