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

//! Record a pending launch before submission and recover by NodeInstance UID after a restart.

use std::borrow::Cow;

use k8s_openapi::jiff::Timestamp;
use kaptain_api::core::v1alpha1::NodeInstance;
use kube::ResourceExt;
use kube::runtime::controller::Action;
use serde::{Deserialize, Serialize};

use super::{ATTEMPT, Controller, Error, status, uid};
use crate::controllers::conditions::{FAILED, LAUNCHED, RELEASED, has_condition};
use crate::controllers::nomination;
use crate::labels::LABEL_CAPACITY_TYPE;
use crate::model::instance_type::CapacityType;
use crate::model::requirements::satisfies;
use crate::providers::drift::DriftProvider;
use crate::providers::instance::{InstanceProvider, LaunchFailure, NODE_TEMPLATE_SNAPSHOT};
use crate::runtime::RETRY_INTERVAL;

// Continue looking up older launches by UID, but only resubmit once in this window.
const RESUBMIT_WINDOW_SECONDS: i64 = 5 * 60;
// Avoid immediately reprovisioning the same pods when an entire request was rejected.
const REJECTION_DELAY_SECONDS: i64 = 3 * 60;
const NOMINATION_EXPIRED: &str = "NodeInstance nomination expired before launch";

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct Choice {
    pub(super) capacity: CapacityType,
    pub(super) preferred: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Pending {
    // A lost response during fallback must not switch back to the original choice.
    #[serde(skip_serializing_if = "Option::is_none")]
    retry: Option<Choice>,
    started: i64,
    replayed: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub(super) enum Launch {
    Pending(Pending),
    Created {
        id: String,
    },
    Terminating {
        id: String,
    },
    Retry {
        #[serde(flatten)]
        choice: Choice,
        after: i64,
        message: String,
    },
    Rejected {
        message: String,
        after: i64,
    },
}

impl Launch {
    pub(super) fn read(ni: &NodeInstance) -> Result<Option<Self>, Error> {
        Ok(ni
            .annotations()
            .get(ATTEMPT)
            .map(|s| serde_json::from_str(s))
            .transpose()?)
    }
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
            if has_condition(ni, FAILED) {
                return status::delete_failed(&self.api, &self.events, ni, LAUNCHED).await;
            }
            return Ok(Action::await_change());
        }
        if has_condition(ni, LAUNCHED) {
            return self.reconcile_node(ni).await;
        }
        match self.reconcile_launch(ni).await {
            Err(error @ Error::Kubernetes(_)) => Err(error),
            Err(e) => self.waiting(ni, &e.to_string()).await,
            ok => ok,
        }
    }

    async fn reconcile_launch(&self, ni: &NodeInstance) -> Result<Action, Error> {
        let now = Timestamp::now().as_second();
        match Launch::read(ni)? {
            None => self.submit(ni, None, false).await,
            Some(Launch::Pending(pending)) => self.reconcile_pending(ni, pending).await,
            Some(Launch::Terminating { .. }) => Ok(Action::await_change()),
            Some(Launch::Created { id }) => self.publish(ni, &id).await,
            Some(Launch::Retry { choice, after, .. }) if now >= after => {
                self.submit(ni, Some(choice), false).await
            }
            Some(Launch::Rejected { message, after }) if now >= after => {
                self.rejected(ni, message).await
            }
            Some(Launch::Retry { message, .. } | Launch::Rejected { message, .. }) => {
                self.waiting(ni, &message).await
            }
        }
    }
}

impl<P: InstanceProvider> Controller<P> {
    async fn submit(
        &self,
        ni: &NodeInstance,
        retry: Option<Choice>,
        replayed: bool,
    ) -> Result<Action, Error> {
        if ni.status.as_ref().is_some_and(|s| s.provider_id.is_some()) {
            return Err(Error::Invalid(
                "providerID already exists without a launch record",
            ));
        }
        if !replayed && Timestamp::now().as_second() >= nomination::deadline(ni) {
            return self.rejected(ni, NOMINATION_EXPIRED.into()).await;
        }
        let Choice {
            capacity,
            preferred,
        } = match retry {
            Some(choice) => choice,
            None => {
                let capacity = [CapacityType::Spot, CapacityType::OnDemand]
                    .into_iter()
                    .find(|&c| allows(ni, c, true))
                    .ok_or(Error::Invalid("no allowed capacity type"))?;
                Choice {
                    capacity,
                    preferred: true,
                }
            }
        };
        let template = self.template(ni).await?;
        let mut request = Cow::Borrowed(ni);
        if preferred && !ni.spec.preferred_requirements.is_empty() {
            let spec = &mut request.to_mut().spec;
            spec.requirements.append(&mut spec.preferred_requirements);
        }
        let plan = match self
            .provider
            .plan_instance(&request, &template, capacity)
            .await
        {
            Ok(plan) => plan,
            // A planning error cannot rule out the earlier launch.
            Err(error) if replayed => return Err(Error::instance(error)),
            Err(error) => {
                return self
                    .launch_failed(ni.clone(), capacity, retry.is_some(), error)
                    .await;
            }
        };
        // Planning may outlast the nomination. Pending launches still own their reservation.
        let started = Timestamp::now().as_second();
        if !replayed && started >= nomination::deadline(ni) {
            return self.rejected(ni, NOMINATION_EXPIRED.into()).await;
        }
        let mut submitted = ni.clone();
        submitted.annotations_mut().insert(
            NODE_TEMPLATE_SNAPSHOT.into(),
            P::template_snapshot(&template),
        );
        let pending = Launch::Pending(Pending {
            retry,
            started,
            replayed,
        });
        let saved = self.record(submitted, &pending).await?;
        if saved.metadata.deletion_timestamp.is_some() {
            return Ok(Action::await_change());
        }
        match self.provider.create_instance(plan).await {
            Ok(instance) => self.created(saved, instance).await,
            Err(error) => {
                self.launch_failed(saved, capacity, retry.is_some(), error)
                    .await
            }
        }
    }

    async fn launch_failed(
        &self,
        mut ni: NodeInstance,
        capacity: CapacityType,
        retry: bool,
        error: P::Error,
    ) -> Result<Action, Error> {
        let message = error.to_string();
        let reason = P::launch_failure(&error);
        if reason == LaunchFailure::Unknown {
            return self.waiting(&ni, &message).await;
        }
        let now = Timestamp::now().as_second();
        let outcome = match retry_choice(&ni, capacity, reason) {
            Some(choice) if !retry => Launch::Retry {
                choice,
                message,
                after: now + RETRY_INTERVAL.as_secs() as i64,
            },
            _ => Launch::Rejected {
                message,
                after: now + REJECTION_DELAY_SECONDS,
            },
        };
        ni.annotations_mut().remove(NODE_TEMPLATE_SNAPSHOT);
        self.record(ni, &outcome).await?;
        Ok(Action::await_change())
    }

    // A crash can leave Pending on either side of the cloud request.
    // Always look up the instance before deciding whether to submit again.
    pub(super) async fn reconcile_pending(
        &self,
        ni: &NodeInstance,
        pending: Pending,
    ) -> Result<Action, Error> {
        let deleting = ni.metadata.deletion_timestamp.is_some();
        if let Some(instance) = self
            .provider
            .get_instance(uid(ni)?, None)
            .await
            .map_err(Error::instance)?
        {
            if deleting {
                self.record(ni.clone(), &Launch::Terminating { id: instance.id })
                    .await?;
                return Err(Error::Terminating);
            }
            return self.created(ni.clone(), instance).await;
        }

        if deleting {
            return Err(Error::Terminating);
        }
        if pending.can_resubmit(Timestamp::now().as_second()) {
            return self.submit(ni, pending.retry, true).await;
        }
        self.waiting(ni, "Waiting for the provider to confirm the launch")
            .await
    }
}

impl Pending {
    pub(super) fn can_resubmit(&self, now: i64) -> bool {
        !self.replayed
            && (RETRY_INTERVAL.as_secs() as i64..RESUBMIT_WINDOW_SECONDS)
                .contains(&now.saturating_sub(self.started))
    }
}
