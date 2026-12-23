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

//! Persist the attempt before submitting a launch request. A replay can only reuse that attempt.

use std::borrow::Cow;

use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::NodeInstance;
use kube::ResourceExt;
use kube::runtime::controller::Action;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::{ATTEMPT, Controller, Error, status, uid};
use crate::controllers::conditions::{FAILED, LAUNCHED, RELEASED, has_condition};
use crate::controllers::nomination;
use crate::labels::LABEL_CAPACITY_TYPE;
use crate::model::instance_type::CapacityType;
use crate::model::requirements::satisfies;
use crate::providers::drift::DriftProvider;
use crate::providers::instance::{LaunchAttempt, LaunchFailure};
use crate::runtime::RETRY_INTERVAL;

const NODE_TEMPLATE_SNAPSHOT: &str = "kaptain.sh/nodetemplate-snapshot";
// A stale attempt can still be recovered by tags, but never resubmitted indefinitely.
const REPLAY_WINDOW_SECONDS: i64 = 5 * 60;
// Avoid immediately reprovisioning the same pods when an entire request was rejected.
const REJECTION_DELAY_SECONDS: i64 = 3 * 60;
const NOMINATION_EXPIRED: &str = "NodeInstance nomination expired before launch";

enum Submission<'a, T> {
    Initial(CapacityType),
    Retry(Choice),
    Replay {
        attempt: &'a LaunchAttempt<T>,
        preferred: bool,
    },
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct Choice {
    pub(super) capacity: CapacityType,
    pub(super) preferred: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub(super) enum Launch<T> {
    Pending {
        attempt: LaunchAttempt<T>,
        preferred: bool,
        started: i64,
        replayed: bool,
    },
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

impl<T: DeserializeOwned> Launch<T> {
    fn attempt(ni: &NodeInstance) -> Result<LaunchAttempt<T>, Error> {
        match Self::read(ni)? {
            Some(Self::Pending { attempt, .. }) => Ok(attempt),
            _ => Err(Error::Invalid("missing recorded launch attempt")),
        }
    }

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
        (LaunchFailure::TemplateNotFound | LaunchFailure::Throttled, _) => (current, true),
        (LaunchFailure::Capacity, _) if has_placement_preference => (current, false),
        (LaunchFailure::Capacity, CapacityType::Spot) => (CapacityType::OnDemand, false),
        (LaunchFailure::Capacity, CapacityType::OnDemand) => (CapacityType::Spot, false),
        _ => return None,
    };
    allows(ni, capacity, preferred).then_some(Choice {
        capacity,
        preferred,
    })
}

pub(super) fn can_replay(started: i64, now: i64, replayed: bool) -> bool {
    !replayed
        && (RETRY_INTERVAL.as_secs() as i64..REPLAY_WINDOW_SECONDS)
            .contains(&now.saturating_sub(started))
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
        match self.advance(ni).await {
            Err(error @ Error::Kubernetes(_)) => Err(error),
            Err(e) => self.waiting(ni, &e.to_string()).await,
            ok => ok,
        }
    }

    async fn advance(&self, ni: &NodeInstance) -> Result<Action, Error> {
        let now = Timestamp::now().as_second();
        let launch = Launch::<P::Identity>::read(ni)?;
        // No launch request is outstanding before the first attempt or after a
        // confirmed rejection. Neither may block a pod indefinitely during planning.
        if matches!(launch, None | Some(Launch::Retry { .. })) {
            if ni.status.as_ref().is_some_and(|s| s.provider_id.is_some()) {
                return Err(Error::Invalid(
                    "providerID already exists without a launch record",
                ));
            }
            if now >= nomination::deadline(ni) {
                return self.rejected(ni, NOMINATION_EXPIRED.into()).await;
            }
        }
        match launch {
            None => {
                let capacity = [CapacityType::Spot, CapacityType::OnDemand]
                    .into_iter()
                    .find(|&c| allows(ni, c, true))
                    .ok_or(Error::Invalid("no allowed capacity type"))?;
                self.submit(ni, Submission::Initial(capacity)).await
            }
            Some(Launch::Pending {
                attempt,
                preferred,
                started,
                replayed,
            }) => {
                if let Some(found) = self
                    .provider
                    .get_instance(uid(ni)?, None)
                    .await
                    .map_err(Error::instance)?
                {
                    return self.created(ni.clone(), found).await;
                }
                if can_replay(started, now, replayed) {
                    self.submit(
                        ni,
                        Submission::Replay {
                            attempt: &attempt,
                            preferred,
                        },
                    )
                    .await
                } else {
                    self.waiting(ni, "Waiting for the provider to confirm the launch")
                        .await
                }
            }
            Some(Launch::Terminating { .. }) => Ok(Action::await_change()),
            Some(Launch::Created { id }) => self.publish(ni, &id).await,
            Some(Launch::Retry { choice, after, .. }) if now >= after => {
                self.submit(ni, Submission::Retry(choice)).await
            }
            Some(Launch::Rejected { message, after }) if now >= after => {
                self.rejected(ni, message).await
            }
            Some(Launch::Retry { message, .. } | Launch::Rejected { message, .. }) => {
                self.waiting(ni, &message).await
            }
        }
    }

    async fn submit(
        &self,
        ni: &NodeInstance,
        submission: Submission<'_, P::Identity>,
    ) -> Result<Action, Error> {
        let (capacity, preferred, number, replay) = match submission {
            Submission::Initial(capacity) => (capacity, true, 1, None),
            Submission::Retry(choice) => (choice.capacity, choice.preferred, 2, None),
            Submission::Replay { attempt, preferred } => (
                attempt.capacity_type,
                preferred,
                attempt.number,
                Some(attempt),
            ),
        };
        let template = self.template(ni).await?;
        let mut request = Cow::Borrowed(ni);
        if preferred && !ni.spec.preferred_requirements.is_empty() {
            let spec = &mut request.to_mut().spec;
            spec.requirements.append(&mut spec.preferred_requirements);
        }
        let identity = replay.map(|attempt| &attempt.identity);
        let plan = match self
            .provider
            .plan_instance(&request, &template, capacity, number, identity)
            .await
        {
            Ok(plan) => plan,
            // A new plan may run out of capacity before a cloud request is sent.
            Err(error) if replay.is_none() => {
                return self
                    .launch_failed(ni.clone(), capacity, number, false, error)
                    .await;
            }
            Err(error) => return Err(Error::instance(error)),
        };
        if replay.is_some_and(|attempt| attempt != &plan.attempt) {
            return Err(Error::Invalid(
                "launch parameters differ from the recorded attempt",
            ));
        }
        let replayed = replay.is_some();
        // Planning can outlast the nomination. Replays still own their original reservation.
        let started = Timestamp::now().as_second();
        if !replayed && started >= nomination::deadline(ni) {
            return self.rejected(ni, NOMINATION_EXPIRED.into()).await;
        }
        let pending = Launch::Pending {
            attempt: plan.attempt.clone(),
            preferred,
            started,
            replayed,
        };
        // A replay must keep the original inputs even if the template has since changed.
        let mut submitted = ni.clone();
        if !replayed {
            submitted.annotations_mut().insert(
                NODE_TEMPLATE_SNAPSHOT.into(),
                P::template_snapshot(&template),
            );
        }
        let saved = self.record(submitted, &pending).await?;
        if saved.metadata.deletion_timestamp.is_some() {
            return Ok(Action::await_change());
        }
        let attempt = Launch::attempt(&saved)?;
        match self.provider.create_instance(plan, &attempt).await {
            Ok(instance) => self.created(saved, instance).await,
            Err(error) => {
                self.launch_failed(saved, capacity, number, replayed, error)
                    .await
            }
        }
    }

    async fn launch_failed(
        &self,
        mut ni: NodeInstance,
        capacity: CapacityType,
        number: u32,
        replayed: bool,
        error: P::Error,
    ) -> Result<Action, Error> {
        let message = error.to_string();
        let reason = P::launch_failure(&error, replayed);
        if reason == LaunchFailure::Unknown {
            return self.waiting(&ni, &message).await;
        }
        let now = Timestamp::now().as_second();
        let outcome = match retry_choice(&ni, capacity, reason) {
            Some(choice) if number == 1 => Launch::Retry {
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
}
