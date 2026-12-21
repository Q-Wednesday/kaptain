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

//! Persist the attempt before submitting Fleet. A replay can only reuse that attempt.

use kaptain_api::v1alpha1::NodeInstance;
use kube::ResourceExt;
use serde::{Deserialize, Serialize};

use super::{ATTEMPT, Error};
use crate::labels::LABEL_CAPACITY_TYPE;
use crate::model::instance_type::CapacityType;
use crate::model::requirements::satisfies;
use crate::providers::aws::instance::{LaunchAttempt, LaunchFailure};
use crate::runtime::RETRY_INTERVAL;

// A stale attempt can still be recovered by tags, but never resubmitted indefinitely.
const REPLAY_WINDOW_SECONDS: i64 = 5 * 60;

#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct Choice {
    pub(super) capacity: CapacityType,
    pub(super) preferred: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub(super) enum Launch {
    Pending {
        attempt: LaunchAttempt,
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

impl Launch {
    fn attempt(ni: &NodeInstance) -> Result<LaunchAttempt, Error> {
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
    // Dropping only a capacity preference would repeat the same Fleet request.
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
