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

//! Apply annotation vetoes only to voluntary disruption sources.

mod events;

use std::time::Duration;

use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::jiff::Timestamp;
use kube::ResourceExt;

pub(super) use self::events::{Notices, RecentNotices};
use super::strategy;
use crate::model::pod::completed;

pub(super) const KEY: &str = "kaptain.sh/do-not-disrupt";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Decision {
    Allow,
    Block,
    Until(Timestamp),
    Invalid,
}

fn evaluate(value: &str, marker: &str, pod: Option<&Pod>, now: Timestamp) -> Decision {
    let value = value.trim();
    match value {
        "true" => return Decision::Block,
        "false" => return Decision::Allow,
        "" => return Decision::Invalid,
        _ => {}
    }
    if let Some(pod) = pod
        && value.starts_with(|c: char| c.is_ascii_digit() || c == '.')
        && let Ok(period) = value.parse::<kube::core::Duration>()
    {
        let period = Duration::from(period);
        if period.is_zero() {
            return Decision::Allow;
        }
        let Some(start) = pod.status.as_ref().and_then(|s| s.start_time.as_ref()) else {
            return Decision::Block;
        };
        return match start.0.checked_add(period) {
            Ok(end) if now < end => Decision::Until(end),
            Ok(_) => Decision::Allow,
            Err(_) => Decision::Invalid,
        };
    }
    // Validate every entry, even after a match. Mixed or partial lists are invalid.
    let mut decision = Decision::Allow;
    for entry in value.split(',').map(str::trim) {
        if !strategy::ORDER
            .into_iter()
            .any(|r| strategy::marker(r) == entry)
        {
            return Decision::Invalid;
        }
        if entry == marker {
            decision = Decision::Block;
        }
    }
    decision
}

// Selection reports invalid annotations. Live rechecks only need the veto.
fn check<'a>(
    node: &'a Node,
    pods: impl IntoIterator<Item = &'a Pod>,
    marker: &str,
    now: Timestamp,
    mut invalid: impl FnMut(Option<&'a Pod>),
) -> Option<Blocker<'a>> {
    fn key(pod: &Pod) -> (&Option<String>, &Option<String>) {
        (&pod.metadata.namespace, &pod.metadata.name)
    }

    let mut blocker: Option<Blocker<'_>> = None;
    let objects = std::iter::once(None).chain(pods.into_iter().map(Some));
    for pod in objects {
        let annotations = pod.map_or_else(|| node.annotations(), |p| p.annotations());
        let Some(value) = annotations.get(KEY) else {
            continue;
        };
        if pod.is_some_and(completed) {
            continue;
        }
        let until = match evaluate(value, marker, pod, now) {
            Decision::Allow => continue,
            Decision::Invalid => {
                invalid(pod);
                continue;
            }
            Decision::Block => None,
            Decision::Until(end) => Some(end),
        };
        // Node first, then namespace/name. Watch order must not defeat event deduplication.
        if blocker
            .as_ref()
            .is_none_or(|current| pod.map(key) < current.pod.map(key))
        {
            blocker = Some(Blocker { pod, until });
        }
    }
    blocker
}

struct Blocker<'a> {
    pod: Option<&'a Pod>,
    until: Option<Timestamp>,
}

pub(super) fn blocked<'a>(
    node: &'a Node,
    pods: impl IntoIterator<Item = &'a Pod>,
    marker: &str,
) -> bool {
    check(node, pods, marker, Timestamp::now(), |_| {}).is_some()
}

#[cfg(test)]
mod tests;
