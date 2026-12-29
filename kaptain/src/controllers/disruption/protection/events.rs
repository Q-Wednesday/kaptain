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

//! Bound the cost of disruption events independently of the number of protected Pods.

use std::collections::HashMap;
use std::time::Duration;

use futures_util::{StreamExt, stream};
use k8s_openapi::api::core::v1::{Node, ObjectReference, Pod};
use k8s_openapi::jiff::Timestamp;
use kube::runtime::events::{Event, EventType, Recorder};
use kube::{Resource, ResourceExt};
use tokio::time::timeout;

use super::super::{Controller, MAX_STATUS_UPDATES, elapsed};
use super::{Blocker, KEY, check};
use crate::controllers::nomination::FINALIZER;

pub(super) const BLOCKED: &str = "DisruptionBlocked";
pub(super) const INVALID: &str = "InvalidDoNotDisrupt";
const REPEAT_AFTER: Duration = Duration::from_mins(10);
pub(super) const MAX_EVENTS_PER_SCAN: usize = 32;
pub(super) const PUBLISH_TIMEOUT: Duration = Duration::from_secs(1);

pub(in crate::controllers::disruption) type RecentNotices =
    HashMap<(Option<String>, String), Timestamp>;

#[derive(Default)]
pub(in crate::controllers::disruption) struct Notices<'a>(Vec<Notice<'a>>);

enum Notice<'a> {
    Invalid(&'a Node, Option<&'a Pod>),
    Blocked(&'a Node, &'static str, Blocker<'a>),
}

impl<'a> Notices<'a> {
    pub(in crate::controllers::disruption) fn blocked(
        &mut self,
        node: &'a Node,
        pods: &[&'a Pod],
        marker: &'static str,
        now: Timestamp,
    ) -> bool {
        let blocker = check(node, pods.iter().copied(), marker, now, |pod| {
            self.0.push(Notice::Invalid(node, pod));
        });
        let Some(blocker) = blocker else {
            return false;
        };
        self.0.push(Notice::Blocked(node, marker, blocker));
        true
    }
}

impl Notice<'_> {
    fn event(self) -> (ObjectReference, Event) {
        match self {
            Self::Invalid(node, pod) => (
                pod.map_or_else(|| node.object_ref(&()), |p| p.object_ref(&())),
                Event {
                    type_: EventType::Warning,
                    reason: INVALID.into(),
                    action: "Validate".into(),
                    note: Some(format!("Ignoring invalid {KEY} annotation")),
                    secondary: None,
                },
            ),
            Self::Blocked(node, marker, blocker) => {
                let source = match blocker.pod {
                    Some(p) => {
                        format!("Pod {}/{}", p.namespace().unwrap_or_default(), p.name_any())
                    }
                    None => format!("Node {}", node.name_any()),
                };
                let mut note = format!("{source} blocks {marker} through {KEY}");
                if let Some(end) = blocker.until {
                    note.push_str(&format!(" until {end}"));
                }
                (
                    node.object_ref(&()),
                    Event {
                        type_: EventType::Normal,
                        reason: BLOCKED.into(),
                        action: marker.into(),
                        note: Some(note),
                        secondary: blocker.pod.map(|p| p.object_ref(&())),
                    },
                )
            }
        }
    }
}

impl Controller {
    pub(in crate::controllers::disruption) async fn publish_notices(
        &mut self,
        notices: Notices<'_>,
    ) {
        let now = Timestamp::now();
        self.recent_notices
            .retain(|_, at| !elapsed(*at, now, REPEAT_AFTER));
        let mut pending = HashMap::new();
        for notice in notices.0 {
            let (target, event) = notice.event();
            let key = (target.uid.clone(), event.note.clone().unwrap_or_default());
            if !self.recent_notices.contains_key(&key) {
                pending.insert(key, (target, event));
                if pending.len() == MAX_EVENTS_PER_SCAN {
                    break;
                }
            }
        }
        if pending.is_empty() {
            return;
        }
        let recorder = Recorder::new(self.node_api.clone().into_client(), FINALIZER.into());
        let mut results = stream::iter(pending)
            .map(|(key, (target, event))| {
                let recorder = &recorder;
                async move { (key, recorder.publish(&event, &target).await) }
            })
            .buffer_unordered(MAX_STATUS_UPDATES);
        // One deadline for the entire batch, including retries inside the Kubernetes client.
        let publish = async {
            while let Some((key, result)) = results.next().await {
                match result {
                    Ok(()) => {
                        self.recent_notices.insert(key, Timestamp::now());
                    }
                    Err(error) => {
                        tracing::warn!(uid = ?key.0, %error, "Failed to publish disruption event")
                    }
                }
            }
        };
        if timeout(PUBLISH_TIMEOUT, publish).await.is_err() {
            tracing::warn!("Timed out publishing disruption events");
        }
    }
}
