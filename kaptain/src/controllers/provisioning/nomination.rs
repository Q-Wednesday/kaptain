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

//! Resolve in-flight NodeInstance nominations from the local cache once per batch.

use std::collections::HashMap;
use std::sync::Arc;

use k8s_openapi::api::core::v1::Pod;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::NodeInstance;
use kaptain_api::v1alpha1::node_instance::PowerState;
use kube::ResourceExt;
use kube::runtime::reflector::{ObjectRef, Store};

use super::pod;
use crate::controllers::conditions::{
    FAILED, INITIALIZED, READY, RELEASED, STATUS_TRUE, condition_status,
};

const NOMINATED_PODS: &str = "kaptain.sh/nominated-pods";
const NOMINATION_TIMEOUT_SECONDS: i64 = 15 * 60;

#[derive(Default)]
pub(super) struct Selection {
    pub(super) pending: Vec<Arc<Pod>>,
    pub(super) nominated: Vec<(Arc<Pod>, Arc<NodeInstance>)>,
}

pub(super) fn select(
    pods: &Store<Pod>,
    instances: &Store<NodeInstance>,
    batch: Vec<ObjectRef<Pod>>,
    now: Timestamp,
) -> Selection {
    let mut nominations = HashMap::new();
    for instance in instances.state_filter(|instance| in_flight(instance, now)) {
        for key in nominated_pods(&instance) {
            // Two different instances claiming the same pod require replanning.
            let slot = nominations
                .entry(key)
                .or_insert_with(|| Some(instance.clone()));
            if slot
                .as_ref()
                .is_some_and(|other| other.metadata.name != instance.metadata.name)
            {
                *slot = None;
            }
        }
    }

    let mut result = Selection::default();
    for key in batch {
        let Some(pod) = pod::pending(pods, &key) else {
            continue;
        };
        if let Some(instance) = nominations.remove(&key).flatten() {
            result.nominated.push((pod, instance));
        } else {
            result.pending.push(pod);
        }
    }
    result
}

fn nominated_pods(instance: &NodeInstance) -> impl Iterator<Item = ObjectRef<Pod>> {
    let names = instance
        .annotations()
        .get(NOMINATED_PODS)
        .map_or("", String::as_str);
    names.split(',').filter_map(|entry| {
        let (namespace, name) = entry.trim().split_once('/')?;
        Some(ObjectRef::new(name).within(namespace))
    })
}

fn in_flight(instance: &NodeInstance, now: Timestamp) -> bool {
    let Some(created) = &instance.metadata.creation_timestamp else {
        return false;
    };
    if instance.metadata.deletion_timestamp.is_some()
        || now.as_second() - created.0.as_second() >= NOMINATION_TIMEOUT_SECONDS
    {
        return false;
    }
    let Some(status) = &instance.status else {
        return true;
    };
    if !matches!(
        status.power_state,
        None | Some(PowerState::Starting | PowerState::Running | PowerState::Unknown)
    ) {
        return false;
    }
    // Launch and registration can still be pending while their conditions are False.
    ![READY, INITIALIZED, FAILED, RELEASED]
        .into_iter()
        .any(|kind| {
            condition_status(&status.conditions, kind, instance.metadata.generation) == STATUS_TRUE
        })
}
