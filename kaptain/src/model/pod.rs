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

//! Pod classification shared by provisioning and termination.

use k8s_openapi::Resource;
use k8s_openapi::api::apps::v1::DaemonSet;
use k8s_openapi::api::core::v1::{Node, Pod};
use kube::ResourceExt;

const MIRROR_POD: &str = "kubernetes.io/config.mirror";
const POD_SUCCEEDED: &str = "Succeeded";
const POD_FAILED: &str = "Failed";

pub(crate) fn node_name(pod: &Pod) -> Option<&str> {
    let name = pod.spec.as_ref()?.node_name.as_deref()?;
    (!name.is_empty()).then_some(name)
}

pub(crate) fn bound(pod: &Pod) -> Option<&str> {
    let name = node_name(pod)?;
    (!completed(pod) && !node_local(pod)).then_some(name)
}

pub(crate) fn node_local(pod: &Pod) -> bool {
    pod.annotations().contains_key(MIRROR_POD)
        || pod.owner_references().iter().any(|owner| {
            owner.controller == Some(true)
                && matches!(owner.kind.as_str(), DaemonSet::KIND | Node::KIND)
        })
}

pub(crate) fn completed(pod: &Pod) -> bool {
    matches!(
        pod.status.as_ref().and_then(|s| s.phase.as_deref()),
        Some(POD_SUCCEEDED | POD_FAILED)
    )
}

pub(crate) fn movable(pod: &Pod) -> bool {
    pod.metadata.deletion_timestamp.is_none()
        && pod
            .owner_references()
            .iter()
            .any(|owner| owner.controller == Some(true))
        && pod.spec.as_ref().is_some_and(|s| {
            matches!(
                s.scheduler_name.as_deref(),
                None | Some("default-scheduler")
            )
        })
}
