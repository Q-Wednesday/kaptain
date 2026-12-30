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

//! Node identity and taints shared by scheduling, bootstrap and registration.

use std::collections::HashMap;
use std::sync::Arc;

use k8s_openapi::api::core::v1::{Node, Taint};
use kaptain_api::core::v1alpha1::NodeInstance;
pub(crate) use kaptain_api::core::v1alpha1::common::{NO_EXECUTE, NO_SCHEDULE, TAINT_UNREGISTERED};
pub(crate) use kaptain_api::cpu::CPU_NORMALIZATION_RATIO;
use kaptain_api::interruption::INTERRUPTION_ANNOTATION;
use kube::ResourceExt;

pub(crate) const TAINT_NOT_READY: &str = "node.kubernetes.io/not-ready";
pub(crate) const TAINT_UNREACHABLE: &str = "node.kubernetes.io/unreachable";
pub(crate) const TAINT_UNINITIALIZED: &str = "node.cloudprovider.kubernetes.io/uninitialized";
pub(crate) const TAINT_UNSCHEDULABLE: &str = "node.kubernetes.io/unschedulable";
const TAINT_DISRUPTING: &str = "kaptain.sh/disrupting";
const TAINT_RETIRING: &str = "kaptain.sh/retiring";

fn no_schedule_taint(key: &str) -> impl Fn(&Taint) -> bool + '_ {
    move |t| t.key == key && t.effect == NO_SCHEDULE
}

fn taints(node: &Node) -> &[Taint] {
    node.spec
        .as_ref()
        .and_then(|s| s.taints.as_deref())
        .unwrap_or_default()
}

fn updated_taints(current: &[Taint], key: &str, enable: bool) -> Option<Vec<Taint>> {
    let matches = no_schedule_taint(key);
    if enable {
        if current.iter().any(matches) {
            return None;
        }
        let mut updated = current.to_vec();
        updated.push(Taint {
            key: key.into(),
            effect: NO_SCHEDULE.into(),
            ..Default::default()
        });
        return Some(updated);
    }
    // Only empty-valued taints belong to the controller.
    let index = current
        .iter()
        .position(|t| matches(t) && t.value.as_deref().is_none_or(str::is_empty))?;
    let mut updated = current.to_vec();
    updated.remove(index);
    Some(updated)
}

pub(crate) fn disruption_taints(node: &Node, enable: bool) -> Vec<Taint> {
    let current = taints(node);
    updated_taints(current, TAINT_DISRUPTING, enable).unwrap_or_else(|| current.to_vec())
}

pub(crate) fn retiring_taints(node: &Node, enable: bool) -> Option<Vec<Taint>> {
    updated_taints(taints(node), TAINT_RETIRING, enable)
}

pub(crate) fn disrupting(node: &Node) -> bool {
    taints(node).iter().any(no_schedule_taint(TAINT_DISRUPTING))
}

pub(crate) fn retiring(node: &Node) -> bool {
    taints(node).iter().any(no_schedule_taint(TAINT_RETIRING))
}

pub(crate) fn unregistered(node: &Node) -> bool {
    taints(node)
        .iter()
        .any(|t| t.key == TAINT_UNREGISTERED && t.effect == NO_EXECUTE)
}

pub(crate) fn unschedulable(node: &Node) -> bool {
    node.spec
        .as_ref()
        .is_some_and(|spec| spec.unschedulable == Some(true))
}

pub(crate) fn interrupted(node: &Node) -> bool {
    node.annotations().contains_key(INTERRUPTION_ANNOTATION)
}

pub(crate) fn provider_id(node: &Node) -> Option<&str> {
    node.spec
        .as_ref()?
        .provider_id
        .as_deref()
        .filter(|id| !id.is_empty())
}

/// A Node can register before its NodeInstance has a status.nodeName.
pub(crate) struct NodeIndex<'a> {
    by_name: HashMap<&'a str, &'a Node>,
    by_provider: HashMap<&'a str, &'a str>,
}

impl<'a> NodeIndex<'a> {
    pub(crate) fn new(nodes: &'a [Arc<Node>]) -> Self {
        let mut by_name = HashMap::new();
        let mut by_provider = HashMap::new();
        for node in nodes {
            if let Some(name) = node.metadata.name.as_deref() {
                by_name.insert(name, node.as_ref());
                if let Some(id) = provider_id(node) {
                    by_provider.insert(id, name);
                }
            }
        }
        Self {
            by_name,
            by_provider,
        }
    }

    pub(crate) fn get(&self, name: &str) -> Option<&'a Node> {
        self.by_name.get(name).copied()
    }

    pub(crate) fn registered_name(&self, instance: &'a NodeInstance) -> Option<&'a str> {
        let status = instance.status.as_ref()?;
        status
            .provider_id
            .as_deref()
            .and_then(|id| self.by_provider.get(id).copied())
            .or(status.node_name.as_deref())
    }

    pub(crate) fn registered(&self, instance: &'a NodeInstance) -> Option<&'a Node> {
        self.get(self.registered_name(instance)?)
    }

    pub(crate) fn take(&mut self, instance: &'a NodeInstance) -> Option<&'a Node> {
        self.by_name.remove(self.registered_name(instance)?)
    }

    pub(crate) fn remaining(self) -> impl Iterator<Item = &'a Node> {
        self.by_name.into_values()
    }
}
