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

//! Publish launch and registration progress without changing the scheduling request.

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::NodeInstance;
use kaptain_api::v1alpha1::node_instance::{NodeInstanceStatus, PowerState};
use kube::api::{DeleteParams, PostParams, Preconditions};
use kube::runtime::controller::Action;
use kube::runtime::events::{Event, EventType, Recorder};
use kube::{Api, Resource, ResourceExt};

use super::registration::Registration;
use super::{Controller, Error, Launch, uid};
use crate::controllers::conditions::{
    FAILED, INITIALIZATION_TIMEOUT, INITIALIZED, LAUNCH_PENDING, LAUNCH_REJECTED, LAUNCHED,
    MULTIPLE_NODES_FOUND, NODE_NOT_FOUND, REGISTERED, REGISTRATION_TIMEOUT, RELEASED, STATUS_FALSE,
    STATUS_TRUE, STATUS_UNKNOWN, current_condition, set_condition, set_ready,
};
use crate::controllers::defaults::{INITIALIZATION_TIMEOUT_SECONDS, REGISTRATION_TIMEOUT_SECONDS};
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_INSTANCE_TYPE, LABEL_ZONE};
use crate::model::resources::resource_list;
use crate::providers::instance::{CloudInstance, InstanceProvider};
use crate::runtime::RETRY_INTERVAL;

// Kubernetes limits the Event note to 1 KiB.
const MAX_EVENT_NOTE_BYTES: usize = 1024;

pub(super) fn launch_status(ni: &NodeInstance, state: &str, message: String) -> NodeInstanceStatus {
    let mut status = ni.status.clone().unwrap_or_default();
    let generation = ni.metadata.generation.unwrap_or_default();
    let now = Time(Timestamp::now());
    let reason = match state {
        STATUS_TRUE => LAUNCHED,
        STATUS_FALSE => LAUNCH_REJECTED,
        _ => LAUNCH_PENDING,
    };
    let mut set = |kind, value, message| {
        set_condition(
            &mut status.conditions,
            kind,
            value,
            reason,
            message,
            generation,
            &now,
        );
    };
    set(LAUNCHED, state, message.clone());
    if state == STATUS_FALSE {
        set(FAILED, STATUS_TRUE, String::new());
        set(RELEASED, STATUS_TRUE, String::new());
    }
    let ready = if state == STATUS_FALSE {
        STATUS_FALSE
    } else {
        STATUS_UNKNOWN
    };
    set_ready(&mut status.conditions, ready, message, generation, &now);
    status
}

pub(super) fn node_status(
    ni: &NodeInstance,
    step: &Registration<'_>,
    now: &Time,
) -> NodeInstanceStatus {
    let mut status = ni.status.clone().unwrap_or_default();
    let generation = ni.metadata.generation.unwrap_or_default();
    let mut set = |kind, state, reason, message| {
        set_condition(
            &mut status.conditions,
            kind,
            state,
            reason,
            message,
            generation,
            now,
        );
    };
    let (kind, state, reason, message) = match step {
        Registration::Waiting(_) => (
            REGISTERED,
            STATUS_UNKNOWN,
            NODE_NOT_FOUND,
            "Waiting for node registration".into(),
        ),
        Registration::Multiple => (
            REGISTERED,
            STATUS_FALSE,
            MULTIPLE_NODES_FOUND,
            "Multiple nodes match the providerID".into(),
        ),
        Registration::TimedOut => (
            REGISTERED,
            STATUS_FALSE,
            REGISTRATION_TIMEOUT,
            format!(
                "Node did not register within {} minutes",
                REGISTRATION_TIMEOUT_SECONDS / 60
            ),
        ),
        Registration::InitializationTimedOut => (
            INITIALIZED,
            STATUS_FALSE,
            INITIALIZATION_TIMEOUT,
            format!(
                "Node did not initialize within {} minutes of registration",
                INITIALIZATION_TIMEOUT_SECONDS / 60
            ),
        ),
        Registration::Matched { node, blocker } => {
            status.node_name = Some(node.name_any());
            set(REGISTERED, STATUS_TRUE, REGISTERED, String::new());
            match blocker {
                Some((reason, message)) => (INITIALIZED, STATUS_UNKNOWN, *reason, message.clone()),
                None => (INITIALIZED, STATUS_TRUE, INITIALIZED, String::new()),
            }
        }
    };
    set(kind, state, reason, message.clone());
    if kind == REGISTERED {
        set(INITIALIZED, STATUS_UNKNOWN, reason, message.clone());
    }
    set_ready(&mut status.conditions, state, message, generation, now);
    status
}

// Delete only after observing the persisted terminal status, including after a restart.
pub(super) async fn delete_failed(
    api: &Api<NodeInstance>,
    events: &Recorder,
    ni: &NodeInstance,
    kind: &str,
) -> Result<Action, Error> {
    let params = DeleteParams::default().preconditions(Preconditions {
        uid: Some(uid(ni)?.to_owned()),
        resource_version: ni.metadata.resource_version.clone(),
    });
    let failure = ni
        .status
        .as_ref()
        .and_then(|s| current_condition(&s.conditions, kind, ni.metadata.generation))
        .filter(|c| c.status == STATUS_FALSE)
        .ok_or(Error::Invalid("missing failure condition"))?;
    let message = &failure.message;
    let event = Event {
        type_: EventType::Warning,
        action: "Delete".into(),
        reason: failure.reason.clone(),
        note: Some(message[..message.floor_char_boundary(MAX_EVENT_NOTE_BYTES)].to_owned()),
        secondary: None,
    };
    if let Err(error) = events.publish(&event, &ni.object_ref(&())).await {
        tracing::warn!(node_instance = %ni.name_any(), reason = %event.reason, %error, "Could not publish failure");
    }
    api.delete(&ni.name_any(), &params).await?;
    Ok(Action::await_change())
}

fn instance_labels(instance: &CloudInstance) -> impl Iterator<Item = (&'static str, &str)> {
    [
        (LABEL_INSTANCE_TYPE, instance.instance_type.as_deref()),
        (LABEL_ZONE, instance.zone.as_deref()),
        (LABEL_CAPACITY_TYPE, Some(instance.capacity_type.as_str())),
    ]
    .into_iter()
    .filter_map(|(key, value)| Some((key, value?)))
}

impl<P: InstanceProvider> Controller<P> {
    // Persist the instance ID even when the launch response omitted the actual offering.
    pub(super) async fn created(
        &self,
        mut ni: NodeInstance,
        instance: CloudInstance,
    ) -> Result<Action, Error> {
        for (key, value) in instance_labels(&instance) {
            ni.labels_mut().insert(key.into(), value.into());
        }
        self.record(ni, &Launch::Created { id: instance.id })
            .await?;
        Ok(Action::await_change())
    }

    /// Returns true if the controller wrote a new status.
    pub(super) async fn save_status(
        &self,
        ni: &NodeInstance,
        status: NodeInstanceStatus,
    ) -> Result<bool, Error> {
        if ni.status.as_ref() == Some(&status) {
            return Ok(false);
        }
        let mut updated = ni.clone();
        updated.status = Some(status);
        self.api
            .replace_status(&ni.name_any(), &PostParams::default(), &updated)
            .await?;
        Ok(true)
    }

    pub(super) async fn waiting(&self, ni: &NodeInstance, message: &str) -> Result<Action, Error> {
        let status = launch_status(ni, STATUS_UNKNOWN, message.into());
        self.save_status(ni, status).await?;
        Ok(Action::requeue(RETRY_INTERVAL))
    }

    pub(super) async fn rejected(
        &self,
        ni: &NodeInstance,
        message: String,
    ) -> Result<Action, Error> {
        self.save_status(ni, launch_status(ni, STATUS_FALSE, message))
            .await?;
        Ok(Action::await_change())
    }

    pub(super) async fn publish(&self, ni: &NodeInstance, id: &str) -> Result<Action, Error> {
        let instance = self
            .provider
            .get_instance(uid(ni)?, Some(id))
            .await
            .map_err(Error::instance)?
            .ok_or(Error::Invalid("waiting for instance visibility"))?;
        if instance.power_state == PowerState::Terminated {
            return self
                .rejected(ni, "Instance terminated before launch completed".into())
                .await;
        }
        // Launch responses can omit labels. Persist the confirmed values before publishing status.
        if instance_labels(&instance)
            .any(|(key, value)| ni.labels().get(key).map(String::as_str) != Some(value))
        {
            return self.created(ni.clone(), instance).await;
        }
        let (Some(machine), Some(zone), Some(image)) =
            (instance.instance_type, instance.zone, instance.image_id)
        else {
            return Err(Error::Invalid("instance details are incomplete"));
        };
        let template = self.template(ni).await?;
        let baseline = ni.spec.cpu_normalization_baseline.as_deref();
        let resources = self
            .provider
            .launched_resources(&template, &machine, baseline)
            .await
            .map_err(Error::instance)?;
        let mut status = launch_status(ni, STATUS_TRUE, String::new());
        status.provider_id = Some(self.provider.provider_id(&zone, id));
        status.image_id = Some(image);
        status.subnet_id = instance.subnet_id.clone();
        status.security_group_ids = instance.security_group_ids;
        status.power_state = Some(instance.power_state);
        status.capacity = resources.capacity.resources;
        status.allocatable = resource_list(resources.allocatable);
        status.cpu_normalization_ratio = resources.cpu_ratio.map(|r| r.to_plain_string());
        self.save_status(ni, status).await?;
        tracing::info!(node_instance = %ni.name_any(), id, machine, zone, subnet = instance.subnet_id, "Launched instance");
        Ok(Action::await_change())
    }
}
