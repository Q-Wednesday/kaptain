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

//! Publish the actual EC2 choice without changing the scheduling request.

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::NodeInstance;
use kaptain_api::v1alpha1::node_instance::{NodeInstanceStatus, PowerState};
use kube::api::{DeleteParams, PostParams, Preconditions};
use kube::runtime::controller::Action;
use kube::runtime::events::{Event, EventType, Recorder};
use kube::{Api, Resource, ResourceExt};

use super::{Controller, Error, Launch, uid};
use crate::controllers::conditions::{
    FAILED, LAUNCH_PENDING, LAUNCH_REJECTED, LAUNCHED, RELEASED, STATUS_FALSE, STATUS_TRUE,
    STATUS_UNKNOWN, current_condition, set_condition,
};
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_INSTANCE_TYPE, LABEL_ZONE};
use crate::model::resources::resource_list;
use crate::providers::aws::instance::{EC2Instance, InstanceError};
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
    set(LAUNCHED, state, message);
    if state == STATUS_FALSE {
        set(FAILED, STATUS_TRUE, String::new());
        set(RELEASED, STATUS_TRUE, String::new());
    }
    status
}

// Delete only after observing the persisted terminal status, including after a restart.
pub(super) async fn delete_failed(
    api: &Api<NodeInstance>,
    events: &Recorder,
    ni: &NodeInstance,
) -> Result<Action, Error> {
    let params = DeleteParams::default().preconditions(Preconditions {
        uid: Some(uid(ni)?.to_owned()),
        resource_version: ni.metadata.resource_version.clone(),
    });
    let note = ni
        .status
        .as_ref()
        .and_then(|s| current_condition(&s.conditions, LAUNCHED, ni.metadata.generation))
        .map(|c| c.message[..c.message.floor_char_boundary(MAX_EVENT_NOTE_BYTES)].to_owned());
    let event = Event {
        type_: EventType::Warning,
        action: "Launch".into(),
        reason: LAUNCH_REJECTED.into(),
        note,
        secondary: None,
    };
    if let Err(error) = events.publish(&event, &ni.object_ref(&())).await {
        tracing::warn!(node_instance = %ni.name_any(), reason = ?event.note, %error, "Could not publish launch failure");
    }
    api.delete(&ni.name_any(), &params).await?;
    Ok(Action::await_change())
}

fn instance_labels(instance: &EC2Instance) -> impl Iterator<Item = (&'static str, &str)> {
    [
        (LABEL_INSTANCE_TYPE, instance.instance_type.as_deref()),
        (LABEL_ZONE, instance.zone.as_deref()),
        (LABEL_CAPACITY_TYPE, Some(instance.capacity_type.as_str())),
    ]
    .into_iter()
    .filter_map(|(key, value)| Some((key, value?)))
}

impl Controller {
    // Persist the Fleet ID even when its response omitted the actual offering.
    pub(super) async fn created(
        &self,
        mut ni: NodeInstance,
        instance: EC2Instance,
    ) -> Result<Action, Error> {
        for (key, value) in instance_labels(&instance) {
            ni.labels_mut().insert(key.into(), value.into());
        }
        self.record(ni, &Launch::Created { id: instance.id })
            .await?;
        Ok(Action::await_change())
    }

    async fn save_status(
        &self,
        ni: &NodeInstance,
        status: NodeInstanceStatus,
    ) -> Result<(), Error> {
        if ni.status.as_ref() != Some(&status) {
            let mut updated = ni.clone();
            updated.status = Some(status);
            self.api
                .replace_status(&ni.name_any(), &PostParams::default(), &updated)
                .await?;
        }
        Ok(())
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
            .await?
            .ok_or(Error::Invalid("waiting for EC2 instance visibility"))?;
        if instance.power_state == PowerState::Terminated {
            return self
                .rejected(ni, "EC2 instance terminated before launch completed".into())
                .await;
        }
        // Fleet can omit labels. Persist the confirmed values before publishing status.
        if instance_labels(&instance)
            .any(|(key, value)| ni.labels().get(key).map(String::as_str) != Some(value))
        {
            return self.created(ni.clone(), instance).await;
        }
        let (Some(machine), Some(zone), Some(image)) =
            (instance.instance_type, instance.zone, instance.image_id)
        else {
            return Err(Error::Invalid("EC2 instance details are incomplete"));
        };
        let template = self.template(ni).await?;
        let catalog = self
            .provider
            .instance_types()
            .await
            .ok_or(Error::Invalid("EC2 instance types not ready"))?;
        let (capacity, allocatable) = catalog
            .launched_resources(&template, &machine)
            .map_err(InstanceError::from)?;
        let mut status = launch_status(ni, STATUS_TRUE, String::new());
        status.provider_id = Some(format!("aws:///{zone}/{id}"));
        status.image_id = Some(image);
        status.power_state = Some(instance.power_state);
        status.capacity = capacity.resources;
        status.allocatable = resource_list(allocatable);
        self.save_status(ni, status).await?;
        tracing::info!(node_instance = %ni.name_any(), id, machine, zone, subnet = instance.subnet_id, "Launched EC2 instance");
        Ok(Action::await_change())
    }
}
