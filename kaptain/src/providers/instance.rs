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

//! Cloud operations used by the NodeInstance controller.

use std::collections::BTreeMap;
use std::error::Error;

use kaptain_api::core::v1alpha1::NodeInstance;
use kaptain_api::core::v1alpha1::node_instance::PowerState;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::NodeTemplate;
use crate::model::instance_type::{CapacityType, InstanceResources};

pub(crate) const NODE_TEMPLATE_SNAPSHOT: &str = "kaptain.sh/nodetemplate-snapshot";

pub(crate) trait InstanceProvider: Send + Sync + Sized + 'static {
    type Template: NodeTemplate;
    type Request: Send;
    type Identity: Clone + Eq + Serialize + DeserializeOwned + Send + Sync;
    type Error: Error + Send + Sync + 'static;

    /// Serialize the template spec with sensitive inputs redacted.
    fn template_snapshot(template: &Self::Template) -> String;

    /// A replay must reproduce the recorded request independently of current shortages.
    fn plan_instance(
        &self,
        instance: &NodeInstance,
        template: &Self::Template,
        capacity: CapacityType,
        number: u32,
        replay: Option<&Self::Identity>,
    ) -> impl Future<Output = Result<LaunchPlan<Self>, Self::Error>> + Send;

    fn create_instance(
        &self,
        plan: LaunchPlan<Self>,
        recorded: &LaunchAttempt<Self::Identity>,
    ) -> impl Future<Output = Result<CloudInstance, Self::Error>> + Send;

    fn launch_failure(error: &Self::Error, replayed: bool) -> LaunchFailure;

    fn get_instance(
        &self,
        uid: &str,
        id: Option<&str>,
    ) -> impl Future<Output = Result<Option<CloudInstance>, Self::Error>> + Send;

    fn terminate_instance(
        &self,
        uid: &str,
        id: &str,
    ) -> impl Future<Output = Result<Termination, Self::Error>> + Send;

    /// Validate the observed launch and resolve its capacity and allocatable resources.
    fn resolve_launch(
        &self,
        template: &Self::Template,
        instance: &CloudInstance,
        cpu_baseline: Option<&str>,
    ) -> impl Future<Output = Result<InstanceResources, Self::Error>> + Send;

    fn registration_labels(
        &self,
        machine: &str,
    ) -> impl Future<Output = Option<BTreeMap<String, String>>> + Send;

    fn provider_id(&self, zone: &str, id: &str) -> String;
    fn instance_id(provider_id: &str) -> Option<&str>;
}

/// Only the attempt is persisted. The SDK request stays in memory.
pub(crate) struct LaunchPlan<P: InstanceProvider> {
    pub(crate) request: P::Request,
    pub(crate) uid: String,
    pub(crate) attempt: LaunchAttempt<P::Identity>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LaunchAttempt<T> {
    pub(crate) number: u32,
    pub(crate) capacity_type: CapacityType,
    // Preserve the existing launch-attempt annotation across controller upgrades.
    #[serde(flatten)]
    pub(crate) identity: T,
}

#[derive(Debug)]
pub(crate) struct CloudInstance {
    pub(crate) id: String,
    pub(crate) instance_type: Option<String>,
    pub(crate) zone: Option<String>,
    pub(crate) image_id: Option<String>,
    /// Confirmed provider observations. Omitted keys retain their previous values.
    pub(crate) annotations: BTreeMap<String, String>,
    pub(crate) capacity_type: CapacityType,
    pub(crate) power_state: PowerState,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Termination {
    NotFound,
    InProgress,
    Terminated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LaunchFailure {
    /// Retry with the same capacity type and placement preferences.
    Retry,
    /// A confirmed shortage allows the controller to reconsider placement.
    Capacity,
    /// The request failed definitively. Do not retry this NodeInstance.
    Rejected,
    /// The request may have succeeded. Keep the reservation while recovering the original attempt.
    Unknown,
}
