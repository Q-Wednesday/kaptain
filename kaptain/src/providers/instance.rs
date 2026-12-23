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

use kaptain_api::v1alpha1::NodeInstance;
use kaptain_api::v1alpha1::node_instance::PowerState;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::model::instance_type::{Capacity, CapacityType};
use crate::model::resources::Allocatable;
use crate::runtime::WatchedResource;

pub(crate) trait InstanceProvider: Send + Sync + Sized + 'static {
    type Template: WatchedResource;
    type Request: Send;
    type Identity: Clone + Eq + Serialize + DeserializeOwned + Send + Sync;
    type Error: Error + Send + Sync + 'static;

    /// Serialize the template spec with sensitive inputs redacted.
    fn template_snapshot(template: &Self::Template) -> String;

    /// Check the running image against all compatible images in the current template.
    fn image_status(
        &self,
        template: &Self::Template,
        machine: &str,
        image_id: &str,
    ) -> impl Future<Output = ImageStatus> + Send;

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

    /// Unknown means the request may have succeeded. Keep its reservation.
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

    fn launched_resources(
        &self,
        template: &Self::Template,
        machine: &str,
    ) -> impl Future<Output = Result<(Capacity, Allocatable), Self::Error>> + Send;

    fn registration_labels(
        &self,
        machine: &str,
    ) -> impl Future<Output = Option<BTreeMap<String, String>>> + Send;

    fn provider_id(&self, zone: &str, id: &str) -> String;
    fn instance_id(provider_id: &str) -> Option<&str>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ImageStatus {
    Current,
    Changed,
    Unknown,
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
    pub(crate) subnet_id: Option<String>,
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
    Capacity,
    SubnetFull,
    TemplateNotFound,
    AccessDenied,
    Throttled,
    QuotaExceeded,
    InvalidRequest,
    /// The provider explicitly rejected the request without a single known cause.
    Rejected,
    Unknown,
}
