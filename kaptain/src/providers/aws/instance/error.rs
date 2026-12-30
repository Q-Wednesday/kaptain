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

//! Only explicit capacity failures may trigger a new offering choice.

use aws_sdk_ec2::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_ec2::operation::create_fleet::CreateFleetError as RequestError;
use aws_sdk_ec2::operation::describe_instances::DescribeInstancesError;
use aws_sdk_ec2::operation::terminate_instances::TerminateInstancesError;
use aws_sdk_ec2::types::CreateFleetError;
use thiserror::Error;

use super::super::launch_template::LaunchTemplateError;
use super::super::{error_code, sdk_error_message};

// Keep missing templates distinct from throttling until all Fleet overrides are classified.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::providers::aws) enum FleetFailure {
    Capacity,
    TemplateNotFound,
    Throttled,
    Rejected,
    Unknown,
}

impl FleetFailure {
    pub(in crate::providers::aws) fn from_code(code: Option<&str>) -> Self {
        match code.unwrap_or_default() {
            error_code::INSUFFICIENT_INSTANCE_CAPACITY | error_code::UNFULFILLABLE_CAPACITY => {
                Self::Capacity
            }
            error_code::TEMPLATE_ID_NOT_FOUND
            | error_code::TEMPLATE_VERSION_NOT_FOUND
            | error_code::TEMPLATE_NAME_NOT_FOUND => Self::TemplateNotFound,
            error_code::REQUEST_LIMIT_EXCEEDED
            | error_code::THROTTLING
            | error_code::THROTTLING_EXCEPTION => Self::Throttled,
            error_code::INSUFFICIENT_FREE_ADDRESSES_IN_SUBNET
            | error_code::UNAUTHORIZED_OPERATION
            | error_code::AUTH_FAILURE
            | error_code::ACCESS_DENIED
            | error_code::ACCESS_DENIED_EXCEPTION
            | error_code::SERVICE_LINKED_ROLE_CREATION_NOT_PERMITTED
            | error_code::MAX_SPOT_INSTANCE_COUNT_EXCEEDED
            | error_code::VCPU_LIMIT_EXCEEDED
            | error_code::INSTANCE_LIMIT_EXCEEDED
            | error_code::MAX_FLEET_COUNT_EXCEEDED
            | error_code::INVALID_PARAMETER
            | error_code::INVALID_PARAMETER_VALUE
            | error_code::INVALID_PARAMETER_COMBINATION
            | error_code::SUBNET_NOT_FOUND
            | error_code::UNSUPPORTED => Self::Rejected,
            // Includes timeouts, server errors and a token reused with different parameters.
            _ => Self::Unknown,
        }
    }

    fn for_overrides(errors: &[CreateFleetError]) -> Self {
        let mut reasons = errors.iter().map(|e| Self::from_code(e.error_code()));
        let first = reasons.next().unwrap_or(Self::Unknown);
        if first != Self::Unknown && reasons.all(|r| r == first) {
            first
        } else {
            Self::Rejected
        }
    }
}

#[derive(Debug, Error)]
pub(crate) enum InstanceError {
    #[error(transparent)]
    Prepare(#[from] LaunchTemplateError),
    #[error("{0}")]
    Invalid(&'static str),
    #[error("CreateFleet parameters differ from the recorded attempt")]
    AttemptChanged,
    #[error("CreateFleet failed: {}", sdk_error_message(.0.as_ref()))]
    Create(#[source] Box<SdkError<RequestError>>),
    #[error("CreateFleet rejected the overrides: {}", first_error(.0))]
    Rejected(Vec<CreateFleetError>),
    #[error("CreateFleet did not identify a single instance")]
    Unknown,
    #[error("{launch}. Recovery failed: {lookup}")]
    Recovery {
        launch: Box<Self>,
        #[source]
        lookup: Box<Self>,
    },
    #[error("DescribeInstances failed: {}", sdk_error_message(.0.as_ref()))]
    Describe(#[source] Box<SdkError<DescribeInstancesError>>),
    #[error("EC2 instance {0} does not belong to this cluster and NodeInstance")]
    Ownership(String),
    #[error("multiple EC2 instances match the NodeInstance")]
    Multiple,
    #[error("TerminateInstances failed: {}", sdk_error_message(.0.as_ref()))]
    Terminate(#[source] Box<SdkError<TerminateInstancesError>>),
}

impl InstanceError {
    pub(super) fn failure(&self) -> Option<FleetFailure> {
        match self {
            Self::Prepare(LaunchTemplateError::InsufficientCapacity) => {
                Some(FleetFailure::Capacity)
            }
            Self::Prepare(LaunchTemplateError::SubnetExhausted) => Some(FleetFailure::Rejected),
            Self::Create(error) => Some(FleetFailure::from_code(error.code())),
            Self::Rejected(errors) => Some(FleetFailure::for_overrides(errors)),
            Self::Unknown | Self::Recovery { .. } => Some(FleetFailure::Unknown),
            _ => None,
        }
    }
}

fn first_error(errors: &[CreateFleetError]) -> String {
    let Some(error) = errors.first() else {
        return "unknown error".into();
    };
    format!(
        "{}: {}",
        error.error_code().unwrap_or("unknown"),
        error.error_message().unwrap_or_default()
    )
}
