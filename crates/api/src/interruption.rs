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

//! Shared Node annotation contract for cloud interruption notices.

#[cfg(test)]
mod tests;

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use serde::{Deserialize, Serialize};

/// Node annotation written by kaptain-node-agent when the cloud signals an interruption.
pub const INTERRUPTION_ANNOTATION: &str = "kaptain.sh/interruption";

/// Classification of a cloud interruption notice.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum InterruptionKind {
    Terminate,
}

/// Cloud-agnostic interruption notice serialized into [`INTERRUPTION_ANNOTATION`].
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InterruptionNotice {
    pub kind: InterruptionKind,
    /// Scheduled interruption time reported by the cloud, if available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time: Option<Time>,
}
