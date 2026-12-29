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

//! Cloud-specific checks for a running NodeInstance.

use kaptain_api::core::v1alpha1::NodeInstance;

use super::instance::InstanceProvider;

pub(crate) const DRIFTED: &str = "Drifted";

pub(crate) trait DriftProvider: InstanceProvider {
    /// Only these labels can be recovered from the machine catalog before registration.
    fn is_machine_label(key: &str) -> bool;

    /// A missing or deleting template cannot be used to confirm compatibility.
    fn template_drift(
        &self,
        ni: &NodeInstance,
        template: Option<&Self::Template>,
    ) -> impl Future<Output = DriftStatus> + Send;
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DriftStatus {
    Current,
    Changed(&'static str, String),
    Unknown(&'static str, String),
}

impl DriftStatus {
    /// Confirmed drift takes precedence over missing inputs. Keep the first reason on ties.
    pub(crate) fn merge(self, other: Self) -> Self {
        match (&self, &other) {
            (Self::Current, _) | (Self::Unknown(..), Self::Changed(..)) => other,
            _ => self,
        }
    }
}
