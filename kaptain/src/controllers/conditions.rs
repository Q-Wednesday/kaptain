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

//! Condition statuses, types, and reasons shared by resource controllers.

pub(super) const STATUS_TRUE: &str = "True";
pub(super) const STATUS_FALSE: &str = "False";
pub(super) const STATUS_UNKNOWN: &str = "Unknown";

pub(super) const READY: &str = "Ready";
pub(super) const SUBNETS_READY: &str = "SubnetsReady";

pub(super) const RESOLVED: &str = "Resolved";
pub(super) const SUBNETS_NOT_FOUND: &str = "SubnetsNotFound";
pub(super) const INVALID_SELECTOR: &str = "InvalidSelector";
pub(super) const RESOLUTION_FAILED: &str = "ResolutionFailed";
pub(super) const DEPENDENCIES_NOT_READY: &str = "DependenciesNotReady";
pub(super) const DEPENDENCIES_UNKNOWN: &str = "DependenciesUnknown";
