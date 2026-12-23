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

//! Cache and refresh settings for controller dependencies.

use std::time::Duration;

pub(super) const REFRESH_INTERVAL: Duration = Duration::from_secs(300);
pub(super) const DRIFT_REFRESH_INTERVAL: Duration = Duration::from_mins(1);
pub(super) const REGISTRATION_TIMEOUT_SECONDS: i64 = 15 * 60;
pub(super) const INITIALIZATION_TIMEOUT_SECONDS: i64 = 30 * 60;
