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

//! Controller runtime, configuration, and cloud providers for KAPTAIN.

#[cfg(test)]
macro_rules! sample {
    ($file:literal) => {
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../config/samples/",
            $file
        ))
    };
}

mod config;
mod controllers;
mod labels;
mod model;
mod providers;
mod runtime;
mod scheduling;
mod webhook;

pub use config::{CloudProvider, Config, ConfigError, InterruptionStrategy, LeaderElectionConfig};
pub use controllers::run;
pub use providers::aws::{AWSConfigError, AWSProvider};
