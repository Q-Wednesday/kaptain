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

//! Drive a NodeInstance from an immutable request to one owned EC2 instance.

mod launch;

use thiserror::Error;

pub(super) const ATTEMPT: &str = "kaptain.sh/launch-attempt";

#[derive(Debug, Error)]
enum Error {
    #[error("invalid launch record: {0}")]
    Record(#[from] serde_json::Error),
    #[error("{0}")]
    Invalid(&'static str),
}

#[cfg(test)]
mod tests;
