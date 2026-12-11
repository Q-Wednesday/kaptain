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

//! Cloud provider implementations.

pub(crate) mod aws;

use std::error::Error;

use kube::Client;

use crate::{CloudProvider, Config};

trait Provider {
    async fn run(self, client: Client);
}

/// Initialize the configured cloud provider and run its resource controllers.
///
/// # Errors
/// Returns an error if the selected provider cannot be initialized.
pub async fn run(config: Config, client: Client) -> Result<(), Box<dyn Error>> {
    match config.cloud_provider {
        CloudProvider::Aws => aws::AwsProvider::load().await?.run(client).await,
    }
    Ok(())
}
