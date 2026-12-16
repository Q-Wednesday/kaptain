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

//! Start the resource controllers for the configured cloud.

mod cluster_version;
mod conditions;
mod defaults;
mod node_pool;
mod node_template;

use std::error::Error;

use kube::Client;
use kube::core::ClusterResourceScope;

use crate::runtime::{Manager, SharedWatch, WatchedResource};
use crate::{CloudProvider, Config};

/// Run the NodePool and NodeTemplate controllers until shutdown.
///
/// # Errors
/// Returns an error if cloud initialization or shutdown signal handling fails.
pub async fn run(config: Config, client: Client) -> Result<(), Box<dyn Error>> {
    let mut manager = Manager::default();
    match config.cloud_provider {
        CloudProvider::AWS => {
            register_with_templates(&mut manager, client, node_template::aws::register).await?;
        }
    }
    manager.run().await?;
    Ok(())
}

// Consume each provider's typed watch before returning to the common startup path.
async fn register_with_templates<T, E>(
    manager: &mut Manager,
    client: Client,
    register_templates: impl AsyncFnOnce(&mut Manager, Client) -> Result<SharedWatch<T>, E>,
) -> Result<(), E>
where
    T: WatchedResource<Scope = ClusterResourceScope>,
{
    let templates = register_templates(manager, client.clone()).await?;
    node_pool::register(manager, client, templates);
    Ok(())
}
