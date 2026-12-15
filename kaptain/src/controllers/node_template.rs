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

//! Select a template controller and the resource watched by NodePool.

mod aws;

use std::error::Error;

use kube::Client;
use kube::core::ApiResource;

use crate::CloudProvider;
use crate::runtime::Manager;

pub(super) async fn register(
    manager: &mut Manager,
    client: Client,
    cloud: CloudProvider,
) -> Result<ApiResource, Box<dyn Error>> {
    match cloud {
        CloudProvider::AWS => Ok(manager.register(aws::Controller::new(client).await?)),
    }
}
