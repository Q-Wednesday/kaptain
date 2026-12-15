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
use std::sync::Arc;

use futures_util::future::BoxFuture;
use kube::Client;
use kube::core::ApiResource;

use crate::CloudProvider;

pub(super) trait NodeTemplateController: Send + Sync {
    fn resource(&self) -> ApiResource;
    fn run(self: Arc<Self>) -> BoxFuture<'static, ()>;
}

pub(super) async fn new(
    client: Client,
    cloud: CloudProvider,
) -> Result<Arc<dyn NodeTemplateController>, Box<dyn Error>> {
    match cloud {
        CloudProvider::AWS => Ok(Arc::new(aws::Controller::new(client).await?)),
    }
}
