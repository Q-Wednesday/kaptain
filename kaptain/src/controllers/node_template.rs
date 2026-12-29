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

//! Cloud-specific node template controllers and shared finalizer helpers.

pub(super) mod aws;

use kaptain_api::core::v1alpha1::NodeInstance;
use kube::Api;
use kube::api::ListParams;

use crate::providers::NodeTemplate;

const INSTANCE_PAGE_SIZE: u32 = 500;

/// Return `true` when any live or terminating NodeInstance still references `name`.
pub(super) async fn is_referenced<T: NodeTemplate>(
    api: &Api<NodeInstance>,
    name: &str,
) -> Result<bool, kube::Error> {
    let kind = T::kind(&());
    let mut params = ListParams::default().limit(INSTANCE_PAGE_SIZE);
    loop {
        let page = api.list(&params).await?;
        if page.items.iter().any(|instance| {
            let reference = &instance.spec.template_ref;
            reference.kind == kind && reference.name == name
        }) {
            return Ok(true);
        }
        params.continue_token = page.metadata.continue_.filter(|token| !token.is_empty());
        if params.continue_token.is_none() {
            return Ok(false);
        }
    }
}
