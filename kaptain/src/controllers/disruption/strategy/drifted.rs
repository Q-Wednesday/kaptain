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

//! Identify drifted instances and recheck drift against the current template.

use k8s_openapi::api::core::v1::Node;
use kaptain_api::core::v1alpha1::{NodeInstance, NodePool};
use kube::{Api, Resource};

use crate::controllers::conditions::{READY, STATUS_TRUE, condition_status, has_condition};
use crate::controllers::node_instance::still_drifted;
use crate::providers::NodeTemplate;
use crate::providers::drift::{DRIFTED, DriftProvider};

pub(super) fn eligible(ni: &NodeInstance) -> bool {
    has_condition(ni, DRIFTED)
}

pub(super) async fn recheck<P: DriftProvider>(
    provider: &P,
    templates: &Api<P::Template>,
    pool: &NodePool,
    sources: &[(&NodeInstance, &Node)],
) -> Result<bool, kube::Error> {
    let Some(template) = templates.get_opt(&pool.spec.template_ref.name).await? else {
        return Ok(false);
    };
    if template.meta().deletion_timestamp.is_some()
        || condition_status(template.conditions(), READY, template.meta().generation) != STATUS_TRUE
    {
        return Ok(false);
    }
    for &(ni, node) in sources {
        if !still_drifted(provider, ni, node, pool, &template).await {
            return Ok(false);
        }
    }
    Ok(true)
}
