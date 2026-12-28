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

//! Cloud provider contracts and implementations.

pub(crate) mod availability;
pub(crate) mod aws;
pub(crate) mod catalog;
pub(crate) mod drift;
pub(crate) mod instance;

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition;
use kube::core::ClusterResourceScope;

use crate::runtime::WatchedResource;

pub(crate) trait NodeTemplate: WatchedResource<Scope = ClusterResourceScope> {
    fn conditions(&self) -> &[Condition];
}
