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

//! Normalize kubelet CPU reports without making a second API request.

use bigdecimal::BigDecimal;
use json_patch::{AddOperation, Patch, PatchOperation, jsonptr::PointerBuf};
use k8s_openapi::api::core::v1::Node;
use kube::ResourceExt;
use kube::core::admission::{AdmissionRequest, AdmissionResponse, AdmissionReview, Operation};

use crate::labels::LABEL_REGISTERED;
use crate::model::node::CPU_NORMALIZATION_RATIO;
use crate::model::resources::{RESOURCE_CPU, scale_cpu, units};

const ORIGINAL_CPU: &str = "kaptain.sh/original-allocatable-cpu";

pub(super) fn admit(review: AdmissionReview<Node>) -> AdmissionResponse {
    let Ok(req): Result<AdmissionRequest<Node>, _> = review.try_into() else {
        return AdmissionResponse::invalid("missing admission request");
    };
    let response = AdmissionResponse::from(&req);
    match patch(&req) {
        Ok(Some(patch)) => response.with_patch(patch).expect("serializable JSON patch"),
        Ok(None) => response,
        Err(message) => response.deny(message),
    }
}

fn patch(req: &AdmissionRequest<Node>) -> Result<Option<Patch>, &'static str> {
    let username = req.user_info.username.as_deref().unwrap_or_default();
    if req.operation != Operation::Update
        || !req.resource.group.is_empty()
        || req.resource.version != "v1"
        || req.resource.resource != "nodes"
        || req.sub_resource.as_deref() != Some("status")
        || username.strip_prefix("system:node:") != Some(req.name.as_str())
    {
        return Ok(None);
    }
    let (Some(old), Some(node)) = (&req.old_object, &req.object) else {
        return Ok(None);
    };
    let Some(value) = old.annotations().get(CPU_NORMALIZATION_RATIO) else {
        return Ok(None);
    };
    if old.labels().get(LABEL_REGISTERED).map(String::as_str) != Some("true") {
        return Ok(None);
    }
    if node.annotations().get(CPU_NORMALIZATION_RATIO) != Some(value) {
        return Err("node status cannot change the CPU normalization ratio");
    }
    let Some(cpu) = node
        .status
        .as_ref()
        .and_then(|s| s.allocatable.as_ref()?.get(RESOURCE_CPU))
    else {
        return Ok(None);
    };
    let incoming = units(RESOURCE_CPU, cpu).map_err(|_| "invalid allocatable CPU")?;
    // The controller publishes a positive plain decimal, never an exponent.
    if value.len() > 64 || !value.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        return Err("invalid CPU normalization ratio");
    }
    let ratio = value
        .parse::<BigDecimal>()
        .ok()
        .filter(|r| r > &BigDecimal::default())
        .ok_or("invalid CPU normalization ratio")?;
    let saved = node.annotations().get(ORIGINAL_CPU);
    let previous = saved.or_else(|| old.annotations().get(ORIGINAL_CPU));
    // A heartbeat or reinvocation may carry the already scaled value. The first
    // update after registration has no saved CPU, even if old and new CPU match.
    let raw = previous
        .map(|text| {
            text.strip_suffix('m')
                .and_then(|s| s.parse::<i64>().ok())
                .filter(|n| *n >= 0)
                .ok_or("invalid original allocatable CPU")
        })
        .transpose()?
        .filter(|n| scale_cpu(*n, &ratio) == Some(incoming))
        .unwrap_or(incoming);
    let scaled = scale_cpu(raw, &ratio).ok_or("normalized CPU outside supported range")?;
    let original = format!("{raw}m");
    let mut ops = Vec::new();
    if saved != Some(&original) {
        ops.push(add(["metadata", "annotations", ORIGINAL_CPU], original));
    }
    if incoming != scaled {
        ops.push(add(
            ["status", "allocatable", RESOURCE_CPU],
            format!("{scaled}m"),
        ));
    }
    Ok((!ops.is_empty()).then_some(Patch(ops)))
}

fn add(path: [&str; 3], value: String) -> PatchOperation {
    PatchOperation::Add(AddOperation {
        path: PointerBuf::from_tokens(path),
        value: value.into(),
    })
}

#[cfg(test)]
mod tests;
