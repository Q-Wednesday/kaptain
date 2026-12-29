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

//! Shared Node annotations for CPU normalization.

use std::str::FromStr;

use bigdecimal::BigDecimal;
use serde::{Deserialize, Serialize};

pub const CPU_NORMALIZATION_RATIO: &str = "kaptain.sh/cpu-normalization-ratio";
pub const ORIGINAL_CPU: &str = "kaptain.sh/original-allocatable-cpu";
pub const CPU_NORMALIZATION_READY: &str = "kaptain.sh/cpu-normalization-ready";
pub const CPU_NORMALIZATION_READY_TTL_SECONDS: u64 = 30;

/// Short-lived Node annotation for the first release of the bootstrap taint.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CpuNormalizationReadiness {
    #[serde(rename = "nodeUID")]
    pub node_uid: String,
    pub pod_name: String,
    #[serde(rename = "podUID")]
    pub pod_uid: String,
    pub baseline: String,
    pub ratio: String,
    /// Unix seconds at the last report from the synchronized NRI session.
    pub reported_at: i64,
}

const MAX_RATIO_BYTES: usize = 64;

/// Positive throughput per vCPU relative to the configured baseline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CpuRatio(BigDecimal);

impl FromStr for CpuRatio {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        // Node annotations contain plain decimals. Bound the scale before doing arithmetic.
        if value.len() > MAX_RATIO_BYTES || !value.bytes().all(|b| b.is_ascii_digit() || b == b'.')
        {
            return Err("invalid CPU normalization ratio");
        }
        value
            .parse::<BigDecimal>()
            .ok()
            .filter(|r| r > &BigDecimal::default())
            .map(Self)
            .ok_or("invalid CPU normalization ratio")
    }
}

impl CpuRatio {
    pub fn as_decimal(&self) -> &BigDecimal {
        &self.0
    }

    pub fn to_plain_string(&self) -> String {
        let mut value = self.0.to_plain_string();
        // BigDecimal adds a leading zero to fractions that may already fill the annotation limit.
        if value.len() > MAX_RATIO_BYTES && value.starts_with("0.") {
            value.remove(0);
        }
        value
    }
}

#[cfg(test)]
mod tests;
