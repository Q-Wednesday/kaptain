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

//! Relative per-vCPU throughput for the same workload.

use std::collections::HashMap;
use std::sync::LazyLock;

use serde::Deserialize;
use thiserror::Error;

const SNAPSHOT: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/data/aws_cpu_normalization.json"
));

static RATIOS: LazyLock<CpuRatios> = LazyLock::new(|| {
    CpuRatios::parse(SNAPSHOT).unwrap_or_else(|error| {
        tracing::warn!(%error, "Failed to load bundled EC2 CPU performance ratios");
        CpuRatios::default()
    })
});

pub(super) fn lookup(name: &str) -> Option<f64> {
    RATIOS.lookup(name)
}

pub(super) fn baseline(name: &str) -> Option<f64> {
    // Exact measurements can cover types newer than the SDK. Validate the size for family fallback.
    name.split_once('.')?;
    if aws_sdk_ec2::types::InstanceType::values().contains(&name) {
        return lookup(name);
    }
    RATIOS.0.get(name).copied()
}

#[derive(Deserialize)]
struct Benchmark {
    ratio: f64,
}

#[derive(Debug, Error)]
enum InvalidSnapshot {
    #[error("invalid CPU benchmark JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("CPU performance ratio for {0:?} must be positive and finite")]
    Ratio(String),
}

#[derive(Default)]
struct CpuRatios(HashMap<String, f64>);

impl CpuRatios {
    fn parse(snapshot: &str) -> Result<Self, InvalidSnapshot> {
        let entries: HashMap<String, Benchmark> = serde_json::from_str(snapshot)?;
        let mut ratios = HashMap::with_capacity(entries.len());
        for (name, entry) in entries {
            if !entry.ratio.is_finite() || entry.ratio <= 0.0 {
                return Err(InvalidSnapshot::Ratio(name));
            }
            ratios.insert(name, entry.ratio);
        }
        Ok(Self(ratios))
    }

    /// A measurement for one size overrides the family benchmark.
    fn lookup(&self, name: &str) -> Option<f64> {
        self.0
            .get(name)
            .or_else(|| {
                let (family, _) = name.split_once('.')?;
                self.0.get(family)
            })
            .copied()
    }
}

#[cfg(test)]
mod tests;
