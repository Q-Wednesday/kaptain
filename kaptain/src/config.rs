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

//! File-based controller configuration.

use std::path::{Path, PathBuf};

use serde::de::Error as _;
use serde::{Deserialize, Deserializer};
use thiserror::Error;

/// Deployment-wide settings loaded from the mounted ConfigMap.
#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Config {
    pub cloud_provider: CloudProvider,
    /// EKS cluster to describe when preparing a launch template.
    pub cluster_name: Option<String>,
    /// Measured instance type for CPU normalization. Disabled when omitted or empty.
    pub cpu_normalization_baseline: Option<String>,
    /// VM memory overhead in basis points, configured as a percentage (e.g. "7.5%").
    #[serde(
        rename = "vmMemoryOverhead",
        default = "default_vm_memory_overhead_bps",
        deserialize_with = "parse_vm_memory_overhead"
    )]
    pub vm_memory_overhead_bps: u16,
}

/// Cloud implementations supported by this binary.
#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum CloudProvider {
    AWS,
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("cannot read controller configuration from {path}: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid controller configuration: {0}")]
    Parse(#[source] Box<serde_saphyr::Error>),
}

impl Config {
    pub fn load(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let path = path.as_ref();
        let contents = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        serde_saphyr::from_str(&contents).map_err(|error| ConfigError::Parse(Box::new(error)))
    }
}

pub(crate) fn default_vm_memory_overhead_bps() -> u16 {
    750 // 7.5%
}

fn parse_vm_memory_overhead<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u16, D::Error> {
    let invalid = || D::Error::custom("vmMemoryOverhead must be a percentage from 0% to 99.99%");
    let value = String::deserialize(deserializer)?;
    let percent = value.strip_suffix('%').ok_or_else(invalid)?;
    let (whole, fraction) = percent.split_once('.').unwrap_or((percent, "0"));
    if !whole.starts_with(|c: char| c.is_ascii_digit()) || !(1..=2).contains(&fraction.len()) {
        return Err(invalid());
    }
    format!("{whole}{fraction:0<2}")
        .parse::<u16>()
        .ok()
        .filter(|&bps| bps < 10_000)
        .ok_or_else(invalid)
}

#[cfg(test)]
mod tests;
