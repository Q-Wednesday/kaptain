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

//! File-based node agent configuration shared with the controller ConfigMap.

#[cfg(test)]
mod tests;

use std::path::{Path, PathBuf};

use clap::ValueEnum;
pub(crate) use kaptain_api::cloud::CloudProvider;
use serde::Deserialize;
use thiserror::Error;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(crate) enum Component {
    All,
    SpotInterruption,
    CpuNormalization,
}

/// Only the selected components read their settings from the shared ConfigMap.
#[derive(Debug)]
pub(crate) struct Config {
    pub(crate) cloud_provider: Option<CloudProvider>,
    pub(crate) cpu_normalization_baseline: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SpotConfig {
    cloud_provider: CloudProvider,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CpuNormalizationConfig {
    cpu_normalization_baseline: Option<String>,
}

#[derive(Debug, Error)]
pub(crate) enum ConfigError {
    #[error("cannot read node agent configuration from {path}: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid node agent configuration: {0}")]
    Parse(#[from] serde_saphyr::Error),
}

impl Config {
    pub(crate) fn load(path: impl AsRef<Path>, component: Component) -> Result<Self, ConfigError> {
        let path = path.as_ref();
        let contents = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        Self::parse(&contents, component)
    }

    fn parse(contents: &str, component: Component) -> Result<Self, ConfigError> {
        let cloud_provider = if component == Component::CpuNormalization {
            None
        } else {
            Some(serde_saphyr::from_str::<SpotConfig>(contents)?.cloud_provider)
        };
        let cpu_normalization_baseline = if component == Component::SpotInterruption {
            None
        } else {
            serde_saphyr::from_str::<CpuNormalizationConfig>(contents)?
                .cpu_normalization_baseline
                .filter(|value| !value.trim().is_empty())
        };
        Ok(Self {
            cloud_provider,
            cpu_normalization_baseline,
        })
    }
}
