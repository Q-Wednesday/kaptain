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

use serde::Deserialize;
use thiserror::Error;

/// Subset of the mounted `kaptain-config` ConfigMap consumed by the node agent.
#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Config {
    pub(crate) cloud_provider: CloudProvider,
}

/// Cloud metadata implementations supported by this binary.
#[expect(clippy::upper_case_acronyms, reason = "preserve cloud acronym")]
#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub(crate) enum CloudProvider {
    AWS,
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
    Parse(#[source] Box<serde_saphyr::Error>),
}

impl Config {
    pub(crate) fn load(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let path = path.as_ref();
        let contents = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        Self::parse(&contents)
    }

    fn parse(contents: &str) -> Result<Self, ConfigError> {
        serde_saphyr::from_str(contents).map_err(|error| ConfigError::Parse(Box::new(error)))
    }
}
