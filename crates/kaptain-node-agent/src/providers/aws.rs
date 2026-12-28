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

//! AWS EC2 IMDSv2 watcher for two-minute Spot interruption notices.

#[cfg(test)]
mod tests;

use std::time::Duration;

use aws_config::imds::client::error::ImdsError;
use aws_config::imds::client::{Builder, Client};
use http::StatusCode;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use kaptain_api::interruption::{InterruptionKind, InterruptionNotice};
use serde::Deserialize;
use thiserror::Error;
use tokio::time::sleep;

use super::InterruptionProvider;

const SPOT_ACTION_PATH: &str = "/latest/meta-data/spot/instance-action";
const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(2);

#[derive(Debug, Error)]
enum PollError {
    #[error("unexpected IMDS HTTP status {0}")]
    Status(StatusCode),
    #[error("IMDS request failed: {0}")]
    Imds(#[source] Box<ImdsError>),
    #[error("invalid Spot interruption payload: {0}")]
    Parse(#[from] serde_json::Error),
}

#[derive(Deserialize)]
struct SpotActionResponse {
    action: String,
    time: Time,
}

pub(crate) struct AWSProvider {
    builder: Builder,
    client: Client,
    poll_interval: Duration,
}

impl AWSProvider {
    /// Initialize from the standard AWS IMDS endpoint configuration
    /// (`AWS_EC2_METADATA_SERVICE_ENDPOINT`, `~/.aws/config`, or default link-local IMDSv2).
    pub(crate) fn load() -> Self {
        let builder = Client::builder();
        Self {
            client: builder.clone().build(),
            builder,
            poll_interval: DEFAULT_POLL_INTERVAL,
        }
    }

    async fn poll_once(&mut self) -> Result<Option<InterruptionNotice>, PollError> {
        match self.client.get(SPOT_ACTION_PATH).await {
            Ok(body) => {
                let parsed: SpotActionResponse = serde_json::from_str(body.as_ref())?;
                if parsed.action != "terminate" {
                    tracing::debug!(action = %parsed.action, "Ignoring unsupported Spot interruption action");
                    return Ok(None);
                }
                Ok(Some(InterruptionNotice {
                    kind: InterruptionKind::Terminate,
                    time: Some(parsed.time),
                }))
            }
            Err(ImdsError::ErrorResponse(err)) => {
                let status = StatusCode::from(err.response().status());
                if status == StatusCode::NOT_FOUND {
                    return Ok(None);
                }
                if status == StatusCode::UNAUTHORIZED {
                    // `aws_config` caches the IMDSv2 token for 6h and does not evict it on 401.
                    // Rebuild the client so the next poll fetches a fresh session token.
                    self.client = self.builder.clone().build();
                }
                Err(PollError::Status(status))
            }
            Err(err) => Err(PollError::Imds(Box::new(err))),
        }
    }
}

impl InterruptionProvider for AWSProvider {
    async fn next_notice(&mut self) -> InterruptionNotice {
        loop {
            match self.poll_once().await {
                Ok(Some(notice)) => return notice,
                Ok(None) => {}
                Err(error) => tracing::warn!(%error, "AWS IMDS interruption poll failed; retrying"),
            }
            sleep(self.poll_interval).await;
        }
    }
}
