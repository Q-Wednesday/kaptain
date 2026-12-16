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

//! Coalesce pod triggers until the batch goes idle or reaches its maximum age.

use std::collections::HashSet;
use std::time::Duration;

use k8s_openapi::api::core::v1::Pod;
use kube::runtime::reflector::ObjectRef;
use tokio::sync::mpsc::Receiver;
use tokio::time::{Instant, sleep};

const IDLE: Duration = Duration::from_secs(1);
const MAX_WAIT: Duration = Duration::from_secs(10);

pub(super) async fn next(rx: &mut Receiver<ObjectRef<Pod>>) -> Option<Vec<ObjectRef<Pod>>> {
    let first = rx.recv().await?;
    let mut seen = HashSet::from([first.clone()]);
    let mut batch = vec![first];
    let deadline = Instant::now() + MAX_WAIT;
    let timer = sleep(IDLE);
    tokio::pin!(timer);

    loop {
        tokio::select! {
            biased;
            _ = &mut timer => break,
            trigger = rx.recv() => {
                let Some(key) = trigger else { break };
                // Repeated updates to the same pod must not postpone the batch.
                if seen.insert(key.clone()) {
                    batch.push(key);
                    timer.as_mut().reset(deadline.min(Instant::now() + IDLE));
                }
            }
        }
    }
    Some(batch)
}
