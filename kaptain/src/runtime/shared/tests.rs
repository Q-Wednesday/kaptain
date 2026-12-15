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

use std::time::Duration;

use futures_util::stream;
use kube::core::Status;
use tokio::time::Instant;

use super::*;

#[tokio::test(start_paused = true)]
async fn expired_watches_relist_immediately_but_quiet_reconnects_wait() {
    for (code, delay) in [
        (StatusCode::GONE, Duration::ZERO),
        (StatusCode::SERVICE_UNAVAILABLE, RETRY_INTERVAL),
    ] {
        let status = Status::failure("", "").with_code(code.as_u16());
        let mut failure = Some(watcher::Error::WatchStartFailed(kube::Error::Api(
            status.boxed(),
        )));
        let start = || {
            let event = failure.take().map_or(Ok(Event::<()>::Init), Err);
            stream::iter([event]).chain(stream::pending())
        };
        let mut events = std::pin::pin!(recovering_watch(start));
        assert!(events.next().await.unwrap().is_err());
        let started = Instant::now();
        assert!(matches!(events.next().await, Some(Ok(Event::Init))));
        assert_eq!(started.elapsed(), delay);
    }
}
