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

use tokio::sync::mpsc;
use tokio::time::{Instant, sleep};

use super::Manager;

#[tokio::test(start_paused = true)]
async fn periodic_work_waits_after_slow_runs_and_stops_before_drain() {
    let mut manager = Manager::default();
    let start = Instant::now();
    let period = Duration::from_secs(10);
    let (ticks, mut observed) = mpsc::unbounded_channel();
    manager.add_periodic(period, move || {
        ticks.send(start.elapsed()).unwrap();
        sleep(period * 2)
    });

    let shutdown = manager.shutdown.clone().notified_owned();
    manager.controllers.push(Box::pin(async move {
        shutdown.await;
        assert!(observed.is_closed());
        assert_eq!(observed.recv().await, Some(period));
        assert_eq!(observed.recv().await, Some(period * 4));
        assert_eq!(observed.recv().await, None);
        sleep(period).await;
    }));

    manager
        .run_with_signals(|| async {
            sleep(period * 5).await;
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(start.elapsed(), period * 6);
}
