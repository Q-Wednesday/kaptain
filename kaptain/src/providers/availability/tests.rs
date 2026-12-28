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

use super::UnavailableOfferings;
use crate::model::instance_type::CapacityType;

#[tokio::test(start_paused = true)]
async fn shortages_isolate_offerings_and_preserve_cloned_snapshots() {
    let mut unavailable = UnavailableOfferings::default();
    unavailable.record(CapacityType::Spot, []);
    assert_eq!(unavailable.revision(), 0);
    assert!(!unavailable.is_due());

    let before = unavailable.clone();
    unavailable.record(
        CapacityType::Spot,
        [("m5.large".into(), "us-east-1a".into())],
    );
    assert_eq!(unavailable.revision(), 1);
    assert!(unavailable.contains("m5.large", "us-east-1a", CapacityType::Spot));
    assert!(!unavailable.contains("m5.large", "us-east-1b", CapacityType::Spot));
    assert!(!unavailable.contains("m5.large", "us-east-1a", CapacityType::OnDemand));
    assert!(!unavailable.contains("c5.large", "us-east-1a", CapacityType::Spot));
    assert!(!before.contains("m5.large", "us-east-1a", CapacityType::Spot));
}

#[tokio::test(start_paused = true)]
async fn repeated_record_extends_expiry_without_bumping_revision() {
    let mut unavailable = UnavailableOfferings::default();
    let offer = || [("m5.large".into(), "us-east-1a".into())];
    unavailable.record(CapacityType::Spot, offer());
    assert_eq!(unavailable.revision(), 1);

    tokio::time::advance(Duration::from_hours(1)).await;
    unavailable.record(CapacityType::Spot, offer());
    assert_eq!(unavailable.revision(), 1);

    // At the original 6h mark the entry is still valid; expire advances next_expiry cleanly.
    tokio::time::advance(Duration::from_hours(5)).await;
    assert!(unavailable.is_due());
    unavailable.expire();
    assert!(!unavailable.is_due());
    assert_eq!(unavailable.revision(), 1);
    assert!(unavailable.contains("m5.large", "us-east-1a", CapacityType::Spot));

    tokio::time::advance(Duration::from_hours(1)).await;
    assert!(unavailable.is_due());
    unavailable.expire();
    assert!(!unavailable.is_due());
    assert_eq!(unavailable.revision(), 2);
    assert!(!unavailable.contains("m5.large", "us-east-1a", CapacityType::Spot));
}

#[tokio::test(start_paused = true)]
async fn partial_expiry_retains_later_entries_and_recomputes_next_expiry() {
    let mut unavailable = UnavailableOfferings::default();
    unavailable.record(
        CapacityType::Spot,
        [("m5.large".into(), "us-east-1a".into())],
    );
    tokio::time::advance(Duration::from_hours(2)).await;
    unavailable.record(
        CapacityType::OnDemand,
        [("c5.large".into(), "us-east-1b".into())],
    );
    assert_eq!(unavailable.revision(), 2);

    tokio::time::advance(Duration::from_hours(4)).await;
    assert!(unavailable.is_due());
    unavailable.expire();
    assert!(!unavailable.is_due());
    assert_eq!(unavailable.revision(), 3);
    assert!(!unavailable.contains("m5.large", "us-east-1a", CapacityType::Spot));
    assert!(unavailable.contains("c5.large", "us-east-1b", CapacityType::OnDemand));

    tokio::time::advance(Duration::from_hours(2)).await;
    assert!(unavailable.is_due());
    unavailable.expire();
    assert!(!unavailable.is_due());
    assert_eq!(unavailable.revision(), 4);
    assert!(!unavailable.contains("c5.large", "us-east-1b", CapacityType::OnDemand));
}
