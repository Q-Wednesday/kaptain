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

use super::*;

#[test]
fn divides_by_the_ratio_published_for_allocatable_cpu() {
    // Match the controller's normalized_cpu examples, including repeating ratios.
    for (published, expected_us) in [
        ("1.2", 83_333),
        ("0.8", 125_000),
        ("1.25", 80_000),
        ("10", 10_000),
        ("0.333333333333333333333333333334", 299_999),
        ("0.666666666666666666666666666667", 149_999),
    ] {
        let ratio: CpuRatio = published.parse().unwrap();
        assert_eq!(
            quota_update_us(&ratio, 100_000, 100_000),
            Ok(Some(expected_us))
        );
        assert_eq!(quota_update_us(&ratio, 100_000, expected_us), Ok(None));
    }
}

#[test]
fn reconciliation_uses_the_original_limit_after_retries_drift_and_resize() {
    let ratio: CpuRatio = "1.25".parse().unwrap();
    let update = |original, current| quota_update_us(&ratio, original, current).unwrap();
    assert_eq!(update(12_500, 12_500), Some(10_000));
    assert_eq!(update(12_500, 10_000), None);
    assert_eq!(update(12_500, 9_000), Some(10_000));
    assert_eq!(update(25_000, 10_000), Some(20_000));
}

#[test]
fn unlimited_unset_and_unchanged_quotas_need_no_write() {
    let ratio: CpuRatio = "2".parse().unwrap();
    assert_eq!(quota_update_us(&ratio, -1, -1), Ok(None));
    assert_eq!(quota_update_us(&ratio, 0, -1), Ok(None));
    let identity: CpuRatio = "1".parse().unwrap();
    assert_eq!(quota_update_us(&identity, 50_000, 50_000), Ok(None));
}

#[test]
fn saturates_at_the_kernel_minimum_and_accepts_the_maximum() {
    let ratio: CpuRatio = "2".parse().unwrap();
    assert_eq!(quota_update_us(&ratio, 1_500, 1_500), Ok(Some(1_000)));
    assert_eq!(quota_update_us(&ratio, 1_000, 1_000), Ok(None));
    let identity: CpuRatio = "1".parse().unwrap();
    assert_eq!(
        quota_update_us(&identity, MAX_QUOTA_US, -1),
        Ok(Some(MAX_QUOTA_US))
    );
}

#[test]
fn rejects_invalid_declarations_and_overflow() {
    let ratio: CpuRatio = "0.5".parse().unwrap();
    for us in [-2, 999, MAX_QUOTA_US + 1, i64::MAX] {
        assert_eq!(
            quota_update_us(&ratio, us, us),
            Err("invalid declared CPU quota")
        );
    }
    assert_eq!(
        quota_update_us(&ratio, MAX_QUOTA_US, MAX_QUOTA_US),
        Err("normalized CPU quota exceeds the Linux CFS range")
    );
    let tiny: CpuRatio = "0.000000000000000000000000000001".parse().unwrap();
    assert!(quota_update_us(&tiny, 100_000, 100_000).is_err());
}
