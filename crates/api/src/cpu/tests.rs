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
fn round_trips_positive_plain_decimals() {
    for text in [
        "1",
        "1.25",
        "0.000000000000000000000000000001",
        &"9".repeat(64),
        &format!(".{}", "9".repeat(63)),
    ] {
        let ratio = text.parse::<CpuRatio>().unwrap();
        assert_eq!(ratio.to_plain_string(), text);
    }
}

#[test]
fn rejects_malformed_or_out_of_range_ratios() {
    for text in [
        "",
        ".",
        "0",
        "0.0",
        "-1",
        "+1",
        " 1",
        "1_0",
        "1e6",
        "NaN",
        "1.2.3",
        &"9".repeat(65),
    ] {
        assert_eq!(
            text.parse::<CpuRatio>(),
            Err("invalid CPU normalization ratio"),
            "{text}"
        );
    }
}
