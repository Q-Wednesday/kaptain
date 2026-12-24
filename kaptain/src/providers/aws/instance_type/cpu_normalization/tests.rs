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

fn valid_key(name: &str) -> bool {
    let valid_part = |part: &str| {
        !part.is_empty()
            && part
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    };
    match name.split_once('.') {
        Some((family, size)) => valid_part(family) && valid_part(size),
        None => valid_part(name),
    }
}

#[test]
fn bundled_benchmarks_have_valid_keys_models_and_ratios() {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct BundledBenchmark {
        cpu_model: String,
        ratio: f64,
    }

    let entries: HashMap<String, BundledBenchmark> = serde_json::from_str(SNAPSHOT).unwrap();
    for (name, entry) in entries {
        assert!(valid_key(&name), "invalid AWS benchmark key {name:?}");
        assert!(
            !entry.cpu_model.trim().is_empty(),
            "empty CPU model for {name}"
        );
        assert!(
            entry.ratio.is_finite() && entry.ratio > 0.0,
            "invalid ratio for {name}"
        );
    }
}

#[test]
fn bundled_benchmarks_use_m5_as_the_baseline() {
    let ratios = CpuRatios::parse(SNAPSHOT).unwrap();
    assert_eq!(ratios.lookup("m5"), Some(1.0));
    assert_eq!(ratios.lookup("m5.large"), Some(1.0));
}

#[test]
fn custom_data_accepts_other_naming_schemes_without_m5_or_cpu_models() {
    let ratios = CpuRatios::parse(
        r#"{
            "Vendor/Series_1": {"ratio": 1.25},
            "other.cloud.type": {"ratio": 0.75},
            "c7i": {"ratio": 1.5}
        }"#,
    )
    .unwrap();
    assert_eq!(ratios.lookup("Vendor/Series_1"), Some(1.25));
    assert_eq!(ratios.lookup("other.cloud.type"), Some(0.75));
    assert_eq!(ratios.lookup("c7i.large"), Some(1.5));
    assert_eq!(ratios.lookup("m5.large"), None);
}

#[test]
fn exact_type_overrides_only_its_own_family_entry() {
    let ratios = CpuRatios::parse(
        r#"{
            "m5": {"cpuModel": "", "ratio": 0.9},
            "m5.xlarge": {"ratio": 1.25},
            "c7i-flex": {"ratio": 0.75}
        }"#,
    )
    .unwrap();

    assert_eq!(ratios.lookup("m5.xlarge"), Some(1.25));
    assert_eq!(ratios.lookup("m5.large"), Some(0.9));
    assert_eq!(ratios.lookup("c7i-flex.large"), Some(0.75));
    for name in ["m5a.large", "m5d.large", "c7i.large", "unknown"] {
        assert_eq!(ratios.lookup(name), None, "{name}");
    }
}

#[test]
fn rejects_nonpositive_ratios_even_for_unmatched_keys() {
    for ratio in [0.0, -0.5] {
        let data = serde_json::json!({
            "c7i": {"ratio": 1.25},
            "unused": {"ratio": ratio}
        });
        assert!(matches!(
            CpuRatios::parse(&data.to_string()),
            Err(InvalidSnapshot::Ratio(name)) if name == "unused"
        ));
    }
}

#[test]
fn rejects_invalid_json_and_missing_or_invalid_numbers() {
    for snapshot in [
        "{",
        r#"{"other":{}}"#,
        r#"{"other":{"ratio":null}}"#,
        r#"{"other":{"ratio":"1"}}"#,
        r#"{"other":{"ratio":NaN}}"#,
        r#"{"other":{"ratio":Infinity}}"#,
        r#"{"other":{"ratio":1e400}}"#,
    ] {
        assert!(
            matches!(CpuRatios::parse(snapshot), Err(InvalidSnapshot::Json(_))),
            "{snapshot}"
        );
    }
}

#[test]
fn bundled_key_format_accepts_instance_families_and_exact_types() {
    for key in [
        "m5.large",
        "c7i-flex",
        "c7i-flex.large",
        "u-6tb1.56xlarge",
        "mac2-m2pro.metal",
    ] {
        assert!(valid_key(key), "{key}");
    }
}

#[test]
fn bundled_key_format_rejects_invalid_instance_keys() {
    for key in [
        "",
        " m5.large",
        "m5. large",
        "m5.",
        ".large",
        "m5.large.extra",
        "m5..large",
        "M5.large",
        "m5.Large",
        "m5_large",
        "m5.l\u{00e1}rge",
    ] {
        assert!(!valid_key(key), "{key}");
    }
}
