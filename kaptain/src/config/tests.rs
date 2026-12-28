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
fn sample_selects_aws_and_existing_global_settings_remain_compatible() {
    let sample = sample!("kaptain-config.yaml");
    let config: Config = serde_saphyr::from_str(sample).unwrap();
    assert_eq!(config.cloud_provider, CloudProvider::AWS);
    let legacy: Config = serde_saphyr::from_str("cloudProvider: aws").unwrap();
    assert_eq!(legacy.cpu_normalization_baseline, None);
    assert_eq!(config.cpu_normalization_baseline, None);
    assert_eq!(config.vm_memory_overhead_bps, legacy.vm_memory_overhead_bps);
    assert_eq!(config.leader_election, legacy.leader_election);
    let with_webhook =
        format!("{sample}\nprovisionFilterWebhook:\n  service:\n    name: example-policy\n");
    assert!(serde_saphyr::from_str::<Config>(&with_webhook).is_ok());
}

#[test]
fn cpu_normalization_uses_the_configured_baseline() {
    let config: Config =
        serde_saphyr::from_str("cloudProvider: aws\ncpuNormalizationBaseline: m5.large").unwrap();
    assert_eq!(
        config.cpu_normalization_baseline.as_deref(),
        Some("m5.large")
    );
}

#[test]
fn vm_memory_overhead_accepts_zero_and_rejects_invalid_percentages() {
    let parse = |value: &str| {
        serde_saphyr::from_str::<Config>(&format!(
            "cloudProvider: aws\nvmMemoryOverhead: '{value}'"
        ))
    };
    assert_eq!(parse("0%").unwrap().vm_memory_overhead_bps, 0);
    assert_eq!(parse("99.99%").unwrap().vm_memory_overhead_bps, 9999);
    for value in ["-1%", "100%", "7.5", "1.234%"] {
        assert!(parse(value).is_err(), "{value}");
    }
}

#[test]
fn leader_election_rejects_timings_that_allow_two_leaders() {
    for timings in [
        "leaseDuration: 10s",
        "leaseDuration: 10.9s, renewDeadline: 10.5s",
        "leaseDuration: -15s",
        "renewDeadline: 2s",
        "retryPeriod: 0s",
        "retryPeriod: -1s",
    ] {
        let contents = format!("cloudProvider: aws\nleaderElection: {{{timings}}}");
        assert!(
            serde_saphyr::from_str::<Config>(&contents).is_err(),
            "{timings}"
        );
    }
}

#[test]
fn cloud_provider_is_required_and_unsupported_clouds_are_rejected() {
    for contents in ["{}", "cloudProvider: gcp", "cloudProvider: AWS"] {
        assert!(serde_saphyr::from_str::<Config>(contents).is_err());
    }
}

#[test]
fn interruption_strategy_defaults_to_replace_before_drain_and_rejects_unknown_values() {
    let default: Config = serde_saphyr::from_str("cloudProvider: aws").unwrap();
    assert_eq!(
        default.interruption_strategy,
        InterruptionStrategy::ReplaceBeforeDrain
    );
    let drain: Config =
        serde_saphyr::from_str("cloudProvider: aws\ninterruptionStrategy: drain").unwrap();
    assert_eq!(drain.interruption_strategy, InterruptionStrategy::Drain);
    let replace: Config =
        serde_saphyr::from_str("cloudProvider: aws\ninterruptionStrategy: replaceBeforeDrain")
            .unwrap();
    assert_eq!(
        replace.interruption_strategy,
        InterruptionStrategy::ReplaceBeforeDrain
    );
    assert!(
        serde_saphyr::from_str::<Config>("cloudProvider: aws\ninterruptionStrategy: immediate")
            .is_err()
    );
}

#[test]
fn invalid_config_preserves_the_parse_error_source() {
    let error = Config::load(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/invalid-config.yaml"
    ))
    .unwrap_err();
    assert!(
        std::error::Error::source(&error)
            .is_some_and(|source| source.is::<Box<serde_saphyr::Error>>())
    );
}
