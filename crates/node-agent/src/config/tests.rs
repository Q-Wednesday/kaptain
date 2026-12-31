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
fn parses_shared_controller_config_and_ignores_extra_fields() {
    let sample = include_str!("../../../../config/samples/kaptain-config.yaml");
    let config = Config::parse(sample, Component::All).unwrap();
    assert_eq!(config.cloud_provider, Some(CloudProvider::AWS));
    assert!(config.cpu_normalization_baseline.is_none());
}

#[test]
fn cpu_subscription_requires_a_nonempty_controller_baseline() {
    for (value, enabled) in [("null", false), ("''", false), ("m5.large", true)] {
        let config = Config::parse(
            &format!("cloudProvider: aws\ncpuNormalizationBaseline: {value}"),
            Component::All,
        )
        .unwrap();
        assert_eq!(config.cpu_normalization_baseline.is_some(), enabled);
    }
}

#[test]
fn rejects_missing_or_unsupported_cloud_provider() {
    assert!(matches!(
        Config::parse("{}", Component::All),
        Err(ConfigError::Parse(_))
    ));
    assert!(matches!(
        Config::parse("cloudProvider: unknown\n", Component::All),
        Err(ConfigError::Parse(_))
    ));
}

#[test]
fn dedicated_containers_select_only_their_own_component() {
    use clap::Parser;

    let shared = "cloudProvider: aws\ncpuNormalizationBaseline: m5.large";
    let parse = |args: &[&str]| {
        let args = crate::Args::try_parse_from(args).unwrap();
        Config::parse(shared, args.component).unwrap()
    };
    let legacy = parse(&["agent"]);
    assert_eq!(legacy.cloud_provider, Some(CloudProvider::AWS));
    assert_eq!(
        legacy.cpu_normalization_baseline.as_deref(),
        Some("m5.large")
    );

    let spot = parse(&["agent", "--component=spot-interruption"]);
    assert_eq!(spot.cloud_provider, Some(CloudProvider::AWS));
    assert!(spot.cpu_normalization_baseline.is_none());

    let cpu = parse(&["agent", "--component=cpu-normalization"]);
    assert!(cpu.cloud_provider.is_none());
    assert_eq!(cpu.cpu_normalization_baseline.as_deref(), Some("m5.large"));
}

#[test]
fn cpu_only_stays_idle_without_a_baseline() {
    for contents in [
        "cloudProvider: aws",
        "cpuNormalizationBaseline: null",
        "cpuNormalizationBaseline: ''",
        "cpuNormalizationBaseline: '  '",
    ] {
        let config = Config::parse(contents, Component::CpuNormalization).unwrap();
        assert!(config.cloud_provider.is_none());
        assert!(config.cpu_normalization_baseline.is_none());
    }
}

#[test]
fn cpu_only_does_not_require_a_cloud_provider() {
    let config = Config::parse(
        "cpuNormalizationBaseline: m5.large",
        Component::CpuNormalization,
    )
    .unwrap();
    assert_eq!(
        config.cpu_normalization_baseline.as_deref(),
        Some("m5.large")
    );
}
