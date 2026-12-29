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
    let config = Config::parse(sample).unwrap();
    assert_eq!(config.cloud_provider, CloudProvider::AWS);
    assert!(!config.normalize_cpu());
}

#[test]
fn cpu_subscription_requires_a_nonempty_controller_baseline() {
    for (value, enabled) in [("null", false), ("''", false), ("m5.large", true)] {
        let config = Config::parse(&format!(
            "cloudProvider: aws\ncpuNormalizationBaseline: {value}"
        ))
        .unwrap();
        assert_eq!(config.normalize_cpu(), enabled);
    }
}

#[test]
fn rejects_missing_or_unsupported_cloud_provider() {
    assert!(matches!(Config::parse("{}"), Err(ConfigError::Parse(_))));
    assert!(matches!(
        Config::parse("cloudProvider: unknown\n"),
        Err(ConfigError::Parse(_))
    ));
}
