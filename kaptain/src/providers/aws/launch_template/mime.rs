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

//! Render the multipart user data consumed by nodeadm and cloud-init.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde_json::Value;

use super::LaunchTemplateError::{self, Invalid};

const BOUNDARY: &str = "KAPTAIN";
const SHEBANG: &str = "#!";
const MAX_USER_DATA: usize = 16 * 1024;
const AL2023: &str = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/data/al2023.mime"));
const SHELL_SCRIPT: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/data/shellscript.mime"
));

pub(super) fn render(config: &Value, script: Option<&str>) -> Result<String, LaunchTemplateError> {
    let script_part = if let Some(script) = script.filter(|s| !s.is_empty()) {
        let delimiter = format!("--{BOUNDARY}");
        if !script.starts_with(SHEBANG) || script.lines().any(|line| line.starts_with(&delimiter)) {
            return Err(Invalid(
                "spec.userData must be a #! script without MIME boundaries",
            ));
        }
        template(SHELL_SCRIPT).replace("{script}", script)
    } else {
        String::new()
    };

    // The script may itself contain a literal {config}.
    let mime = template(AL2023)
        .replace("{script_part}", &script_part)
        .replacen("{config}", &config.to_string(), 1);
    if mime.len() > MAX_USER_DATA {
        return Err(Invalid("AL2023 user data exceeds the EC2 limit of 16 KiB"));
    }
    Ok(STANDARD.encode(mime))
}

// Normalize only the template, preserving the script's original line endings.
fn template(source: &str) -> String {
    let mut part = String::new();
    for line in source.lines() {
        part.push_str(line);
        part.push_str("\r\n");
    }
    part.replace("{boundary}", BOUNDARY)
}
