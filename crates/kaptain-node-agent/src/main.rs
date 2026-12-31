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

mod agent;
mod config;
mod providers;

use std::error::Error;
use std::path::PathBuf;

use clap::Parser;

use config::Component;

const DEFAULT_CONFIG_PATH: &str = "/etc/kaptain/config.yaml";
const DEFAULT_NRI_SOCKET: &str = "/var/run/nri/nri.sock";

#[derive(Parser)]
#[command(version, about)]
struct Args {
    /// Run one component in a dedicated container. Defaults to both when configured.
    #[arg(long, value_enum, default_value_t = Component::All)]
    component: Component,

    /// Path to the mounted Kaptain configuration file.
    #[arg(long, default_value = DEFAULT_CONFIG_PATH)]
    config: PathBuf,

    /// External plugin socket for containerd NRI on CPU-normalized nodes.
    #[arg(long, default_value = DEFAULT_NRI_SOCKET)]
    nri_socket: PathBuf,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    agent::run(args).await
}
