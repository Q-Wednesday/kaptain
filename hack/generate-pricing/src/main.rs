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

//! Generate EC2 Linux On-Demand prices in USD per hour (pricing:GetProducts).
//! Run `cargo run -p generate-pricing` to rebuild all commercial regions (ec2:DescribeRegions).
//! Run `cargo run -p generate-pricing -- us-east-1 us-west-2` to refresh only those regions.

mod aws;

use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use anyhow::{Context, Result, ensure};

use crate::aws::OUTPUT;

type Snapshot = BTreeMap<String, aws::Prices>;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut regions: Vec<_> = env::args().skip(1).collect();
    if regions
        .iter()
        .any(|arg| matches!(arg.as_str(), "--help" | "-h"))
    {
        println!(
            "Usage: generate-pricing [REGION ...]\n\
             Rebuild {OUTPUT} for all commercial AWS regions, or update only the listed regions."
        );
        return Ok(());
    }
    for region in &regions {
        ensure!(
            !region.is_empty()
                && !region.starts_with('-')
                && region
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'),
            "invalid region: {region}"
        );
    }

    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(OUTPUT);
    let client = aws::Client::load().await;
    let mut snapshot = if regions.is_empty() {
        regions = client.all_regions().await?;
        Snapshot::new()
    } else {
        load_snapshot(&path)?
    };
    regions.sort_unstable();
    regions.dedup();
    for region in regions {
        let prices = client
            .regional_prices(&region)
            .await
            .with_context(|| format!("pricing {region}"))?;
        eprintln!("{region}: {} instance types", prices.len());
        snapshot.insert(region, prices);
    }
    write_snapshot(&path, &snapshot)
}

fn load_snapshot(path: &Path) -> Result<Snapshot> {
    match fs::read(path) {
        Ok(json) => serde_json::from_slice(&json).with_context(|| format!("parsing {OUTPUT}")),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(Snapshot::new()),
        Err(err) => Err(err).with_context(|| format!("reading {OUTPUT}")),
    }
}

fn write_snapshot(path: &Path, snapshot: &Snapshot) -> Result<()> {
    fs::create_dir_all(path.parent().context("missing output directory")?)?;
    let mut json = serde_json::to_vec_pretty(snapshot)?;
    json.push(b'\n');
    let temp = path.with_extension(format!("tmp.{}", std::process::id()));
    if let Err(err) = fs::write(&temp, json).and_then(|()| fs::rename(&temp, path)) {
        let _ = fs::remove_file(&temp);
        return Err(err).with_context(|| format!("writing {OUTPUT}"));
    }
    Ok(())
}
