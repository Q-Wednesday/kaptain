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

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};

use crate::aws::{Client, Prices};

const OUTPUT: &str = "kaptain/data/aws_pricing.json";

#[derive(Default)]
pub(super) struct Snapshot {
    regions: BTreeMap<String, Prices>,
}

impl Snapshot {
    pub(super) fn load() -> Result<Self> {
        let regions = match fs::read(output_path()) {
            Ok(json) => {
                serde_json::from_slice(&json).with_context(|| format!("parsing {OUTPUT}"))?
            }
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Self::default()),
            Err(err) => return Err(err).with_context(|| format!("reading {OUTPUT}")),
        };
        Ok(Self { regions })
    }

    pub(super) async fn refresh_on_demand(
        &mut self,
        client: &Client,
        mut regions: BTreeSet<String>,
    ) -> Result<()> {
        if regions.is_empty() {
            regions.extend(client.all_regions().await?);
            self.regions.retain(|region, _| regions.contains(region));
        }
        for region in regions {
            let prices = self.regions.entry(region.clone()).or_default();
            client
                .refresh_on_demand(&region, prices)
                .await
                .with_context(|| format!("On-Demand pricing for {region}"))?;
            eprintln!("{region}: {} instance types", prices.len());
        }
        Ok(())
    }

    pub(super) async fn refresh_savings_plans(
        &mut self,
        client: &Client,
        mut regions: BTreeSet<String>,
    ) -> Result<()> {
        if regions.is_empty() {
            ensure!(!self.regions.is_empty(), "generate On-Demand prices first");
            regions.extend(self.regions.keys().cloned());
        }
        for region in regions {
            let prices = self
                .regions
                .get_mut(&region)
                .filter(|prices| !prices.is_empty())
                .with_context(|| format!("no On-Demand prices for {region} in {OUTPUT}"))?;
            let covered = client
                .refresh_savings_plans(&region, prices)
                .await
                .with_context(|| format!("Savings Plans pricing for {region}"))?;
            eprintln!(
                "{region}: {covered} of {} instance types with Savings Plans",
                prices.len()
            );
        }
        Ok(())
    }

    pub(super) fn save(&self) -> Result<()> {
        let path = output_path();
        fs::create_dir_all(path.parent().context("missing output directory")?)?;
        let mut json = serde_json::to_vec_pretty(&self.regions)?;
        json.push(b'\n');
        let temp = path.with_extension(format!("tmp.{}", std::process::id()));
        if let Err(err) = fs::write(&temp, json).and_then(|()| fs::rename(&temp, path)) {
            let _ = fs::remove_file(&temp);
            return Err(err).with_context(|| format!("writing {OUTPUT}"));
        }
        Ok(())
    }
}

fn output_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(OUTPUT)
}
