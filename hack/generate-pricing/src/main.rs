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

//! Refresh Linux EC2 hourly USD prices with `pricing:GetProducts`. Discovering all
//! commercial regions requires `ec2:DescribeRegions`. The independent Savings Plans
//! refresh requires `savingsplans:DescribeSavingsPlansOfferingRates`.

mod aws;
mod snapshot;

use anyhow::Result;
use clap::Parser;

use crate::snapshot::Snapshot;

/// Refresh On-Demand prices in kaptain/data/aws_pricing.json.
#[derive(Parser)]
#[command(after_help = "Run one refresh at a time. Each invocation replaces the entire snapshot.")]
struct Args {
    /// Refresh only Savings Plans rates for existing instance types.
    #[arg(long)]
    savings_plans: bool,

    /// Defaults to all commercial regions, or all snapshot regions for Savings Plans.
    #[arg(value_name = "REGION", value_parser = parse_region)]
    regions: Vec<String>,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args = Args::parse();
    let mut snapshot = Snapshot::load()?;
    let client = aws::Client::load().await;
    let regions = args.regions.into_iter().collect();
    if args.savings_plans {
        snapshot.refresh_savings_plans(&client, regions).await?;
    } else {
        snapshot.refresh_on_demand(&client, regions).await?;
    }
    snapshot.save()
}

fn parse_region(region: &str) -> Result<String, &'static str> {
    if region.is_empty()
        || region.starts_with('-')
        || !region
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        return Err("expected a lowercase AWS region such as us-east-1");
    }
    Ok(region.to_owned())
}
