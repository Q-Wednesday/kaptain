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

use std::collections::HashSet;

use anyhow::{Context, Result, bail, ensure};
use aws_sdk_savingsplans::types::{
    CurrencyCode, SavingsPlanOfferingRate, SavingsPlanOfferingRateFilterElement,
    SavingsPlanPaymentOption, SavingsPlanProductType, SavingsPlanRateFilterAttribute,
    SavingsPlanRateServiceCode, SavingsPlanRateUnit, SavingsPlanType,
};
use kaptain_api::aws::v1alpha1::commitment::{PaymentOption, SavingsPlanTerm};

use super::{Client, Prices};

const YEAR_SECONDS: i64 = 365 * 24 * 60 * 60;
const THREE_YEARS_SECONDS: i64 = 3 * YEAR_SECONDS;
const PAGE_SIZE: i32 = 1000;
const RUN_INSTANCES: &str = "RunInstances";
const LINUX_UNIX: &str = "Linux/UNIX";
const SHARED_USAGE: &str = "BoxUsage";
const DEDICATED_USAGE: &str = "DedicatedUsage";
const BARE_METAL_MARKER: &str = ".metal";

impl Client {
    pub(crate) async fn refresh_savings_plans(
        &self,
        region: &str,
        prices: &mut Prices,
    ) -> Result<usize> {
        // Each rate includes its parent offering, so one regional scan covers all plans.
        let mut request = self
            .savings_plans
            .describe_savings_plans_offering_rates()
            .products(SavingsPlanProductType::Ec2)
            .service_codes(SavingsPlanRateServiceCode::Ec2)
            .savings_plan_types(SavingsPlanType::Compute)
            .savings_plan_types(SavingsPlanType::Ec2Instance)
            .operations(RUN_INSTANCES)
            .max_results(PAGE_SIZE);
        for (name, value) in [
            (SavingsPlanRateFilterAttribute::Region, region),
            (
                SavingsPlanRateFilterAttribute::ProductDescription,
                LINUX_UNIX,
            ),
        ] {
            request = request.filters(
                SavingsPlanOfferingRateFilterElement::builder()
                    .name(name)
                    .values(value)
                    .build(),
            );
        }

        // Discard expired offerings. The CLI writes only after all regions succeed.
        for instance in prices.values_mut() {
            instance.compute_savings_plan.clear();
            instance.ec2_instance_savings_plan.clear();
        }
        let mut seen_tokens = HashSet::new();
        loop {
            let page = request
                .clone()
                .send()
                .await
                .context("DescribeSavingsPlansOfferingRates")?;
            for rate in page.search_results.context("missing Savings Plans rates")? {
                add_rate(prices, &rate)?;
            }
            let Some(token) = page.next_token.filter(|t| !t.is_empty()) else {
                break;
            };
            ensure!(
                seen_tokens.insert(token.clone()),
                "DescribeSavingsPlansOfferingRates repeated NextToken"
            );
            request = request.next_token(token);
        }
        let covered = covered_instance_types(prices);
        ensure!(covered > 0, "no matching Savings Plans rates");
        Ok(covered)
    }
}

fn covered_instance_types(prices: &Prices) -> usize {
    prices
        .values()
        .filter(|p| !p.compute_savings_plan.is_empty() || !p.ec2_instance_savings_plan.is_empty())
        .count()
}

fn instance_type(rate: &SavingsPlanOfferingRate) -> Option<&str> {
    // The usage type can omit the instance type entirely, e.g. BoxUsage for m1.small.
    let name = rate
        .properties()
        .iter()
        .find(|p| p.name() == Some(SavingsPlanRateFilterAttribute::InstanceType.as_str()))?
        .value()?;
    let usage = rate.usage_type()?.split(':').next()?.rsplit('-').next()?;
    // Match the On-Demand catalog and exclude unused reservations and host charges.
    match (usage, name.contains(BARE_METAL_MARKER)) {
        (SHARED_USAGE, false) | (DEDICATED_USAGE, true) => Some(name),
        _ => None,
    }
}

fn add_rate(prices: &mut Prices, rate: &SavingsPlanOfferingRate) -> Result<()> {
    let Some(name) = instance_type(rate) else {
        return Ok(());
    };
    let Some(instance) = prices.get_mut(name) else {
        return Ok(());
    };
    let offering = rate
        .savings_plan_offering()
        .context("missing Savings Plans offering")?;
    if rate.unit() != Some(&SavingsPlanRateUnit::Hours)
        || offering.currency() != Some(&CurrencyCode::Usd)
    {
        return Ok(());
    }
    let term = match offering.duration_seconds() {
        YEAR_SECONDS => SavingsPlanTerm::OneYear,
        THREE_YEARS_SECONDS => SavingsPlanTerm::ThreeYears,
        _ => return Ok(()),
    };
    let payment = match offering.payment_option() {
        Some(SavingsPlanPaymentOption::NoUpfront) => PaymentOption::NoUpfront,
        Some(SavingsPlanPaymentOption::PartialUpfront) => PaymentOption::PartialUpfront,
        Some(SavingsPlanPaymentOption::AllUpfront) => PaymentOption::AllUpfront,
        _ => return Ok(()),
    };
    let usd_per_hour: f64 = rate
        .rate()
        .context("missing Savings Plans rate")?
        .parse()
        .with_context(|| format!("invalid Savings Plans rate for {name}"))?;
    ensure!(
        usd_per_hour.is_finite() && usd_per_hour > 0.0,
        "invalid hourly prices for {name}"
    );
    let rates = match offering.plan_type() {
        Some(SavingsPlanType::Compute) => &mut instance.compute_savings_plan,
        Some(SavingsPlanType::Ec2Instance) => &mut instance.ec2_instance_savings_plan,
        _ => bail!("unexpected Savings Plan type for {name}"),
    };
    let payments = rates.entry(term).or_default();
    if let Some(previous) = payments.insert(payment, usd_per_hour) {
        ensure!(
            previous == usd_per_hour,
            "conflicting Savings Plans rates for {name} ({})",
            offering.plan_description().unwrap_or("unknown offering")
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests;
