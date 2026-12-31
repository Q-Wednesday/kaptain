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

//! Public hourly EC2 Savings Plans rates for one AWS region.

use std::collections::{BTreeMap, HashSet};

use aws_config::SdkConfig;
use aws_sdk_savingsplans::error::SdkError;
use aws_sdk_savingsplans::operation::describe_savings_plans_offering_rates::DescribeSavingsPlansOfferingRatesError;
use aws_sdk_savingsplans::types::{
    CurrencyCode, SavingsPlanOfferingRate, SavingsPlanOfferingRateFilterElement,
    SavingsPlanPaymentOption, SavingsPlanProductType, SavingsPlanRateFilterAttribute,
    SavingsPlanRateServiceCode, SavingsPlanRateUnit, SavingsPlanType,
};
use kaptain_api::aws::v1alpha1::commitment::{PaymentOption, SavingsPlanTerm};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use self::SavingsPlanError::InvalidResponse;

const YEAR_SECONDS: i64 = 365 * 24 * 60 * 60;
const THREE_YEARS_SECONDS: i64 = 3 * YEAR_SECONDS;
const PAGE_SIZE: i32 = 1000;
const RUN_INSTANCES: &str = "RunInstances";
const LINUX_UNIX: &str = "Linux/UNIX";
const SHARED_USAGE: &str = "BoxUsage";
const DEDICATED_USAGE: &str = "DedicatedUsage";
const BARE_METAL_MARKER: &str = ".metal";

/// Instance type to USD/hour rates, grouped by plan, term and payment option.
pub type SavingsPlanPrices = BTreeMap<String, SavingsPlanRates>;
type Terms = BTreeMap<SavingsPlanTerm, BTreeMap<PaymentOption, f64>>;

#[derive(Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SavingsPlanRates {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    compute_savings_plan: Terms,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    ec2_instance_savings_plan: Terms,
}

impl SavingsPlanRates {
    pub fn is_empty(&self) -> bool {
        self.compute_savings_plan.is_empty() && self.ec2_instance_savings_plan.is_empty()
    }
}

#[derive(Debug, Error)]
pub enum SavingsPlanError {
    #[error("DescribeSavingsPlansOfferingRates failed")]
    Request(#[source] Box<SdkError<DescribeSavingsPlansOfferingRatesError>>),
    #[error("invalid Savings Plans response: {0}")]
    InvalidResponse(String),
}

pub struct SavingsPlansClient(aws_sdk_savingsplans::Client);

impl SavingsPlansClient {
    pub fn new(config: &SdkConfig) -> Self {
        Self(aws_sdk_savingsplans::Client::new(config))
    }

    /// Fetch all pages for a region, validating rates only for the selected instance types.
    pub async fn rates(
        &self,
        region: &str,
        include: impl Fn(&str) -> bool,
    ) -> Result<SavingsPlanPrices, SavingsPlanError> {
        // Each rate includes its parent offering, so one regional scan covers all plans.
        let mut request = self
            .0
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

        let mut prices = SavingsPlanPrices::new();
        let mut seen_tokens = HashSet::new();
        loop {
            let page = request
                .clone()
                .send()
                .await
                .map_err(|error| SavingsPlanError::Request(Box::new(error)))?;
            for rate in page
                .search_results
                .ok_or_else(|| InvalidResponse("missing rates".into()))?
            {
                add_rate(&mut prices, &rate, region, &include)?;
            }
            let Some(token) = page.next_token.filter(|t| !t.is_empty()) else {
                break;
            };
            if !seen_tokens.insert(token.clone()) {
                return Err(InvalidResponse("repeated NextToken".into()));
            }
            request = request.next_token(token);
        }
        if prices.is_empty() {
            return Err(InvalidResponse("no matching rates".into()));
        }
        Ok(prices)
    }
}

fn property(rate: &SavingsPlanOfferingRate, key: SavingsPlanRateFilterAttribute) -> Option<&str> {
    rate.properties()
        .iter()
        .find(|p| p.name() == Some(key.as_str()))?
        .value()
}

fn instance_type(rate: &SavingsPlanOfferingRate) -> Option<&str> {
    // The usage type can omit the instance type entirely, e.g. BoxUsage for m1.small.
    let name = property(rate, SavingsPlanRateFilterAttribute::InstanceType)?;
    let usage = rate.usage_type()?.split(':').next()?.rsplit('-').next()?;
    // Match the On-Demand catalog and exclude unused reservations and host charges.
    match (usage, name.contains(BARE_METAL_MARKER)) {
        (SHARED_USAGE, false) | (DEDICATED_USAGE, true) => Some(name),
        _ => None,
    }
}

fn add_rate(
    prices: &mut SavingsPlanPrices,
    rate: &SavingsPlanOfferingRate,
    region: &str,
    include: impl FnOnce(&str) -> bool,
) -> Result<(), SavingsPlanError> {
    let Some(name) = instance_type(rate).filter(|name| include(name)) else {
        return Ok(());
    };
    if property(rate, SavingsPlanRateFilterAttribute::Region).is_some_and(|value| value != region) {
        return Ok(());
    }
    let offering = rate
        .savings_plan_offering()
        .ok_or_else(|| InvalidResponse("missing offering".into()))?;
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
    let usd_per_hour = rate
        .rate()
        .and_then(|rate| rate.parse::<f64>().ok())
        .filter(|rate| rate.is_finite() && *rate > 0.0)
        .ok_or_else(|| InvalidResponse(format!("invalid hourly rate for {name}")))?;
    let instance = prices.entry(name.to_owned()).or_default();
    let rates = match offering.plan_type() {
        Some(SavingsPlanType::Compute) => &mut instance.compute_savings_plan,
        Some(SavingsPlanType::Ec2Instance) => &mut instance.ec2_instance_savings_plan,
        _ => return Err(InvalidResponse("unexpected plan type".into())),
    };
    let payments = rates.entry(term).or_default();
    if let Some(previous) = payments.insert(payment, usd_per_hour)
        && previous != usd_per_hour
    {
        return Err(InvalidResponse(format!("conflicting rates for {name}")));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
