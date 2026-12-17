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

use aws_config::{BehaviorVersion, Region, SdkConfig};
use aws_sdk_ec2::primitives::DateTime;
use aws_sdk_ec2::types::{InstanceType, MemoryInfo, ProcessorInfo, SpotPrice, VCpuInfo};

use super::*;

fn instance(name: &str, classes: &[UsageClassType]) -> InstanceTypeInfo {
    InstanceTypeInfo::builder()
        .instance_type(InstanceType::from(name))
        .processor_info(
            ProcessorInfo::builder()
                .supported_architectures(ArchitectureType::X8664)
                .build(),
        )
        .v_cpu_info(VCpuInfo::builder().default_v_cpus(2).build())
        .memory_info(MemoryInfo::builder().size_in_mib(8192).build())
        .set_supported_usage_classes((!classes.is_empty()).then(|| classes.to_vec()))
        .build()
}

fn provider() -> AWSProvider {
    let config = SdkConfig::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .build();
    AWSProvider::from_config(&config).unwrap()
}

#[tokio::test]
async fn prices_only_supported_offerings_and_keeps_the_latest_quote_per_zone() {
    use UsageClassType::{OnDemand, Spot};
    let provider = provider();
    let types = [
        instance("m5.large", &[OnDemand, Spot]),
        instance("c5.large", &[OnDemand]),
        instance("r5.large", &[]),
    ]
    .iter()
    .filter_map(InstanceSpec::from_ec2)
    .collect();
    let zones = ["m5.large", "c5.large", "r5.large"].map(|name| {
        (
            name.into(),
            BTreeSet::from(["us-east-1a".into(), "us-east-1b".into()]),
        )
    });
    let mut spot = pricing::SpotPrices::default();
    for (zone, time, price) in [
        ("us-east-1a", 2, "0.025"),
        ("us-east-1a", 1, "0.040"),
        ("us-east-1b", 3, "0.030"),
    ] {
        spot.record(
            SpotPrice::builder()
                .instance_type(InstanceType::from("m5.large"))
                .availability_zone(zone)
                .timestamp(DateTime::from_secs(time))
                .spot_price(price)
                .build(),
        );
    }
    provider.instance_types.write().await.spot = Arc::new(spot);
    provider
        .update_instance_types(types, zones.into(), Instant::now())
        .await
        .unwrap();
    let catalog = provider.instance_types().await.unwrap();
    assert_eq!(catalog.offerings().count(), 6);
    assert!(
        catalog
            .offerings()
            .filter(|(_, o)| o.capacity_type == CapacityType::OnDemand)
            .all(|(_, o)| o.price.is_some())
    );
    let prices: Vec<_> = catalog
        .offerings()
        .filter(|(_, o)| o.capacity_type == CapacityType::Spot)
        .map(|(name, o)| (name, o.zone, o.price))
        .collect();
    assert_eq!(
        prices,
        [
            ("m5.large", "us-east-1a".into(), Some(HourlyPrice(25_000))),
            ("m5.large", "us-east-1b".into(), Some(HourlyPrice(30_000))),
        ]
    );
}

#[tokio::test]
async fn failed_refresh_keeps_the_last_snapshot_until_recovery() {
    let provider = provider();
    let refresh = async |zones| {
        let spec = instance("m5.large", &[UsageClassType::Spot]);
        let types = InstanceTypes::from([InstanceSpec::from_ec2(&spec).unwrap()]);
        provider
            .update_instance_types(types, zones, Instant::now())
            .await
    };
    let zones = |zone: &str| Zones::from([("m5.large".into(), BTreeSet::from([zone.into()]))]);

    refresh(zones("test-a")).await.unwrap();
    let first = provider.instance_types().await.unwrap();
    assert_eq!(first.offerings().next().unwrap().1.price, None);

    assert!(refresh(Zones::new()).await.is_err());
    let cached = provider.instance_types().await.unwrap();
    assert!(Arc::ptr_eq(&first.types, &cached.types));

    refresh(zones("test-b")).await.unwrap();
    let current = provider.instance_types().await.unwrap();
    assert_eq!(current.offerings().next().unwrap().1.zone, "test-b");
    assert_eq!(first.offerings().next().unwrap().1.zone, "test-a");
}

#[test]
fn skips_unrelated_price_tables_and_preserves_usd_units() {
    let data = r#"{"other":{"unused":"ignored"},"here":{"tiny":0.012345},"more":{"unused":1}}"#;
    let prices = pricing::on_demand(data, "here").unwrap();
    assert_eq!(prices.len(), 1);
    assert_eq!(
        pricing::hourly_price(prices["tiny"]),
        Some(HourlyPrice(12_345))
    );
    assert!(pricing::on_demand(data, "absent").unwrap().is_empty());
}
