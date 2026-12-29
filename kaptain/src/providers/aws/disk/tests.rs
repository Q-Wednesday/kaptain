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

use kaptain_api::aws::v1alpha1::AWSNodeTemplate;

use super::*;

const MACHINE: DiskInputs = DiskInputs {
    vcpus: 2,
    memory_mib: 8192,
};

fn template_spec() -> AWSNodeTemplateSpec {
    serde_saphyr::from_str::<AWSNodeTemplate>(sample!("awsnodetemplate.yaml"))
        .unwrap()
        .spec
}

#[test]
fn distinguishes_deferred_disk_sizes_from_invalid_expressions() {
    let mut spec = template_spec();
    let mut parse = |input: &str| {
        spec.block_device_mappings[0].ebs.volume_size_gib = Some(IntOrString::String(input.into()));
        Disks::parse(&spec)
    };

    for expr in [
        "0.9",
        "80000",
        "max(1,2,3)",
        "1 / 0",
        "1 - 2",
        "$VCPUS",
        "3 *",
        "12Gi",
    ] {
        assert!(parse(expr).is_err(), "{expr}");
    }

    let mut size = |expr: &str| parse(expr).unwrap().resolve(MACHINE).map(|d| d.kubelet_gib);
    for (expr, expected) in [
        ("max(5, min(80, ($VCPU + $MEMORY_GIB) * 2.05))", 20),
        ("0.29 * 100", 29),
        ("1.15 * 100", 115),
        ("29 / 3 * 3", 29),
        ("20.999999999999999999", 20),
        ("$VCPU * 40000", 65_536),
        ("$MEMORY_GIB / 16", 1),
    ] {
        assert_eq!(size(expr).unwrap(), Some(expected), "{expr}");
    }
    assert_eq!(size("max(40, $EPHEMERAL_MIN_DISK_GIB)").unwrap(), None);
    for expr in ["$VCPU - 2", "$VCPU - 3", "10 / ($VCPU - 2)"] {
        assert!(size(expr).is_err(), "{expr}");
    }
}

#[test]
fn checks_each_ebs_volume_but_only_counts_kubelet_storage() {
    let mut spec = template_spec();
    let disks = &mut spec.block_device_mappings;
    disks[0].ebs.volume_size_gib = Some(IntOrString::Int(40));
    let mut data = disks[0].clone();
    data.device_name = "/dev/xvdf".into();
    data.ebs.volume_size_gib = Some(IntOrString::String("$EPHEMERAL_MIN_DISK_GIB".into()));
    disks.push(data);
    assert!(validate_disks(&spec).is_err());

    for (kind, min, max) in [
        (VolumeType::Standard, 1, 1024),
        (VolumeType::Gp2, 1, 16_384),
        (VolumeType::Gp3, 1, 65_536),
        (VolumeType::Io1, 4, 16_384),
        (VolumeType::Io2, 4, 65_536),
        (VolumeType::St1, 125, 16_384),
        (VolumeType::Sc1, 125, 16_384),
    ] {
        spec.block_device_mappings[1].ebs.volume_type = Some(kind.clone());
        for (size, valid) in [(min - 1, false), (min, true), (max, true), (max + 1, false)] {
            spec.block_device_mappings[1].ebs.volume_size_gib = Some(IntOrString::Int(size));
            assert_eq!(validate_disks(&spec).is_ok(), valid, "{kind:?} {size}");
        }
    }

    spec.block_device_mappings[1].ebs.volume_size_gib = Some(IntOrString::Int(500));
    let disks = Disks::parse(&spec).unwrap();
    assert_eq!(disks.resolve(MACHINE).unwrap().kubelet_gib, Some(40));
}

#[test]
fn al2023_cannot_count_an_unmounted_data_disk_as_kubelet_storage() {
    let mut spec = template_spec();
    let disk = &mut spec.block_device_mappings[0];
    disk.device_name = "/dev/xvdf".into();
    disk.root_volume = true;
    assert!(matches!(
        validate_disks(&spec),
        Err(DiskError::UnsupportedRoot { .. })
    ));

    spec.block_device_mappings[0].root_volume = false;
    let sizes = Disks::parse(&spec).unwrap().resolve(MACHINE).unwrap();
    assert_eq!(sizes.kubelet_gib, Some(DEFAULT_SIZE_GIB));
    let devices = sizes.mappings(&spec).unwrap();
    assert_eq!(devices[0].device_name, AL2023_KUBELET_DEVICE);
    assert_eq!(devices[1].device_name, "/dev/xvdf");
}
