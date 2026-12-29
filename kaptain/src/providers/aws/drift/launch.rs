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

//! Compare launch-only settings with the current template.

use kaptain_api::aws::v1alpha1::AWSNodeTemplateSpec;
use kaptain_api::aws::v1alpha1::node_template::{
    BlockDeviceMapping, KubeletConfiguration, VolumeType,
};

use super::{Snapshot, field};
use crate::providers::aws::InstanceTypeCatalog;
use crate::providers::aws::disk::DiskSizes;
use crate::providers::aws::instance::{user_data_digest, valid_user_data_digest};
use crate::providers::drift::DriftStatus;

const GP3_DEFAULT_IOPS: u32 = 3_000;
const GP3_DEFAULT_THROUGHPUT_MIB_PER_SEC: u32 = 125;

pub(super) fn check(
    snapshot: &Snapshot<'_>,
    spec: &AWSNodeTemplateSpec,
    catalog: &InstanceTypeCatalog,
    machine: Option<&str>,
) -> DriftStatus {
    user_data_drift(snapshot, spec.user_data.as_deref().unwrap_or_default())
        .merge(kubelet_drift(snapshot, spec, catalog, machine))
        .merge(disk_drift(snapshot, &spec.block_device_mappings))
}

fn user_data_drift(snapshot: &Snapshot<'_>, script: &str) -> DriftStatus {
    match field::<Option<&str>>(snapshot, "userData") {
        Ok(None) if script.is_empty() => DriftStatus::Current,
        Ok(Some(digest)) if digest == user_data_digest(script) => DriftStatus::Current,
        Ok(value) if value.is_none_or(valid_user_data_digest) => DriftStatus::Changed(
            "UserDataChanged",
            "The launch user data no longer matches the template".into(),
        ),
        _ => DriftStatus::Unknown(
            "UserDataUnresolved",
            "Cannot verify the launch user data digest".into(),
        ),
    }
}

fn kubelet_drift(
    snapshot: &Snapshot<'_>,
    spec: &AWSNodeTemplateSpec,
    catalog: &InstanceTypeCatalog,
    machine: Option<&str>,
) -> DriftStatus {
    let Ok(mut launch) = field::<KubeletConfiguration>(snapshot, "kubelet") else {
        return DriftStatus::Unknown(
            "KubeletUnresolved",
            "Cannot read the launch kubelet configuration".into(),
        );
    };
    let mut desired = spec.kubelet.clone().unwrap_or_default();
    // Only switching between an explicit limit and the default needs a catalog lookup.
    if launch.max_pods.is_some() != desired.max_pods.is_some() {
        let Some(limit) = machine.and_then(|name| catalog.default_max_pods(name)) else {
            return DriftStatus::Unknown(
                "KubeletUnresolved",
                "Cannot determine the default maxPods for this instance type".into(),
            );
        };
        launch.max_pods.get_or_insert(limit);
        desired.max_pods.get_or_insert(limit);
    }

    if launch == desired {
        DriftStatus::Current
    } else {
        DriftStatus::Changed(
            "KubeletChanged",
            "The launch kubelet configuration no longer matches the template".into(),
        )
    }
}

fn disk_drift(snapshot: &Snapshot<'_>, desired: &[BlockDeviceMapping]) -> DriftStatus {
    let Ok(old) = field::<Vec<BlockDeviceMapping>>(snapshot, "blockDeviceMappings") else {
        return DriftStatus::Unknown(
            "BlockDeviceMappingsUnresolved",
            "Cannot read the launch block device mappings".into(),
        );
    };
    if old == desired || normalized(old) == normalized(desired.to_vec()) {
        return DriftStatus::Current;
    }
    DriftStatus::Changed(
        "BlockDeviceMappingsChanged",
        "The launch block device mappings no longer match the template".into(),
    )
}

fn normalized(mut disks: Vec<BlockDeviceMapping>) -> Vec<BlockDeviceMapping> {
    DiskSizes::apply_mapping_defaults(&mut disks);
    for disk in &mut disks {
        if disk.ebs.volume_type == Some(VolumeType::Gp3) {
            disk.ebs.iops.get_or_insert(GP3_DEFAULT_IOPS);
            disk.ebs
                .throughput
                .get_or_insert(GP3_DEFAULT_THROUGHPUT_MIB_PER_SEC);
        }
    }
    disks
}
