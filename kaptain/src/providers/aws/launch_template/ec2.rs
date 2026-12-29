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

//! Convert normalized launch settings into EC2 SDK requests.

use aws_sdk_ec2::error::ProvideErrorMetadata;
use aws_sdk_ec2::types::{
    Image, LaunchTemplateBlockDeviceMappingRequest, LaunchTemplateEbsBlockDeviceRequest,
    LaunchTemplateHttpTokensState, LaunchTemplateIamInstanceProfileSpecificationRequest,
    LaunchTemplateInstanceMetadataEndpointState, LaunchTemplateInstanceMetadataOptionsRequest,
    LaunchTemplateInstanceMetadataTagsState, RequestLaunchTemplateData, ResourceType, VolumeType,
};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use kaptain_api::aws::v1alpha1::node_template::{BlockDeviceMapping, VolumeType as EBSVolumeType};

use super::super::disk::AL2023_KUBELET_DEVICE;
use super::super::error_code::TEMPLATE_NAME_NOT_FOUND;
use super::super::{OWNER_TAG, tag_specification, tag_value};
use super::LaunchTemplateError::{self, Invalid};
use super::{
    AWSProvider, CLUSTER_TAG, Key, LaunchSettings, LaunchTemplates, TemplateData, TemplateVersion,
};

#[derive(Clone, Debug)]
pub(super) struct ImageRoot {
    device: String,
    minimum_gib: i32,
}

impl ImageRoot {
    fn from_image(image: &Image) -> Option<Self> {
        let device = image.root_device_name()?;
        let minimum_gib = image
            .block_device_mappings()
            .iter()
            .find(|m| m.device_name() == Some(device))?
            .ebs()?
            .volume_size()
            .filter(|size| *size > 0)?;
        Some(Self {
            device: device.into(),
            minimum_gib,
        })
    }

    pub(super) fn supports(&self, disks: &[BlockDeviceMapping]) -> bool {
        self.device == AL2023_KUBELET_DEVICE
            && disks.iter().any(|disk| {
                disk.device_name == self.device
                    && match disk.ebs.volume_size_gib {
                        Some(IntOrString::Int(size)) => size >= self.minimum_gib,
                        None => disk.ebs.snapshot_id.is_some(),
                        _ => false,
                    }
            })
    }
}

impl LaunchTemplates {
    // AMI IDs identify immutable images. Reuse the normal selector lookup when available.
    pub(in crate::providers::aws) async fn record_image(&self, image: &Image) {
        if let (Some(id), Some(root)) = (image.image_id(), ImageRoot::from_image(image)) {
            let mut roots = self.roots.lock().await;
            // A concurrent launch may have already populated this cell.
            let _ = roots.entry(id.into()).or_default().set(root);
        }
    }
}

impl AWSProvider {
    pub(super) async fn image_root(&self, id: &str) -> Result<ImageRoot, LaunchTemplateError> {
        let root = self
            .launch_templates
            .roots
            .lock()
            .await
            .entry(id.to_owned())
            .or_default()
            .clone();
        // The controller may restart with a ready template but no local image cache.
        root.get_or_try_init(|| async {
            let result = self
                .ec2
                .describe_images()
                .image_ids(id)
                .send()
                .await
                .map_err(|e| LaunchTemplateError::DescribeImages(Box::new(e)))?;
            result
                .images()
                .iter()
                .find(|image| image.image_id() == Some(id))
                .and_then(ImageRoot::from_image)
                .ok_or(Invalid("cannot determine AL2023 AMI root volume size"))
        })
        .await
        .cloned()
    }

    pub(super) async fn resolve_template(
        &self,
        key: Key,
        token: &str,
        settings: &LaunchSettings,
        data: TemplateData,
    ) -> Result<TemplateVersion, LaunchTemplateError> {
        // A cold cache must resolve the same immutable version for Fleet replay.
        let name = format!("kaptain-v1-{}", URL_SAFE_NO_PAD.encode(key));
        let existing = self
            .ec2
            .describe_launch_templates()
            .launch_template_names(&name)
            .send()
            .await;
        let template = match existing {
            Ok(output) => output
                .launch_templates
                .unwrap_or_default()
                .into_iter()
                .find(|t| t.launch_template_name() == Some(&name)),
            Err(e) if e.code() == Some(TEMPLATE_NAME_NOT_FOUND) => None,
            Err(e) => return Err(LaunchTemplateError::DescribeTemplates(Box::new(e))),
        };
        let template = match template {
            Some(template) => {
                for key in [CLUSTER_TAG, OWNER_TAG] {
                    if tag_value(template.tags(), key) != settings.tags.get(key).map(String::as_str)
                    {
                        return Err(Invalid("launch template ownership mismatch"));
                    }
                }
                template
            }
            None => self.create_template(&name, token, settings, data).await?,
        };
        let id = template
            .launch_template_id()
            .filter(|id| !id.is_empty())
            .ok_or(Invalid("missing launch template ID"))?;
        // Kaptain creates a new name when settings change and never publishes another version.
        if template.latest_version_number() != Some(1) {
            return Err(Invalid("unexpected launch template version"));
        }
        Ok(TemplateVersion::builder()
            .launch_template_id(id)
            .version("1")
            .build())
    }

    async fn create_template(
        &self,
        name: &str,
        token: &str,
        settings: &LaunchSettings,
        data: TemplateData,
    ) -> Result<aws_sdk_ec2::types::LaunchTemplate, LaunchTemplateError> {
        let result = self
            .ec2
            .create_launch_template()
            .launch_template_name(name)
            .client_token(token)
            .launch_template_data(data.request(settings)?)
            .tag_specifications(tag_specification(
                ResourceType::LaunchTemplate,
                &settings.tags,
            ))
            .send()
            .await
            .map_err(|e| LaunchTemplateError::Create(Box::new(e)))?;
        result
            .launch_template
            .ok_or(Invalid("CreateLaunchTemplate returned no template"))
    }
}

impl TemplateData {
    pub(super) fn request(
        self,
        settings: &LaunchSettings,
    ) -> Result<RequestLaunchTemplateData, LaunchTemplateError> {
        let devices = self
            .disks
            .into_iter()
            .map(device)
            .collect::<Result<_, _>>()?;
        let metadata = LaunchTemplateInstanceMetadataOptionsRequest::builder()
            .http_endpoint(LaunchTemplateInstanceMetadataEndpointState::Enabled)
            .http_tokens(LaunchTemplateHttpTokensState::Required)
            .http_put_response_hop_limit(1)
            .instance_metadata_tags(LaunchTemplateInstanceMetadataTagsState::Disabled)
            .build();
        let profile = LaunchTemplateIamInstanceProfileSpecificationRequest::builder()
            .name(&settings.profile)
            .build();
        Ok(RequestLaunchTemplateData::builder()
            .image_id(self.image_id)
            .iam_instance_profile(profile)
            .set_security_group_ids(Some(settings.security_groups.clone()))
            .metadata_options(metadata)
            .set_block_device_mappings(Some(devices))
            .user_data(self.user_data)
            .build())
    }
}

fn device(
    disk: BlockDeviceMapping,
) -> Result<LaunchTemplateBlockDeviceMappingRequest, LaunchTemplateError> {
    let ebs = disk.ebs;
    let size = match ebs.volume_size_gib {
        Some(IntOrString::Int(size)) => Some(size),
        None if ebs.snapshot_id.is_some() => None,
        _ => return Err(Invalid("unresolved EBS volume size")),
    };
    let volume_type = match ebs.volume_type.unwrap_or(EBSVolumeType::Gp3) {
        EBSVolumeType::Standard => VolumeType::Standard,
        EBSVolumeType::Gp2 => VolumeType::Gp2,
        EBSVolumeType::Gp3 => VolumeType::Gp3,
        EBSVolumeType::Io1 => VolumeType::Io1,
        EBSVolumeType::Io2 => VolumeType::Io2,
        EBSVolumeType::St1 => VolumeType::St1,
        EBSVolumeType::Sc1 => VolumeType::Sc1,
    };
    let volume = LaunchTemplateEbsBlockDeviceRequest::builder()
        .volume_type(volume_type)
        .set_volume_size(size)
        .set_iops(
            ebs.iops
                .map(i32::try_from)
                .transpose()
                .map_err(|_| Invalid("EBS IOPS overflow"))?,
        )
        .set_throughput(
            ebs.throughput
                .map(i32::try_from)
                .transpose()
                .map_err(|_| Invalid("EBS throughput overflow"))?,
        )
        .set_encrypted(ebs.encrypted)
        .set_delete_on_termination(ebs.delete_on_termination)
        .set_kms_key_id(ebs.kms_key_id)
        .set_snapshot_id(ebs.snapshot_id)
        .build();
    Ok(LaunchTemplateBlockDeviceMappingRequest::builder()
        .device_name(disk.device_name)
        .ebs(volume)
        .build())
}
