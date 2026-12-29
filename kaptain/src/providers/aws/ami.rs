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

//! Resolve image selectors through EC2 and EKS-optimized AMI aliases through SSM.

use std::collections::BTreeMap;
use std::error::Error as StdError;

use aws_sdk_ec2::error::SdkError;
use aws_sdk_ec2::operation::describe_images::DescribeImagesError;
use aws_sdk_ec2::types::{ArchitectureValues, Filter, Image, ImageState};
use aws_sdk_ssm::operation::get_parameter::{GetParameterError, GetParameterOutput};
use k8s_openapi::api::core::v1::NodeSelectorRequirement;
use kaptain_api::aws::v1alpha1::AWSNodeTemplateSpec;
use kaptain_api::aws::v1alpha1::node_template::{AMI, AMIFamily};
use thiserror::Error;

use super::{AWSProvider, filter, sdk_error_message};
use crate::labels::{
    ARCH_AMD64, ARCH_ARM64, LABEL_ARCH, LABEL_INSTANCE_GPU_COUNT, LABEL_INSTANCE_GPU_MANUFACTURER,
};
use crate::model::requirements::{DOES_NOT_EXIST, EXISTS, IN};

#[derive(Debug, Error)]
pub(crate) enum AMIResolutionError {
    #[error("invalid AMI selector: {0}")]
    InvalidSelector(&'static str),
    #[error("failed to get Kubernetes version: {0}")]
    ClusterVersion(#[source] Box<dyn StdError + Send + Sync>),
    #[error("failed to get SSM parameter {path}: {}", sdk_error_message(.source.as_ref()))]
    GetParameter {
        path: String,
        source: Box<SdkError<GetParameterError>>,
    },
    #[error("failed to describe EC2 images: {}", sdk_error_message(.0.as_ref()))]
    DescribeImages(#[source] Box<SdkError<DescribeImagesError>>),
    #[error("{0}")]
    InvalidResponse(&'static str),
}

impl AWSProvider {
    /// Resolve one alias or a list of explicit IDs, then verify availability in EC2.
    pub(crate) async fn resolve_amis<E>(
        &self,
        spec: &AWSNodeTemplateSpec,
        version: impl Future<Output = Result<String, E>>,
    ) -> Result<Vec<AMI>, AMIResolutionError>
    where
        E: StdError + Send + Sync + 'static,
    {
        let terms = spec.ami_selector_terms.as_slice();
        let mut variants = BTreeMap::new();
        let filters = if let [term] = terms
            && let (None, Some(alias)) = (&term.id, &term.alias)
        {
            let alias = Alias::parse(&spec.ami_family, alias)?;
            let version = version
                .await
                .map_err(|error| AMIResolutionError::ClusterVersion(Box::new(error)))?;
            for variant in [Variant::Standard, Variant::Nvidia] {
                let [x86, arm] = alias.paths(&version, variant);
                let (x86, arm) = tokio::try_join!(self.image_id(x86), self.image_id(arm))?;
                for id in [x86, arm].into_iter().flatten() {
                    variants.insert(id, variant);
                }
            }
            image_filters(variants.keys().cloned())
        } else if !terms.is_empty() && terms.iter().all(|t| t.id.is_some() && t.alias.is_none()) {
            image_filters(terms.iter().filter_map(|term| term.id.clone()))
        } else {
            return Err(AMIResolutionError::InvalidSelector(
                "specify a single alias or one or more AMI IDs",
            ));
        };
        let Some(filters) = filters else {
            return Ok(Vec::new());
        };
        let mut results = self
            .ec2
            .describe_images()
            .set_filters(Some(filters))
            .into_paginator()
            .items()
            .send();
        let mut images = BTreeMap::new();
        while let Some(result) = results.next().await {
            let image = result.map_err(|e| AMIResolutionError::DescribeImages(Box::new(e)))?;
            if matches!(spec.ami_family, AMIFamily::AL2023) {
                self.launch_templates.record_image(&image).await;
            }
            let variant = image.image_id().and_then(|id| variants.get(id)).copied();
            if let Some(ami) = candidate(image, variant)? {
                images.insert(ami.id.clone(), ami);
            }
        }
        Ok(images.into_values().collect())
    }

    async fn image_id(&self, path: String) -> Result<Option<String>, AMIResolutionError> {
        let result = self.ssm.get_parameter().name(&path).send().await;
        parameter_id(path, result)
    }
}

// An image-id filter skips absent IDs. Never query EC2 without IDs when
// neither architecture has a published image.
fn image_filters(ids: impl IntoIterator<Item = String>) -> Option<Vec<Filter>> {
    let mut ids: Vec<_> = ids.into_iter().collect();
    if ids.is_empty() {
        return None;
    }
    ids.sort_unstable();
    ids.dedup();
    Some(vec![
        Filter::builder()
            .name(filter::IMAGE_ID)
            .set_values(Some(ids))
            .build(),
        Filter::builder()
            .name(filter::STATE)
            .values(ImageState::Available.as_str())
            .build(),
    ])
}

fn parameter_id(
    path: String,
    result: Result<GetParameterOutput, SdkError<GetParameterError>>,
) -> Result<Option<String>, AMIResolutionError> {
    let output = match result {
        Ok(output) => output,
        // A release may exist for only one architecture.
        Err(error)
            if error
                .as_service_error()
                .is_some_and(GetParameterError::is_parameter_not_found) =>
        {
            return Ok(None);
        }
        Err(error) => {
            return Err(AMIResolutionError::GetParameter {
                path,
                source: Box::new(error),
            });
        }
    };
    let id = output
        .parameter
        .and_then(|parameter| parameter.value)
        .filter(|id| {
            id.strip_prefix("ami-")
                .is_some_and(|s| !s.is_empty() && s.bytes().all(|c| c.is_ascii_hexdigit()))
        })
        .ok_or(AMIResolutionError::InvalidResponse(
            "SSM returned an invalid AMI ID",
        ))?;
    Ok(Some(id))
}

#[derive(Clone, Copy)]
enum Variant {
    Standard,
    Nvidia,
}

enum Alias<'a> {
    AL2023(&'a str),
    Bottlerocket(&'a str),
}

impl<'a> Alias<'a> {
    // Existing objects may predate the CRD validation rules.
    fn parse(family: &AMIFamily, alias: &'a str) -> Result<Self, AMIResolutionError> {
        match (family, alias.split_once('@')) {
            (AMIFamily::AL2023, Some(("al2023", release))) => Self::al2023(release),
            (AMIFamily::Bottlerocket, Some(("bottlerocket", release))) => {
                Self::bottlerocket(release)
            }
            _ => Err(AMIResolutionError::InvalidSelector(
                "alias must match amiFamily",
            )),
        }
    }

    fn al2023(release: &'a str) -> Result<Self, AMIResolutionError> {
        if release == "latest"
            || release
                .strip_prefix('v')
                .is_some_and(|date| date.len() == 8 && date.bytes().all(|c| c.is_ascii_digit()))
        {
            return Ok(Self::AL2023(release));
        }
        Err(AMIResolutionError::InvalidSelector(
            "expected al2023@latest or al2023@vYYYYMMDD",
        ))
    }

    fn bottlerocket(release: &'a str) -> Result<Self, AMIResolutionError> {
        let version = release.strip_prefix('v').unwrap_or(release);
        let digits = |s: &str| !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit());
        if release == "latest"
            || (version.split('.').count() == 3 && version.split('.').all(digits))
        {
            return Ok(Self::Bottlerocket(version));
        }
        Err(AMIResolutionError::InvalidSelector(
            "expected bottlerocket@latest or bottlerocket@vX.Y.Z",
        ))
    }

    fn paths(&self, k8s: &str, variant: Variant) -> [String; 2] {
        [ArchitectureValues::X8664, ArchitectureValues::Arm64].map(|arch| match self {
            Self::AL2023(release) => {
                let variant = match variant {
                    Variant::Standard => "standard",
                    Variant::Nvidia => "nvidia",
                };
                let image = if *release == "latest" {
                    "recommended".to_owned()
                } else {
                    format!("amazon-eks-node-al2023-{arch}-{variant}-{k8s}-{release}")
                };
                format!(
                    "/aws/service/eks/optimized-ami/{k8s}/amazon-linux-2023/{arch}/{variant}/{image}/image_id"
                )
            }
            Self::Bottlerocket(version) => {
                let suffix = match variant {
                    Variant::Standard => "",
                    Variant::Nvidia => "-nvidia",
                };
                format!("/aws/service/bottlerocket/aws-k8s-{k8s}{suffix}/{arch}/{version}/image_id")
            }
        })
    }
}

fn candidate(image: Image, variant: Option<Variant>) -> Result<Option<AMI>, AMIResolutionError> {
    let arch = match image.architecture {
        Some(ArchitectureValues::X8664) => ARCH_AMD64,
        Some(ArchitectureValues::Arm64) => ARCH_ARM64,
        Some(_) => return Ok(None),
        None => {
            return Err(AMIResolutionError::InvalidResponse(
                "EC2 returned an AMI without an architecture",
            ));
        }
    };
    let id =
        image
            .image_id
            .filter(|id| !id.is_empty())
            .ok_or(AMIResolutionError::InvalidResponse(
                "EC2 returned an AMI without an ID",
            ))?;
    let mut requirements = vec![NodeSelectorRequirement {
        key: LABEL_ARCH.into(),
        operator: IN.into(),
        values: Some(vec![arch.into()]),
    }];
    // Only SSM aliases identify the installed drivers. Explicit IDs are user-managed.
    if let Some(variant) = variant {
        requirements.push(NodeSelectorRequirement {
            key: LABEL_INSTANCE_GPU_COUNT.into(),
            operator: match variant {
                Variant::Standard => DOES_NOT_EXIST,
                Variant::Nvidia => EXISTS,
            }
            .into(),
            values: None,
        });
        if matches!(variant, Variant::Nvidia) {
            requirements.push(NodeSelectorRequirement {
                key: LABEL_INSTANCE_GPU_MANUFACTURER.into(),
                operator: IN.into(),
                values: Some(vec!["nvidia".into()]),
            });
        }
    }
    Ok(Some(AMI {
        id,
        name: image.name.filter(|name| !name.is_empty()),
        requirements,
    }))
}

#[cfg(test)]
mod tests;
