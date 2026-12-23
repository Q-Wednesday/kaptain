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

use aws_sdk_ssm::config::http::HttpResponse;
use aws_sdk_ssm::types::error::ParameterNotFound;
use http::StatusCode;

use super::*;
use crate::providers::aws::instance_type::tests::{ami_condition, launch_catalog, template};
use crate::providers::aws::tests::assert_filters;
use crate::providers::instance::ImageStatus::{Changed, Current};
use crate::runtime::conditions::STATUS_TRUE;

#[test]
fn aliases_use_the_cluster_minor_and_family_specific_release_paths() {
    let latest = Alias::parse(&AMIFamily::AL2023, "al2023@latest").unwrap();
    assert_eq!(
        latest.paths("1.34", Variant::Standard)[0],
        "/aws/service/eks/optimized-ami/1.34/amazon-linux-2023/x86_64/standard/recommended/image_id"
    );
    let pinned = Alias::parse(&AMIFamily::AL2023, "al2023@v20261201").unwrap();
    assert!(
        pinned.paths("1.34", Variant::Nvidia)[1]
            .ends_with("/arm64/nvidia/amazon-eks-node-al2023-arm64-nvidia-1.34-v20261201/image_id")
    );
    let pinned = Alias::parse(&AMIFamily::Bottlerocket, "bottlerocket@v1.42.0").unwrap();
    assert_eq!(
        pinned.paths("1.33", Variant::Standard)[1],
        "/aws/service/bottlerocket/aws-k8s-1.33/arm64/1.42.0/image_id"
    );
    assert_eq!(
        pinned.paths("1.33", Variant::Nvidia)[0],
        "/aws/service/bottlerocket/aws-k8s-1.33-nvidia/x86_64/1.42.0/image_id"
    );
    assert!(Alias::parse(&AMIFamily::AL2023, "bottlerocket@latest").is_err());
    assert!(Alias::parse(&AMIFamily::AL2023, "al2023@invalid").is_err());
}

#[test]
fn explicit_ids_share_one_filter_and_never_match_unavailable_images() {
    let ids = ["ami-bbbb", "ami-aaaa", "ami-bbbb"].map(str::to_owned);
    let filters = image_filters(ids).unwrap();
    assert_eq!(filters.len(), 2);
    assert_eq!(filters[0].name(), Some("image-id"));
    assert_eq!(filters[0].values(), ["ami-aaaa", "ami-bbbb"]);
    assert_filters(&filters[1..], &[("state", "available")]);
}

#[test]
fn an_unpublished_architecture_does_not_discard_the_other_image() {
    let missing = SdkError::service_error(
        GetParameterError::ParameterNotFound(ParameterNotFound::builder().build()),
        HttpResponse::new(
            StatusCode::BAD_REQUEST.as_u16().try_into().unwrap(),
            "".into(),
        ),
    );
    let arm = parameter_id("arm64".into(), Err(missing)).unwrap();
    assert_filters(
        &image_filters([Some("ami-aaaa".to_owned()), arm].into_iter().flatten()).unwrap(),
        &[("image-id", "ami-aaaa"), ("state", "available")],
    );
    assert!(image_filters([]).is_none());
}

#[test]
fn candidates_preserve_optional_image_names_and_map_architectures() {
    for (arch, expected, name) in [
        (ArchitectureValues::X8664, "amd64", Some("example-eks-node")),
        (ArchitectureValues::Arm64, "arm64", None),
    ] {
        let image = Image::builder()
            .image_id("ami-aaaa")
            .set_name(name.map(str::to_owned))
            .architecture(arch)
            .build();
        let ami = candidate(image, None).unwrap().unwrap();
        assert_eq!(ami.requirements.len(), 1);
        assert_eq!(ami.name.as_deref(), name);
        let requirement = &ami.requirements[0];
        assert_eq!(requirement.key, "kubernetes.io/arch");
        assert_eq!(requirement.operator, "In");
        assert_eq!(requirement.values.as_ref().unwrap(), &[expected]);
    }
}

#[test]
fn alias_requirements_separate_standard_and_nvidia_images() {
    let image = Image::builder()
        .image_id("ami-aaaa")
        .architecture(ArchitectureValues::X8664)
        .build();
    let requirements = |variant| {
        candidate(image.clone(), Some(variant))
            .unwrap()
            .unwrap()
            .requirements
    };
    let standard = requirements(Variant::Standard);
    assert_eq!(standard[1].key, LABEL_INSTANCE_GPU_COUNT);
    assert_eq!(standard[1].operator, "DoesNotExist");
    let nvidia = requirements(Variant::Nvidia);
    assert_eq!(nvidia[1].operator, "Exists");
    assert_eq!(nvidia[2].key, LABEL_INSTANCE_GPU_MANUFACTURER);
    assert_eq!(nvidia[2].values.as_ref().unwrap(), &["nvidia"]);
}

#[test]
fn launch_and_drift_match_alias_images_by_gpu_manufacturer() {
    let mut template = template(&["us-east-1a"]);
    template.metadata.generation = Some(1);
    let status = template.status.as_mut().unwrap();
    status.conditions.push(ami_condition(1, STATUS_TRUE));
    status.amis = [
        ("ami-aaaa", Variant::Standard),
        ("ami-bbbb", Variant::Nvidia),
    ]
    .map(|(id, variant)| {
        let image = Image::builder()
            .image_id(id)
            .architecture(ArchitectureValues::X8664)
            .build();
        candidate(image, Some(variant)).unwrap().unwrap()
    })
    .into();

    let catalog = launch_catalog();
    for (name, expected, nvidia_status) in [
        ("m5.large", Some("ami-aaaa"), Changed),
        ("g5.xlarge", Some("ami-bbbb"), Current),
        ("g4ad.xlarge", None, Changed),
    ] {
        let candidates = catalog
            .launch_candidates(&template, &[name.into()])
            .unwrap();
        assert_eq!(candidates.first().map(|(_, id, _)| *id), expected, "{name}");
        assert_eq!(
            catalog.image_status(&template, name, "ami-bbbb"),
            nvidia_status,
            "{name}"
        );
    }
}
