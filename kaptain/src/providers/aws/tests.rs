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

use aws_sdk_ec2::config::http::HttpResponse;
use aws_sdk_ec2::error::{ErrorMetadata, SdkError};
use aws_sdk_ec2::operation::describe_subnets::DescribeSubnetsError;
use http::StatusCode;
use kaptain_api::aws::v1alpha1::AWSNodeTemplate;
use kaptain_api::aws::v1alpha1::node_template::SecurityGroup;
use kaptain_api::core::v1alpha1::NodeInstance;
use kube::ResourceExt;

use super::instance::{SECURITY_GROUP_IDS, SUBNET_ID};
use super::*;
use crate::providers::instance::{InstanceProvider, NODE_TEMPLATE_SNAPSHOT};

pub(crate) fn drift_fixture(ni: &mut NodeInstance) -> (AWSProvider, AWSNodeTemplate) {
    use super::instance_type::tests::{ami_condition, launch_catalog, provider, template};
    use crate::runtime::conditions::STATUS_TRUE;

    let mut provider = provider();
    *provider.instance_types.get_mut() = launch_catalog();
    let mut template = template(&["a"]);
    template.metadata.name = Some("default".into());
    template.metadata.generation = Some(1);
    let status = template.status.as_mut().unwrap();
    status.security_groups.push(SecurityGroup {
        id: "sg-a".into(),
        name: "workers".into(),
    });
    for kind in [AMIS_READY, SUBNETS_READY, SECURITY_GROUPS_READY] {
        let mut condition = ami_condition(1, STATUS_TRUE);
        condition.type_ = kind.into();
        condition.reason = kind.into();
        status.conditions.push(condition);
    }
    ni.annotations_mut()
        .insert(SUBNET_ID.into(), "subnet-a".into());
    ni.annotations_mut()
        .insert(SECURITY_GROUP_IDS.into(), "sg-a".into());
    ni.annotations_mut().insert(
        NODE_TEMPLATE_SNAPSHOT.into(),
        AWSProvider::template_snapshot(&template),
    );
    (provider, template)
}

#[test]
fn missing_region_is_a_configuration_error() {
    let config = SdkConfig::builder().build();
    assert!(matches!(
        AWSProvider::from_config(&config),
        Err(AWSConfigError::MissingRegion)
    ));
}

pub(super) fn assert_filters(filters: &[Filter], expected: &[(&str, &str)]) {
    assert_eq!(filters.len(), expected.len());
    for &(name, value) in expected {
        let filter = filters
            .iter()
            .find(|filter| filter.name() == Some(name))
            .unwrap_or_else(|| panic!("missing filter {name}"));
        assert_eq!(filter.values(), [value], "{name}");
    }
}

#[test]
fn each_tag_is_a_separate_filter_even_with_wildcards() {
    let tags = BTreeMap::from([
        ("Name".into(), "node-*".into()),
        ("empty".into(), String::new()),
        ("environment".into(), "*".into()),
        ("owner".into(), "*".into()),
    ]);
    let mut filters = Vec::new();
    add_tag_filters(&mut filters, &tags).unwrap();

    assert_filters(
        &filters,
        &[
            ("tag:Name", "node-*"),
            ("tag:empty", ""),
            ("tag:environment", "*"),
            ("tag:owner", "*"),
        ],
    );
}

#[test]
fn sdk_errors_preserve_service_details_and_transport_causes() {
    let service = DescribeSubnetsError::generic(
        ErrorMetadata::builder()
            .code("UnauthorizedOperation")
            .message("Example permission denied")
            .build(),
    );
    let response = HttpResponse::new(
        StatusCode::FORBIDDEN.as_u16().try_into().unwrap(),
        "".into(),
    );
    let message = sdk_error_message(&SdkError::service_error(service, response));
    assert!(message.contains("UnauthorizedOperation"));
    assert!(message.contains("Example permission denied"));

    let timeout: SdkError<DescribeSubnetsError> =
        SdkError::timeout_error(std::io::Error::other("Example endpoint timeout"));
    assert!(sdk_error_message(&timeout).contains("Example endpoint timeout"));
}
