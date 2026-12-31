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

use std::time::Duration;

use k8s_openapi::apiextensions_apiserver::pkg::apis::apiextensions::v1::CustomResourceDefinition;
use kube::{
    CustomResourceExt, ResourceExt,
    core::cel::{validate_cel_schema, validate_cel_update},
};
use schemars::JsonSchema;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

use kaptain_api::aws::v1alpha1::{
    AWSCommitment, AWSCommitmentSpec, AWSNodeTemplate, AWSNodeTemplateSpec,
};
use kaptain_api::core::v1alpha1::{
    NodeInstance, NodeInstanceSpec, NodePool, NodePoolSpec,
    common::{Requirement, RequirementOperator, ResourceRef},
    node_instance::{NodeInstanceStatus, PowerState},
};

const POOL: &str = include_str!("../../../config/samples/nodepool.yaml");
const TEMPLATE: &str = include_str!("../../../config/samples/awsnodetemplate.yaml");
const COMMITMENTS: &str = include_str!("../../../config/samples/awscommitment.yaml");

fn sample<T: DeserializeOwned + Serialize>(text: &str) -> Value {
    let resource: T = serde_saphyr::from_str(text).expect("example matches its Rust API");
    serde_json::to_value(resource).unwrap()
}

fn schema(crd: &CustomResourceDefinition) -> Value {
    serde_json::to_value(
        crd.spec.versions[0]
            .schema
            .as_ref()
            .unwrap()
            .open_api_v3_schema
            .as_ref()
            .unwrap(),
    )
    .unwrap()
}

fn accepts<S: JsonSchema>(crd: &CustomResourceDefinition, value: &Value) -> bool {
    let definition = schema(crd);
    let validator = jsonschema::validator_for(&definition).unwrap();
    if let Err(error) = validator.validate(value) {
        eprintln!("JSON schema: {error}");
        return false;
    }
    match validate_cel_schema::<S>(&value["spec"], None) {
        Ok(()) => true,
        Err(error) => {
            eprintln!("CEL: {error:?}");
            false
        }
    }
}

#[test]
fn documented_examples_match_types_and_admission_rules() {
    let pool = sample::<NodePool>(POOL);
    let template = sample::<AWSNodeTemplate>(TEMPLATE);
    assert_eq!(pool["spec"]["reuseTTL"], "6h");
    assert!(accepts::<NodePoolSpec>(&NodePool::crd(), &pool));
    assert!(accepts::<AWSNodeTemplateSpec>(
        &AWSNodeTemplate::crd(),
        &template
    ));
    for text in COMMITMENTS.split("\n---\n") {
        let value = sample::<AWSCommitment>(text);
        assert!(accepts::<AWSCommitmentSpec>(&AWSCommitment::crd(), &value));
    }
}

fn node_instance() -> NodeInstance {
    let spec = NodeInstanceSpec {
        cpu_normalization_baseline: None,
        template_ref: ResourceRef {
            group: "aws.kaptain.sh".into(),
            kind: "AWSNodeTemplate".into(),
            name: "example".into(),
        },
        requirements: vec![Requirement {
            key: "example.com/gpu-count".into(),
            operator: RequirementOperator::Gte,
            values: vec!["2".into()],
        }],
        preferred_requirements: vec![],
        requests: Default::default(),
        taints: vec![],
        startup_taints: vec![],
    };
    NodeInstance::new("example", spec)
}

#[test]
fn node_instance_allows_launch_results_but_rejects_spec_changes() {
    let original = node_instance();
    let mut normalized = original.clone();
    normalized.spec.cpu_normalization_baseline = Some("m5.large".into());
    assert!(validate_cel_update(&normalized, &original).is_err());
    let mut launched = original.clone();
    launched
        .labels_mut()
        .insert("topology.kubernetes.io/zone".into(), "us-east-1a".into());
    launched.status = Some(NodeInstanceStatus {
        cpu_normalization_ratio: Some("1.25".into()),
        provider_id: Some("example:///instance".into()),
        image_id: Some("image-example".into()),
        power_state: Some(PowerState::Running),
        ..Default::default()
    });
    validate_cel_update(&launched, &original).unwrap();
    let value = serde_json::to_value(&launched).unwrap();
    assert_eq!(value["status"]["cpuNormalizationRatio"], "1.25");
    assert_eq!(value["status"]["providerID"], "example:///instance");
    assert_eq!(value["status"]["imageID"], "image-example");

    launched.spec.requirements.clear();
    assert!(validate_cel_update(&launched, &original).is_err());
}

#[test]
fn node_instance_accepts_pod_constraints_on_top_of_a_full_pool() {
    let mut instance = node_instance();
    instance
        .spec
        .requirements
        .extend((0..100).map(|i| Requirement {
            key: format!("example.com/pool-{i}"),
            operator: RequirementOperator::Exists,
            values: vec![],
        }));
    let value = serde_json::to_value(instance).unwrap();
    assert!(accepts::<NodeInstanceSpec>(&NodeInstance::crd(), &value));
}

#[test]
fn omitted_and_empty_disruption_rules_have_distinct_meanings() {
    let reference =
        json!({"group": "aws.kaptain.sh", "kind": "AWSNodeTemplate", "name": "example"});
    let omitted: NodePoolSpec = serde_json::from_value(json!({"templateRef": reference})).unwrap();
    let explicit: NodePoolSpec =
        serde_json::from_value(json!({"templateRef": reference, "disruptionRules": []})).unwrap();
    assert_eq!(omitted.disruption_rules.len(), 1);
    assert_eq!(omitted.disruption_rules[0].window, Duration::from_mins(5));
    assert_eq!(omitted.consolidate_after, Duration::from_mins(5));
    assert_eq!(omitted.reuse_ttl, Duration::ZERO);
    assert!(!omitted.coordinated_disruption);
    assert!(explicit.disruption_rules.is_empty());
    assert_eq!(
        serde_json::to_value(explicit).unwrap()["disruptionRules"],
        json!([])
    );
    let definition = schema(&NodePool::crd());
    assert_eq!(
        definition["properties"]["spec"]["properties"]["disruptionRules"]["default"][0]["nodeBudget"],
        1
    );
}

#[test]
fn pool_durations_round_trip_as_kubernetes_strings() {
    let mut value = sample::<NodePool>(POOL);
    value["spec"]["consolidateAfter"] = json!("1m0.5s");
    value["spec"]["disruptionRules"][2]["duration"] = json!("1h2us");
    let pool: NodePool = serde_json::from_value(value).unwrap();
    assert_eq!(pool.spec.consolidate_after, Duration::from_millis(60_500));

    let encoded = serde_json::to_value(&pool).unwrap();
    assert!(accepts::<NodePoolSpec>(&NodePool::crd(), &encoded));
    let decoded: NodePool = serde_json::from_value(encoded).unwrap();
    assert_eq!(decoded.spec.consolidate_after, pool.spec.consolidate_after);
    assert_eq!(
        decoded.spec.disruption_rules[2].duration,
        Some(Duration::from_hours(1) + Duration::from_micros(2))
    );
}

#[test]
fn all_selects_reasons_in_rules_but_not_in_records() {
    let crd = NodePool::crd();
    let mut value = sample::<NodePool>(POOL);
    value["spec"]["disruptionRules"] =
        json!([{"reasons": ["All"], "nodeBudget": 1, "window": "1h"}]);
    assert!(accepts::<NodePoolSpec>(&crd, &value));
    assert!(serde_json::from_value::<NodePool>(value.clone()).is_ok());

    value["spec"]["disruptionRules"] = json!([{
        "reasons": ["Empty", "Drifted", "Cheaper", "Retiring"],
        "nodeBudget": 1,
        "window": "1h"
    }]);
    value["status"] = json!({"disruptions": [{
        "providerID": "example:///instance",
        "reason": "Retiring",
        "startedAt": "2026-01-01T00:00:00Z"
    }]});
    assert!(accepts::<NodePoolSpec>(&crd, &value));

    value["spec"]["disruptionRules"] =
        json!([{"reasons": ["All", "Retiring"], "nodeBudget": 1, "window": "1h"}]);
    assert!(!accepts::<NodePoolSpec>(&crd, &value));

    value["spec"]["disruptionRules"] =
        json!([{"reasons": ["All"], "nodeBudget": 1, "window": "1h"}]);
    value["status"] = json!({"disruptions": [{
        "providerID": "example:///instance",
        "reason": "All",
        "startedAt": "2026-01-01T00:00:00Z"
    }]});
    assert!(!accepts::<NodePoolSpec>(&crd, &value));
}

#[test]
fn node_pool_status_tracks_each_disruption_start() {
    let crd = NodePool::crd();
    let mut value = sample::<NodePool>(POOL);
    value["status"] = json!({
        "observedGeneration": 2,
        "disruptions": [{
            "providerID": "example:///instance",
            "reason": "Empty",
            "startedAt": "2026-01-01T00:00:00Z"
        }]
    });
    assert!(accepts::<NodePoolSpec>(&crd, &value));
    let pool: NodePool = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(serde_json::to_value(pool.status).unwrap(), value["status"]);

    // A reused instance can be disrupted more than once.
    let definition = schema(&crd);
    let records = &definition["properties"]["status"]["properties"]["disruptions"];
    assert_eq!(
        records["x-kubernetes-list-map-keys"],
        json!(["providerID", "startedAt"])
    );
}

#[test]
fn commitments_require_one_nonnull_variant_and_positive_amounts() {
    let crd = AWSCommitment::crd();
    let original = sample::<AWSCommitment>(COMMITMENTS.split("\n---\n").next().unwrap());
    for variant in [json!({}), json!({"computeSavingsPlan": null})] {
        let mut value = original.clone();
        value["spec"] = variant;
        value["spec"]["expiresAt"] = original["spec"]["expiresAt"].clone();
        assert!(!accepts::<AWSCommitmentSpec>(&crd, &value));
    }
    let mut duplicate = original.clone();
    duplicate["spec"]["reservedInstance"] = json!({"region": "us-east-1", "scope": "Regional", "instanceType": "m7i.xlarge", "count": 1});
    assert!(!accepts::<AWSCommitmentSpec>(&crd, &duplicate));
    for amount in ["0", "0.000", "-1", "1 USD", "1e2"] {
        let mut value = original.clone();
        value["spec"]["computeSavingsPlan"]["hourlyCommitment"] = json!(amount);
        assert!(
            !accepts::<AWSCommitmentSpec>(&crd, &value),
            "amount {amount}"
        );
    }
    let mut value = original;
    value["spec"]["computeSavingsPlan"]
        .as_object_mut()
        .unwrap()
        .remove("term");
    assert!(!accepts::<AWSCommitmentSpec>(&crd, &value));
}

#[test]
fn only_savings_plans_allow_an_optional_overage_percentage() {
    let definition = schema(&AWSCommitment::crd());
    let spec = &definition["properties"]["spec"]["properties"];
    let key = "maxOveragePercent";
    assert!(spec.get(key).is_none());
    assert!(spec["reservedInstance"]["properties"].get(key).is_none());
    for plan in ["computeSavingsPlan", "ec2InstanceSavingsPlan"] {
        let validator = jsonschema::validator_for(&spec[plan]["properties"][key]).unwrap();
        let required = spec[plan]["required"].as_array().unwrap();
        assert!(!required.contains(&json!(key)));
        for value in [json!(0), json!(100)] {
            assert!(validator.is_valid(&value), "{plan}: {value}");
        }
        for value in [json!(-1), json!(101), json!(1.5)] {
            assert!(!validator.is_valid(&value), "{plan}: {value}");
        }
    }
}

#[test]
fn reserved_instance_zone_and_count_follow_scope() {
    let crd = AWSCommitment::crd();
    let original = sample::<AWSCommitment>(COMMITMENTS.split("\n---\n").last().unwrap());
    let mut value = original.clone();
    value["spec"]["reservedInstance"]["scope"] = json!("Zonal");
    assert!(!accepts::<AWSCommitmentSpec>(&crd, &value));
    value["spec"]["reservedInstance"]["zone"] = json!("us-east-1a");
    assert!(accepts::<AWSCommitmentSpec>(&crd, &value));
    value["spec"]["reservedInstance"]["scope"] = json!("Regional");
    assert!(!accepts::<AWSCommitmentSpec>(&crd, &value));
    let mut zero = original;
    zero["spec"]["reservedInstance"]["count"] = json!(0);
    assert!(!accepts::<AWSCommitmentSpec>(&crd, &zero));
}

#[test]
fn pool_reserves_kaptain_labels_only_on_provisioned_nodes() {
    let crd = NodePool::crd();
    let mut pool = sample::<NodePool>(POOL);
    let family = "example.kaptain.sh/instance-family";
    pool["spec"]["requirements"] =
        json!([{"key": family, "operator": "In", "values": ["general"]}]);
    pool["spec"]["node"]["labels"] =
        json!({"kaptain.sh.example/team": "platform", "notkaptain.sh/team": "dev"});
    assert!(accepts::<NodePoolSpec>(&crd, &pool));
    for key in ["kaptain.sh/custom", family] {
        pool["spec"]["node"]["labels"] = json!({(key): "value"});
        assert!(!accepts::<NodePoolSpec>(&crd, &pool), "{key}");
    }
}

#[test]
fn taints_require_known_effects_and_unique_key_effect_pairs() {
    let pool = schema(&NodePool::crd());
    let instance = schema(&NodeInstance::crd());
    for properties in [
        &pool["properties"]["spec"]["properties"]["node"]["properties"],
        &instance["properties"]["spec"]["properties"],
    ] {
        for field in ["taints", "startupTaints"] {
            let list = &properties[field];
            assert_eq!(list["x-kubernetes-list-type"], "map");
            assert_eq!(list["x-kubernetes-list-map-keys"], json!(["key", "effect"]));
            let validator = jsonschema::validator_for(list).unwrap();
            let mut taints = json!([
                {"key": "team", "effect": "NoSchedule"},
                {"key": "team", "effect": "PreferNoSchedule"},
                {"key": "team", "effect": "NoExecute"}
            ]);
            assert!(validator.is_valid(&taints));
            taints[0]["effect"] = json!("NoSchdule");
            assert!(!validator.is_valid(&taints));
        }
    }
}

#[test]
fn pool_reserves_kaptain_and_kubernetes_taint_keys() {
    let crd = NodePool::crd();
    for field in ["taints", "startupTaints"] {
        let mut pool = sample::<NodePool>(POOL);
        pool["spec"]["node"][field] = json!([
            {"key": "dedicated", "effect": "NoExecute"},
            {"key": "kaptain.sh.example/team", "effect": "NoSchedule"}
        ]);
        assert!(accepts::<NodePoolSpec>(&crd, &pool));
        for key in [
            "kaptain.sh/unregistered",
            "kaptain.sh/disrupting",
            "node.kubernetes.io/not-ready",
            "k8s.io/custom",
        ] {
            pool["spec"]["node"][field][0]["key"] = json!(key);
            assert!(!accepts::<NodePoolSpec>(&crd, &pool), "{field}: {key}");
        }
    }
}

#[test]
fn pool_accepts_inclusive_integer_bounds() {
    let mut pool = sample::<NodePool>(POOL);
    pool["spec"]["requirements"] = json!([
        {"key": "example.com/vcpu", "operator": "Gte", "values": ["4"]},
        {"key": "example.com/vcpu", "operator": "Lte", "values": ["8"]}
    ]);
    assert!(accepts::<NodePoolSpec>(&NodePool::crd(), &pool));
}

#[test]
fn pool_rejects_inconsistent_requirements_and_windows() {
    let crd = NodePool::crd();
    let original = sample::<NodePool>(POOL);
    for requirement in [
        json!({"key": "example.com/test", "operator": "In"}),
        json!({"key": "example.com/test", "operator": "Exists", "values": ["x"]}),
        json!({"key": "example.com/test", "operator": "Gt", "values": ["large"]}),
        json!({"key": "example.com/test", "operator": "Gt", "values": ["9223372036854775808"]}),
        json!({"key": "example.com/test", "operator": "Gte", "values": ["4.5"]}),
        json!({"key": "example.com/test", "operator": "Lte", "values": ["4", "8"]}),
    ] {
        let mut value = original.clone();
        value["spec"]["requirements"] = json!([requirement]);
        assert!(!accepts::<NodePoolSpec>(&crd, &value));
    }
    for rule in [
        json!({"reasons": [], "nodeBudget": 1, "window": "1h"}),
        json!({"reasons": ["All", "Empty"], "nodeBudget": 1, "window": "1h"}),
        json!({"reasons": ["Empty"], "nodeBudget": 1, "window": "0s"}),
        json!({"reasons": ["Empty"], "nodeBudget": 1, "window": "1h", "schedule": "0 9 * * *"}),
    ] {
        let mut value = original.clone();
        value["spec"]["disruptionRules"] = json!([rule]);
        assert!(!accepts::<NodePoolSpec>(&crd, &value));
    }
    let mut invalid = original;
    invalid["spec"]["reuseTTL"] = json!("-1h");
    assert!(!accepts::<NodePoolSpec>(&crd, &invalid));
    assert!(serde_json::from_value::<NodePool>(invalid).is_err());
}

#[test]
fn aws_template_validates_identity_selectors_and_disk_sizes() {
    let crd = AWSNodeTemplate::crd();
    let original = sample::<AWSNodeTemplate>(TEMPLATE);
    let spec = &schema(&crd)["properties"]["spec"];
    assert!(spec["properties"].get("instanceProfile").is_none());
    let mut identity = original.clone();
    identity["spec"].as_object_mut().unwrap().remove("role");
    assert!(!accepts::<AWSNodeTemplateSpec>(&crd, &identity));
    for role in [json!(""), json!("path/to/role"), json!("a".repeat(65))] {
        identity["spec"]["role"] = role;
        assert!(!accepts::<AWSNodeTemplateSpec>(&crd, &identity));
    }
    for (terms, valid) in [
        (json!([{"alias": "al2023@latest"}]), true),
        (json!([{"alias": "al2023@v20261201"}]), true),
        (json!([{"alias": "al2023@v1.42.0"}]), false),
        (json!([{"alias": "bottlerocket@latest"}]), false),
        (json!([{"id": "ami-aaaa"}, {"id": "ami-bbbb"}]), true),
        (json!([{}]), false),
        (json!([{"name": "*"}]), false),
        (json!([{"tags": {"Name": "workers"}}]), false),
        (json!([{"alias": "al2023@latest", "id": "ami-aaaa"}]), false),
        (
            json!([{"alias": "al2023@latest"}, {"id": "ami-aaaa"}]),
            false,
        ),
    ] {
        let mut value = original.clone();
        value["spec"]["amiSelectorTerms"] = terms;
        assert_eq!(accepts::<AWSNodeTemplateSpec>(&crd, &value), valid);
    }
    let mut bottlerocket = original.clone();
    bottlerocket["spec"]["amiFamily"] = json!("Bottlerocket");
    bottlerocket["spec"]["amiSelectorTerms"] = json!([{"alias": "bottlerocket@v1.42.0"}]);
    assert!(accepts::<AWSNodeTemplateSpec>(&crd, &bottlerocket));
    for size in [json!(0), json!(-1), json!(""), json!("1".repeat(1025))] {
        let mut value = original.clone();
        value["spec"]["blockDeviceMappings"][0]["ebs"]["volumeSizeGiB"] = size;
        assert!(!accepts::<AWSNodeTemplateSpec>(&crd, &value));
    }
    let mut integer = original;
    integer["spec"]["blockDeviceMappings"][0]["ebs"]["volumeSizeGiB"] = json!(80);
    assert!(accepts::<AWSNodeTemplateSpec>(&crd, &integer));
}

#[test]
fn generated_crds_are_cluster_scoped_with_status_subresources() {
    for (crd, group) in [
        (NodePool::crd(), "kaptain.sh"),
        (NodeInstance::crd(), "kaptain.sh"),
        (AWSCommitment::crd(), "aws.kaptain.sh"),
        (AWSNodeTemplate::crd(), "aws.kaptain.sh"),
    ] {
        assert_eq!(crd.spec.group, group);
        assert_eq!(crd.spec.scope, "Cluster");
        assert_eq!(crd.spec.versions[0].name, "v1alpha1");
        assert!(crd.spec.versions[0].served && crd.spec.versions[0].storage);
        assert!(
            crd.spec.versions[0]
                .subresources
                .as_ref()
                .unwrap()
                .status
                .is_some()
        );
    }
}

#[test]
fn aws_template_status_records_resolved_dependencies_and_condition_generations() {
    let crd = AWSNodeTemplate::crd();
    let mut value = sample::<AWSNodeTemplate>(TEMPLATE);
    value["status"] = json!({
        "subnets": [{"id": "subnet-aaaa", "zone": "us-east-1a"}],
        "securityGroups": [{"id": "sg-aaaa", "name": "workers"}],
        "amis": [{
            "id": "ami-aaaa",
            "name": "example-eks-node",
            "requirements": [{"key": "kubernetes.io/arch", "operator": "In", "values": ["amd64"]}]
        }],
        "instanceProfile": "example-node-profile",
        "conditions": [{
            "type": "SubnetsReady",
            "status": "True",
            "observedGeneration": 4,
            "reason": "SubnetsReady",
            "message": "",
            "lastTransitionTime": "2026-12-11T00:00:00Z"
        }]
    });
    assert!(accepts::<AWSNodeTemplateSpec>(&crd, &value));
    let template: AWSNodeTemplate = serde_json::from_value(value).unwrap();
    let status = template.status.unwrap();
    assert_eq!(status.subnets[0].zone, "us-east-1a");
    assert_eq!(status.security_groups[0].name, "workers");
    assert_eq!(status.amis[0].name.as_deref(), Some("example-eks-node"));
    assert_eq!(status.amis[0].requirements[0].key, "kubernetes.io/arch");
    assert_eq!(
        status.instance_profile.as_deref(),
        Some("example-node-profile")
    );
    assert_eq!(status.conditions[0].observed_generation, Some(4));
    let definition = schema(&crd);
    let properties = &definition["properties"]["status"]["properties"];
    assert!(properties.get("observedGeneration").is_none());
    for key in ["subnets", "securityGroups", "amis"] {
        assert_eq!(properties[key]["x-kubernetes-list-map-keys"], json!(["id"]));
    }
}

fn assert_unsigned_bounds<R: DeserializeOwned, S: JsonSchema>(
    crd: &CustomResourceDefinition,
    original: &Value,
    paths: &[&str],
) {
    for path in paths {
        let mut value = original.clone();
        *value.pointer_mut(path).expect("example contains field") = json!(u32::MAX);
        assert!(accepts::<S>(crd, &value), "upper bound for {path}");
        assert!(serde_json::from_value::<R>(value).is_ok(), "{path}");
        for invalid in [json!(u64::from(u32::MAX) + 1), json!(-1)] {
            let mut value = original.clone();
            *value.pointer_mut(path).unwrap() = invalid;
            assert!(!accepts::<S>(crd, &value), "reject out-of-range {path}");
            assert!(serde_json::from_value::<R>(value).is_err(), "{path}");
        }
    }
}

#[test]
fn unsigned_fields_reject_values_their_rust_types_cannot_read() {
    assert_unsigned_bounds::<NodePool, NodePoolSpec>(
        &NodePool::crd(),
        &sample::<NodePool>(POOL),
        &["/spec/limits/nodes", "/spec/disruptionRules/0/nodeBudget"],
    );
    assert_unsigned_bounds::<AWSNodeTemplate, AWSNodeTemplateSpec>(
        &AWSNodeTemplate::crd(),
        &sample::<AWSNodeTemplate>(TEMPLATE),
        &[
            "/spec/kubelet/maxPods",
            "/spec/blockDeviceMappings/0/ebs/iops",
            "/spec/blockDeviceMappings/0/ebs/throughput",
        ],
    );
    assert_unsigned_bounds::<AWSCommitment, AWSCommitmentSpec>(
        &AWSCommitment::crd(),
        &sample::<AWSCommitment>(COMMITMENTS.split("\n---\n").last().unwrap()),
        &["/spec/reservedInstance/count"],
    );
}

#[test]
fn pool_limits_accept_kubernetes_quantity_suffixes() {
    let crd = NodePool::crd();
    let original = sample::<NodePool>(POOL);
    for field in ["cpu", "memory"] {
        for valid in [
            "0", "+1", ".5", "1.5", "1e3", "1E3", "1n", "1u", "1m", "1k", "1M", "1G", "1T", "1P",
            "1E", "1Ki", "1Mi", "1Gi", "1Ti", "1Pi", "1Ei",
        ] {
            let mut value = original.clone();
            value["spec"]["limits"][field] = json!(valid);
            assert!(accepts::<NodePoolSpec>(&crd, &value), "{field}: {valid}");
        }
        for invalid in ["-1", "1K", "1ki", "1KB", "1foo", "1e", "1e+"] {
            let mut value = original.clone();
            value["spec"]["limits"][field] = json!(invalid);
            assert!(!accepts::<NodePoolSpec>(&crd, &value), "{field}: {invalid}");
        }
    }
}

#[test]
fn resource_references_require_group_kind_and_name() {
    let crd = NodePool::crd();
    let original = sample::<NodePool>(POOL);
    for path in ["/spec/templateRef", "/spec/commitmentRefs/0"] {
        assert_eq!(original.pointer(path).unwrap()["group"], "aws.kaptain.sh");
        for field in ["group", "kind", "name"] {
            let mut value = original.clone();
            value
                .pointer_mut(path)
                .unwrap()
                .as_object_mut()
                .unwrap()
                .remove(field);
            assert!(!accepts::<NodePoolSpec>(&crd, &value), "{path}: {field}");
            assert!(serde_json::from_value::<NodePool>(value).is_err());
        }
    }
    let pool = schema(&crd);
    let instance = schema(&NodeInstance::crd());
    let spec = &pool["properties"]["spec"]["properties"];
    let keys = json!(["group", "kind", "name"]);
    assert_eq!(spec["commitmentRefs"]["x-kubernetes-list-map-keys"], keys);
    for reference in [
        &spec["templateRef"],
        &spec["commitmentRefs"]["items"],
        &instance["properties"]["spec"]["properties"]["templateRef"],
    ] {
        assert_eq!(reference["required"], keys);
        assert!(reference["properties"].get("apiVersion").is_none());
        let group = jsonschema::validator_for(&reference["properties"]["group"]).unwrap();
        assert!(group.is_valid(&json!("cloud-2.example.com")));
        for invalid in [
            "",
            " ",
            "aws.kaptain.sh/v1alpha1",
            "aws..kaptain.sh",
            "AWS.example",
        ] {
            assert!(!group.is_valid(&json!(invalid)), "{invalid:?}");
        }
    }
}
