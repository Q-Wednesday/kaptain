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

use kaptain_api::core::v1alpha1::node_pool::RequirementOperator::{
    self, DoesNotExist, Exists, Gt, Gte, In, NotIn,
};
use kube::Resource;
use serde_json::json;

use super::super::{metadata, tests::worker};
use super::*;
use crate::controllers::NODE_POOL_SNAPSHOT;
use crate::controllers::conditions::{READY, condition_status, current_condition, set_ready};
use crate::controllers::tests::synced;
use crate::labels::{LABEL_INSTANCE_CPU, LABEL_INSTANCE_GPU_COUNT};
use crate::providers::aws::drift_fixture;

fn rule(key: &str, operator: RequirementOperator, values: &[&str]) -> Requirement {
    Requirement {
        key: key.into(),
        operator,
        values: values.iter().map(|s| s.to_string()).collect(),
    }
}

fn workers() -> (NodeInstance, NodePool) {
    let mut ni = worker();
    ni.labels_mut().extend([
        (LABEL_INSTANCE_TYPE.into(), "m5.large".into()),
        (LABEL_ZONE.into(), "us-east-1a".into()),
        (LABEL_CAPACITY_TYPE.into(), "spot".into()),
    ]);
    ni.status.get_or_insert_default().image_id = Some("ami-test".into());
    let pool = NodePool::new(
        "workers",
        serde_json::from_value(json!({
            "templateRef": ni.spec.template_ref
        }))
        .unwrap(),
    );
    (ni, pool)
}

#[test]
fn drift_matches_actual_labels_and_distinguishes_absent_from_unknown() {
    let (ni, pool) = workers();
    let family = "example.kaptain.sh/instance-family";
    let labels = BTreeMap::from([
        (family.into(), "general".into()),
        (LABEL_ARCH.into(), "amd64".into()),
        (LABEL_INSTANCE_CPU.into(), "2".into()),
    ]);
    for (rule, matches) in [
        (
            rule(LABEL_INSTANCE_TYPE, In, &["m6i.large", "m5.large"]),
            true,
        ),
        (rule(LABEL_INSTANCE_TYPE, In, &["m6i.large"]), false),
        (rule(LABEL_CAPACITY_TYPE, In, &["on-demand"]), false),
        (rule(LABEL_ARCH, NotIn, &["amd64"]), false),
        (rule(family, In, &["general"]), true),
        (rule(LABEL_INSTANCE_CPU, Gte, &["2"]), true),
        (rule(LABEL_INSTANCE_CPU, Gt, &["2"]), false),
        (rule(LABEL_INSTANCE_GPU_COUNT, DoesNotExist, &[]), true),
        (rule(LABEL_INSTANCE_GPU_COUNT, Exists, &[]), false),
    ] {
        assert_eq!(
            matches_requirement(&rule, &ni, &pool, Some(&labels)),
            Some(matches),
            "{}",
            rule.key
        );
    }
    let gpu = rule(LABEL_INSTANCE_GPU_COUNT, DoesNotExist, &[]);
    assert_eq!(matches_requirement(&gpu, &ni, &pool, None), None);
}

#[tokio::test]
async fn drift_tracks_template_and_image_changes_without_affecting_readiness() {
    let (mut ni, mut pool) = workers();
    let (provider, template) = drift_fixture(&mut ni);
    pool.metadata.uid = Some("pool".into());
    ni.owner_references_mut()
        .push(pool.controller_owner_ref(&()).unwrap());
    let current = metadata::resolve_pool(&ni, &synced([pool.clone()]));
    pool.spec.template_ref.name = "new".into();
    let changed = metadata::resolve_pool(&ni, &synced([pool.clone()]));
    pool.metadata.uid = Some("other".into());
    let missing = metadata::resolve_pool(&ni, &synced([pool]));
    let mut conditions = Vec::new();
    set_ready(
        &mut conditions,
        STATUS_TRUE,
        String::new(),
        1,
        &Time(Timestamp::UNIX_EPOCH),
    );
    for (owner, image, state, reason) in [
        (&changed, None, STATUS_TRUE, TEMPLATE_REF_CHANGED),
        (&current, Some("ami-old"), STATUS_TRUE, "ImageChanged"),
        (&current, None, STATUS_UNKNOWN, "ImageUnresolved"),
        (&current, Some("ami-test"), STATUS_FALSE, NO_DRIFT_DETECTED),
        (&missing, None, STATUS_UNKNOWN, NODE_POOL_UNAVAILABLE),
    ] {
        ni.status.as_mut().unwrap().image_id = image.map(str::to_string);
        let check = DriftCheck {
            ni: &ni,
            pool: owner.as_deref(),
            node: None,
            pending: None,
        };
        let status = check.evaluate(&provider, Some(&template)).await;
        set_drift(&ni, &mut conditions, status);
        let condition = current_condition(&conditions, DRIFTED, Some(1)).unwrap();
        assert_eq!(condition.status, state);
        assert_eq!(condition.reason, reason);
        assert_eq!(condition_status(&conditions, READY, Some(1)), STATUS_TRUE);
    }
}

#[tokio::test]
async fn drift_pending_labels_do_not_mask_other_changes() {
    let (mut ni, mut pool) = workers();
    let (provider, template) = drift_fixture(&mut ni);
    ni.annotations_mut().insert(
        NODE_POOL_SNAPSHOT.into(),
        json!({"node": {"labels": {"team": "old", "retire": "yes"}}}).to_string(),
    );
    pool.spec
        .node
        .get_or_insert_default()
        .labels
        .insert("team".into(), "new".into());
    pool.spec.requirements = vec![
        rule("team", In, &["new"]),
        rule("retire", DoesNotExist, &[]),
        rule(LABEL_INSTANCE_CPU, Gte, &["2"]),
        rule(LABEL_INSTANCE_GPU_COUNT, DoesNotExist, &[]),
    ];
    let mut node = Node::default();
    node.labels_mut().insert("team".into(), "old".into());
    node.labels_mut().insert("retire".into(), "yes".into());
    let evaluate = async |ni: &NodeInstance, pool: &NodePool, node: &Node| {
        let pending = metadata::node_update(ni, pool, node);
        let check = DriftCheck {
            ni,
            pool: Some(pool),
            node: Some(node),
            pending: pending.as_ref(),
        };
        check.evaluate(&provider, Some(&template)).await
    };
    use DriftStatus::{Changed, Current, Unknown};
    assert!(matches!(
        evaluate(&ni, &pool, &node).await,
        Unknown(REQUIREMENTS_UNRESOLVED, _)
    ));
    pool.spec.template_ref.name = "new".into();
    assert!(matches!(
        evaluate(&ni, &pool, &node).await,
        Changed(TEMPLATE_REF_CHANGED, _)
    ));
    pool.spec.template_ref = ni.spec.template_ref.clone();
    ni.status.as_mut().unwrap().image_id = Some("ami-old".into());
    assert!(matches!(
        evaluate(&ni, &pool, &node).await,
        Changed("ImageChanged", _)
    ));
    pool.spec
        .requirements
        .push(rule(LABEL_ZONE, In, &["us-east-1b"]));
    assert!(matches!(
        evaluate(&ni, &pool, &node).await,
        Changed(REQUIREMENTS_CHANGED, _)
    ));
    pool.spec.requirements.pop();
    ni.status.as_mut().unwrap().image_id = Some("ami-test".into());
    node.labels_mut().insert("team".into(), "new".into());
    assert!(matches!(
        evaluate(&ni, &pool, &node).await,
        Unknown(REQUIREMENTS_UNRESOLVED, _)
    ));
    node.labels_mut().remove("retire");
    assert_eq!(evaluate(&ni, &pool, &node).await, Current);
    ni.labels_mut()
        .insert(LABEL_INSTANCE_TYPE.into(), "uncached".into());
    assert!(matches!(
        evaluate(&ni, &pool, &node).await,
        Unknown(REQUIREMENTS_UNRESOLVED, _)
    ));
}
