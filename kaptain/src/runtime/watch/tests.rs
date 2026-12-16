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

use std::sync::Arc;
use std::time::Duration;

use futures_util::{StreamExt, stream};
use k8s_openapi::api::core::v1::Pod;
use kube::runtime::reflector::ObjectRef;
use kube::runtime::watcher::{Config, Event};
use tokio::time::sleep;

use super::Manager;

#[test]
fn only_matching_scopes_and_selectors_share_a_watch() {
    let mut manager = Manager::default();
    let mut watch = |url: &str, config| manager.share::<Pod>(url.into(), config, stream::empty());
    let unbound = Config::default().fields("spec.nodeName=");
    let pods = watch("/pods", unbound.clone());
    let same = watch("/pods", unbound.clone());
    assert!(Arc::ptr_eq(&pods, &same));

    for (url, config) in [
        ("/pods", Config::default()),
        ("/namespaces/dev/pods", unbound),
    ] {
        let independent = watch(url, config);
        assert!(!Arc::ptr_eq(&pods, &independent));
    }
}

#[tokio::test(start_paused = true)]
async fn read_only_cache_syncs_without_controllers_and_stops_on_shutdown() {
    let mut manager = Manager::default();
    let source =
        stream::iter([Ok(Event::<Pod>::Init), Ok(Event::InitDone)]).chain(stream::pending());
    let cache = manager
        .share("/pods".into(), Config::default(), source)
        .cache
        .clone();
    manager
        .run_with_signals(|| async {
            sleep(Duration::from_secs(1)).await;
            Ok(())
        })
        .await
        .unwrap();
    assert!(cache.ready().await.is_ok());
}

#[tokio::test]
async fn deletion_is_visible_before_the_slowest_subscriber_catches_up() {
    let mut manager = Manager::default();
    let mut pod = Pod::default();
    pod.metadata.name = Some("worker".into());
    pod.metadata.namespace = Some("default".into());
    let key = ObjectRef::from_obj(&pod);
    let source = stream::iter([
        Ok(Event::Init),
        Ok(Event::InitApply(pod.clone())),
        Ok(Event::InitDone),
        Ok(Event::Delete(pod)),
    ]);
    let watch = manager.share("/pods".into(), Config::default(), source);
    let mut fast = watch.touched();
    let slow = watch.touched();
    let applied = watch.applied();

    manager
        .run_with_signals(std::future::pending)
        .await
        .unwrap();
    for _ in 0..2 {
        assert_eq!(
            ObjectRef::from_obj(fast.next().await.unwrap().as_ref()),
            key
        );
    }
    assert!(watch.cache.get(&key).await.unwrap().is_none());
    assert_eq!(slow.count().await, 2);
    assert_eq!(applied.count().await, 1);
}
