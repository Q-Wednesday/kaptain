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

use super::*;

fn rule(group: GroupId) -> Constraint {
    Constraint {
        group,
        max_skew: 1,
        min_domains: 1,
    }
}

#[test]
fn placement_filters_offerings_by_domain_without_poisoning_static_candidates()
-> Result<(), SnapshotMismatch> {
    let mut topology = Topology::new();
    let [a, b, c] = ["a", "b", "c"].map(|name| topology.domain(name));
    let domains = topology.mask([a, b, c])?;
    let group = topology.group("ns", "web", None, &domains)?;
    let web = topology.matching("ns", &BTreeMap::new(), |_| true);
    for domain in [a, b, a, b, c] {
        topology.record(domain, &web)?;
    }

    let mut sim = topology.simulate();
    let pinned = topology.mask([a])?;
    assert!(sim.allowed(&pinned, &[rule(group)], &web)?.is_empty());

    // Pool-local IDs have a different order and multiple offerings per domain.
    let offerings = ["c", "b", "a", "c", "c"];
    let candidates: BitSet = BitSet::from_iter([0, 2, 4]);
    let filter = |allowed: &DomainMask| {
        let mut ids = candidates.clone();
        let names = topology.names(allowed).unwrap().collect::<Vec<_>>();
        let in_domain = offerings
            .iter()
            .enumerate()
            .filter_map(|(id, name)| names.contains(name).then_some(id))
            .collect();
        ids.intersect_with(&in_domain);
        ids
    };
    let allowed = sim.allowed(&domains, &[rule(group)], &web)?;
    assert_eq!(filter(&allowed), BitSet::from_iter([0, 4]));
    sim.record(c, &web)?;
    assert_eq!(
        filter(&sim.allowed(&domains, &[rule(group)], &web)?),
        candidates
    );
    assert_eq!(sim.allowed(&pinned, &[rule(group)], &web)?, pinned);
    Ok(())
}

#[test]
fn exclusions_distinguish_rule_owners_from_selected_pods() -> Result<(), SnapshotMismatch> {
    let mut topology = Topology::new();
    let [a, b] = ["a", "b"].map(|name| topology.domain(name));
    let domains = topology.mask([a, b])?;
    let web = topology.group(ALL_NAMESPACES, "web", None, &domains)?;
    let owners = topology.unindexed_group(&domains)?;
    let labels = BTreeMap::new();
    let selected = topology.matching("other", &labels, |_| true);
    let mut owner = topology.matching("default", &labels, |_| false);
    owner.insert(owners)?;
    topology.record(a, &selected)?;
    let mut sim = topology.simulate();
    sim.record(b, &owner)?;
    assert_eq!(topology.empty_domains(&[web])?, Some(topology.mask([b])?));
    assert!(!sim.is_empty_in(owners, b)?);
    assert!(sim.remove(b, &owner)?);
    assert!(sim.is_empty_in(owners, b)?);
    topology.record(b, &owner)?;
    assert!(topology.empty_domains(&[web, owners])?.unwrap().is_empty());
    topology.clear_counts();
    assert_eq!(topology.empty_domains(&[web, owners])?, Some(domains));
    Ok(())
}

#[test]
fn shared_counts_respect_each_rules_limits_and_self_match() -> Result<(), SnapshotMismatch> {
    let mut topology = Topology::new();
    let [a, b] = ["a", "b"].map(|name| topology.domain(name));
    let domains = topology.mask([a, b])?;
    let group = topology.group("ns", "web", None, &domains)?;
    let web = topology.matching("ns", &BTreeMap::new(), |_| true);
    topology.record(a, &web)?;
    topology.record(b, &web)?;

    let other = topology.matching("ns", &BTreeMap::new(), |_| false);
    let sim = topology.simulate();
    let strict = Constraint {
        min_domains: 3,
        ..rule(group)
    };
    let relaxed = Constraint {
        max_skew: 2,
        ..strict
    };
    assert_eq!(sim.allowed(&domains, &[rule(group)], &web)?, domains);
    assert!(sim.allowed(&domains, &[strict], &web)?.is_empty());
    assert_eq!(sim.allowed(&domains, &[relaxed], &web)?, domains);
    assert_eq!(sim.allowed(&domains, &[strict], &other)?, domains);
    Ok(())
}

#[test]
fn overlapping_groups_and_source_removals_are_local_to_a_simulation() -> Result<(), SnapshotMismatch>
{
    let mut topology = Topology::new();
    let [a, b] = ["a", "b"].map(|name| topology.domain(name));
    let domains = topology.mask([a, b])?;
    let web = rule(topology.group("ns", "web", None, &domains)?);
    let team = rule(topology.group("ns", "team", None, &domains)?);
    let labels = BTreeMap::new();
    let only_web = topology.matching("ns", &labels, |key| *key == "web");
    let only_team = topology.matching("ns", &labels, |key| *key == "team");
    let both = topology.matching("ns", &labels, |_| true);
    topology.record(a, &only_web)?;
    topology.record(b, &only_team)?;

    let mut sim = topology.simulate();
    assert!(!sim.remove(a, &both)?);
    assert!(sim.allowed(&domains, &[web, team], &both)?.is_empty());
    assert!(sim.remove(a, &only_web)?);
    assert_eq!(
        sim.allowed(&domains, &[web, team], &both)?,
        topology.mask([a])?
    );
    sim.record(a, &both)?;
    assert_eq!(sim.allowed(&domains, &[web], &both)?, topology.mask([b])?);
    assert_eq!(sim.allowed(&domains, &[team], &both)?, domains);
    assert!(
        topology
            .simulate()
            .allowed(&domains, &[web, team], &both)?
            .is_empty()
    );
    Ok(())
}

#[test]
fn index_checks_only_matching_buckets_and_fallback_in_the_namespace() -> Result<(), SnapshotMismatch>
{
    let mut topology = Topology::new();
    let [a, b] = ["a", "b"].map(|name| topology.domain(name));
    let domains = topology.mask([a, b])?;
    let hint = Some(("app", "web"));
    let web = topology.group("ns", "web", hint, &domains)?;
    assert_eq!(web, topology.group("ns", "web", hint, &domains)?);
    topology.group("other", "web", hint, &domains)?;
    topology.group("ns", "db", Some(("app", "db")), &domains)?;
    let extra = topology.group("ns", "web-and-canary", hint, &domains)?;
    let fallback = topology.group("ns", "not-batch", None, &domains)?;

    let labels = BTreeMap::from([("app".to_owned(), "web".to_owned())]);
    let mut checked = Vec::new();
    let matches = topology.matching("ns", &labels, |key| {
        checked.push(*key);
        *key != "web-and-canary"
    });
    checked.sort_unstable();
    assert_eq!(checked, ["not-batch", "web", "web-and-canary"]);
    topology.record(a, &matches)?;
    let sim = topology.simulate();
    for group in [web, fallback] {
        assert_eq!(
            sim.allowed(&domains, &[rule(group)], &matches)?,
            topology.mask([b])?
        );
    }
    assert_eq!(sim.allowed(&domains, &[rule(extra)], &matches)?, domains);
    Ok(())
}

#[test]
fn first_fail_retries_only_blocked_pods_and_stops_without_progress() -> Result<(), SnapshotMismatch>
{
    let mut topology = Topology::<()>::new();
    let [a, b] = ["a", "b"].map(|name| topology.domain(name));
    let masks = [
        topology.mask([a, b])?,
        topology.mask([a])?,
        topology.mask([b])?,
    ];
    let mut attempts = Vec::new();
    let pending = topology.simulate().first_fail(&masks, |_, i, _| {
        attempts.push(i);
        Ok(i == 0)
    })?;
    assert_eq!(attempts, [1, 2, 0, 1, 2]);
    assert_eq!(pending, [1, 2]);
    Ok(())
}

#[test]
fn reusing_local_indices_from_another_snapshot_is_rejected() -> Result<(), SnapshotMismatch> {
    let mut old = Topology::new();
    let a = old.domain("a");
    let old_mask = old.mask([a])?;
    let old_rule = rule(old.group("ns", "web", None, &old_mask)?);
    let old_web = old.matching("ns", &BTreeMap::new(), |_| true);

    let mut current = Topology::new();
    let b = current.domain("b");
    let mask = current.mask([b])?;
    let web = rule(current.group("ns", "web", None, &mask)?);
    let matches = current.matching("ns", &BTreeMap::new(), |_| true);
    assert!(matches!(current.names(&old_mask), Err(SnapshotMismatch)));
    assert_eq!(current.mask([b, a]), Err(SnapshotMismatch));
    let mut sim = current.simulate();
    assert_eq!(
        sim.allowed(&mask, &[old_rule], &matches),
        Err(SnapshotMismatch)
    );
    assert_eq!(sim.record(b, &old_web), Err(SnapshotMismatch));
    assert_eq!(sim.allowed(&mask, &[web], &matches)?, mask);
    Ok(())
}
