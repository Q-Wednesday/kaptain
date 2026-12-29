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

//! Index each group under one required equality, then check its full predicate.

use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;

use super::DomainMask;

type Bucket<K> = HashMap<(K, DomainMask), usize>;

pub(super) struct Namespace<K> {
    by_label: HashMap<String, HashMap<String, Bucket<K>>>,
    fallback: Bucket<K>,
}

impl<K> Default for Namespace<K> {
    fn default() -> Self {
        Self {
            by_label: HashMap::new(),
            fallback: HashMap::new(),
        }
    }
}

impl<K: Eq + Hash> Namespace<K> {
    pub(super) fn bucket(&mut self, required: Option<(&str, &str)>) -> &mut Bucket<K> {
        let Some((key, value)) = required else {
            return &mut self.fallback;
        };
        self.by_label
            .entry(key.to_owned())
            .or_default()
            .entry(value.to_owned())
            .or_default()
    }

    pub(super) fn matching(
        &self,
        labels: &BTreeMap<String, String>,
        mut matches: impl FnMut(&K) -> bool,
    ) -> Vec<usize> {
        let indexed = labels
            .iter()
            .filter_map(|(key, value)| self.by_label.get(key)?.get(value));
        // A label map has unique keys and each group has exactly one bucket.
        indexed
            .chain([&self.fallback])
            .flatten()
            .filter_map(|((key, _), &id)| matches(key).then_some(id))
            .collect()
    }
}
