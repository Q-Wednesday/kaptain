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

//! Invert labels of actual pool offerings. All bit positions use pool-local IDs.

use std::borrow::Cow;
use std::collections::HashMap;

use bit_set::BitSet;

use super::{CHECKS_PER_YIELD, PoolView};
use crate::labels::{
    LABEL_ARCH, LABEL_CAPACITY_TYPE, LABEL_INSTANCE_FAMILY, LABEL_INSTANCE_TYPE, LABEL_ZONE,
};
use crate::model::requirements::{DOES_NOT_EXIST, EXISTS, IN, NOT_IN};

const INDEXED_LABELS: [&str; 5] = [
    LABEL_ARCH,
    LABEL_INSTANCE_FAMILY,
    LABEL_INSTANCE_TYPE,
    LABEL_ZONE,
    LABEL_CAPACITY_TYPE,
];

pub(crate) struct OfferingIndex {
    labels: HashMap<&'static str, Column>,
}

struct Column {
    present: BitSet,
    values: HashMap<String, Posting>,
}

enum Posting {
    Dense(BitSet),
    Sparse(Vec<usize>),
}

impl OfferingIndex {
    pub(super) async fn build(view: PoolView<'_>) -> Self {
        let count = view.indices.len();
        let mut columns = INDEXED_LABELS.map(|key| (key, Column::new(count)));
        for id in 0..count {
            if id > 0 && id.is_multiple_of(CHECKS_PER_YIELD) {
                tokio::task::yield_now().await;
            }
            for (key, column) in &mut columns {
                if let Some(value) = view.label(id, key) {
                    column.insert(key, value, id);
                }
            }
        }
        Self {
            labels: columns.into(),
        }
    }

    pub(super) fn sparse(&self, key: &str, value: &str) -> Option<&[usize]> {
        match self.labels.get(key)?.values.get(value) {
            Some(Posting::Sparse(ids)) => Some(ids),
            Some(Posting::Dense(_)) => None,
            None => Some(&[]),
        }
    }

    /// False leaves the candidates intact for scalar evaluation, including numeric comparisons.
    pub(super) fn restrict(
        &self,
        candidates: &mut BitSet,
        key: &str,
        op: &str,
        values: &[&str],
    ) -> bool {
        let Some(column) = self.labels.get(key) else {
            return false;
        };
        match op {
            EXISTS => candidates.intersect_with(&column.present),
            DOES_NOT_EXIST => candidates.difference_with(&column.present),
            IN => candidates.intersect_with(&column.matching(values)),
            NOT_IN => candidates.difference_with(&column.matching(values)),
            _ => return false,
        }
        true
    }
}

impl Column {
    fn new(count: usize) -> Self {
        Self {
            present: BitSet::with_capacity(count),
            values: HashMap::new(),
        }
    }

    fn insert(&mut self, key: &str, value: &str, id: usize) {
        self.present.insert(id);
        // Allocate a key only on the first occurrence of a label value.
        let posting = match self.values.get_mut(value) {
            Some(posting) => posting,
            None => self.values.entry(value.to_owned()).or_insert_with(|| {
                if key == LABEL_INSTANCE_TYPE {
                    Posting::Sparse(Vec::new())
                } else {
                    Posting::Dense(BitSet::with_capacity(self.present.get_ref().len()))
                }
            }),
        };
        match posting {
            Posting::Dense(bits) => {
                bits.insert(id);
            }
            Posting::Sparse(ids) => ids.push(id),
        }
    }

    fn matching(&self, values: &[&str]) -> Cow<'_, BitSet> {
        if let [value] = values
            && let Some(Posting::Dense(bits)) = self.values.get(*value)
        {
            return Cow::Borrowed(bits);
        }
        let mut union = BitSet::with_capacity(self.present.get_ref().len());
        for posting in values.iter().filter_map(|v| self.values.get(*v)) {
            match posting {
                Posting::Dense(bits) => union.union_with(bits),
                Posting::Sparse(ids) => union.extend(ids.iter().copied()),
            }
        }
        Cow::Owned(union)
    }
}
