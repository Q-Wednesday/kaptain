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

//! Keep dense domain and group indices local to the snapshot that issued them.

use std::sync::atomic::{AtomicU64, Ordering};

use bit_set::BitSet;
use thiserror::Error;

#[derive(Debug, Error, Eq, PartialEq)]
#[error("topology inputs belong to different snapshots")]
pub struct SnapshotMismatch;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct SnapshotId(u64);

impl SnapshotId {
    pub(super) fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }

    pub(super) fn check(self, other: Self) -> Result<(), SnapshotMismatch> {
        if self != other {
            return Err(SnapshotMismatch);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct DomainId {
    pub(super) snapshot: SnapshotId,
    pub(super) index: usize,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct GroupId {
    pub(super) snapshot: SnapshotId,
    pub(super) index: usize,
}

/// Bits identify domains, never offerings. Use [crate::Topology::names] to query a pool's index.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct DomainMask {
    pub(super) snapshot: SnapshotId,
    pub(super) bits: BitSet,
}

impl DomainMask {
    /// Retain only domains present in both masks. If the snapshots differ,
    /// return [SnapshotMismatch] without changing this mask.
    pub fn intersect_with(&mut self, other: &Self) -> Result<(), SnapshotMismatch> {
        self.snapshot.check(other.snapshot)?;
        self.bits.intersect_with(&other.bits);
        Ok(())
    }

    pub fn contains(&self, domain: DomainId) -> bool {
        self.snapshot == domain.snapshot && self.bits.contains(domain.index)
    }

    pub fn heap_bytes(&self) -> usize {
        self.bits.capacity() / u8::BITS as usize
    }

    pub fn len(&self) -> usize {
        self.bits.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bits.is_empty()
    }
}
