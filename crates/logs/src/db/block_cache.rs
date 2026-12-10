// Copyright 2026 Plural, Inc.
//
// SPDX-License-Identifier: AGPL-3.0-only

//! Cross-query cache of object blocks, which keep their bodies once a query
//! decompresses them, and of block indexes.
//!
//! One byte budget covers both, so that the operator's memory plan, which
//! sizes the cache as a whole, holds: an eighth of it is for block indexes,
//! kept as stored (compact, and decoded only for the runs a read wants), and
//! the rest for blocks.
//!
//! A block is written once and never changes: `(id, level)` never names two
//! objects of a segment, so an entry can only go unused, never stale. Blocks
//! of merged-away or expired objects are no longer reachable from any run
//! and age out.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use common::cache_gauge::CacheGauge;

use crate::Namespace;
use crate::codec::ObjectRef;
use crate::model::SegmentId;
use crate::object::Block;

/// Bounds how long a block of a dropped object can hold memory.
const BLOCK_CACHE_TTL: Duration = Duration::from_secs(30 * 60);

/// The share of the cache's bytes that block indexes may hold, as a divisor.
const INDEX_SHARE: u64 = 8;

/// The share of the index budget one index may hold, as a divisor: a larger
/// one is not kept, so that a single object's cannot push out the rest.
const INDEX_ENTRY_SHARE: u64 = 16;

/// What an entry costs besides its bytes: its key and the cache's records.
const INDEX_ENTRY_OVERHEAD: usize = 160;

/// Shared by every database of a process; clones share entries.
#[derive(Clone)]
pub(crate) struct BlockCache {
    blocks: Option<moka::sync::Cache<BlockKey, Block>>,
    used: Arc<CacheGauge>,
    /// Encoded block indexes by object, each its own copy, so that it holds
    /// exactly its bytes and not the larger buffer a read of it came from.
    indexes: Option<moka::sync::Cache<IndexKey, Bytes>>,
    index_used: Arc<CacheGauge>,
    /// The largest index worth keeping, in bytes.
    index_entry_max: usize,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct IndexKey {
    database: u64,
    namespace: Namespace,
    segment: SegmentId,
    object: ObjectRef,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct BlockKey {
    /// Shards of a process reuse segment and object IDs.
    database: u64,
    namespace: Namespace,
    segment: SegmentId,
    object: ObjectRef,
    block: u32,
}

/// Identifies a database within the process's [`BlockCache`].
pub(crate) fn next_database_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

impl BlockCache {
    /// A cache holding up to `capacity_bytes` of blocks and indexes; zero
    /// disables it.
    pub(crate) fn new(capacity_bytes: u64) -> Self {
        let index_bytes = capacity_bytes / INDEX_SHARE;
        let block_bytes = capacity_bytes - index_bytes;
        Self {
            blocks: (block_bytes > 0).then(|| {
                moka::sync::Cache::builder()
                    .max_capacity(block_bytes)
                    .time_to_live(BLOCK_CACHE_TTL)
                    .weigher(|_, block: &Block| {
                        let bytes = block.resident_len().unwrap_or(block.encoded_len());
                        u32::try_from(bytes + 128).unwrap_or(u32::MAX)
                    })
                    .build()
            }),
            used: Arc::new(CacheGauge::new("logs_blocks")),
            indexes: (index_bytes > 0).then(|| {
                moka::sync::Cache::builder()
                    .max_capacity(index_bytes)
                    .time_to_live(BLOCK_CACHE_TTL)
                    .weigher(|_, index: &Bytes| {
                        u32::try_from(index.len() + INDEX_ENTRY_OVERHEAD).unwrap_or(u32::MAX)
                    })
                    .build()
            }),
            index_used: Arc::new(CacheGauge::new("logs_block_indexes")),
            index_entry_max: usize::try_from(index_bytes / INDEX_ENTRY_SHARE).unwrap_or(usize::MAX),
        }
    }

    /// The stored index of `object`, if cached. Objects are immutable and an
    /// ID never names two of a segment, so an entry can only go unused, never
    /// stale.
    pub(crate) fn get_index(
        &self,
        database: u64,
        namespace: &Namespace,
        segment: SegmentId,
        object: ObjectRef,
    ) -> Option<Bytes> {
        let cache = self.indexes.as_ref()?;
        let key = IndexKey {
            database,
            namespace: namespace.clone(),
            segment,
            object,
        };
        let found = cache.get(&key);
        ::metrics::counter!(
            "logs_block_index_cache_total",
            "result" => if found.is_some() { "hit" } else { "miss" }
        )
        .increment(1);
        found
    }

    /// Caches `index`, the stored index of `object`, as a copy of exactly its
    /// bytes. An object without one is not cached, as one may be written for
    /// it later; nor an index too large to be worth the room it takes.
    pub(crate) fn insert_index(
        &self,
        database: u64,
        namespace: &Namespace,
        segment: SegmentId,
        object: ObjectRef,
        index: &[u8],
    ) {
        let Some(cache) = &self.indexes else {
            return;
        };
        if index.len() > self.index_entry_max {
            return;
        }
        cache.insert(
            IndexKey {
                database,
                namespace: namespace.clone(),
                segment,
                object,
            },
            Bytes::copy_from_slice(index),
        );
        self.index_used.set(cache.weighted_size());
    }

    /// Forgets every cached index, as a store without any would be.
    #[cfg(test)]
    pub(crate) fn clear_indexes(&self) {
        if let Some(cache) = &self.indexes {
            cache.invalidate_all();
            cache.run_pending_tasks();
            self.index_used.set(cache.weighted_size());
        }
    }

    /// Bytes the cached indexes weigh, for tests.
    #[cfg(test)]
    pub(crate) fn index_weight(&self) -> u64 {
        self.indexes.as_ref().map_or(0, |cache| {
            cache.run_pending_tasks();
            cache.weighted_size()
        })
    }

    /// Blocks `range` of `object`, when all are cached with their lines or
    /// lines are not needed.
    pub(crate) fn get(
        &self,
        database: u64,
        namespace: &Namespace,
        segment: SegmentId,
        object: ObjectRef,
        range: Range<u32>,
        lines: bool,
    ) -> Option<Vec<Block>> {
        let cache = self.blocks.as_ref()?;
        let mut key = BlockKey {
            database,
            namespace: namespace.clone(),
            segment,
            object,
            block: range.start,
        };
        let mut blocks = Vec::with_capacity(range.len());
        for block in range {
            key.block = block;
            let found = cache.get(&key)?;
            if lines && found.lines.is_none() {
                return None;
            }
            blocks.push(found);
        }
        Some(blocks)
    }

    /// Caches `blocks`, the blocks of `object` from `first`, keeping cached
    /// blocks that hold lines over ones read without.
    pub(crate) fn insert(
        &self,
        database: u64,
        namespace: &Namespace,
        segment: SegmentId,
        object: ObjectRef,
        first: u32,
        blocks: &[Block],
    ) {
        let Some(cache) = &self.blocks else {
            return;
        };
        let mut key = BlockKey {
            database,
            namespace: namespace.clone(),
            segment,
            object,
            block: first,
        };
        for (block, index) in blocks.iter().zip(first..) {
            key.block = index;
            if block.lines.is_none() && cache.get(&key).is_some_and(|cached| cached.lines.is_some())
            {
                continue;
            }
            cache.insert(key.clone(), block.clone());
        }
        self.used.set(cache.weighted_size());
    }
}
