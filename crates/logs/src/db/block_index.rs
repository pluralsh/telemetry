// Copyright 2026 Plural, Inc.
//
// SPDX-License-Identifier: AGPL-3.0-only

//! Backfill of the block indexes of objects written before they existed.
//!
//! Objects written since carry their [`BlockIndex`] from the write that made
//! them or the merge, so what this finds are the objects of older segments,
//! each indexed once from the headers of its blocks. Reads use an object's
//! index when it has one and read its long runs whole when it has none, so
//! the pass changes no result, only how much a limit-bound read fetches.

use std::cmp::Reverse;

use common::storage::ReadHints;

use super::*;
use crate::codec::{
    KEY_SCOPE, block_index_key, block_index_prefix, decode_block_index_key, decode_directory_key,
    decode_object, directory_key, directory_prefix, encode_block_bounds,
};
use crate::object::{Block, ReadNeeds, block_index_of, read_blocks};

/// Objects indexed per pass, which bounds a pass while a backlog is worked
/// off, newest segment first.
const OBJECTS_PER_PASS: usize = 64;
/// Index records per storage write.
const INDEX_WRITE_BATCH: usize = 64;

impl LogDb {
    /// Indexes the objects of segments that have long runs and no block
    /// index. Returns the objects indexed.
    pub async fn index_blocks(&self) -> Result<usize> {
        let (Some(writer), Some(slate)) = (self.writer.clone(), self.storage.slate_read()) else {
            return Ok(0);
        };
        let mut segments = Vec::new();
        for (prefix, _) in slate.segment_sizes() {
            let Ok((namespace, segment, _)) = KEY_SCOPE.parse(&prefix) else {
                continue;
            };
            segments.push((namespace, segment));
        }
        // Newest first, so that a backlog is worked off from the data
        // queries read most.
        segments.sort_by_key(|(_, segment)| Reverse(segment.start_ns + segment.width_ns));
        segments.dedup();
        {
            let live = segments.iter().collect::<HashSet<_>>();
            self.block_indexed
                .lock()
                .expect("block index cache poisoned")
                .retain(|key| live.contains(key));
        }
        let mut indexed = 0;
        for (namespace, segment) in segments {
            if indexed >= OBJECTS_PER_PASS {
                break;
            }
            let done = self
                .block_indexed
                .lock()
                .expect("block index cache poisoned")
                .contains(&(namespace.clone(), segment));
            if done {
                continue;
            }
            match self
                .index_segment_blocks(
                    writer.as_ref(),
                    &namespace,
                    segment,
                    OBJECTS_PER_PASS - indexed,
                )
                .await
            {
                Ok(count) => indexed += count,
                Err(error) => {
                    tracing::warn!(%namespace, %segment, %error, "Logs block index backfill failed");
                    ::metrics::counter!("logs_block_index_errors_total").increment(1);
                }
            }
        }
        Ok(indexed)
    }

    /// Indexes up to `limit` objects of `segment` that need it, and marks the
    /// segment done once none is left.
    async fn index_segment_blocks(
        &self,
        writer: &dyn Storage,
        namespace: &Namespace,
        segment: SegmentId,
        limit: usize,
    ) -> Result<usize> {
        let mut indexed_objects = HashSet::new();
        let mut records = self
            .storage
            .scan_prefix_iter(
                block_index_prefix(namespace, segment),
                BytesRange::unbounded(),
                None,
            )
            .await?;
        while let Some(record) = records.next().await? {
            indexed_objects.insert(decode_block_index_key(&record.key)?);
        }
        let mut needed = Vec::new();
        let mut records = self
            .storage
            .scan_prefix_iter(
                directory_prefix(namespace, segment),
                BytesRange::unbounded(),
                None,
            )
            .await?;
        while let Some(record) = records.next().await? {
            let object = decode_directory_key(&record.key)?;
            if indexed_objects.contains(&object) {
                continue;
            }
            needed.push((object, decode_object(&record.value)?));
        }
        let remaining = needed.len().saturating_sub(limit);
        let mut ops = Vec::new();
        let mut indexed = 0;
        for (object, stored) in needed.into_iter().take(limit) {
            let blocks = read_blocks(
                self.storage.as_ref(),
                namespace,
                segment,
                object,
                0..stored.blocks(),
                ReadNeeds { lines: false },
                ReadHints::default(),
            )
            .await?;
            let bounds = blocks
                .iter()
                .map(Block::bound)
                .collect::<Result<Vec<_>>>()?;
            let index = block_index_of(&stored, &bounds)?;
            // A merge may have replaced the object since it was listed;
            // its records are gone or going, so an index would only linger.
            if self
                .storage
                .get(directory_key(namespace, segment, object))
                .await?
                .is_none()
            {
                continue;
            }
            let ttl = match stored.expires_at_unix_ms {
                Some(expires) => Ttl::ExpireAt(i64::try_from(expires).unwrap_or(i64::MAX)),
                None => Ttl::NoExpiry,
            };
            ops.push(RecordOp::put_with_ttl(
                block_index_key(namespace, segment, object),
                encode_block_bounds(&index)?,
                ttl,
            ));
            indexed += 1;
            if ops.len() == INDEX_WRITE_BATCH {
                writer.apply(std::mem::take(&mut ops)).await?;
            }
        }
        if !ops.is_empty() {
            writer.apply(ops).await?;
        }
        ::metrics::counter!("logs_block_indexes_backfilled_total").increment(indexed as u64);
        if remaining == 0 {
            self.block_indexed
                .lock()
                .expect("block index cache poisoned")
                .insert((namespace.clone(), segment));
        }
        Ok(indexed)
    }
}
