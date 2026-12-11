// Copyright 2026 Plural, Inc.
//
// SPDX-License-Identifier: AGPL-3.0-only

use bytes::{BufMut, Bytes, BytesMut};
use common::serde::ensure_consumed;
use common::serde::scope::{KeyScope, ScopedSegmentExtractor};
use common::serde::varint::{var_u32, var_u64};

use crate::Namespace;
use crate::error::{Error, Result};
use crate::model::{Label, Labels, SegmentId, StreamFingerprint, StreamId};

pub(crate) const KEY_VERSION: u8 = 6;
pub(crate) const SUBSYSTEM: u8 = common::serde::subsystem::LOG;
pub(crate) const KEY_SCOPE: KeyScope = KeyScope::new(SUBSYSTEM, KEY_VERSION);
/// Persisted by SlateDB; renaming it makes existing databases unopenable.
pub(crate) const SEGMENT_EXTRACTOR_NAME: &str = "logs-log/v6";
pub(crate) const SEGMENT_EXTRACTOR: ScopedSegmentExtractor =
    ScopedSegmentExtractor::new(SEGMENT_EXTRACTOR_NAME, KEY_SCOPE);
/// Leading byte of run and object-directory values.
const OBJECT_FORMAT: u8 = 1;
const HAS_EXPIRY: u8 = 1;
/// Leading byte of forward-label values.
const LABELS_FORMAT: u8 = 1;
/// Leading byte of block-index values.
const BLOCK_INDEX_FORMAT: u8 = 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum RecordType {
    NextStreamId = 1,
    StreamDictionary = 2,
    ForwardLabels = 3,
    LabelPostings = 4,
    Run = 5,
    ObjectBlock = 6,
    NextObjectId = 7,
    SearchFieldStats = 8,
    SearchTermStats = 9,
    SearchTermDirectory = 10,
    SearchPostingBlock = 11,
    ObjectTombstone = 12,
    /// Discovery records of a whole rollup period; see [`rollup_prefix`].
    Rollup = 13,
    ObjectDirectory = 14,
    /// Per-stream row counts of a settled segment; see [`summary_key`].
    Summary = 15,
    /// Present when some of a segment's rows are not in its search index.
    SearchUnindexed = 16,
    /// Per-block time bounds of an object's long runs; see [`block_index_key`].
    BlockIndex = 17,
}

/// Records under the [`RecordType::Summary`] prefix.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
enum SummaryRecord {
    Segment = 0,
    Stream = 1,
}

/// Leading byte of summary values.
const SUMMARY_FORMAT: u8 = 1;
/// Segment and period summaries whose stream summaries count rows per
/// `detected_level`.
const LEVELS_SUMMARY_FORMAT: u8 = 2;
/// Stream summary flag: the stream's rows were not summarized, so reads
/// list its runs.
const UNSUMMARIZED: u8 = 1;
/// Stream summary flag: each bucket is split by `detected_level`.
const LEVEL_BUCKETS: u8 = 2;

/// Records under [`rollup_prefix`]. The period's discovery catalog shares
/// the prefix and starts with `CATALOG_RECORD_TYPE`, which none of these use.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
enum RollupRecord {
    NextStreamId = 1,
    StreamDictionary = 2,
    ForwardLabels = 3,
    LabelPostings = 4,
    /// [`PeriodSummary`] and stream summaries keyed by period stream ID.
    Summary = 5,
}

/// One stored object: the blocks written together by a flush or a merge.
/// IDs are allocated per segment in write order. A merge reuses its first
/// input's ID one level higher, so `(id, level)` never names two objects.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct ObjectRef {
    pub id: u64,
    pub level: u8,
}

/// A written (level-0) object holding some of a stream's rows. Full-text
/// postings address rows by `(stream, leaf object, row in leaf)` and keep
/// doing so after merges.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Leaf {
    pub object_id: u64,
    pub rows: u32,
}

/// One stream's contiguous blocks inside one object, read by queries.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct StoredRun {
    pub level: u8,
    pub expires_at_unix_ms: Option<u64>,
    pub min_timestamp_ns: i64,
    pub max_timestamp_ns: i64,
    pub rows: u32,
    /// Encoded size of the run's blocks.
    pub bytes: u32,
    /// Total length of the run's log lines.
    pub line_bytes: u64,
    /// See [`ObjectRun::duplicate_free`].
    pub duplicate_free: bool,
    /// See [`ObjectRun::error_metadata`].
    pub error_metadata: bool,
    pub first_block: u32,
    pub blocks: u32,
}

impl StoredRun {
    pub(crate) fn is_expired_at(&self, unix_ms: u64) -> bool {
        is_expired(self.expires_at_unix_ms, unix_ms)
    }
}

/// A run as listed in its object's directory. Runs are ordered by stream ID
/// and their blocks follow each other, so a run's first block is the sum of
/// its predecessors' block counts.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ObjectRun {
    pub stream_id: StreamId,
    pub min_timestamp_ns: i64,
    pub max_timestamp_ns: i64,
    pub rows: u32,
    pub bytes: u32,
    pub line_bytes: u64,
    /// No two of the run's rows share a timestamp, line and structured
    /// metadata, the rows queries deduplicate. False when that is unknown.
    pub duplicate_free: bool,
    /// Some row carries `__error__` structured metadata, which fails metric
    /// queries that keep it.
    pub error_metadata: bool,
    pub blocks: u32,
    /// The leaves whose rows the run concatenates, in order. Empty in a
    /// level-0 object, whose runs are their own single leaf.
    pub leaves: Vec<Leaf>,
}

/// Rows by [`crate::level::code`]: slot 0 holds rows without a level, slot `i`
/// those of level `i`.
pub(crate) const LEVEL_SLOTS: usize = crate::level::LEVELS.len() + 1;

/// The block's rows are in nondecreasing timestamp order.
pub(crate) const BLOCK_SORTED: u8 = 1;
/// Some row has `__error__` structured metadata.
pub(crate) const BLOCK_ERROR: u8 = 2;
/// No row has structured metadata other than `detected_level`.
pub(crate) const BLOCK_PLAIN: u8 = 4;
/// Every row's level has a code, and `levels` counts them.
pub(crate) const BLOCK_LEVELS: u8 = 8;
const BLOCK_FLAGS: u8 = BLOCK_SORTED | BLOCK_ERROR | BLOCK_PLAIN | BLOCK_LEVELS;

/// What can be said of a block without reading it: the time range of its rows,
/// their count, the total length of their lines, a few properties of the
/// rows, and how many have each `detected_level`. Written when the block is
/// encoded, so no read of the block is needed for it.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct BlockBound {
    pub min_timestamp_ns: i64,
    pub max_timestamp_ns: i64,
    pub rows: u32,
    pub line_bytes: u32,
    /// `BLOCK_*` bits.
    pub flags: u8,
    /// Rows by level; all zero unless `flags` has [`BLOCK_LEVELS`].
    pub levels: [u32; LEVEL_SLOTS],
    /// The total length of the lines of the rows of each level, likewise.
    pub level_bytes: [u32; LEVEL_SLOTS],
}

impl BlockBound {
    #[cfg(test)]
    pub(crate) fn sorted(&self) -> bool {
        self.flags & BLOCK_SORTED != 0
    }

    #[cfg(test)]
    pub(crate) fn error_metadata(&self) -> bool {
        self.flags & BLOCK_ERROR != 0
    }

    /// Whether no row has structured metadata but `detected_level`.
    #[cfg(test)]
    pub(crate) fn plain(&self) -> bool {
        self.flags & BLOCK_PLAIN != 0
    }

    pub(crate) fn levels_counted(&self) -> bool {
        self.flags & BLOCK_LEVELS != 0
    }
}

/// The [`BlockBound`]s of every block of every run of one object, by stream.
/// A run's min and max timestamps span every block, so a read that follows
/// rows in time order, or counts them in windows, cannot tell from them which
/// blocks it needs; these can, without reading the blocks.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct BlockIndex {
    /// Ordered by strictly increasing stream ID.
    pub runs: Vec<(StreamId, Vec<BlockBound>)>,
}

impl BlockIndex {
    /// The bounds of `stream_id`'s blocks, in block order.
    pub(crate) fn run(&self, stream_id: StreamId) -> Option<&[BlockBound]> {
        self.runs
            .binary_search_by_key(&stream_id, |(id, _)| *id)
            .ok()
            .map(|index| self.runs[index].1.as_slice())
    }
}

/// Directory of one object, read by compaction and by full-text queries
/// that must map postings onto merged objects.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StoredObject {
    pub expires_at_unix_ms: Option<u64>,
    pub written_at_unix_ms: u64,
    /// Count of consecutive level-0 IDs the object covers from its own.
    pub span: u64,
    pub runs: Vec<ObjectRun>,
}

impl StoredObject {
    pub(crate) fn is_expired_at(&self, unix_ms: u64) -> bool {
        is_expired(self.expires_at_unix_ms, unix_ms)
    }

    pub(crate) fn rows(&self) -> u64 {
        self.runs.iter().map(|run| u64::from(run.rows)).sum()
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.runs.iter().map(|run| u64::from(run.bytes)).sum()
    }

    pub(crate) fn blocks(&self) -> u32 {
        self.runs
            .iter()
            .fold(0u32, |sum, run| sum.saturating_add(run.blocks))
    }

    /// The leaves of `run` in an object with ID `object_id`.
    pub(crate) fn leaves_of(run: &ObjectRun, object_id: u64) -> Vec<Leaf> {
        if run.leaves.is_empty() {
            vec![Leaf {
                object_id,
                rows: run.rows,
            }]
        } else {
            run.leaves.clone()
        }
    }

    /// The query-side record of every run, with its first block.
    pub(crate) fn stored_runs(&self, level: u8) -> Vec<(StreamId, StoredRun)> {
        let mut first_block = 0u32;
        self.runs
            .iter()
            .map(|run| {
                let stored = StoredRun {
                    level,
                    expires_at_unix_ms: self.expires_at_unix_ms,
                    min_timestamp_ns: run.min_timestamp_ns,
                    max_timestamp_ns: run.max_timestamp_ns,
                    rows: run.rows,
                    bytes: run.bytes,
                    line_bytes: run.line_bytes,
                    duplicate_free: run.duplicate_free,
                    error_metadata: run.error_metadata,
                    first_block,
                    blocks: run.blocks,
                };
                first_block = first_block.saturating_add(run.blocks);
                (run.stream_id, stored)
            })
            .collect()
    }
}

fn is_expired(expires_at_unix_ms: Option<u64>, unix_ms: u64) -> bool {
    expires_at_unix_ms.is_some_and(|expires_at| unix_ms >= expires_at)
}

/// The `[start_ms, end_ms)` span of the SlateDB segment with this prefix;
/// `None` for unbounded segments and foreign prefixes. A rollup marker spans
/// its rollup segment.
pub(crate) fn segment_span(prefix: &[u8]) -> Option<(i64, i64)> {
    let (_, segment, _) = KEY_SCOPE.parse(prefix).ok()?;
    let segment = common::storage::rollup::data_segment(segment);
    let end_ns = segment.end_ns()?;
    Some((
        segment.start_ns.div_euclid(1_000_000),
        end_ns.div_euclid(1_000_000) + i64::from(end_ns.rem_euclid(1_000_000) != 0),
    ))
}

pub(crate) fn segment_for(timestamp_ns: i64, segment_ns: i64) -> SegmentId {
    SegmentId::containing(timestamp_ns, segment_ns)
}

/// Namespace and time-segment prefix shared by stream records and the
/// partition-level discovery catalog.
pub(crate) fn segment_prefix(namespace: &Namespace, segment: SegmentId) -> Bytes {
    let mut bytes = BytesMut::new();
    KEY_SCOPE.write(&mut bytes, namespace, segment);
    bytes.freeze()
}

/// Discovery records summarising every segment of the rollup period starting
/// at `period`. They live in the scope of the period's first segment, so the
/// segment extractor routes them like any other record, and use period-local
/// stream IDs unrelated to that segment's.
pub(crate) fn rollup_prefix(namespace: &Namespace, period: SegmentId) -> Bytes {
    record_prefix(namespace, period, RecordType::Rollup).freeze()
}

fn rollup_record_prefix(
    namespace: &Namespace,
    period: SegmentId,
    record: RollupRecord,
) -> BytesMut {
    let mut bytes = record_prefix(namespace, period, RecordType::Rollup);
    bytes.put_u8(record as u8);
    bytes
}

pub(crate) fn rollup_next_stream_id_key(namespace: &Namespace, period: SegmentId) -> Bytes {
    rollup_record_prefix(namespace, period, RollupRecord::NextStreamId).freeze()
}

pub(crate) fn rollup_dictionary_key(
    namespace: &Namespace,
    period: SegmentId,
    fingerprint: StreamFingerprint,
) -> Bytes {
    let mut bytes = rollup_record_prefix(namespace, period, RollupRecord::StreamDictionary);
    bytes.extend_from_slice(&fingerprint);
    bytes.freeze()
}

pub(crate) fn rollup_dictionary_prefix(namespace: &Namespace, period: SegmentId) -> Bytes {
    rollup_record_prefix(namespace, period, RollupRecord::StreamDictionary).freeze()
}

pub(crate) fn rollup_forward_key(
    namespace: &Namespace,
    period: SegmentId,
    stream_id: StreamId,
) -> Bytes {
    let mut bytes = rollup_record_prefix(namespace, period, RollupRecord::ForwardLabels);
    bytes.put_u32(stream_id);
    bytes.freeze()
}

pub(crate) fn rollup_forward_prefix(namespace: &Namespace, period: SegmentId) -> Bytes {
    rollup_record_prefix(namespace, period, RollupRecord::ForwardLabels).freeze()
}

/// Stream ID of a key under [`rollup_forward_prefix`] of length `prefix_len`.
pub(crate) fn decode_rollup_forward_key(bytes: &[u8], prefix_len: usize) -> Result<StreamId> {
    bytes
        .get(prefix_len..)
        .and_then(|suffix| <[u8; 4]>::try_from(suffix).ok())
        .map(u32::from_be_bytes)
        .ok_or_else(|| Error::Corrupt("invalid rollup forward-label key".to_owned()))
}

pub(crate) fn rollup_posting_key(namespace: &Namespace, period: SegmentId, label: &Label) -> Bytes {
    let mut bytes = rollup_record_prefix(namespace, period, RollupRecord::LabelPostings);
    common::serde::terminated_bytes::serialize(label.name.as_bytes(), &mut bytes);
    bytes.extend_from_slice(label.value.as_bytes());
    bytes.freeze()
}

pub(crate) fn next_stream_id_key(namespace: &Namespace, segment: SegmentId) -> Bytes {
    record_prefix(namespace, segment, RecordType::NextStreamId).freeze()
}

pub(crate) fn next_object_id_key(namespace: &Namespace, segment: SegmentId) -> Bytes {
    record_prefix(namespace, segment, RecordType::NextObjectId).freeze()
}

pub(crate) fn dictionary_key(
    namespace: &Namespace,
    segment: SegmentId,
    fingerprint: StreamFingerprint,
) -> Bytes {
    let mut bytes = record_prefix(namespace, segment, RecordType::StreamDictionary);
    bytes.extend_from_slice(&fingerprint);
    bytes.freeze()
}

pub(crate) fn dictionary_prefix(namespace: &Namespace, segment: SegmentId) -> Bytes {
    record_prefix(namespace, segment, RecordType::StreamDictionary).freeze()
}

/// Fingerprint of a key under a stream-dictionary prefix of length
/// `prefix_len`, segment or rollup.
pub(crate) fn decode_dictionary_key(bytes: &[u8], prefix_len: usize) -> Result<StreamFingerprint> {
    bytes
        .get(prefix_len..)
        .and_then(|suffix| StreamFingerprint::try_from(suffix).ok())
        .ok_or_else(|| Error::Corrupt("invalid stream dictionary key".to_owned()))
}

pub(crate) fn forward_key(namespace: &Namespace, segment: SegmentId, stream_id: StreamId) -> Bytes {
    let mut bytes = record_prefix(namespace, segment, RecordType::ForwardLabels);
    bytes.put_u32(stream_id);
    bytes.freeze()
}

pub(crate) fn forward_prefix(namespace: &Namespace, segment: SegmentId) -> Bytes {
    record_prefix(namespace, segment, RecordType::ForwardLabels).freeze()
}

pub(crate) fn decode_forward_key(bytes: &[u8]) -> Result<StreamId> {
    let (_, _, record_type, offset) = parse_record_prefix(bytes)?;
    if record_type != RecordType::ForwardLabels || bytes.len() != offset + 4 {
        return Err(Error::Corrupt("invalid forward-label key".to_owned()));
    }
    Ok(u32::from_be_bytes(
        bytes[offset..offset + 4].try_into().unwrap(),
    ))
}

pub(crate) fn posting_key(namespace: &Namespace, segment: SegmentId, label: &Label) -> Bytes {
    let mut bytes = record_prefix(namespace, segment, RecordType::LabelPostings);
    common::serde::terminated_bytes::serialize(label.name.as_bytes(), &mut bytes);
    bytes.extend_from_slice(label.value.as_bytes());
    bytes.freeze()
}

/// Prefix of every [`posting_key`] of label `name`, each followed by its value.
pub(crate) fn posting_name_prefix(namespace: &Namespace, segment: SegmentId, name: &str) -> Bytes {
    let mut bytes = record_prefix(namespace, segment, RecordType::LabelPostings);
    common::serde::terminated_bytes::serialize(name.as_bytes(), &mut bytes);
    bytes.freeze()
}

pub(crate) fn field_stats_key(namespace: &Namespace, segment: SegmentId) -> Bytes {
    record_prefix(namespace, segment, RecordType::SearchFieldStats).freeze()
}

/// Term statistics, which flushes no longer write; older segments hold them.
#[cfg(test)]
pub(crate) fn term_stats_key(namespace: &Namespace, segment: SegmentId, term: &str) -> Bytes {
    let mut bytes = record_prefix(namespace, segment, RecordType::SearchTermStats);
    common::serde::terminated_bytes::serialize(term.as_bytes(), &mut bytes);
    bytes.freeze()
}

pub(crate) fn unindexed_key(namespace: &Namespace, segment: SegmentId) -> Bytes {
    record_prefix(namespace, segment, RecordType::SearchUnindexed).freeze()
}

/// One directory fragment of `term`, keyed by its first block's ID.
pub(crate) fn term_directory_key(
    namespace: &Namespace,
    segment: SegmentId,
    term: &str,
    first_block: u64,
) -> Bytes {
    let mut bytes = term_directory_prefix_buf(namespace, segment, term);
    bytes.put_u64(first_block);
    bytes.freeze()
}

/// Every directory fragment of `term`, in block order.
pub(crate) fn term_directory_prefix(
    namespace: &Namespace,
    segment: SegmentId,
    term: &str,
) -> Bytes {
    term_directory_prefix_buf(namespace, segment, term).freeze()
}

fn term_directory_prefix_buf(namespace: &Namespace, segment: SegmentId, term: &str) -> BytesMut {
    let mut bytes = record_prefix(namespace, segment, RecordType::SearchTermDirectory);
    common::serde::terminated_bytes::serialize(term.as_bytes(), &mut bytes);
    bytes
}

pub(crate) fn term_posting_block_key(
    namespace: &Namespace,
    segment: SegmentId,
    term: &str,
    block: u64,
) -> Bytes {
    let mut bytes = record_prefix(namespace, segment, RecordType::SearchPostingBlock);
    common::serde::terminated_bytes::serialize(term.as_bytes(), &mut bytes);
    bytes.put_u64(block);
    bytes.freeze()
}

/// The run of `stream_id` in object `object_id`. A merged object reuses its
/// first input's ID, so its runs replace that input's runs in place.
pub(crate) fn run_key(
    namespace: &Namespace,
    segment: SegmentId,
    stream_id: StreamId,
    object_id: u64,
) -> Bytes {
    let mut bytes = record_prefix(namespace, segment, RecordType::Run);
    bytes.put_u32(stream_id);
    bytes.put_u64(object_id);
    bytes.freeze()
}

/// Runs of every stream in a segment.
pub(crate) fn segment_run_prefix(namespace: &Namespace, segment: SegmentId) -> Bytes {
    record_prefix(namespace, segment, RecordType::Run).freeze()
}

pub(crate) fn stream_run_prefix(
    namespace: &Namespace,
    segment: SegmentId,
    stream_id: StreamId,
) -> Bytes {
    let mut prefix = record_prefix(namespace, segment, RecordType::Run);
    prefix.put_u32(stream_id);
    prefix.freeze()
}

/// `(stream ID, object ID)` of a run key.
pub(crate) fn decode_run_key(bytes: &[u8]) -> Result<(StreamId, u64)> {
    let (_, _, record_type, offset) = parse_record_prefix(bytes)?;
    if record_type != RecordType::Run || bytes.len() != offset + 12 {
        return Err(Error::Corrupt("invalid run key".to_owned()));
    }
    Ok((
        u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()),
        u64::from_be_bytes(bytes[offset + 4..offset + 12].try_into().unwrap()),
    ))
}

fn object_key(
    namespace: &Namespace,
    segment: SegmentId,
    record_type: RecordType,
    object: ObjectRef,
) -> BytesMut {
    let mut bytes = record_prefix(namespace, segment, record_type);
    bytes.put_u64(object.id);
    bytes.put_u8(object.level);
    bytes
}

fn decode_object_key(bytes: &[u8], expected: RecordType) -> Result<ObjectRef> {
    let (_, _, record_type, offset) = parse_record_prefix(bytes)?;
    if record_type != expected || bytes.len() != offset + 9 {
        return Err(Error::Corrupt(format!("invalid {expected:?} key")));
    }
    Ok(ObjectRef {
        id: u64::from_be_bytes(bytes[offset..offset + 8].try_into().unwrap()),
        level: bytes[offset + 8],
    })
}

/// The two values a block is stored as. Every meta value of an object sorts
/// before its line values, so a read that needs no lines scans one compact
/// key range.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum BlockGroup {
    /// Timestamps, line lengths and structured metadata.
    Meta = 0,
    Lines = 1,
}

impl BlockGroup {
    pub(crate) const ALL: [Self; 2] = [Self::Meta, Self::Lines];
}

/// One group of an object's blocks, ordered by index.
pub(crate) fn object_blocks_prefix(
    namespace: &Namespace,
    segment: SegmentId,
    object: ObjectRef,
    group: BlockGroup,
) -> Bytes {
    let mut bytes = object_key(namespace, segment, RecordType::ObjectBlock, object);
    bytes.put_u8(group as u8);
    bytes.freeze()
}

pub(crate) fn block_key(
    namespace: &Namespace,
    segment: SegmentId,
    object: ObjectRef,
    group: BlockGroup,
    block: u32,
) -> Bytes {
    let mut bytes = object_key(namespace, segment, RecordType::ObjectBlock, object);
    bytes.put_u8(group as u8);
    bytes.put_u32(block);
    bytes.freeze()
}

/// Block index of a key under an [`object_blocks_prefix`] of `prefix_len`.
pub(crate) fn decode_block_index(bytes: &[u8], prefix_len: usize) -> Result<u32> {
    bytes
        .get(prefix_len..)
        .and_then(|suffix| <[u8; 4]>::try_from(suffix).ok())
        .map(u32::from_be_bytes)
        .ok_or_else(|| Error::Corrupt("invalid object block key".to_owned()))
}

pub(crate) fn directory_key(namespace: &Namespace, segment: SegmentId, object: ObjectRef) -> Bytes {
    object_key(namespace, segment, RecordType::ObjectDirectory, object).freeze()
}

pub(crate) fn directory_prefix(namespace: &Namespace, segment: SegmentId) -> Bytes {
    record_prefix(namespace, segment, RecordType::ObjectDirectory).freeze()
}

pub(crate) fn decode_directory_key(bytes: &[u8]) -> Result<ObjectRef> {
    decode_object_key(bytes, RecordType::ObjectDirectory)
}

/// Marks a replaced object for deletion once in-flight readers are done.
pub(crate) fn tombstone_key(namespace: &Namespace, segment: SegmentId, object: ObjectRef) -> Bytes {
    object_key(namespace, segment, RecordType::ObjectTombstone, object).freeze()
}

pub(crate) fn tombstone_prefix(namespace: &Namespace, segment: SegmentId) -> Bytes {
    record_prefix(namespace, segment, RecordType::ObjectTombstone).freeze()
}

pub(crate) fn decode_tombstone_key(bytes: &[u8]) -> Result<ObjectRef> {
    decode_object_key(bytes, RecordType::ObjectTombstone)
}

/// Key of an object's [`BlockIndex`], which exists only for objects written
/// after it was introduced, or backfilled; an object without one is read by
/// whole runs.
pub(crate) fn block_index_key(
    namespace: &Namespace,
    segment: SegmentId,
    object: ObjectRef,
) -> Bytes {
    object_key(namespace, segment, RecordType::BlockIndex, object).freeze()
}

pub(crate) fn block_index_prefix(namespace: &Namespace, segment: SegmentId) -> Bytes {
    record_prefix(namespace, segment, RecordType::BlockIndex).freeze()
}

pub(crate) fn decode_block_index_key(bytes: &[u8]) -> Result<ObjectRef> {
    decode_object_key(bytes, RecordType::BlockIndex)
}

/// Tombstone value: the deletion deadline and the object's block count.
pub(crate) fn encode_tombstone(deadline_unix_ms: u64, blocks: u32) -> Bytes {
    let mut bytes = BytesMut::with_capacity(12);
    bytes.put_u64(deadline_unix_ms);
    bytes.put_u32(blocks);
    bytes.freeze()
}

pub(crate) fn decode_tombstone(bytes: &[u8]) -> Result<(u64, u32)> {
    let bytes: &[u8; 12] = bytes
        .try_into()
        .map_err(|_| Error::Corrupt("tombstone must contain twelve bytes".to_owned()))?;
    Ok((
        u64::from_be_bytes(bytes[..8].try_into().unwrap()),
        u32::from_be_bytes(bytes[8..].try_into().unwrap()),
    ))
}

pub(crate) fn encode_stream_id(value: StreamId) -> Bytes {
    Bytes::copy_from_slice(&value.to_be_bytes())
}

pub(crate) fn decode_stream_id(bytes: &[u8]) -> Result<StreamId> {
    bytes
        .try_into()
        .map(u32::from_be_bytes)
        .map_err(|_| Error::Corrupt("stream id must contain four bytes".to_owned()))
}

pub(crate) fn encode_object_id(value: u64) -> Bytes {
    Bytes::copy_from_slice(&value.to_be_bytes())
}

pub(crate) fn decode_object_id(bytes: &[u8]) -> Result<u64> {
    bytes
        .try_into()
        .map(u64::from_be_bytes)
        .map_err(|_| Error::Corrupt("object id must contain eight bytes".to_owned()))
}

pub(crate) fn encode_labels(labels: &Labels) -> Result<Bytes> {
    let mut bytes = BytesMut::new();
    bytes.put_u8(LABELS_FORMAT);
    var_u32::serialize(value_len(labels.iter().count())?, &mut bytes);
    for label in labels.iter() {
        put_str(&label.name, &mut bytes)?;
        put_str(&label.value, &mut bytes)?;
    }
    Ok(bytes.freeze())
}

pub(crate) fn decode_labels(bytes: &[u8]) -> Result<Labels> {
    if bytes.first() != Some(&LABELS_FORMAT) {
        return Err(Error::Corrupt("unknown forward-label format".to_owned()));
    }
    let mut buf = &bytes[1..];
    let count = var_u32::deserialize(&mut buf)? as usize;
    let mut labels = Vec::with_capacity(count.min(buf.len() / 2));
    for _ in 0..count {
        let name = read_str(&mut buf)?;
        let value = read_str(&mut buf)?;
        labels.push(Label { name, value });
    }
    ensure_consumed(buf, "forward labels")?;
    Labels::new(labels)
}

pub(crate) fn encode_run(run: &StoredRun) -> Result<Bytes> {
    let mut bytes = BytesMut::with_capacity(32);
    bytes.put_u8(OBJECT_FORMAT);
    put_expiry(run.expires_at_unix_ms, &mut bytes);
    put_time_range(run.min_timestamp_ns, run.max_timestamp_ns, &mut bytes)?;
    var_u32::serialize(run.rows, &mut bytes);
    var_u32::serialize(run.bytes, &mut bytes);
    var_u64::serialize(run.line_bytes, &mut bytes);
    put_run_flags(run.duplicate_free, run.error_metadata, &mut bytes);
    bytes.put_u8(run.level);
    var_u32::serialize(run.first_block, &mut bytes);
    var_u32::serialize(run.blocks, &mut bytes);
    Ok(bytes.freeze())
}

pub(crate) fn decode_run(bytes: &[u8]) -> Result<StoredRun> {
    let mut buf = object_body(bytes, "run")?;
    let expires_at_unix_ms = read_expiry(&mut buf)?;
    let (min_timestamp_ns, max_timestamp_ns) = read_time_range(&mut buf)?;
    let rows = var_u32::deserialize(&mut buf)?;
    let bytes = var_u32::deserialize(&mut buf)?;
    let line_bytes = var_u64::deserialize(&mut buf)?;
    let (duplicate_free, error_metadata) = read_run_flags(&mut buf, "run")?;
    let level = read_u8(&mut buf)?;
    let first_block = var_u32::deserialize(&mut buf)?;
    let blocks = var_u32::deserialize(&mut buf)?;
    ensure_consumed(buf, "run")?;
    if blocks == 0 || first_block.checked_add(blocks).is_none() {
        return Err(Error::Corrupt("run has invalid block bounds".to_owned()));
    }
    Ok(StoredRun {
        level,
        expires_at_unix_ms,
        min_timestamp_ns,
        max_timestamp_ns,
        rows,
        bytes,
        line_bytes,
        duplicate_free,
        error_metadata,
        first_block,
        blocks,
    })
}

/// What a segment's summary was built from: the segment's next object ID
/// then, which any later write advances, the earliest expiry of the runs it
/// counts, and the width of its buckets.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SegmentSummary {
    pub generation: u64,
    pub expires_at_unix_ms: Option<u64>,
    pub bucket_ns: i64,
    /// Whether its stream summaries split buckets by `detected_level`.
    pub levels: bool,
}

impl SegmentSummary {
    /// Whether it still counts what reads of the segment see, whose next
    /// object ID is `generation`.
    pub(crate) fn is_current(&self, generation: Option<u64>, unix_ms: u64) -> bool {
        generation == Some(self.generation) && !is_expired(self.expires_at_unix_ms, unix_ms)
    }

    /// The bucket holding `timestamp_ns`: bucket `b` holds `(b * width,
    /// (b + 1) * width]`, as evaluation windows hold rows.
    pub(crate) fn bucket(&self, timestamp_ns: i64) -> i64 {
        timestamp_ns.saturating_sub(1).div_euclid(self.bucket_ns)
    }
}

/// Deduplicated rows and line bytes of one stream in one summary bucket,
/// of one `detected_level` when the summary splits buckets by level.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SummaryBucket {
    pub bucket: i64,
    /// [`crate::level::code`] of the rows' level, [`NO_LEVEL`] for rows
    /// without one, or [`UNCOUNTED_LEVEL`] when levels were not counted.
    pub level: u8,
    pub rows: u64,
    pub line_bytes: u64,
}

/// [`SummaryBucket::level`] of rows without a `detected_level`.
pub(crate) const NO_LEVEL: u8 = 0;
/// [`SummaryBucket::level`] of a summary that does not split by level.
pub(crate) const UNCOUNTED_LEVEL: u8 = u8::MAX;

/// One stream's summary: its buckets ordered by bucket and level, or
/// `None` when its rows were not summarized.
pub(crate) type StreamSummary = Option<Vec<SummaryBucket>>;

fn summary_prefix(namespace: &Namespace, segment: SegmentId, record: SummaryRecord) -> BytesMut {
    let mut bytes = record_prefix(namespace, segment, RecordType::Summary);
    bytes.put_u8(record as u8);
    bytes
}

/// The [`SegmentSummary`] of `segment`, written after its stream summaries.
pub(crate) fn summary_key(namespace: &Namespace, segment: SegmentId) -> Bytes {
    summary_prefix(namespace, segment, SummaryRecord::Segment).freeze()
}

pub(crate) fn stream_summary_key(
    namespace: &Namespace,
    segment: SegmentId,
    stream_id: StreamId,
) -> Bytes {
    let mut bytes = summary_prefix(namespace, segment, SummaryRecord::Stream);
    bytes.put_u32(stream_id);
    bytes.freeze()
}

/// Every stream summary of `segment`, followed by its stream ID.
pub(crate) fn stream_summary_prefix(namespace: &Namespace, segment: SegmentId) -> Bytes {
    summary_prefix(namespace, segment, SummaryRecord::Stream).freeze()
}

/// Stream ID of a key under [`stream_summary_prefix`] of length `prefix_len`.
pub(crate) fn decode_stream_summary_key(bytes: &[u8], prefix_len: usize) -> Result<StreamId> {
    bytes
        .get(prefix_len..)
        .and_then(|suffix| <[u8; 4]>::try_from(suffix).ok())
        .map(u32::from_be_bytes)
        .ok_or_else(|| Error::Corrupt("invalid stream summary key".to_owned()))
}

pub(crate) fn encode_segment_summary(summary: &SegmentSummary) -> Result<Bytes> {
    let bucket_ns = u64::try_from(summary.bucket_ns)
        .ok()
        .filter(|bucket_ns| *bucket_ns > 0)
        .ok_or_else(|| Error::Invalid("summary buckets must have a width".to_owned()))?;
    let mut bytes = BytesMut::with_capacity(24);
    bytes.put_u8(summary_format(summary.levels));
    put_expiry(summary.expires_at_unix_ms, &mut bytes);
    var_u64::serialize(summary.generation, &mut bytes);
    var_u64::serialize(bucket_ns, &mut bytes);
    Ok(bytes.freeze())
}

pub(crate) fn decode_segment_summary(bytes: &[u8]) -> Result<SegmentSummary> {
    let (levels, mut buf) = versioned_summary_body(bytes, "segment summary")?;
    let expires_at_unix_ms = read_expiry(&mut buf)?;
    let generation = var_u64::deserialize(&mut buf)?;
    let bucket_ns = i64::try_from(var_u64::deserialize(&mut buf)?)
        .ok()
        .filter(|bucket_ns| *bucket_ns > 0)
        .ok_or_else(|| Error::Corrupt("segment summary has no bucket width".to_owned()))?;
    ensure_consumed(buf, "segment summary")?;
    Ok(SegmentSummary {
        generation,
        expires_at_unix_ms,
        bucket_ns,
        levels,
    })
}

/// Buckets are delta-encoded from `first`, the bucket of the segment's
/// first timestamp, and must be in strictly increasing order of bucket and
/// level. Either every bucket has a counted level or none does.
pub(crate) fn encode_stream_summary(summary: &StreamSummary, first: i64) -> Result<Bytes> {
    let Some(buckets) = summary else {
        return Ok(Bytes::from_static(&[SUMMARY_FORMAT, UNSUMMARIZED]));
    };
    let levels = buckets.iter().any(|bucket| bucket.level != UNCOUNTED_LEVEL);
    if levels && buckets.iter().any(|bucket| bucket.level == UNCOUNTED_LEVEL) {
        return Err(Error::Invalid(
            "summary buckets must all count levels or none".to_owned(),
        ));
    }
    let mut bytes = BytesMut::with_capacity(8 + buckets.len() * 7);
    bytes.put_u8(SUMMARY_FORMAT);
    bytes.put_u8(if levels { LEVEL_BUCKETS } else { 0 });
    var_u32::serialize(value_len(buckets.len())?, &mut bytes);
    let mut previous = (first, 0);
    for (index, bucket) in buckets.iter().enumerate() {
        let delta = bucket
            .bucket
            .checked_sub(previous.0)
            .and_then(|delta| u64::try_from(delta).ok())
            .filter(|delta| index == 0 || *delta > 0 || (levels && bucket.level > previous.1))
            .ok_or_else(|| Error::Invalid("summary buckets must be ordered".to_owned()))?;
        previous = (bucket.bucket, bucket.level);
        var_u64::serialize(delta, &mut bytes);
        if levels {
            bytes.put_u8(bucket.level);
        }
        var_u64::serialize(bucket.rows, &mut bytes);
        var_u64::serialize(bucket.line_bytes, &mut bytes);
    }
    Ok(bytes.freeze())
}

pub(crate) fn decode_stream_summary(bytes: &[u8], first: i64) -> Result<StreamSummary> {
    let mut buf = summary_body(bytes, "stream summary")?;
    let levels = match read_u8(&mut buf)? {
        0 => false,
        LEVEL_BUCKETS => true,
        UNSUMMARIZED => {
            ensure_consumed(buf, "stream summary")?;
            return Ok(None);
        }
        flags => {
            return Err(Error::Corrupt(format!(
                "stream summary has unknown flags {flags:#x}"
            )));
        }
    };
    let count = var_u32::deserialize(&mut buf)? as usize;
    let mut buckets = Vec::with_capacity(count.min(buf.len()));
    let (mut bucket, mut previous_level) = (first, 0);
    for index in 0..count {
        let delta = i64::try_from(var_u64::deserialize(&mut buf)?).ok();
        let level = if levels {
            read_u8(&mut buf)?
        } else {
            UNCOUNTED_LEVEL
        };
        let delta = delta
            .filter(|delta| index == 0 || *delta > 0 || (levels && level > previous_level))
            .ok_or_else(|| Error::Corrupt("stream summary buckets are not ordered".to_owned()))?;
        previous_level = level;
        bucket = bucket
            .checked_add(delta)
            .ok_or_else(|| Error::Corrupt("stream summary bucket overflows".to_owned()))?;
        buckets.push(SummaryBucket {
            bucket,
            level,
            rows: var_u64::deserialize(&mut buf)?,
            line_bytes: var_u64::deserialize(&mut buf)?,
        });
    }
    ensure_consumed(buf, "stream summary")?;
    Ok(Some(buckets))
}

/// What a rollup period's summary was summed from: every segment of the
/// period reads use that holds data, each with the generation its summary
/// had, the earliest expiry of their summaries, and their bucket width.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PeriodSummary {
    pub segments: Vec<(SegmentId, u64)>,
    pub expires_at_unix_ms: Option<u64>,
    pub bucket_ns: i64,
    /// As [`SegmentSummary::levels`], which every segment summed has.
    pub levels: bool,
}

impl PeriodSummary {
    /// Whether it still counts what reads of the period see, whose
    /// segments (all of them, ascending) have next object IDs
    /// `generations`.
    pub(crate) fn is_current(
        &self,
        generations: &[(SegmentId, Option<u64>)],
        unix_ms: u64,
    ) -> bool {
        let written = generations.iter().filter_map(|(segment, generation)| {
            generation.map(|generation| (*segment, generation))
        });
        written.eq(self.segments.iter().copied()) && !is_expired(self.expires_at_unix_ms, unix_ms)
    }

    /// See [`SegmentSummary::bucket`].
    pub(crate) fn bucket(&self, timestamp_ns: i64) -> i64 {
        timestamp_ns.saturating_sub(1).div_euclid(self.bucket_ns)
    }
}

fn period_summary_prefix(
    namespace: &Namespace,
    period: SegmentId,
    record: SummaryRecord,
) -> BytesMut {
    let mut bytes = rollup_record_prefix(namespace, period, RollupRecord::Summary);
    bytes.put_u8(record as u8);
    bytes
}

/// The [`PeriodSummary`] of `period`, written after its stream summaries.
pub(crate) fn period_summary_key(namespace: &Namespace, period: SegmentId) -> Bytes {
    period_summary_prefix(namespace, period, SummaryRecord::Segment).freeze()
}

/// The summary of the stream with period-local ID `stream_id`.
pub(crate) fn period_stream_summary_key(
    namespace: &Namespace,
    period: SegmentId,
    stream_id: StreamId,
) -> Bytes {
    let mut bytes = period_summary_prefix(namespace, period, SummaryRecord::Stream);
    bytes.put_u32(stream_id);
    bytes.freeze()
}

/// Every stream summary of `period`, followed by its period stream ID.
pub(crate) fn period_stream_summary_prefix(namespace: &Namespace, period: SegmentId) -> Bytes {
    period_summary_prefix(namespace, period, SummaryRecord::Stream).freeze()
}

pub(crate) fn encode_period_summary(summary: &PeriodSummary) -> Result<Bytes> {
    let bucket_ns = u64::try_from(summary.bucket_ns)
        .ok()
        .filter(|bucket_ns| *bucket_ns > 0)
        .ok_or_else(|| Error::Invalid("summary buckets must have a width".to_owned()))?;
    let mut bytes = BytesMut::with_capacity(16 + summary.segments.len() * 20);
    bytes.put_u8(summary_format(summary.levels));
    put_expiry(summary.expires_at_unix_ms, &mut bytes);
    var_u64::serialize(bucket_ns, &mut bytes);
    var_u32::serialize(value_len(summary.segments.len())?, &mut bytes);
    for (segment, generation) in &summary.segments {
        let width = u64::try_from(segment.width_ns)
            .map_err(|_| Error::Invalid("segment width must be positive".to_owned()))?;
        bytes.put_i64(segment.start_ns);
        var_u64::serialize(width, &mut bytes);
        var_u64::serialize(*generation, &mut bytes);
    }
    Ok(bytes.freeze())
}

pub(crate) fn decode_period_summary(bytes: &[u8]) -> Result<PeriodSummary> {
    let (levels, mut buf) = versioned_summary_body(bytes, "period summary")?;
    let expires_at_unix_ms = read_expiry(&mut buf)?;
    let bucket_ns = i64::try_from(var_u64::deserialize(&mut buf)?)
        .ok()
        .filter(|bucket_ns| *bucket_ns > 0)
        .ok_or_else(|| Error::Corrupt("period summary has no bucket width".to_owned()))?;
    let count = var_u32::deserialize(&mut buf)? as usize;
    let mut segments = Vec::with_capacity(count.min(buf.len()));
    for _ in 0..count {
        let start = buf
            .get(..8)
            .and_then(|start| <[u8; 8]>::try_from(start).ok())
            .map(i64::from_be_bytes)
            .ok_or_else(|| Error::Corrupt("truncated period summary".to_owned()))?;
        buf = &buf[8..];
        let width = i64::try_from(var_u64::deserialize(&mut buf)?)
            .map_err(|_| Error::Corrupt("period summary segment is too wide".to_owned()))?;
        let generation = var_u64::deserialize(&mut buf)?;
        segments.push((SegmentId::new(start, width), generation));
    }
    ensure_consumed(buf, "period summary")?;
    Ok(PeriodSummary {
        segments,
        expires_at_unix_ms,
        bucket_ns,
        levels,
    })
}

fn summary_body<'a>(bytes: &'a [u8], what: &str) -> Result<&'a [u8]> {
    match versioned_summary_body(bytes, what)? {
        (false, body) => Ok(body),
        (true, _) => Err(Error::Corrupt(format!(
            "unknown {what} format {LEVELS_SUMMARY_FORMAT}"
        ))),
    }
}

/// The body of a segment or period summary, and whether it counts levels.
fn versioned_summary_body<'a>(bytes: &'a [u8], what: &str) -> Result<(bool, &'a [u8])> {
    match bytes.split_first() {
        Some((&SUMMARY_FORMAT, body)) => Ok((false, body)),
        Some((&LEVELS_SUMMARY_FORMAT, body)) => Ok((true, body)),
        Some((format, _)) => Err(Error::Corrupt(format!("unknown {what} format {format}"))),
        None => Err(Error::Corrupt(format!("empty {what}"))),
    }
}

fn summary_format(levels: bool) -> u8 {
    if levels {
        LEVELS_SUMMARY_FORMAT
    } else {
        SUMMARY_FORMAT
    }
}

/// Runs must be ordered by strictly increasing stream ID; IDs are
/// delta-encoded.
pub(crate) fn encode_object(object: &StoredObject) -> Result<Bytes> {
    let mut bytes = BytesMut::with_capacity(16 + object.runs.len() * 24);
    bytes.put_u8(OBJECT_FORMAT);
    put_expiry(object.expires_at_unix_ms, &mut bytes);
    var_u64::serialize(object.written_at_unix_ms, &mut bytes);
    var_u64::serialize(object.span, &mut bytes);
    var_u32::serialize(value_len(object.runs.len())?, &mut bytes);
    let mut previous: Option<StreamId> = None;
    for run in &object.runs {
        let delta = match previous {
            None => run.stream_id,
            Some(previous) if run.stream_id > previous => run.stream_id - previous,
            Some(_) => {
                return Err(Error::Invalid(
                    "object runs must be ordered by stream".to_owned(),
                ));
            }
        };
        previous = Some(run.stream_id);
        var_u32::serialize(delta, &mut bytes);
        put_time_range(run.min_timestamp_ns, run.max_timestamp_ns, &mut bytes)?;
        var_u32::serialize(run.rows, &mut bytes);
        var_u32::serialize(run.bytes, &mut bytes);
        var_u64::serialize(run.line_bytes, &mut bytes);
        put_run_flags(run.duplicate_free, run.error_metadata, &mut bytes);
        var_u32::serialize(run.blocks, &mut bytes);
        var_u32::serialize(value_len(run.leaves.len())?, &mut bytes);
        for leaf in &run.leaves {
            var_u64::serialize(leaf.object_id, &mut bytes);
            var_u32::serialize(leaf.rows, &mut bytes);
        }
    }
    Ok(bytes.freeze())
}

pub(crate) fn decode_object(bytes: &[u8]) -> Result<StoredObject> {
    let mut buf = object_body(bytes, "object directory")?;
    let expires_at_unix_ms = read_expiry(&mut buf)?;
    let written_at_unix_ms = var_u64::deserialize(&mut buf)?;
    let span = var_u64::deserialize(&mut buf)?;
    let count = var_u32::deserialize(&mut buf)? as usize;
    let mut runs = Vec::with_capacity(count.min(buf.len() / 8));
    let mut stream_id = 0u32;
    for index in 0..count {
        let delta = var_u32::deserialize(&mut buf)?;
        stream_id = if index == 0 {
            delta
        } else {
            stream_id
                .checked_add(delta)
                .filter(|_| delta > 0)
                .ok_or_else(|| Error::Corrupt("object runs are out of order".to_owned()))?
        };
        let (min_timestamp_ns, max_timestamp_ns) = read_time_range(&mut buf)?;
        let rows = var_u32::deserialize(&mut buf)?;
        let bytes = var_u32::deserialize(&mut buf)?;
        let line_bytes = var_u64::deserialize(&mut buf)?;
        let (duplicate_free, error_metadata) = read_run_flags(&mut buf, "object directory")?;
        let blocks = var_u32::deserialize(&mut buf)?;
        let leaf_count = var_u32::deserialize(&mut buf)? as usize;
        let mut leaves = Vec::with_capacity(leaf_count.min(buf.len() / 2));
        for _ in 0..leaf_count {
            leaves.push(Leaf {
                object_id: var_u64::deserialize(&mut buf)?,
                rows: var_u32::deserialize(&mut buf)?,
            });
        }
        if !leaves.is_empty()
            && leaves
                .iter()
                .try_fold(0u32, |sum, leaf| sum.checked_add(leaf.rows))
                != Some(rows)
        {
            return Err(Error::Corrupt(
                "run leaf rows do not sum to its row count".to_owned(),
            ));
        }
        runs.push(ObjectRun {
            stream_id,
            min_timestamp_ns,
            max_timestamp_ns,
            rows,
            bytes,
            line_bytes,
            duplicate_free,
            error_metadata,
            blocks,
            leaves,
        });
    }
    ensure_consumed(buf, "object directory")?;
    Ok(StoredObject {
        expires_at_unix_ms,
        written_at_unix_ms,
        span,
        runs,
    })
}

fn zigzag(value: i64) -> u64 {
    ((value << 1) ^ (value >> 63)) as u64
}

fn unzigzag(value: u64) -> i64 {
    ((value >> 1) as i64) ^ -((value & 1) as i64)
}

/// Runs must be ordered by strictly increasing stream ID and hold blocks;
/// IDs are delta-encoded, as are the blocks' first timestamps.
pub(crate) fn encode_block_bounds(index: &BlockIndex) -> Result<Bytes> {
    let blocks = index.runs.iter().map(|(_, run)| run.len()).sum::<usize>();
    let mut bytes = BytesMut::with_capacity(8 + index.runs.len() * 4 + blocks * 8);
    bytes.put_u8(BLOCK_INDEX_FORMAT);
    var_u32::serialize(value_len(index.runs.len())?, &mut bytes);
    let mut previous_stream: Option<StreamId> = None;
    for (stream_id, run) in &index.runs {
        let delta = match previous_stream {
            None => *stream_id,
            Some(previous) if *stream_id > previous => *stream_id - previous,
            Some(_) => {
                return Err(Error::Invalid(
                    "block index runs must be ordered by stream".to_owned(),
                ));
            }
        };
        previous_stream = Some(*stream_id);
        if run.is_empty() {
            return Err(Error::Invalid("block index run has no blocks".to_owned()));
        }
        var_u32::serialize(delta, &mut bytes);
        var_u32::serialize(value_len(run.len())?, &mut bytes);
        let mut previous_min = 0i64;
        for block in run {
            if block.max_timestamp_ns < block.min_timestamp_ns {
                return Err(Error::Invalid(
                    "block max timestamp precedes min timestamp".to_owned(),
                ));
            }
            var_u64::serialize(
                zigzag(block.min_timestamp_ns.wrapping_sub(previous_min)),
                &mut bytes,
            );
            previous_min = block.min_timestamp_ns;
            var_u64::serialize(
                block.max_timestamp_ns.abs_diff(block.min_timestamp_ns),
                &mut bytes,
            );
            var_u32::serialize(block.rows, &mut bytes);
            var_u32::serialize(block.line_bytes, &mut bytes);
            if block.flags & !BLOCK_FLAGS != 0 {
                return Err(Error::Invalid("unknown block flags".to_owned()));
            }
            bytes.put_u8(block.flags);
            if block.levels_counted() {
                let counted = block.levels.iter().filter(|rows| **rows > 0).count();
                var_u32::serialize(value_len(counted)?, &mut bytes);
                for (code, rows) in block.levels.iter().enumerate() {
                    if *rows > 0 {
                        bytes.put_u8(code as u8);
                        var_u32::serialize(*rows, &mut bytes);
                        var_u32::serialize(block.level_bytes[code], &mut bytes);
                    }
                }
            }
        }
    }
    Ok(bytes.freeze())
}

pub(crate) fn decode_block_bounds(bytes: &[u8]) -> Result<BlockIndex> {
    decode_block_bounds_for(bytes, None)
}

/// [`decode_block_bounds`] of only the runs of `streams`, ascending, when
/// given: the rest are validated but not kept, so a read of a few streams of
/// an object holding many does not build the others'.
pub(crate) fn decode_block_bounds_for(
    bytes: &[u8],
    streams: Option<&[StreamId]>,
) -> Result<BlockIndex> {
    let mut buf = match bytes.first() {
        Some(&BLOCK_INDEX_FORMAT) => &bytes[1..],
        Some(format) => {
            return Err(Error::Corrupt(format!(
                "unsupported block index format {format}"
            )));
        }
        None => return Err(Error::Corrupt("empty block index".to_owned())),
    };
    let count = var_u32::deserialize(&mut buf)? as usize;
    let mut runs = Vec::with_capacity(count.min(buf.len() / 4));
    let mut stream_id = 0u32;
    for index in 0..count {
        let delta = var_u32::deserialize(&mut buf)?;
        stream_id = if index == 0 {
            delta
        } else {
            stream_id
                .checked_add(delta)
                .filter(|_| delta > 0)
                .ok_or_else(|| Error::Corrupt("block index runs are out of order".to_owned()))?
        };
        let blocks = var_u32::deserialize(&mut buf)? as usize;
        if blocks == 0 {
            return Err(Error::Corrupt("block index run has no blocks".to_owned()));
        }
        let keep = streams.is_none_or(|streams| streams.binary_search(&stream_id).is_ok());
        let mut run = Vec::with_capacity(if keep { blocks.min(buf.len() / 4) } else { 0 });
        let mut previous_min = 0i64;
        for _ in 0..blocks {
            let min_timestamp_ns =
                previous_min.wrapping_add(unzigzag(var_u64::deserialize(&mut buf)?));
            previous_min = min_timestamp_ns;
            let max_timestamp_ns = min_timestamp_ns
                .checked_add_unsigned(var_u64::deserialize(&mut buf)?)
                .ok_or_else(|| Error::Corrupt("block max timestamp overflows".to_owned()))?;
            let rows = var_u32::deserialize(&mut buf)?;
            let line_bytes = var_u32::deserialize(&mut buf)?;
            let flags = read_u8(&mut buf)?;
            if flags & !BLOCK_FLAGS != 0 {
                return Err(Error::Corrupt(format!("unknown block flags {flags}")));
            }
            let mut levels = [0u32; LEVEL_SLOTS];
            let mut level_bytes = [0u32; LEVEL_SLOTS];
            if flags & BLOCK_LEVELS != 0 {
                let counted = var_u32::deserialize(&mut buf)? as usize;
                let (mut total, mut total_bytes) = (0u32, 0u32);
                for _ in 0..counted {
                    let code = read_u8(&mut buf)? as usize;
                    let count = var_u32::deserialize(&mut buf)?;
                    let bytes = var_u32::deserialize(&mut buf)?;
                    if code >= LEVEL_SLOTS || count == 0 || levels[code] != 0 {
                        return Err(Error::Corrupt("block levels are invalid".to_owned()));
                    }
                    levels[code] = count;
                    level_bytes[code] = bytes;
                    total = total
                        .checked_add(count)
                        .ok_or_else(|| Error::Corrupt("block levels overflow".to_owned()))?;
                    total_bytes = total_bytes
                        .checked_add(bytes)
                        .ok_or_else(|| Error::Corrupt("block levels overflow".to_owned()))?;
                }
                if total != rows || total_bytes != line_bytes {
                    return Err(Error::Corrupt(
                        "block levels do not sum to its rows and lines".to_owned(),
                    ));
                }
            }
            if !keep {
                continue;
            }
            run.push(BlockBound {
                min_timestamp_ns,
                max_timestamp_ns,
                rows,
                line_bytes,
                flags,
                levels,
                level_bytes,
            });
        }
        if keep {
            runs.push((stream_id, run));
        }
    }
    ensure_consumed(buf, "block index")?;
    Ok(BlockIndex { runs })
}

fn object_body<'a>(bytes: &'a [u8], what: &str) -> Result<&'a [u8]> {
    match bytes.first() {
        Some(&OBJECT_FORMAT) => Ok(&bytes[1..]),
        Some(format) => Err(Error::Corrupt(format!(
            "unsupported {what} format {format}"
        ))),
        None => Err(Error::Corrupt(format!("empty {what}"))),
    }
}

fn put_expiry(expires_at_unix_ms: Option<u64>, bytes: &mut BytesMut) {
    match expires_at_unix_ms {
        Some(expires_at) => {
            bytes.put_u8(HAS_EXPIRY);
            var_u64::serialize(expires_at, bytes);
        }
        None => bytes.put_u8(0),
    }
}

fn read_expiry(buf: &mut &[u8]) -> Result<Option<u64>> {
    match read_u8(buf)? {
        0 => Ok(None),
        HAS_EXPIRY => Ok(Some(var_u64::deserialize(buf)?)),
        flags => Err(Error::Corrupt(format!("unknown expiry flags {flags}"))),
    }
}

fn put_time_range(min: i64, max: i64, bytes: &mut BytesMut) -> Result<()> {
    if max < min {
        return Err(Error::Invalid(
            "max timestamp precedes min timestamp".to_owned(),
        ));
    }
    bytes.put_i64(min);
    var_u64::serialize(max.abs_diff(min), bytes);
    Ok(())
}

fn read_time_range(buf: &mut &[u8]) -> Result<(i64, i64)> {
    let (min, rest) = buf
        .split_first_chunk::<8>()
        .ok_or_else(|| Error::Corrupt("truncated timestamp".to_owned()))?;
    *buf = rest;
    let min = i64::from_be_bytes(*min);
    let max = min
        .checked_add_unsigned(var_u64::deserialize(buf)?)
        .ok_or_else(|| Error::Corrupt("max timestamp overflows".to_owned()))?;
    Ok((min, max))
}

fn read_u8(buf: &mut &[u8]) -> Result<u8> {
    let (&value, rest) = buf
        .split_first()
        .ok_or_else(|| Error::Corrupt("truncated value".to_owned()))?;
    *buf = rest;
    Ok(value)
}

const DUPLICATE_FREE: u8 = 1;
const ERROR_METADATA: u8 = 2;

fn put_run_flags(duplicate_free: bool, error_metadata: bool, bytes: &mut BytesMut) {
    bytes.put_u8(
        if duplicate_free { DUPLICATE_FREE } else { 0 }
            | if error_metadata { ERROR_METADATA } else { 0 },
    );
}

fn read_run_flags(buf: &mut &[u8], what: &str) -> Result<(bool, bool)> {
    match read_u8(buf)? {
        flags if flags & !(DUPLICATE_FREE | ERROR_METADATA) == 0 => {
            Ok((flags & DUPLICATE_FREE != 0, flags & ERROR_METADATA != 0))
        }
        flags => Err(Error::Corrupt(format!("invalid {what} flags {flags}"))),
    }
}

fn put_str(value: &str, bytes: &mut BytesMut) -> Result<()> {
    var_u32::serialize(value_len(value.len())?, bytes);
    bytes.put_slice(value.as_bytes());
    Ok(())
}

fn read_str(buf: &mut &[u8]) -> Result<String> {
    let len = var_u32::deserialize(buf)? as usize;
    if buf.len() < len {
        return Err(Error::Corrupt("truncated string".to_owned()));
    }
    let (value, rest) = buf.split_at(len);
    *buf = rest;
    String::from_utf8(value.to_vec())
        .map_err(|error| Error::Corrupt(format!("string is not UTF-8: {error}")))
}

fn value_len(len: usize) -> Result<u32> {
    u32::try_from(len).map_err(|_| Error::Invalid("value length exceeds u32".to_owned()))
}

pub(crate) fn encode_postings(postings: &roaring::RoaringBitmap) -> Result<Bytes> {
    let mut bytes = Vec::with_capacity(postings.serialized_size());
    postings
        .serialize_into(&mut bytes)
        .map_err(|error| Error::Corrupt(format!("failed to encode postings: {error}")))?;
    Ok(Bytes::from(bytes))
}

pub(crate) fn decode_postings(bytes: &[u8]) -> Result<roaring::RoaringBitmap> {
    roaring::RoaringBitmap::deserialize_from(bytes)
        .map_err(|error| Error::Corrupt(format!("failed to decode postings: {error}")))
}

/// Records written as merge operands, combined by [`crate::merge::LogsMergeOperator`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MergeKind {
    /// Segment and rollup label postings: stream-ID bitmaps, unioned.
    StreamPostings,
    /// Search field statistics, summed.
    FieldStats,
    /// Search term statistics, summed.
    TermStats,
}

pub(crate) fn merge_kind(key: &[u8]) -> Option<MergeKind> {
    let (_, _, record_type, offset) = parse_record_prefix(key).ok()?;
    match record_type {
        RecordType::LabelPostings => Some(MergeKind::StreamPostings),
        RecordType::Rollup if key.get(offset) == Some(&(RollupRecord::LabelPostings as u8)) => {
            Some(MergeKind::StreamPostings)
        }
        RecordType::SearchFieldStats => Some(MergeKind::FieldStats),
        RecordType::SearchTermStats => Some(MergeKind::TermStats),
        _ => None,
    }
}

#[cfg(test)]
pub(crate) fn record_type_prefix(
    namespace: &Namespace,
    segment: SegmentId,
    record_type: RecordType,
) -> Bytes {
    record_prefix(namespace, segment, record_type).freeze()
}

/// The record-type byte after `key`'s scope, if it has one.
#[cfg(test)]
pub(crate) fn key_record_type(key: &[u8]) -> Option<u8> {
    key.get(KEY_SCOPE.prefix_len(key)?).copied()
}

fn record_prefix(namespace: &Namespace, segment: SegmentId, record_type: RecordType) -> BytesMut {
    let mut bytes = BytesMut::new();
    KEY_SCOPE.write(&mut bytes, namespace, segment);
    bytes.put_u8(record_type as u8);
    bytes
}

fn parse_record_prefix(bytes: &[u8]) -> Result<(Namespace, SegmentId, RecordType, usize)> {
    let (namespace, segment, scope_len) = KEY_SCOPE.parse(bytes)?;
    let Some(&record_type) = bytes.get(scope_len) else {
        return Err(Error::Corrupt("key is missing its record type".to_owned()));
    };
    let record_type = match record_type {
        1 => RecordType::NextStreamId,
        2 => RecordType::StreamDictionary,
        3 => RecordType::ForwardLabels,
        4 => RecordType::LabelPostings,
        5 => RecordType::Run,
        6 => RecordType::ObjectBlock,
        7 => RecordType::NextObjectId,
        8 => RecordType::SearchFieldStats,
        9 => RecordType::SearchTermStats,
        10 => RecordType::SearchTermDirectory,
        11 => RecordType::SearchPostingBlock,
        12 => RecordType::ObjectTombstone,
        13 => RecordType::Rollup,
        14 => RecordType::ObjectDirectory,
        15 => RecordType::Summary,
        16 => RecordType::SearchUnindexed,
        17 => RecordType::BlockIndex,
        value => return Err(Error::Corrupt(format!("unknown record type {value}"))),
    };
    Ok((namespace, segment, record_type, scope_len + 1))
}

#[cfg(test)]
mod tests {
    use slatedb::{PrefixExtractor, PrefixTarget};

    use super::*;

    const HOUR_NS: i64 = 3_600_000_000_000;

    fn hour(start_ns: i64) -> SegmentId {
        SegmentId::new(start_ns, HOUR_NS)
    }

    #[test]
    fn segment_extractor_name_is_stable() {
        assert_eq!(SEGMENT_EXTRACTOR.name(), "logs-log/v6");
    }

    #[test]
    fn summaries_round_trip() {
        let segment = SegmentSummary {
            generation: 42,
            expires_at_unix_ms: Some(7),
            bucket_ns: 60_000_000_000,
            levels: false,
        };
        let encoded = encode_segment_summary(&segment).unwrap();
        assert_eq!(decode_segment_summary(&encoded).unwrap(), segment);
        let with_levels = SegmentSummary {
            levels: true,
            ..segment
        };
        let encoded = encode_segment_summary(&with_levels).unwrap();
        assert_eq!(decode_segment_summary(&encoded).unwrap(), with_levels);
        assert_eq!(segment.bucket(0), -1);
        assert_eq!(segment.bucket(1), 0);
        assert_eq!(segment.bucket(60_000_000_000), 0);
        assert_eq!(segment.bucket(60_000_000_001), 1);

        let first = segment.bucket(HOUR_NS);
        let buckets = vec![
            SummaryBucket {
                bucket: first,
                level: UNCOUNTED_LEVEL,
                rows: 3,
                line_bytes: 90,
            },
            SummaryBucket {
                bucket: first + 59,
                level: UNCOUNTED_LEVEL,
                rows: u64::from(u32::MAX) + 1,
                line_bytes: 0,
            },
        ];
        let summary = Some(buckets.clone());
        let encoded = encode_stream_summary(&summary, first).unwrap();
        assert_eq!(decode_stream_summary(&encoded, first).unwrap(), summary);
        let unsummarized = encode_stream_summary(&None, first).unwrap();
        assert_eq!(decode_stream_summary(&unsummarized, first).unwrap(), None);

        let unordered = Some(vec![buckets[1], buckets[0]]);
        assert!(encode_stream_summary(&unordered, first).is_err());

        let level = |bucket, level, rows| SummaryBucket {
            bucket,
            level,
            rows,
            line_bytes: rows * 10,
        };
        let by_level = Some(vec![
            level(first, NO_LEVEL, 1),
            level(first, 3, 2),
            level(first, 5, 4),
            level(first + 2, 3, 8),
        ]);
        let encoded = encode_stream_summary(&by_level, first).unwrap();
        assert_eq!(decode_stream_summary(&encoded, first).unwrap(), by_level);
        let repeated = Some(vec![level(first, 3, 1), level(first, 3, 2)]);
        assert!(encode_stream_summary(&repeated, first).is_err());
        let mixed = Some(vec![
            level(first, 3, 1),
            level(first + 1, UNCOUNTED_LEVEL, 2),
        ]);
        assert!(encode_stream_summary(&mixed, first).is_err());

        let namespace = Namespace::new("tenant").unwrap();
        let prefix = stream_summary_prefix(&namespace, hour(HOUR_NS));
        let key = stream_summary_key(&namespace, hour(HOUR_NS), 9);
        assert!(key.starts_with(&prefix));
        assert_eq!(decode_stream_summary_key(&key, prefix.len()).unwrap(), 9);
        assert!(!summary_key(&namespace, hour(HOUR_NS)).starts_with(&prefix));
        assert_eq!(parse_record_prefix(&key).unwrap().2, RecordType::Summary);
    }

    #[test]
    fn merge_records_are_classified_by_key() {
        let namespace = Namespace::new("tenant").unwrap();
        let label = Label::new("service", "api");
        assert_eq!(
            merge_kind(&posting_key(&namespace, hour(0), &label)),
            Some(MergeKind::StreamPostings)
        );
        assert_eq!(
            merge_kind(&rollup_posting_key(&namespace, hour(0), &label)),
            Some(MergeKind::StreamPostings)
        );
        assert_eq!(
            merge_kind(&field_stats_key(&namespace, hour(0))),
            Some(MergeKind::FieldStats)
        );
        assert_eq!(
            merge_kind(&term_stats_key(&namespace, hour(0), "error")),
            Some(MergeKind::TermStats)
        );
        assert_eq!(
            merge_kind(&rollup_dictionary_key(&namespace, hour(0), [1; 16])),
            None
        );
        assert_eq!(merge_kind(&forward_key(&namespace, hour(0), 1)), None);
    }

    #[test]
    fn dictionary_keys_decode_their_fingerprint() {
        let namespace = Namespace::new("tenant").unwrap();
        let prefix = dictionary_prefix(&namespace, hour(3));
        let key = dictionary_key(&namespace, hour(3), [7; 16]);
        assert!(key.starts_with(&prefix));
        assert_eq!(decode_dictionary_key(&key, prefix.len()).unwrap(), [7; 16]);
        let rollup = rollup_dictionary_prefix(&namespace, hour(3));
        let key = rollup_dictionary_key(&namespace, hour(3), [9; 16]);
        assert!(key.starts_with(&rollup));
        assert_eq!(decode_dictionary_key(&key, rollup.len()).unwrap(), [9; 16]);
        assert!(decode_dictionary_key(&key[..key.len() - 1], rollup.len()).is_err());
    }

    #[test]
    fn rollup_records_route_to_their_period_and_stay_disjoint() {
        let namespace = Namespace::new("tenant").unwrap();
        let period = SegmentId::new(0, 24 * HOUR_NS);
        let prefix = rollup_prefix(&namespace, period);
        let segment = segment_prefix(&namespace, period);
        assert!(prefix.starts_with(&segment));
        assert!(!prefix.starts_with(&segment_prefix(&namespace, hour(0))));
        let label = Label::new("service", "api");
        let keys = [
            rollup_next_stream_id_key(&namespace, period),
            rollup_dictionary_key(&namespace, period, [3; 16]),
            rollup_forward_key(&namespace, period, 9),
            rollup_posting_key(&namespace, period, &label),
        ];
        for key in &keys {
            assert!(key.starts_with(&prefix));
            assert_eq!(
                SEGMENT_EXTRACTOR.prefix_len(&PrefixTarget::Point(key.clone())),
                Some(segment.len())
            );
        }
        // The catalog record type byte follows the rollup prefix directly.
        assert!(keys.iter().all(|key| key[prefix.len()] != u8::MAX));
        assert!(!forward_key(&namespace, period, 9).starts_with(&prefix));
        assert!(!posting_key(&namespace, period, &label).starts_with(&prefix));
        let forward = rollup_forward_prefix(&namespace, period);
        assert_eq!(
            decode_rollup_forward_key(&keys[2], forward.len()).unwrap(),
            9
        );
        assert!(decode_rollup_forward_key(&keys[3], forward.len()).is_err());
    }

    #[test]
    fn keys_group_by_namespace_then_segment() {
        let namespace = Namespace::new("tenant").unwrap();
        let first = run_key(&namespace, hour(-10), 2, 8);
        let second = run_key(&namespace, hour(10), 1, 7);
        assert!(first < second);
        assert!(first.starts_with(&segment_prefix(&namespace, hour(-10))));
        assert!(first.starts_with(&stream_run_prefix(&namespace, hour(-10), 2)));
        assert_eq!(decode_run_key(&first).unwrap(), (2, 8));
        // A stream's runs sort by object ID.
        assert!(run_key(&namespace, hour(0), 3, 10) < run_key(&namespace, hour(0), 3, 11));
    }

    #[test]
    fn object_blocks_are_contiguous_and_ordered() {
        let namespace = Namespace::default();
        let object = ObjectRef { id: 5, level: 1 };
        for group in BlockGroup::ALL {
            let prefix = object_blocks_prefix(&namespace, hour(0), object, group);
            let keys =
                [0, 1, 256].map(|block| block_key(&namespace, hour(0), object, group, block));
            assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
            for (key, block) in keys.iter().zip([0, 1, 256]) {
                assert!(key.starts_with(&prefix));
                assert_eq!(decode_block_index(key, prefix.len()).unwrap(), block);
            }
            let other_level =
                block_key(&namespace, hour(0), ObjectRef { id: 5, level: 2 }, group, 0);
            assert!(!other_level.starts_with(&prefix));
        }
        // Every meta block precedes every lines block of the same object.
        assert!(
            block_key(&namespace, hour(0), object, BlockGroup::Meta, u32::MAX)
                < block_key(&namespace, hour(0), object, BlockGroup::Lines, 0)
        );
        let key = directory_key(&namespace, hour(0), object);
        assert!(key.starts_with(&directory_prefix(&namespace, hour(0))));
        assert_eq!(decode_directory_key(&key).unwrap(), object);
    }

    #[test]
    fn record_type_directly_follows_segment_prefix() {
        let namespace = Namespace::new("tenant").unwrap();
        let key = forward_key(&namespace, hour(42), 7);
        let prefix = segment_prefix(&namespace, hour(42));
        assert_eq!(key[prefix.len()], RecordType::ForwardLabels as u8);
        assert_eq!(decode_forward_key(&key).unwrap(), 7);
    }

    #[test]
    fn runs_roundtrip_in_binary() {
        for expires_at_unix_ms in [None, Some(0), Some(u64::MAX)] {
            let run = StoredRun {
                level: 2,
                expires_at_unix_ms,
                min_timestamp_ns: i64::MIN,
                max_timestamp_ns: i64::MAX,
                rows: 7,
                bytes: 4096,
                line_bytes: u64::MAX,
                duplicate_free: expires_at_unix_ms.is_some(),
                error_metadata: expires_at_unix_ms.is_none(),
                first_block: 3,
                blocks: 2,
            };
            let encoded = encode_run(&run).unwrap();
            assert_eq!(encoded[0], OBJECT_FORMAT);
            assert_eq!(decode_run(&encoded).unwrap(), run);
        }
        let run = StoredRun {
            level: 0,
            expires_at_unix_ms: None,
            min_timestamp_ns: 1,
            max_timestamp_ns: 2,
            rows: 1,
            bytes: 1,
            line_bytes: 1,
            duplicate_free: true,
            error_metadata: false,
            first_block: 0,
            blocks: 1,
        };
        let mut unknown = encode_run(&run).unwrap().to_vec();
        unknown[0] = OBJECT_FORMAT + 1;
        assert!(decode_run(&unknown).is_err());
        let empty = StoredRun { blocks: 0, ..run };
        assert!(decode_run(&encode_run(&empty).unwrap()).is_err());
    }

    #[test]
    fn object_directories_roundtrip_and_derive_runs() {
        let run = |stream_id, rows, blocks, leaves| ObjectRun {
            stream_id,
            min_timestamp_ns: -5,
            max_timestamp_ns: 9,
            rows,
            bytes: rows * 10,
            line_bytes: u64::from(rows) * 40,
            duplicate_free: stream_id % 2 == 0,
            error_metadata: stream_id % 3 == 0,
            blocks,
            leaves,
        };
        let object = StoredObject {
            expires_at_unix_ms: Some(77),
            written_at_unix_ms: 1_234,
            span: 3,
            runs: vec![
                run(2, 3, 1, Vec::new()),
                run(
                    9,
                    5,
                    2,
                    vec![
                        Leaf {
                            object_id: 4,
                            rows: 2,
                        },
                        Leaf {
                            object_id: 6,
                            rows: 3,
                        },
                    ],
                ),
            ],
        };
        let encoded = encode_object(&object).unwrap();
        assert_eq!(decode_object(&encoded).unwrap(), object);
        assert_eq!((object.rows(), object.bytes(), object.blocks()), (8, 80, 3));
        let stored = object.stored_runs(1);
        assert_eq!(
            stored
                .iter()
                .map(|(stream, run)| (*stream, run.first_block, run.blocks, run.level))
                .collect::<Vec<_>>(),
            [(2, 0, 1, 1), (9, 1, 2, 1)]
        );
        assert_eq!(
            StoredObject::leaves_of(&object.runs[0], 4),
            [Leaf {
                object_id: 4,
                rows: 3
            }]
        );

        let unordered = StoredObject {
            runs: vec![run(9, 1, 1, Vec::new()), run(2, 1, 1, Vec::new())],
            ..object.clone()
        };
        assert!(encode_object(&unordered).is_err());
        let mismatched = StoredObject {
            runs: vec![run(
                1,
                4,
                1,
                vec![Leaf {
                    object_id: 0,
                    rows: 3,
                }],
            )],
            ..object
        };
        assert!(decode_object(&encode_object(&mismatched).unwrap()).is_err());
    }

    #[test]
    fn tombstones_roundtrip_and_differ_by_level() {
        let namespace = Namespace::new("tenant").unwrap();
        let object = ObjectRef { id: 9, level: 2 };
        let key = tombstone_key(&namespace, hour(7), object);
        assert!(key.starts_with(&tombstone_prefix(&namespace, hour(7))));
        assert_eq!(decode_tombstone_key(&key).unwrap(), object);
        assert_ne!(
            key,
            tombstone_key(&namespace, hour(7), ObjectRef { id: 9, level: 1 })
        );
        assert_eq!(
            decode_tombstone(&encode_tombstone(123, 4)).unwrap(),
            (123, 4)
        );
        assert!(decode_tombstone(&[0; 8]).is_err());
    }

    #[test]
    fn labels_roundtrip() {
        let labels = Labels::new(vec![
            Label::new("service", "api"),
            Label::new("environment", "prod ✓"),
            Label::new("empty", ""),
        ])
        .unwrap();
        let encoded = encode_labels(&labels).unwrap();
        assert_eq!(decode_labels(&encoded).unwrap(), labels);
        assert!(decode_labels(&encoded[..encoded.len() - 1]).is_err());
        assert!(decode_labels(&serde_json::to_vec(&labels).unwrap()).is_err());
    }

    #[test]
    fn values_reject_unknown_formats() {
        let error = decode_run(&[OBJECT_FORMAT + 1, 0]).unwrap_err();
        assert!(error.to_string().contains("unsupported run format"));
        let error = decode_object(&[]).unwrap_err();
        assert!(error.to_string().contains("empty object directory"));
    }
}

#[cfg(test)]
mod block_index_tests {
    use proptest::prelude::*;

    use super::*;

    fn bound(min: i64, span: u64, rows: u32, line_bytes: u32) -> BlockBound {
        BlockBound {
            min_timestamp_ns: min,
            max_timestamp_ns: min.checked_add_unsigned(span).unwrap(),
            rows,
            line_bytes,
            ..BlockBound::default()
        }
    }

    /// A bound whose rows are counted by level: `rows` split over levels 0, 3
    /// and 8.
    fn leveled(min: i64, rows: u32) -> BlockBound {
        let mut levels = [0; LEVEL_SLOTS];
        levels[0] = rows / 2;
        levels[3] = rows / 4;
        levels[8] = rows - levels[0] - levels[3];
        // 77 bytes of lines, 10 to each counted level but the last.
        let counted = (0..LEVEL_SLOTS)
            .filter(|slot| levels[*slot] > 0)
            .collect::<Vec<_>>();
        let mut level_bytes = [0; LEVEL_SLOTS];
        for slot in &counted[..counted.len() - 1] {
            level_bytes[*slot] = 10;
        }
        level_bytes[*counted.last().unwrap()] = 77 - 10 * (counted.len() as u32 - 1);
        BlockBound {
            flags: BLOCK_SORTED | BLOCK_PLAIN | BLOCK_LEVELS,
            levels,
            level_bytes,
            ..bound(min, 9, rows, 77)
        }
    }

    #[test]
    fn block_bounds_round_trip() {
        let index = BlockIndex {
            runs: vec![
                (
                    3,
                    vec![
                        bound(100, 5, 256, 9_000),
                        bound(90, 0, 1, 0),
                        bound(400, 77, 256, 1),
                    ],
                ),
                (9, vec![bound(i64::MIN, u64::MAX, u32::MAX, u32::MAX)]),
                (10, vec![bound(i64::MAX, 0, 0, 0), bound(i64::MIN, 0, 2, 2)]),
            ],
        };
        let encoded = encode_block_bounds(&index).unwrap();
        assert_eq!(encoded[0], BLOCK_INDEX_FORMAT);
        assert_eq!(decode_block_bounds(&encoded).unwrap(), index);
        assert_eq!(index.run(9).unwrap().len(), 1);
        assert!(index.run(4).is_none());
        assert_eq!(
            decode_block_bounds(&encode_block_bounds(&BlockIndex::default()).unwrap()).unwrap(),
            BlockIndex::default()
        );
    }

    #[test]
    fn block_flags_and_levels_round_trip_and_are_checked() {
        let index = BlockIndex {
            runs: vec![(
                4,
                vec![
                    leveled(10, 100),
                    BlockBound {
                        flags: BLOCK_ERROR,
                        ..bound(5, 5, 7, 7)
                    },
                    leveled(30, 1),
                ],
            )],
        };
        let encoded = encode_block_bounds(&index).unwrap();
        assert_eq!(decode_block_bounds(&encoded).unwrap(), index);
        // Levels are only recorded when counted, and must account for every row.
        let mut miscounted = leveled(1, 10);
        miscounted.levels[1] = 1;
        let mut mismeasured = leveled(1, 10);
        mismeasured.level_bytes[0] += 1;
        for wrong in [miscounted, mismeasured] {
            assert!(
                decode_block_bounds(
                    &encode_block_bounds(&BlockIndex {
                        runs: vec![(1, vec![wrong])]
                    })
                    .unwrap()
                )
                .is_err()
            );
        }
        assert!(
            decode_block_bounds(
                &encode_block_bounds(&BlockIndex {
                    runs: vec![(1, vec![miscounted])]
                })
                .unwrap()
            )
            .is_err()
        );
        let uncounted = BlockBound {
            levels: [5; LEVEL_SLOTS],
            level_bytes: [5; LEVEL_SLOTS],
            ..bound(1, 1, 9, 9)
        };
        let decoded = decode_block_bounds(
            &encode_block_bounds(&BlockIndex {
                runs: vec![(1, vec![uncounted])],
            })
            .unwrap(),
        )
        .unwrap();
        assert_eq!(decoded.runs[0].1[0].levels, [0; LEVEL_SLOTS]);
        assert_eq!(decoded.runs[0].1[0].level_bytes, [0; LEVEL_SLOTS]);
        // A flag no version knows cannot be written or read.
        let unknown = BlockBound {
            flags: 64,
            ..bound(1, 1, 1, 1)
        };
        assert!(
            encode_block_bounds(&BlockIndex {
                runs: vec![(1, vec![unknown])]
            })
            .is_err()
        );
        let mut bytes = encode_block_bounds(&BlockIndex {
            runs: vec![(1, vec![bound(1, 1, 1, 1)])],
        })
        .unwrap()
        .to_vec();
        let flags_at = bytes.len() - 1;
        bytes[flags_at] = 64;
        assert!(decode_block_bounds(&bytes).is_err());
    }

    #[test]
    fn malformed_block_bounds_are_rejected() {
        let valid = encode_block_bounds(&BlockIndex {
            runs: vec![(1, vec![bound(1, 1, 1, 1), bound(2, 2, 2, 2)])],
        })
        .unwrap();
        // Unknown formats, which a newer writer may use, are errors rather
        // than misread.
        let mut unknown = valid.to_vec();
        unknown[0] = BLOCK_INDEX_FORMAT + 1;
        assert!(decode_block_bounds(&unknown).is_err());
        assert!(decode_block_bounds(&[]).is_err());
        for cut in 1..valid.len() {
            assert!(decode_block_bounds(&valid[..cut]).is_err(), "cut at {cut}");
        }
        let mut trailing = valid.to_vec();
        trailing.push(0);
        assert!(decode_block_bounds(&trailing).is_err());
        // Out-of-order streams and empty runs cannot be written, nor read.
        assert!(
            encode_block_bounds(&BlockIndex {
                runs: vec![(2, vec![bound(0, 0, 1, 1)]), (2, vec![bound(0, 0, 1, 1)])],
            })
            .is_err()
        );
        assert!(
            encode_block_bounds(&BlockIndex {
                runs: vec![(1, Vec::new())],
            })
            .is_err()
        );
        assert!(decode_block_bounds(&[BLOCK_INDEX_FORMAT, 1, 1, 0]).is_err());
        // Runs of one stream, which the encoder cannot write, are rejected
        // by the decoder: patch the second run's stream delta to zero.
        let one = encode_block_bounds(&BlockIndex {
            runs: vec![(1, vec![bound(1, 1, 1, 1)])],
        })
        .unwrap();
        let mut two = encode_block_bounds(&BlockIndex {
            runs: vec![(1, vec![bound(1, 1, 1, 1)]), (2, vec![bound(1, 1, 1, 1)])],
        })
        .unwrap()
        .to_vec();
        two[one.len()] = 0;
        assert!(decode_block_bounds(&two).is_err());
    }

    #[test]
    fn block_index_keys_are_their_own_record_type() {
        let namespace = Namespace::new("default").unwrap();
        let segment = SegmentId::new(0, 3_600_000_000_000);
        let object = ObjectRef { id: 7, level: 2 };
        let key = block_index_key(&namespace, segment, object);
        assert_eq!(parse_record_prefix(&key).unwrap().2, RecordType::BlockIndex);
        assert_eq!(decode_block_index_key(&key).unwrap(), object);
        assert!(key.starts_with(&block_index_prefix(&namespace, segment)));
        // Distinct from the object's other records, so that nothing reading
        // those sees it.
        assert_ne!(key, directory_key(&namespace, segment, object));
        assert!(!key.starts_with(&directory_prefix(&namespace, segment)));
        assert!(!key.starts_with(&record_prefix(&namespace, segment, RecordType::Run)));
        assert!(decode_directory_key(&key).is_err());
    }

    fn arbitrary_index() -> impl Strategy<Value = BlockIndex> {
        proptest::collection::vec(
            (
                1u32..50,
                proptest::collection::vec(
                    (any::<i64>(), any::<u64>(), any::<u32>(), any::<u32>()),
                    1..20,
                ),
            ),
            0..8,
        )
        .prop_map(|runs| {
            let mut stream_id = 0u32;
            BlockIndex {
                runs: runs
                    .into_iter()
                    .map(|(gap, blocks)| {
                        stream_id += gap;
                        let blocks = blocks
                            .into_iter()
                            .map(|(min, span, rows, line_bytes)| BlockBound {
                                min_timestamp_ns: min,
                                max_timestamp_ns: min.saturating_add_unsigned(span),
                                rows,
                                line_bytes,
                                ..BlockBound::default()
                            })
                            .collect();
                        (stream_id, blocks)
                    })
                    .collect(),
            }
        })
    }

    proptest! {
        #[test]
        fn any_block_index_round_trips(index in arbitrary_index()) {
            let encoded = encode_block_bounds(&index).unwrap();
            prop_assert_eq!(decode_block_bounds(&encoded).unwrap(), index);
        }

        /// Decoding only some streams' runs is filtering the whole decode,
        /// and still rejects what is wrong with the runs it skips.
        #[test]
        fn decoding_some_streams_is_filtering_all_of_them(
            index in arbitrary_index(),
            pick in proptest::collection::vec(any::<bool>(), 8),
        ) {
            let encoded = encode_block_bounds(&index).unwrap();
            let streams = index
                .runs
                .iter()
                .zip(pick.iter().cycle())
                .filter(|(_, keep)| **keep)
                .map(|((stream, _), _)| *stream)
                .collect::<Vec<_>>();
            let expected = BlockIndex {
                runs: index
                    .runs
                    .iter()
                    .filter(|(stream, _)| streams.contains(stream))
                    .cloned()
                    .collect(),
            };
            prop_assert_eq!(decode_block_bounds_for(&encoded, Some(&streams)).unwrap(), expected);
            prop_assert_eq!(decode_block_bounds_for(&encoded, None).unwrap(), index);
            // A cut anywhere is an error whichever runs are wanted.
            for cut in 1..encoded.len().min(64) {
                prop_assert_eq!(
                    decode_block_bounds_for(&encoded[..cut], Some(&streams)).is_err(),
                    decode_block_bounds(&encoded[..cut]).is_err()
                );
            }
        }

        #[test]
        fn garbage_never_panics_the_block_index_decoder(bytes in proptest::collection::vec(any::<u8>(), 0..64)) {
            let _ = decode_block_bounds(&bytes);
        }
    }
}
