// Copyright 2026 Plural, Inc.
//
// SPDX-License-Identifier: AGPL-3.0-only

//! Incremental candidate listing and the page-time index give exactly
//! what listing every segment whole gives, while reading less.

use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use common::storage::config::{ObjectStoreConfig, SlateDbStorageConfig, StorageConfig};
use common::storage::rollup::RollupConfig;
use opentelemetry_proto::tonic::{
    common::v1::{AnyValue, KeyValue, any_value},
    trace::v1::{ResourceSpans, ScopeSpans, Span},
};

use super::query::{enumerated_candidates, execute_listed, listed_candidates};
use super::*;
use crate::PageConfig;

const SECOND: u64 = 1_000_000_000;
const HOUR: u64 = 3_600 * SECOND;
/// 2024-01-01.
const DAY: u64 = 19_723 * 24 * HOUR;

fn config(segment: Duration, read_cache: ReadCacheConfig) -> Config {
    Config {
        storage: StorageConfig::SlateDb(SlateDbStorageConfig {
            path: "traces-enumerate-test".to_owned(),
            object_store: ObjectStoreConfig::InMemory,
            settings_path: None,
            l0_flush_parallelism: None,
            block_cache: None,
            meta_cache: None,
            disk: Default::default(),
        }),
        segment_duration: segment,
        retention: None,
        page: PageConfig {
            target_size_bytes: 64 * 1024,
            max_size_bytes: 128 * 1024,
            max_traces: 4,
        },
        write_buffer: Default::default(),
        read_cache,
        compaction_memory_bytes: Config::default().compaction_memory_bytes,
        write_budget_bytes: Config::default().write_budget_bytes,
    }
}

fn no_read_cache() -> ReadCacheConfig {
    ReadCacheConfig {
        metadata_bytes: 0,
        postings_bytes: 0,
        pages_bytes: 0,
        locators_bytes: 0,
    }
}

fn namespace() -> Namespace {
    Namespace::new("tenant").unwrap()
}

fn id(id: u8) -> TraceId {
    TraceId::new([id; 16]).unwrap()
}

/// One span of trace `trace`, with string `k` and integer `n` attributes.
fn part(trace: u8, span: u8, start_ns: u64, k: &str, n: i64) -> Trace {
    let attribute = |key: &str, value| KeyValue {
        key: key.to_owned(),
        value: Some(AnyValue { value: Some(value) }),
    };
    Trace::new(
        id(trace),
        vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![Span {
                    trace_id: id(trace).as_bytes().to_vec(),
                    span_id: [trace, span, 0, 0, 0, 0, 0, 1].to_vec(),
                    name: format!("span-{}", span % 3),
                    start_time_unix_nano: start_ns,
                    end_time_unix_nano: start_ns + 1_000 + u64::from(span) * 7_000_000,
                    attributes: vec![
                        attribute("k", any_value::Value::StringValue(k.to_owned())),
                        attribute("n", any_value::Value::IntValue(n)),
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    )
    .unwrap()
}

fn rng(seed: u64) -> impl FnMut(u64) -> u64 {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    move |bound: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % bound
    }
}

const QUERIES: [&str; 8] = [
    "{}",
    r#"{ span.k = "v" }"#,
    r#"{ span.k = "v" && span.n = 1 }"#,
    r#"{ span.k = "v" || span.n = 2 }"#,
    "{ span.n > 0 }",
    r#"{ span.k = "v" } && { span.k = "w" }"#,
    r#"{ span.k = "w" } >> { span.n = 1 }"#,
    r#"{ span.k = "v" } | count() > 1"#,
];

/// Comparable outcome of a search.
fn outcome(result: Result<Vec<TraceQlResult>>) -> std::result::Result<Vec<String>, String> {
    result
        .map(|results| results.iter().map(|result| format!("{result:?}")).collect())
        .map_err(|error| error.to_string())
}

/// Asserts that every way of listing and searching `shards` gives what
/// listing them whole gives. Returns whether the listing stopped early
/// after its first chunk.
async fn assert_listing_matches(
    shards: &[&TraceDb],
    window: (u64, u64),
    query: &str,
    context: &str,
) -> bool {
    let namespace = namespace();
    let listed = listed_candidates(shards, &namespace, window, query, QueryOptions::default())
        .await
        .unwrap();
    let mut stopped = false;
    for (chunk, full) in [(1, false), (5, false), (64, false), (1_000, true)] {
        let (groups, first, last) =
            enumerated_candidates(shards, &namespace, window, query, (chunk, full))
                .await
                .unwrap();
        assert_eq!(
            groups, listed,
            "{context} {query} chunk {chunk} full {full}"
        );
        assert_eq!(last.late_parts, 0, "{context} {query}");
        assert!(last.full || !full, "{context} {query}");
        stopped |= first.scanned < first.segments;
    }
    for (limit, max_candidate_traces) in [(1, 10_000), (3, 4), (7, 10_000), (1_000, 10_000)] {
        let options = QueryOptions {
            limit,
            max_concurrency: 2,
            max_candidate_traces,
            ..QueryOptions::default()
        };
        let early =
            execute_traceql::<TraceQlResult>(shards, None, &namespace, window, query, options);
        let whole =
            execute_listed::<TraceQlResult>(shards, &namespace, window, query, options, None);
        assert_eq!(
            outcome(early.await),
            outcome(whole.await),
            "{context} {query} limit {limit} max {max_candidate_traces}"
        );
        let summaries =
            execute_traceql::<TraceSummary>(shards, None, &namespace, window, query, options)
                .await
                .map_err(|error| error.to_string());
        let whole_summaries =
            execute_listed::<TraceSummary>(shards, &namespace, window, query, options, None)
                .await
                .map_err(|error| error.to_string());
        assert_eq!(summaries, whole_summaries, "{context} {query} summaries");

        let ids = traceql_candidate_ids(shards, None, &namespace, window, query, options)
            .await
            .unwrap();
        let cap = max_candidate_traces.saturating_add(search_batch_max());
        assert_eq!(
            ids,
            listed
                .iter()
                .take(cap)
                .map(|group| group.trace_id)
                .collect::<Vec<_>>(),
            "{context} {query} candidate ids"
        );
        let run = ids.iter().copied().step_by(2).take(9).collect::<Vec<_>>();
        if !run.is_empty() {
            let early = execute_traceql_ids::<TraceQlResult>(
                shards, None, &namespace, window, &run, query, options,
            );
            let whole = execute_listed::<TraceQlResult>(
                shards,
                &namespace,
                window,
                query,
                options,
                Some(&run),
            );
            assert_eq!(
                outcome(early.await),
                outcome(whole.await),
                "{context} {query} ids"
            );
        }
    }
    stopped
}

/// Traces over forty ten-second segments on two shards, continued by later
/// flushes in other segments (often starting earlier) and some split
/// across the shards, as a routing cutover splits them.
async fn write_shards(seed: u64, shards: &[&TraceDb]) {
    let mut next = rng(seed);
    for write in 0..4u8 {
        let mut batches = vec![Vec::new(); shards.len()];
        for trace in 1..=80u8 {
            if write > 0 && next(3) != 0 {
                continue;
            }
            let shard = if trace % 7 == 0 {
                next(2) as usize
            } else {
                usize::from(trace % 2)
            };
            let k = if next(2) == 0 { "v" } else { "w" };
            let start = next(400) * SECOND + next(SECOND);
            let span = write * 8 + (next(8) as u8);
            batches[shard].push(part(trace, span, start, k, next(3) as i64));
        }
        for (shard, batch) in shards.iter().zip(batches) {
            if !batch.is_empty() {
                shard
                    .write(&namespace(), vec![TraceBatch::new(batch)])
                    .await
                    .unwrap();
            }
        }
    }
}

#[tokio::test]
async fn listing_as_it_goes_matches_listing_whole() {
    let mut stopped = 0;
    for seed in 1..=4u64 {
        let segment = Duration::from_secs(10);
        let left = TraceDb::open(config(segment, ReadCacheConfig::default()))
            .await
            .unwrap();
        let right = TraceDb::open(config(segment, ReadCacheConfig::default()))
            .await
            .unwrap();
        write_shards(seed, &[&left, &right]).await;
        for window in [
            (0, 410 * SECOND),
            (95 * SECOND, 260 * SECOND),
            (37 * SECOND, 38 * SECOND),
        ] {
            for query in QUERIES {
                for shards in [&[&left][..], &[&left, &right][..]] {
                    let context = format!("seed {seed} window {window:?} shards {}", shards.len());
                    stopped +=
                        usize::from(assert_listing_matches(shards, window, query, &context).await);
                }
            }
        }
        left.close().await.unwrap();
        right.close().await.unwrap();
    }
    assert!(stopped > 0, "no listing stopped early");
}

/// A group starts at its earliest kept part, which can lie past the scan's
/// bound when an earlier part on another shard is dropped; it must wait for
/// the traces that start before it there.
#[tokio::test]
async fn groups_starting_past_the_bound_wait_for_the_scan() {
    let segment = Duration::from_secs(10);
    let left = TraceDb::open(config(segment, ReadCacheConfig::default()))
        .await
        .unwrap();
    let right = TraceDb::open(config(segment, ReadCacheConfig::default()))
        .await
        .unwrap();
    // Trace 1's early part on the right shard is posted by `k = "v"`, which
    // drives there, but no clause confirms it, so an existential query drops
    // it; its part on the left starts at 155 s. Fifteen right segments and
    // then the left one at 150 s fill the first scan, leaving trace 2, which
    // starts at 151 s on the right, unscanned.
    let mut fillers = vec![part(1, 0, SECOND, "v", 0)];
    fillers.extend(
        (1..15u8).map(|segment| part(10 + segment, 0, u64::from(segment) * 10 * SECOND, "w", 1)),
    );
    fillers.push(part(2, 0, 151 * SECOND, "v", 1));
    right
        .write(&namespace(), vec![TraceBatch::new(fillers)])
        .await
        .unwrap();
    left.write(
        &namespace(),
        vec![TraceBatch::new(vec![
            part(1, 1, 155 * SECOND, "v", 1),
            part(3, 0, 156 * SECOND, "w", 1),
            part(4, 0, 157 * SECOND, "w", 1),
        ])],
    )
    .await
    .unwrap();
    let query = r#"{ span.k = "v" && span.n = 1 }"#;
    let shards = [&left, &right];
    let (groups, ..) =
        enumerated_candidates(&shards, &namespace(), (0, 300 * SECOND), query, (1, false))
            .await
            .unwrap();
    assert_eq!(
        groups
            .iter()
            .map(|group| group.trace_id)
            .collect::<Vec<_>>(),
        [id(2), id(1)]
    );
    assert_listing_matches(&shards, (0, 300 * SECOND), query, "past the bound").await;
    left.close().await.unwrap();
    right.close().await.unwrap();
}

/// Reads of one data segment's records by record type, counting every
/// record a scan yields and every get.
struct CountingStorage {
    inner: Arc<dyn StorageRead>,
    scope: Bytes,
    reads: Arc<[AtomicUsize; 8]>,
}

struct CountingIterator {
    inner: Box<dyn common::storage::StorageIterator + Send + 'static>,
    scope: Bytes,
    reads: Arc<[AtomicUsize; 8]>,
}

fn count(scope: &Bytes, reads: &[AtomicUsize; 8], key: &[u8]) {
    if let Some(&record_type) = key
        .strip_prefix(scope.as_ref())
        .and_then(|rest| rest.first())
        && let Some(reads) = reads.get(usize::from(record_type))
    {
        reads.fetch_add(1, Relaxed);
    }
}

#[async_trait]
impl common::storage::StorageIterator for CountingIterator {
    async fn next(&mut self) -> common::storage::StorageResult<Option<common::storage::Record>> {
        let record = self.inner.next().await?;
        if let Some(record) = &record {
            count(&self.scope, &self.reads, &record.key);
        }
        Ok(record)
    }
}

#[async_trait]
impl StorageRead for CountingStorage {
    async fn get(
        &self,
        key: Bytes,
    ) -> common::storage::StorageResult<Option<common::storage::Record>> {
        count(&self.scope, &self.reads, &key);
        self.inner.get(key).await
    }

    async fn scan_iter(
        &self,
        range: BytesRange,
    ) -> common::storage::StorageResult<Box<dyn common::storage::StorageIterator + Send + 'static>>
    {
        self.inner.scan_iter(range).await
    }

    async fn scan_prefix_iter(
        &self,
        prefix: Bytes,
        subrange: BytesRange,
        filter_context: Option<slatedb::FilterContext>,
    ) -> common::storage::StorageResult<Box<dyn common::storage::StorageIterator + Send + 'static>>
    {
        let inner = self
            .inner
            .scan_prefix_iter(prefix, subrange, filter_context)
            .await?;
        Ok(Box::new(CountingIterator {
            inner,
            scope: self.scope.clone(),
            reads: Arc::clone(&self.reads),
        }))
    }

    fn slate_read(&self) -> Option<common::storage::slate::SlateReadHandle> {
        self.inner.slate_read()
    }
}

/// Counts reads of `segment`'s records from now on.
fn count_reads(db: &mut TraceDb, segment: SegmentId) -> Arc<[AtomicUsize; 8]> {
    let reads = Arc::new(std::array::from_fn(|_| AtomicUsize::new(0)));
    db.storage = Arc::new(CountingStorage {
        inner: Arc::clone(&db.storage),
        scope: segment_prefix(&namespace(), segment),
        reads: Arc::clone(&reads),
    });
    reads
}

fn take_reads(reads: &[AtomicUsize; 8]) -> [usize; 8] {
    std::array::from_fn(|index| reads[index].swap(0, Relaxed))
}

const METADATA: usize = 2;
const POSTING: usize = 5;
const PAGE_TIMES: usize = 7;

#[tokio::test]
async fn listing_reads_and_holds_what_the_limit_needs_not_the_window() {
    let segment = Duration::from_secs(10);
    let mut db = TraceDb::open(config(segment, no_read_cache()))
        .await
        .unwrap();
    // Eight traces in each of thirty segments.
    for segment in 0..30u64 {
        let batch = (0..8u64)
            .map(|offset| {
                let trace = segment * 8 + offset + 1;
                part(
                    trace as u8,
                    segment as u8,
                    segment * 10 * SECOND + offset,
                    "v",
                    1,
                )
            })
            .collect::<Vec<_>>();
        db.write(&namespace(), vec![TraceBatch::new(batch)])
            .await
            .unwrap();
    }
    let window = (0, 300 * SECOND);
    for query in ["{}", r#"{ span.k = "v" }"#] {
        let (_, first, _) = enumerated_candidates(&[&db], &namespace(), window, query, (32, false))
            .await
            .unwrap();
        let (_, whole, _) = enumerated_candidates(&[&db], &namespace(), window, query, (32, true))
            .await
            .unwrap();
        assert_eq!(first.segments, 30, "{query}");
        assert!(
            first.scanned <= 2 * SEGMENT_SCAN_CONCURRENCY,
            "{query} {first:?}"
        );
        assert!(first.held_peak <= 8 * first.scanned, "{query} {first:?}");
        assert!(first.head_lookups <= 64, "{query} {first:?}");
        assert_eq!(whole.held_peak, 240, "{query} {whole:?}");
        assert!(
            first.bytes_peak * 3 < whole.bytes_peak,
            "{query} {first:?} {whole:?}"
        );
    }

    // A whole search reads the metadata of the segments the limit needs.
    let mut counted = Vec::new();
    for segment in [0, 15, 29] {
        let reads = count_reads(
            &mut db,
            SegmentId::new(segment * 10 * SECOND as i64, 10 * SECOND as i64),
        );
        let results = db
            .query_traceql(
                &namespace(),
                window.0,
                window.1,
                "{}",
                QueryOptions {
                    limit: 5,
                    ..QueryOptions::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(results.len(), 5);
        counted.push(take_reads(&reads)[METADATA]);
    }
    // Two pages of four traces each in the first segment.
    assert_eq!(counted, [2, 0, 0], "metadata records read by segment");
    db.close().await.unwrap();
}

#[tokio::test]
async fn listing_beyond_the_candidate_budget_fails_with_read_backpressure() {
    let segment = Duration::from_secs(10);
    let mut db = TraceDb::open(config(segment, ReadCacheConfig::default()))
        .await
        .unwrap();
    let batch = (1..=200u8)
        .map(|trace| part(trace, 0, u64::from(trace) * SECOND, "v", 1))
        .collect::<Vec<_>>();
    db.write(&namespace(), vec![TraceBatch::new(batch)])
        .await
        .unwrap();
    db.candidate_budget = query::CandidateBudget::new(0);
    let error = db
        .query_traceql(
            &namespace(),
            0,
            300 * SECOND,
            "{}",
            QueryOptions {
                limit: 1_000,
                ..QueryOptions::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(error, Error::ReadBackpressure), "{error:?}");
    assert_eq!(error.reason(), "read_backpressure");
    // A limited search over the first segment holds a few candidates.
    db.candidate_budget = query::CandidateBudget::new(64 << 10);
    let found = db
        .query_traceql(&namespace(), 0, 9 * SECOND, "{}", QueryOptions::default())
        .await
        .unwrap();
    assert_eq!(found.len(), 9);
    db.close().await.unwrap();
}

/// A listing reserves the candidate budget for a slice before it reads it,
/// so one with no room is turned away before reading any page metadata.
#[tokio::test]
async fn a_listing_without_room_is_refused_before_it_reads() {
    let segment = Duration::from_secs(10);
    let mut db = TraceDb::open(config(segment, no_read_cache()))
        .await
        .unwrap();
    let batch = (1..=20u8)
        .map(|trace| part(trace, 0, u64::from(trace) * SECOND / 4, "v", 1))
        .collect::<Vec<_>>();
    db.write(&namespace(), vec![TraceBatch::new(batch)])
        .await
        .unwrap();
    let reads = count_reads(&mut db, segment_for(0, 10 * SECOND));
    // Room for less than one segment's reservation.
    db.candidate_budget = query::CandidateBudget::new(0);
    let error = db
        .query_traceql(&namespace(), 0, 9 * SECOND, "{}", QueryOptions::default())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::ReadBackpressure), "{error:?}");
    assert_eq!(
        take_reads(&reads)[METADATA],
        0,
        "metadata read before refusal"
    );
    // With room, it reads.
    db.candidate_budget = query::CandidateBudget::new(query::CANDIDATE_BUDGET_BYTES);
    let found = db
        .query_traceql(&namespace(), 0, 9 * SECOND, "{}", QueryOptions::default())
        .await
        .unwrap();
    assert_eq!(found.len(), 20);
    assert!(take_reads(&reads)[METADATA] > 0);
    db.close().await.unwrap();
}

/// Candidates are charged page by page as a scan reads them: a scan whose
/// candidates outgrow what it reserved and the budget's room is refused
/// partway through its segment, not after reading all of it.
#[tokio::test]
async fn a_scan_is_refused_as_it_outgrows_the_budget_not_after() {
    let segment = Duration::from_secs(10);
    let mut db = TraceDb::open(config(segment, no_read_cache()))
        .await
        .unwrap();
    // Forty pages of six traces in one segment, one page per flush.
    for page in 0..40u8 {
        let batch = (0..6u8)
            .map(|offset| {
                let trace = page * 6 + offset + 1;
                part(trace, 0, u64::from(trace) * SECOND / 32, "v", 1)
            })
            .collect::<Vec<_>>();
        db.write(&namespace(), vec![TraceBatch::new(batch)])
            .await
            .unwrap();
    }
    let first = segment_for(0, 10 * SECOND);
    let window = (0, 9 * SECOND);
    let reads = count_reads(&mut db, first);
    for query in ["{}", r#"{ span.k = "v" }"#] {
        // With room, the scan finds all of them.
        let found = query::metered_scan(&db, &namespace(), &[first], window, query, (1 << 30, 0))
            .await
            .unwrap();
        assert_eq!(found, 240, "{query}");
        let whole = take_reads(&reads)[METADATA];
        assert!(whole >= 40, "{query}: {whole}");
        // With the budget's one unit all but full, it gives way early.
        let unit = 64 << 10;
        let error = query::metered_scan(
            &db,
            &namespace(),
            &[first],
            window,
            query,
            (unit, unit - 2_000),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(error, Error::ReadBackpressure),
            "{query} {error:?}"
        );
        let read = take_reads(&reads)[METADATA];
        assert!(
            read * 2 < whole,
            "{query}: {read} metadata reads before refusal, {whole} for the whole segment"
        );
    }
    db.close().await.unwrap();
}

/// A listing made to scan everything before settling anything, as while a
/// rollup is pending, still reads and charges the range a slice at a time
/// rather than all at once, and lists what the whole listing does.
#[tokio::test]
async fn a_full_listing_reads_and_charges_its_range_in_slices() {
    let segment = Duration::from_secs(10);
    let db = TraceDb::open(config(segment, ReadCacheConfig::default()))
        .await
        .unwrap();
    // A trace in each of forty segments.
    let batch = (0..40u8)
        .map(|trace| part(trace + 1, 0, u64::from(trace) * 10 * SECOND, "v", 1))
        .collect::<Vec<_>>();
    db.write(&namespace(), vec![TraceBatch::new(batch)])
        .await
        .unwrap();
    let range = (0, 400 * SECOND);
    let whole =
        query::listed_candidates(&[&db], &namespace(), range, "{}", QueryOptions::default())
            .await
            .unwrap();
    let (groups, first, last) =
        query::enumerated_candidates(&[&db], &namespace(), range, "{}", (5, true))
            .await
            .unwrap();
    assert_eq!(groups, whole);
    assert!(first.full);
    assert_eq!(last.scanned, 40);
    assert!(last.scans > 1, "the range was read in one scan: {last:?}");
    db.close().await.unwrap();
}

/// A day of traces in hourly segments, a fifth continued by a later flush
/// in another hour.
async fn write_day(db: &TraceDb, seed: u64) {
    let mut next = rng(seed);
    for write in 0..3u8 {
        let mut batch = Vec::new();
        for trace in 1..=120u8 {
            if write > 0 && next(5) != 0 {
                continue;
            }
            let hour = if write == 0 {
                u64::from(trace) % 24
            } else {
                next(24)
            };
            let k = if next(2) == 0 { "v" } else { "w" };
            let start = DAY + hour * HOUR + next(HOUR);
            batch.push(part(
                trace,
                write * 16 + trace % 7,
                start,
                k,
                next(3) as i64,
            ));
        }
        db.write(&namespace(), vec![TraceBatch::new(batch)])
            .await
            .unwrap();
    }
    db.flush().await.unwrap();
    db.rollup_writer().unwrap().flush_memtable().await.unwrap();
}

/// Every page-time index record in `segments`.
async fn page_time_keys(db: &TraceDb, segments: &[SegmentId]) -> Vec<Bytes> {
    let mut keys = Vec::new();
    for &segment in segments {
        let mut records = db
            .storage
            .scan_prefix_iter(
                page_times_prefix(&namespace(), segment),
                BytesRange::unbounded(),
                None,
            )
            .await
            .unwrap();
        while let Some(record) = records.next().await.unwrap() {
            keys.push(record.key);
        }
    }
    keys
}

async fn search(db: &TraceDb, window: (u64, u64), query: &str, limit: usize) -> Vec<String> {
    outcome(
        db.query_traceql(
            &namespace(),
            window.0,
            window.1,
            query,
            QueryOptions {
                limit,
                max_concurrency: 2,
                ..QueryOptions::default()
            },
        )
        .await,
    )
    .unwrap()
}

fn hours(width: u64) -> Vec<SegmentId> {
    (0..24 / width)
        .map(|index| SegmentId::new((DAY + index * width * HOUR) as i64, (width * HOUR) as i64))
        .collect()
}

#[tokio::test]
async fn rolled_up_and_interrupted_rollups_list_as_whole_listings_do() {
    let windows = [
        (DAY, DAY + 24 * HOUR),
        (DAY + 5 * HOUR + 600 * SECOND, DAY + 6 * HOUR),
        (DAY + 3 * HOUR, DAY + 9 * HOUR),
    ];
    for seed in 1..=2u64 {
        let db = TraceDb::open(config(
            Duration::from_secs(3_600),
            ReadCacheConfig::default(),
        ))
        .await
        .unwrap();
        write_day(&db, seed).await;
        // Windows of the day rolled up as it goes, the rest left hourly.
        let rollup = RollupConfig {
            copy_buffer_bytes: 4 << 10,
            ..RollupConfig::default()
        };
        assert!(
            db.rollup_at(&rollup, (DAY + 13 * HOUR) as i64)
                .await
                .unwrap()
                > 0
        );
        // Late writes go to the rollups that now take them.
        let late = (1..=30u8)
            .map(|trace| part(trace, 60, DAY + u64::from(trace % 24) * HOUR + 17, "v", 2))
            .collect::<Vec<_>>();
        db.write(&namespace(), vec![TraceBatch::new(late)])
            .await
            .unwrap();
        for window in windows {
            for query in QUERIES {
                let context = format!("seed {seed} rolled {window:?}");
                assert_listing_matches(&[&db], window, query, &context).await;
            }
        }
        // A rollup interrupted before its seal lists every segment first.
        db.rollup_writer()
            .unwrap()
            .apply(vec![RecordOp::put_with_ttl(
                common::storage::rollup::marker_key(
                    crate::codec::KEY_SCOPE,
                    &namespace(),
                    common::storage::rollup::Marker::Pending,
                    SegmentId::new(DAY as i64, 24 * HOUR as i64),
                ),
                Bytes::new(),
                Ttl::NoExpiry,
            )])
            .await
            .unwrap();
        db.rollup_writer().unwrap().flush_memtable().await.unwrap();
        let (_, first, _) =
            enumerated_candidates(&[&db], &namespace(), windows[0], "{}", (1, false))
                .await
                .unwrap();
        assert!(first.full);
        for query in QUERIES {
            assert_listing_matches(&[&db], windows[0], query, "pending").await;
        }
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn page_time_index_reads_less_of_a_rollup_and_matches_legacy_segments() {
    let mut db = TraceDb::open(config(Duration::from_secs(3_600), no_read_cache()))
        .await
        .unwrap();
    write_day(&db, 7).await;
    let rollup = RollupConfig {
        copy_buffer_bytes: 4 << 10,
        ..RollupConfig::default()
    };
    assert_eq!(
        db.rollup_at(&rollup, (DAY + 26 * HOUR) as i64)
            .await
            .unwrap(),
        1
    );
    let day = SegmentId::new(DAY as i64, 24 * HOUR as i64);
    assert_eq!(db.rollups(&namespace()).sealed(), &[day]);
    let indexed = page_time_keys(&db, &[day]).await;
    assert!(indexed.len() > 1, "{} page-time records", indexed.len());

    let narrow = (DAY + 5 * HOUR, DAY + 6 * HOUR - 1);
    let cases = [
        ("{}", narrow),
        (r#"{ span.k = "v" }"#, narrow),
        (r#"{ span.k = "v" && span.n = 1 }"#, narrow),
        ("{ span.n > 0 }", narrow),
        ("{}", (DAY, DAY + 24 * HOUR)),
        (r#"{ span.k = "w" }"#, (DAY + 22 * HOUR, DAY + 23 * HOUR)),
    ];
    let reads = count_reads(&mut db, day);
    let mut with_index = Vec::new();
    for (query, window) in cases {
        let found = search(&db, window, query, 1_000).await;
        with_index.push((found, take_reads(&reads)));
    }

    // A legacy segment: written by a release without the index.
    db.rollup_writer()
        .unwrap()
        .apply(indexed.iter().cloned().map(RecordOp::Delete).collect())
        .await
        .unwrap();
    assert!(page_time_keys(&db, &[day]).await.is_empty());
    take_reads(&reads);
    let mut legacy = Vec::new();
    for (query, window) in cases {
        let found = search(&db, window, query, 1_000).await;
        legacy.push((found, take_reads(&reads)));
    }
    for (((query, window), (indexed, indexed_reads)), (legacy, legacy_reads)) in
        cases.iter().zip(&with_index).zip(&legacy)
    {
        assert_eq!(indexed, legacy, "{query} {window:?}");
        assert!(!indexed.is_empty(), "{query} {window:?}");
        assert_eq!(legacy_reads[PAGE_TIMES], 0);
        let narrow = *window == narrow;
        let (metadata, postings) = (indexed_reads[METADATA], indexed_reads[POSTING]);
        if narrow {
            assert!(
                metadata * 3 < legacy_reads[METADATA],
                "{query}: {metadata} vs {} metadata records",
                legacy_reads[METADATA]
            );
        } else if window.1 - window.0 > 2 * HOUR {
            // A window covering the segment does not read the index.
            assert_eq!(indexed_reads[PAGE_TIMES], 0, "{query}");
        }
        assert!(postings <= legacy_reads[POSTING], "{query}");
        assert!(metadata <= legacy_reads[METADATA], "{query}");
    }
    // An exact predicate's postings are read only over the window's pages.
    assert!(
        with_index[1].1[POSTING] * 3 < legacy[1].1[POSTING],
        "{} vs {} posting records",
        with_index[1].1[POSTING],
        legacy[1].1[POSTING]
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn malformed_page_time_records_are_ignored() {
    let db = TraceDb::open(config(
        Duration::from_secs(3_600),
        ReadCacheConfig::default(),
    ))
    .await
    .unwrap();
    write_day(&db, 3).await;
    let hourly = hours(1);
    let keys = page_time_keys(&db, &hourly).await;
    assert!(!keys.is_empty());
    let windows = [
        (DAY + 5 * HOUR + 60 * SECOND, DAY + 5 * HOUR + 900 * SECOND),
        (DAY, DAY + 3 * HOUR),
    ];
    let mut expected = Vec::new();
    for window in windows {
        for query in QUERIES {
            expected.push(search(&db, window, query, 1_000).await);
        }
    }
    // An unknown version, a truncated record and an empty one.
    let mut unknown = encode_page_times(&[(1, 2); 64]).unwrap().to_vec();
    unknown[0] = 2;
    let values = [
        Bytes::from(unknown),
        encode_page_times(&[(DAY, DAY + 1), (DAY, DAY + 1)])
            .unwrap()
            .slice(..4),
        Bytes::new(),
    ];
    let ops = keys
        .iter()
        .enumerate()
        .map(|(index, key)| {
            RecordOp::put_with_ttl(
                key.clone(),
                values[index % values.len()].clone(),
                Ttl::NoExpiry,
            )
        })
        .collect();
    db.rollup_writer().unwrap().apply(ops).await.unwrap();
    for value in &values {
        assert_eq!(decode_page_times(value), None);
    }
    let mut found = Vec::new();
    for window in windows {
        for query in QUERIES {
            found.push(search(&db, window, query, 1_000).await);
        }
    }
    assert_eq!(found, expected);
    for segment in hourly {
        assert!(
            db.page_filter(&namespace(), segment, windows[0])
                .await
                .unwrap()
                .is_none()
        );
    }
    db.close().await.unwrap();
}

#[test]
fn page_times_round_trip() {
    let pages = [(5, 9), (5, 5), (0, u64::MAX), (u64::MAX, u64::MAX)];
    for pages in [&pages[..1], &pages[..2], &pages[..]] {
        assert_eq!(
            decode_page_times(&encode_page_times(pages).unwrap()).as_deref(),
            Some(pages)
        );
    }
    assert!(encode_page_times(&[(9, 5)]).is_err());
    let encoded = encode_page_times(&pages).unwrap();
    for end in 0..encoded.len() {
        assert_eq!(decode_page_times(&encoded[..end]), None);
    }
    let mut longer = encoded.to_vec();
    longer.push(0);
    assert_eq!(decode_page_times(&longer), None);
    assert_eq!(decode_page_times(&[1, 0]), None);
}
