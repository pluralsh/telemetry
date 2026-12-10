//! In-process LogQL execution over [`LogDb`](crate::LogDb).

use std::borrow::Cow;
use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;
use std::ops::ControlFlow;
use std::rc::Rc;
use std::sync::{Arc, LazyLock};

use foldhash::{HashMap, HashMapExt, HashSet, HashSetExt};
use futures::{FutureExt, StreamExt, TryStreamExt, stream};
use regex::Regex;
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;

use crate::analyzer::DEFAULT_ANALYZER;
use crate::db::{Boundaries, MetadataNeeds, PageBudget, SampleRead, ScanTargets, StreamFilter};
use crate::logql::{
    self, BinaryModifier, BinaryOp, ComparisonOp, Conversion, Expr, FilterValue, FormatAssignment,
    FormatValue, Grouping, IpPattern, LabelFilterExpr, LabelPredicate, LineFilter, LineFilterOp,
    LineFilterTerm, LogExpr, MatchOp, ParserExpression, ParserStage, PipelineStage, Query, RangeOp,
    Unwrap, VectorMatching, VectorOp,
};
use crate::search::{SCORE_METADATA_FIELD, interior_terms, query_terms, source_matches};
use crate::{Error, Label, Labels, LogDb, LogEntry, Namespace, Result};

mod columnar;
pub(crate) use columnar::{BatchSlice, ColumnBatch, StreamBatches, Tie};
mod label_regex;
mod metric;
pub(crate) mod parallel;
mod pipeline;
pub(crate) use pipeline::is_error_label;
mod regex_cache;
pub(crate) mod template;
mod units;

use label_regex::*;
use metric::*;
use pipeline::*;
use regex_cache::*;
use units::*;

/// Ordering of log entries returned by a streams query.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Direction {
    #[default]
    Forward,
    Backward,
}

pub const DEFAULT_INSTANT_LOG_LOOKBACK_NS: i64 = 30_000_000_000;

const ERROR_LABEL: &str = "__error__";
const ERROR_DETAILS_LABEL: &str = "__error_details__";
const PRESERVE_ERROR_LABEL: &str = "__preserve_error__";

/// A parsed LogQL request. Log bounds are `[start_ns, end_ns)`; metric
/// evaluations use LogQL's `(evaluation-range, evaluation]` windows.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct QueryRequest {
    pub query: String,
    pub start_ns: i64,
    pub end_ns: i64,
    /// `None` is an instant query evaluated at `end_ns`.
    pub step_ns: Option<i64>,
}

impl QueryRequest {
    /// Constructs an instant metric request evaluated at `timestamp_ns`.
    pub fn instant(query: impl Into<String>, timestamp_ns: i64) -> Self {
        Self {
            query: query.into(),
            start_ns: timestamp_ns,
            end_ns: timestamp_ns,
            step_ns: None,
        }
    }

    /// Constructs Loki's instant log request with its default 30-second
    /// lookback and an exclusive evaluation-time upper bound.
    pub fn instant_logs(query: impl Into<String>, timestamp_ns: i64) -> Self {
        Self::instant_logs_with_lookback(query, timestamp_ns, DEFAULT_INSTANT_LOG_LOOKBACK_NS)
    }

    pub fn instant_logs_with_lookback(
        query: impl Into<String>,
        timestamp_ns: i64,
        lookback_ns: i64,
    ) -> Self {
        Self {
            query: query.into(),
            start_ns: timestamp_ns.saturating_sub(lookback_ns),
            end_ns: timestamp_ns,
            step_ns: None,
        }
    }

    pub fn range(query: impl Into<String>, start_ns: i64, end_ns: i64, step_ns: i64) -> Self {
        Self {
            query: query.into(),
            start_ns,
            end_ns,
            step_ns: Some(step_ns),
        }
    }

    /// Rounds a metric range query out to step multiples (start down, end
    /// up), as Loki's query frontend does before splitting, so every step
    /// lands on a multiple of the step whatever bounds were requested. The
    /// engine itself evaluates the bounds it is given, like Loki's.
    pub fn frontend_step_aligned(mut self) -> Self {
        let Some(step) = self.step_ns else {
            return self;
        };
        let metric =
            logql::parse(&self.query).is_ok_and(|query| !matches!(query.value, Expr::Log(_)));
        if !metric {
            return self;
        }
        self.start_ns -= self.start_ns.rem_euclid(step);
        if let remainder @ 1.. = self.end_ns.rem_euclid(step) {
            self.end_ns = self.end_ns.saturating_add(step - remainder);
        }
        self
    }
}

/// Resource and presentation controls for one query.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct QueryOptions {
    pub limit: usize,
    pub direction: Direction,
    /// Maximum distinct stored objects a planned query may touch. Sparse
    /// ranges within one object do not each consume another page.
    pub max_pages: usize,
    pub max_concurrency: usize,
    pub max_in_flight_bytes: usize,
    /// Reads only rows with `start <= timestamp < end`, as one fragment of
    /// a shard read split by row time. Bucketing, lookback and the query's
    /// own range are unchanged.
    pub row_time: Option<(i64, i64)>,
}

impl Default for QueryOptions {
    fn default() -> Self {
        Self {
            limit: 1_000,
            direction: Direction::Forward,
            max_pages: 10_000,
            max_concurrency: 16,
            max_in_flight_bytes: 128 * 1024 * 1024,
            row_time: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LogStream {
    pub labels: Labels,
    pub entries: Vec<LogEntry>,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Sample {
    pub timestamp_ns: i64,
    pub value: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct VectorSample {
    pub labels: Labels,
    pub sample: Sample,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MatrixSeries {
    pub labels: Labels,
    pub samples: Vec<Sample>,
}

/// Loki-compatible result categories.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "result_type", content = "result", rename_all = "lowercase")]
pub enum QueryResult {
    Streams(Vec<LogStream>),
    Vector(Vec<VectorSample>),
    Matrix(Vec<MatrixSeries>),
    Scalar(Sample),
}

/// A row a log query may return; built only for rows that can be among the
/// first `limit`.
struct LogLine {
    timestamp_ns: i64,
    line: String,
    labels: LabelMap,
    metadata: BTreeMap<String, String>,
    /// Loki's hash of the stored stream's labels.
    stream: u64,
}

#[derive(Clone)]
struct Point {
    /// Shared with the range series it came from, since a series yields a
    /// point at every step its window covers.
    labels: LabelMap,
    value: f64,
}

enum Value {
    Scalar(f64),
    Vector(Vec<Point>),
}

impl LogDb {
    /// Parse, plan, and execute a LogQL query against this database.
    pub async fn query(
        &self,
        namespace: &Namespace,
        request: &QueryRequest,
        options: QueryOptions,
    ) -> Result<QueryResult> {
        validate_request(request, &options)?;
        let query =
            logql::parse(&request.query).map_err(|error| Error::Query(error.to_string()))?;
        let plan = ScanPlan::new(request, &query, &options)?;
        let budget = PageBudget::new(options.max_pages);
        let loaded = plan.load(self, namespace, &budget, None).await?;
        plan.finish(vec![loaded], options)
    }
}

/// Storage-facing decisions for one query, shared by every database read.
pub(crate) struct ScanPlan<'a> {
    request: &'a QueryRequest,
    query: &'a Query,
    pub(crate) scan_start: i64,
    /// The end of the range to read; the query's end, or an earlier one
    /// when reading only a fragment's row time.
    pub(crate) scan_end: i64,
    /// Rows outside `start <= timestamp < end` belong to another fragment.
    pub(crate) row_time: Option<(i64, i64)>,
    pub(crate) streams: StreamFilter,
    indexed_terms: Option<Vec<String>>,
    /// Set for metric queries that read no lines.
    lineless: Option<SampleRead>,
    limit: usize,
    direction: Direction,
    /// Owned copies for pipeline workers, which outlive any borrow.
    shared: Option<Arc<(Query, QueryRequest)>>,
}

impl<'a> ScanPlan<'a> {
    pub(crate) fn new(
        request: &'a QueryRequest,
        query: &'a Query,
        options: &QueryOptions,
    ) -> Result<Self> {
        let lineless = lineless_read(query, request)?;
        let labels = lineless.as_ref().and_then(|_| lineless_labels(query));
        let scan_start = request.start_ns.saturating_sub(max_lookback(query)?);
        let (scan_start, scan_end) = match options.row_time {
            Some((start, end)) => (scan_start.max(start), request.end_ns.min(end)),
            None => (scan_start, request.end_ns),
        };
        Ok(Self {
            scan_start,
            scan_end,
            row_time: options.row_time,
            shared: parallel::enabled().then(|| Arc::new((query.clone(), request.clone()))),
            request,
            query,
            streams: stream_filter(query)?
                .with_line_keep(Pipelines::new(query, request)?.line_keep().map(Arc::new))
                .with_labels(labels)
                .with_summaries(lineless.as_ref())
                .with_limit(Some(options.limit)),
            indexed_terms: indexed_match_terms(query),
            lineless,
            limit: options.limit,
            direction: options.direction,
        })
    }

    async fn load(
        &self,
        database: &LogDb,
        namespace: &Namespace,
        budget: &PageBudget,
        targets: Option<ScanTargets>,
    ) -> Result<columnar::ColumnarSink<'a>> {
        columnar::load(database, namespace, self, budget, targets).await
    }

    /// [`Self::load`], for profiles timing it apart from listing.
    #[cfg(test)]
    pub(crate) async fn load_targets(
        &self,
        database: &LogDb,
        namespace: &Namespace,
        budget: &PageBudget,
        targets: ScanTargets,
    ) -> Result<()> {
        self.load(database, namespace, budget, Some(targets))
            .await
            .map(drop)
    }

    fn finish(
        &self,
        loaded: Vec<columnar::ColumnarSink<'a>>,
        options: QueryOptions,
    ) -> Result<QueryResult> {
        columnar::evaluate(self, loaded, options)
    }

    /// Unindexed log queries return the first `limit` rows by timestamp, so
    /// reads stop once that many rows survive the pipeline and loaded rows
    /// have already been through it.
    fn early_stop_log(&self) -> Option<&'a LogExpr> {
        match &self.query.value {
            Expr::Log(log) if self.indexed_terms.is_none() => Some(log),
            _ => None,
        }
    }

    /// Whether a shard read of this query can be split by row time, with
    /// each fragment reading rows from storage and keeping those in its
    /// range: not a limited log query, which stops early; not an indexed
    /// search, which ranks across rows; and not a lineless metric read,
    /// whose page summaries cannot be cut at a row.
    pub(crate) fn splittable(&self) -> bool {
        self.early_stop_log().is_none() && self.indexed_terms.is_none() && self.lineless.is_none()
    }

    pub(crate) fn is_lineless(&self) -> bool {
        self.lineless.is_some()
    }
}

/// A storage shard a query reads: opened here, or served by another reader
/// group.
pub(crate) enum ShardSource {
    Local(Arc<LogDb>),
    Remote(crate::remote::RemoteShard),
}

impl ShardSource {
    async fn load_remote<'a>(
        remote: &crate::remote::RemoteShard,
        plan: &ScanPlan<'a>,
        namespace: &Namespace,
        request: &QueryRequest,
        options: &QueryOptions,
    ) -> Result<columnar::ColumnarSink<'a>> {
        let messages = remote
            .client
            .query(crate::remote::query_request(
                remote.shard,
                namespace,
                request,
                options,
            ))
            .await?;
        columnar::ColumnarSink::from_wire(plan, messages)
    }
}

fn scheduler_closed() -> Error {
    Error::Query("global query scheduler closed".into())
}

fn exceeds_max_pages(pages: usize, read_units: usize, max_pages: usize) -> Error {
    Error::Query(format!(
        "query requires {pages} pages ({read_units} read ranges), exceeding max_pages \
         ({max_pages})",
    ))
}

const DECODED_PER_STORED_BYTE: u64 = 3;

/// What splitting a shard's read across its group's replicas needs.
pub(crate) struct SplitContext {
    pub(crate) client: Arc<dyn crate::remote::LogsShardClient>,
    /// The shard of each source, in source order.
    pub(crate) shards: Vec<sharding::ShardId>,
    /// Queries this pod is coordinating.
    pub(crate) inflight: usize,
}

fn is_max_pages_error(error: &Error) -> bool {
    matches!(error, Error::Query(message) if message.contains("exceeding max_pages"))
}

/// Cuts `[start, end]` into `ways` consecutive row-time ranges `[a, b)`
/// that together cover it.
fn row_time_ranges(start: i64, end: i64, ways: usize) -> Vec<(i64, i64)> {
    let last = end.saturating_add(1);
    let span = i128::from(last) - i128::from(start);
    let ways = i128::try_from(ways).unwrap_or(1).min(span.max(1));
    let bound =
        |index: i128| i64::try_from(i128::from(start) + span * index / ways).unwrap_or(last);
    (0..ways)
        .map(|index| {
            (
                bound(index),
                if index + 1 == ways {
                    last
                } else {
                    bound(index + 1)
                },
            )
        })
        .collect()
}

/// Reads one shard as `ways` row-time fragments, each on one replica of the
/// shard's group, and merges them as one shard's output. A remote shard's
/// `max_pages` is divided among its fragments, so a read passes only if the
/// whole would; a local shard's pages were already checked whole.
#[allow(clippy::too_many_arguments)]
async fn load_split<'a>(
    context: &SplitContext,
    shard: sharding::ShardId,
    database: Option<&Arc<LogDb>>,
    ways: usize,
    plan: &ScanPlan<'a>,
    namespace: &Namespace,
    request: &QueryRequest,
    options: &QueryOptions,
    global_permits: &Semaphore,
) -> Result<columnar::ColumnarSink<'a>> {
    let ranges = row_time_ranges(plan.scan_start, plan.scan_end, ways);
    let max_pages = if database.is_some() {
        options.max_pages
    } else {
        options.max_pages / ranges.len()
    };
    let requests = ranges
        .iter()
        .map(|&range| {
            let options = QueryOptions {
                max_pages,
                row_time: Some(range),
                ..options.clone()
            };
            crate::remote::query_request(shard, namespace, request, &options)
        })
        .collect::<Vec<_>>();
    ::metrics::counter!("logs_split_queries_total").increment(1);
    let run_local = |fragment: proto::logs::internal::v1::QueryShardRequest| {
        async move {
            let database = database.ok_or_else(|| Error::Query("no local shard".into()))?;
            let (query, options) = crate::remote::query_from_wire(&fragment);
            serve_shard_query(database, namespace, &query, options, global_permits).await
        }
        .boxed()
    };
    let local: Option<crate::remote::LocalFragment<'_>> = database.map(|_| &run_local as _);
    let outputs = context.client.query_fragments(requests, local).await?;
    columnar::ColumnarSink::from_wire(plan, outputs.into_iter().flatten().collect())
}

/// Queries `sources`, in shard order. A remote shard checks `max_pages`
/// against its own pages alone.
pub(crate) async fn query_databases(
    sources: Vec<ShardSource>,
    namespace: &Namespace,
    request: &QueryRequest,
    options: QueryOptions,
    global_permits: Arc<Semaphore>,
    split: Option<SplitContext>,
) -> Result<QueryResult> {
    validate_request(request, &options)?;
    let query = logql::parse(&request.query).map_err(|error| Error::Query(error.to_string()))?;
    let plan = ScanPlan::new(request, &query, &options)?;
    let byte_budget = options.max_in_flight_bytes.min(u32::MAX as usize);
    let permits = Arc::new(Semaphore::new(byte_budget));
    // Early-stopping queries may read far fewer pages than an estimate would
    // count, so they skip the metadata pre-walk and share one budget charged
    // per page actually read.
    if plan.early_stop_log().is_some() {
        let shared_budget = PageBudget::new(options.max_pages);
        let rows = stream::iter(sources.into_iter().map(|source| {
            let global_permits = Arc::clone(&global_permits);
            let (plan, shared_budget, options) = (&plan, &shared_budget, &options);
            async move {
                match source {
                    ShardSource::Local(database) => {
                        let _global_permit = global_permits
                            .acquire_owned()
                            .await
                            .map_err(|_| scheduler_closed())?;
                        plan.load(&database, namespace, shared_budget, None).await
                    }
                    ShardSource::Remote(remote) => {
                        ShardSource::load_remote(&remote, plan, namespace, request, options).await
                    }
                }
            }
        }))
        .buffered(options.max_concurrency)
        .try_collect::<Vec<_>>()
        .await?;
        return plan.finish(rows, options);
    }
    let locals = sources
        .iter()
        .map(|source| match source {
            ShardSource::Local(database) => Some(Arc::clone(database)),
            ShardSource::Remote(_) => None,
        })
        .collect::<Vec<_>>();
    let targets = stream::iter(locals)
        .map(|database| {
            let global_permits = Arc::clone(&global_permits);
            let plan = &plan;
            async move {
                let Some(database) = database else {
                    return Ok(None);
                };
                let _permit = global_permits
                    .acquire_owned()
                    .await
                    .map_err(|_| scheduler_closed())?;
                database
                    .scan_targets(namespace, plan.scan_start, plan.scan_end, &plan.streams)
                    .await
                    .map(Some)
            }
        })
        .buffered(options.max_concurrency)
        .try_collect::<Vec<_>>()
        .await?;
    let estimates = targets
        .iter()
        .map(|targets| {
            targets
                .as_ref()
                .map(|targets| targets.estimate(plan.is_lineless()))
        })
        .collect::<Vec<_>>();
    let total_pages = estimates
        .iter()
        .flatten()
        .try_fold(0usize, |total, estimate| total.checked_add(estimate.pages))
        .ok_or_else(|| Error::Query("query page estimate overflow".into()))?;
    let total_read_units = estimates
        .iter()
        .flatten()
        .try_fold(0usize, |total, estimate| {
            total.checked_add(estimate.read_units)
        });
    let total_read_units =
        total_read_units.ok_or_else(|| Error::Query("query read-unit estimate overflow".into()))?;
    if total_pages > options.max_pages {
        return Err(exceeds_max_pages(
            total_pages,
            total_read_units,
            options.max_pages,
        ));
    }
    // Shards are balanced by hash, so the pages the local shards would read
    // stand in for what each remote shard will.
    let local_estimates = estimates.iter().flatten().count();
    let typical_pages = total_pages
        .checked_div(local_estimates)
        .map_or(0, |pages| pages as u64);
    let split = split.filter(|_| plan.splittable());
    let split = split.as_ref();
    let stored = stream::iter(
        sources
            .into_iter()
            .zip(targets)
            .zip(estimates)
            .enumerate()
            .map(|(index, ((source, targets), estimate))| {
                let permits = Arc::clone(&permits);
                let global_permits = Arc::clone(&global_permits);
                let (plan, options) = (&plan, &options);
                async move {
                    if let Some(context) = split {
                        let shard = context.shards[index];
                        let pages = estimate.as_ref().map_or(typical_pages, |e| e.pages as u64);
                        let database = match &source {
                            ShardSource::Local(database) => Some(database),
                            ShardSource::Remote(_) => None,
                        };
                        // A remote fragment's share of `max_pages` must be at
                        // least one page.
                        if pages > 0
                            && let Some(ways) = context
                                .client
                                .split_ways(shard, pages, context.inflight)
                                .await
                            && (database.is_some() || ways <= options.max_pages)
                        {
                            match load_split(
                                context,
                                shard,
                                database,
                                ways,
                                plan,
                                namespace,
                                request,
                                options,
                                &global_permits,
                            )
                            .await
                            {
                                Ok(sink) => return Ok(sink),
                                // A fragment over its share of `max_pages`
                                // (pages straddling fragment bounds count in
                                // both, and rows may be skewed), or one that
                                // found no replica able to run it: read the
                                // shard whole, which gives exactly the
                                // unsplit answer or error.
                                Err(error)
                                    if is_max_pages_error(&error)
                                        || matches!(error, Error::Unavailable(_)) =>
                                {
                                    ::metrics::counter!("logs_split_fallbacks_total").increment(1);
                                }
                                Err(error) => return Err(error),
                            }
                        }
                    }
                    let (ShardSource::Local(database), Some(targets), Some(estimate)) =
                        (&source, targets, estimate)
                    else {
                        let ShardSource::Remote(remote) = &source else {
                            unreachable!("local shards have scan targets");
                        };
                        return ShardSource::load_remote(remote, plan, namespace, request, options)
                            .await;
                    };
                    // Decoded rows take several times their stored size.
                    let decoded = estimate
                        .compressed_bytes
                        .saturating_mul(DECODED_PER_STORED_BYTE);
                    let weight =
                        u32::try_from(decoded.max(1).min(byte_budget as u64)).unwrap_or(u32::MAX);
                    let _permit = permits
                        .acquire_many_owned(weight)
                        .await
                        .map_err(|_| Error::Query("query scheduler closed".into()))?;
                    let _global_permit = global_permits
                        .acquire_owned()
                        .await
                        .map_err(|_| scheduler_closed())?;
                    plan.load(
                        database,
                        namespace,
                        &PageBudget::new(estimate.read_units),
                        Some(targets),
                    )
                    .await
                }
            }),
    )
    .buffered(options.max_concurrency)
    .collect::<Vec<_>>()
    .await
    .into_iter()
    .collect::<Result<Vec<_>>>()?;
    plan.finish(stored, options)
}

/// Runs a query's pipelines over one shard for the reader coordinating it,
/// returning what they kept as [`query_databases`] would merge it.
pub(crate) async fn serve_shard_query(
    database: &LogDb,
    namespace: &Namespace,
    request: &QueryRequest,
    options: QueryOptions,
    global_permits: &Semaphore,
) -> Result<Vec<proto::logs::internal::v1::ShardOutput>> {
    validate_request(request, &options)?;
    let query = logql::parse(&request.query).map_err(|error| Error::Query(error.to_string()))?;
    let plan = ScanPlan::new(request, &query, &options)?;
    let _permit = global_permits
        .acquire()
        .await
        .map_err(|_| scheduler_closed())?;
    let sink = if plan.early_stop_log().is_some() {
        plan.load(
            database,
            namespace,
            &PageBudget::new(options.max_pages),
            None,
        )
        .await?
    } else {
        let targets = database
            .scan_targets(namespace, plan.scan_start, plan.scan_end, &plan.streams)
            .await?;
        let estimate = targets.estimate(plan.is_lineless());
        if estimate.pages > options.max_pages {
            return Err(exceeds_max_pages(
                estimate.pages,
                estimate.read_units,
                options.max_pages,
            ));
        }
        plan.load(
            database,
            namespace,
            &PageBudget::new(estimate.read_units),
            Some(targets),
        )
        .await?
    };
    Ok(sink.into_wire())
}

/// A row's or point's labels; shared, since many rows and steps carry the
/// same stream's labels.
type LabelMap = Arc<BTreeMap<String, String>>;

/// Prometheus' `labels.Hash`, which Loki uses as a stream's hash: XXH64 over
/// each name and value, in name order, each followed by `0xff`.
fn stream_hash(labels: &BTreeMap<String, String>) -> u64 {
    let mut bytes = Vec::new();
    for (name, value) in labels {
        bytes.extend_from_slice(name.as_bytes());
        bytes.push(0xff);
        bytes.extend_from_slice(value.as_bytes());
        bytes.push(0xff);
    }
    twox_hash::XxHash64::oneshot(0, &bytes)
}

#[cfg(feature = "bench-internals")]
pub(crate) fn count_line_matches<'a>(
    filter: &LineFilter,
    lines: impl IntoIterator<Item = &'a str>,
) -> Result<usize> {
    let mut matches = 0;
    for line in lines {
        matches += usize::from(line_filter(line, filter)?);
    }
    Ok(matches)
}

/// Loki's merge iterators drop a log entry when an earlier one from the same
/// stored stream has the same timestamp and identical formatted line.
/// Entries that differ only in structured metadata are distinct writes and
/// both kept. `rows` must be in timestamp order; only rows sharing a
/// timestamp are compared.
fn dedupe_rows(rows: &mut Vec<LogLine>) {
    let mut duplicates: Option<Vec<bool>> = None;
    let mut order = Vec::new();
    let mut start = 0;
    while start < rows.len() {
        let timestamp = rows[start].timestamp_ns;
        let end = start
            + rows[start..]
                .iter()
                .take_while(|row| row.timestamp_ns == timestamp)
                .count();
        if end - start > 1 {
            // Sorting the run by identity makes duplicates adjacent, keeping
            // the earliest of each, so a burst sharing one timestamp costs
            // O(k log k) rather than pairwise comparison.
            order.clear();
            order.extend(start..end);
            order.sort_by(|&a, &b| dedupe_order(&rows[a], &rows[b]).then(a.cmp(&b)));
            for pair in order.windows(2) {
                if dedupe_order(&rows[pair[0]], &rows[pair[1]]).is_eq() {
                    duplicates.get_or_insert_with(|| vec![false; rows.len()])[pair[1]] = true;
                }
            }
        }
        start = end;
    }
    if let Some(duplicates) = duplicates {
        let mut index = 0;
        rows.retain(|_| {
            index += 1;
            !duplicates[index - 1]
        });
    }
}

/// Orders rows sharing a timestamp so that rows `dedupe_rows` treats as the
/// same entry compare equal: same stream, line and structured metadata.
fn dedupe_order(a: &LogLine, b: &LogLine) -> Ordering {
    a.stream
        .cmp(&b.stream)
        .then_with(|| a.line.cmp(&b.line))
        .then_with(|| a.metadata.cmp(&b.metadata))
}

fn sort_logs(rows: &mut Vec<LogLine>, direction: Direction, indexed: bool) {
    rows.sort_by(row_order);
    dedupe_rows(rows);
    if indexed {
        rows.sort_by(|left, right| {
            match_score(right)
                .total_cmp(&match_score(left))
                .then_with(|| row_order(left, right))
        });
    } else if direction == Direction::Backward {
        rows.reverse();
    }
}

fn finish_logs(
    mut rows: Vec<LogLine>,
    options: &QueryOptions,
    indexed: bool,
) -> Result<QueryResult> {
    sort_logs(&mut rows, options.direction, indexed);
    rows.truncate(options.limit);
    streams(rows)
}

/// Instant vectors keep the order `sort`/`sort_desc` gave them.
fn uses_sort(query: &Query) -> bool {
    uses_vector_op(query, VectorOp::Sort) || uses_vector_op(query, VectorOp::SortDesc)
}

fn uses_vector_op(query: &Query, wanted: VectorOp) -> bool {
    match &query.value {
        Expr::VectorAggregation { op, expr, .. } => *op == wanted || uses_vector_op(expr, wanted),
        Expr::Vector(expr) | Expr::LabelReplace { expr, .. } => uses_vector_op(expr, wanted),
        Expr::Binary { lhs, rhs, .. } => uses_vector_op(lhs, wanted) || uses_vector_op(rhs, wanted),
        _ => false,
    }
}

/// Evaluates a metric query over what its pipelines kept.
fn evaluate(query: &Query, rows: MetricRows, request: &QueryRequest) -> Result<QueryResult> {
    if let Some(step) = request.step_ns {
        if uses_vector_op(query, VectorOp::ApproxTopK) {
            return Err(Error::Query(
                "approx_topk error: count min sketches are only supported on instant queries"
                    .into(),
            ));
        }
        let mut matrix = Matrix::default();
        let mut timestamp = request.start_ns;
        loop {
            match eval_expr(query, &rows, timestamp)? {
                Value::Scalar(value) => matrix.push(
                    vec![Point {
                        labels: Arc::default(),
                        value,
                    }],
                    timestamp,
                ),
                Value::Vector(points) => matrix.push(points, timestamp),
            }
            match timestamp.checked_add(step) {
                Some(next) if next <= request.end_ns => timestamp = next,
                _ => break,
            }
        }
        Ok(QueryResult::Matrix(matrix.finish()))
    } else {
        match eval_expr(query, &rows, request.end_ns)? {
            Value::Scalar(value) => Ok(QueryResult::Scalar(Sample {
                timestamp_ns: request.end_ns,
                value,
            })),
            Value::Vector(mut points) => {
                if !uses_sort(query) {
                    points.sort_by(|a, b| a.labels.cmp(&b.labels));
                }
                Ok(QueryResult::Vector(
                    points
                        .into_iter()
                        .map(|point| VectorSample {
                            labels: map_labels(&point.labels),
                            sample: Sample {
                                timestamp_ns: request.end_ns,
                                value: point.value,
                            },
                        })
                        .collect(),
                ))
            }
        }
    }
}

fn validate_request(request: &QueryRequest, options: &QueryOptions) -> Result<()> {
    if request.end_ns < request.start_ns {
        return Err(Error::Query("end_ns must be >= start_ns".into()));
    }
    if matches!(request.step_ns, Some(step) if step <= 0) {
        return Err(Error::Query("step_ns must be positive".into()));
    }
    if options.limit == 0
        || options.max_pages == 0
        || options.max_concurrency == 0
        || options.max_in_flight_bytes == 0
    {
        return Err(Error::Query("limit and max_pages must be positive".into()));
    }
    Ok(())
}

/// A range query's series, in label order once finished.
#[derive(Default)]
struct Matrix {
    slots: BTreeMap<LabelMap, usize>,
    series: Vec<MatrixSeries>,
    /// The previous step's points by label allocation. A series yields the
    /// same allocation at every step, so most points skip the ordered
    /// lookup; holding the `Arc`s keeps their addresses from being reused,
    /// and a shared `Arc` is never changed in place.
    previous: HashMap<*const BTreeMap<String, String>, (LabelMap, usize)>,
}

impl Matrix {
    fn push(&mut self, points: Vec<Point>, timestamp_ns: i64) {
        let mut current = HashMap::with_capacity(points.len());
        for point in points {
            let address = Arc::as_ptr(&point.labels);
            let slot = match self.previous.get(&address) {
                Some((_, slot)) => *slot,
                None => match self.slots.get(&*point.labels) {
                    Some(slot) => *slot,
                    None => {
                        self.series.push(MatrixSeries {
                            labels: map_labels(&point.labels),
                            samples: Vec::new(),
                        });
                        self.slots
                            .insert(Arc::clone(&point.labels), self.series.len() - 1);
                        self.series.len() - 1
                    }
                },
            };
            self.series[slot].samples.push(Sample {
                timestamp_ns,
                value: point.value,
            });
            current.insert(address, (point.labels, slot));
        }
        self.previous = current;
    }

    fn finish(self) -> Vec<MatrixSeries> {
        let mut series = self.series.into_iter().map(Some).collect::<Vec<_>>();
        self.slots
            .into_values()
            .filter_map(|slot| series[slot].take())
            .collect()
    }
}

fn map_labels(map: &BTreeMap<String, String>) -> Labels {
    Labels::new(
        map.iter()
            .map(|(name, value)| Label::new(name, value))
            .collect(),
    )
    .expect("map has unique non-empty label names")
}

fn streams(rows: Vec<LogLine>) -> Result<QueryResult> {
    let mut grouped: BTreeMap<LabelMap, Vec<LogEntry>> = BTreeMap::new();
    for row in rows {
        grouped.entry(row.labels).or_default().push(LogEntry {
            timestamp_ns: row.timestamp_ns,
            line: row.line,
            structured_metadata: crate::Fields::new(
                row.metadata
                    .into_iter()
                    .map(|(name, value)| crate::Field::new(name, value))
                    .collect(),
            )?,
        });
    }
    Ok(QueryResult::Streams(
        grouped
            .into_iter()
            .map(|(labels, entries)| LogStream {
                labels: map_labels(&labels),
                entries,
            })
            .collect(),
    ))
}

fn row_order(a: &LogLine, b: &LogLine) -> Ordering {
    a.timestamp_ns
        .cmp(&b.timestamp_ns)
        .then_with(|| a.labels.cmp(&b.labels))
        .then_with(|| a.line.cmp(&b.line))
        .then_with(|| a.metadata.cmp(&b.metadata))
}

/// Postings narrow streams by the exact matchers every selector shares; the
/// full selectors then prune the remaining streams by label before page I/O.
fn stream_filter(query: &Query) -> Result<StreamFilter> {
    let mut selectors = Vec::new();
    collect_log_exprs(query, &mut selectors);
    Ok(StreamFilter::new(
        common_exact_matchers(query),
        selectors
            .into_iter()
            .map(|log| log.selector.value.matchers.as_slice()),
    )?
    .with_line_terms(line_prefilter(query)))
}

/// The text a regex matches literally, optionally case-insensitively via a
/// leading `(?i)`; `None` for any pattern with regex syntax.
///
/// `(?i)` folds Unicode case, which the analyzer's lowercasing does not: `s`
/// matches `ſ` and `k` the Kelvin sign, lines whose terms hold neither. Such
/// a pattern is a literal only when it is ASCII without those letters.
fn literal_regex(pattern: &str) -> Option<&str> {
    let (literal, folded) = match pattern.strip_prefix("(?i)") {
        Some(literal) => (literal, true),
        None => (pattern, false),
    };
    if literal.contains(|c: char| "\\.+*?()|[]{}^$".contains(c)) {
        return None;
    }
    let foldable = |c: char| !c.is_ascii() || matches!(c, 's' | 'S' | 'k' | 'K');
    (!folded || !literal.contains(foldable)).then_some(literal)
}

/// Analyzed terms every row the query keeps holds in its stored line: the
/// interior terms of each single-branch `|=` that runs before the line can
/// be rewritten. Every log expression must require the same terms.
fn line_prefilter(query: &Query) -> Option<Vec<String>> {
    let mut logs = Vec::new();
    collect_log_exprs(query, &mut logs);
    let mut common: Option<Vec<String>> = None;
    for log in logs {
        let mut terms = BTreeSet::new();
        for stage in &log.stages {
            match &stage.value {
                PipelineStage::LineFilter(LineFilter { branches }) => {
                    if let [branch] = branches.as_slice()
                        && let LineFilterTerm::String(needle) = &branch.term
                    {
                        // Terms are lowercased, so a case-insensitive literal
                        // regex requires the same terms as a plain one.
                        let literal = match branch.op {
                            LineFilterOp::Contains => Some(needle.as_str()),
                            LineFilterOp::Regex => literal_regex(needle),
                            _ => None,
                        };
                        if let Some(literal) = literal {
                            terms.extend(interior_terms(&DEFAULT_ANALYZER, literal));
                        }
                    }
                }
                PipelineStage::LineFormat(_)
                | PipelineStage::Decolorize
                | PipelineStage::Parser(ParserStage::Unpack) => break,
                _ => {}
            }
        }
        if terms.is_empty() {
            return None;
        }
        let terms = terms.into_iter().collect::<Vec<_>>();
        if common.as_ref().is_some_and(|current| *current != terms) {
            return None;
        }
        common = Some(terms);
    }
    common
}

fn common_exact_matchers(query: &Query) -> Vec<Label> {
    let mut selectors = Vec::new();
    collect_log_exprs(query, &mut selectors);
    if selectors.is_empty() {
        return Vec::new();
    }
    let mut common: Option<BTreeSet<(String, String)>> = None;
    for log in selectors {
        let exact = log
            .selector
            .value
            .matchers
            .iter()
            // `name=""` also matches streams without the label, which have
            // no posting to intersect.
            .filter(|matcher| matcher.value.op == MatchOp::Equal && !matcher.value.value.is_empty())
            .map(|matcher| (matcher.value.label.clone(), matcher.value.value.clone()))
            .collect::<BTreeSet<_>>();
        common = Some(match common {
            None => exact,
            Some(current) => current.intersection(&exact).cloned().collect(),
        });
    }
    common
        .unwrap_or_default()
        .into_iter()
        .map(|(name, value)| Label::new(name, value))
        .collect()
}

fn collect_log_exprs<'a>(query: &'a Query, result: &mut Vec<&'a LogExpr>) {
    match &query.value {
        Expr::Log(log)
        | Expr::RangeAggregation { expr: log, .. }
        | Expr::LabelAggregation { expr: log, .. } => result.push(log),
        Expr::Vector(expr) | Expr::LabelReplace { expr, .. } => collect_log_exprs(expr, result),
        Expr::VectorAggregation { expr, .. } => collect_log_exprs(expr, result),
        Expr::Binary { lhs, rhs, .. } => {
            collect_log_exprs(lhs, result);
            collect_log_exprs(rhs, result);
        }
        Expr::Number(_) | Expr::String(_) => {}
    }
}

fn indexed_match_terms(query: &Query) -> Option<Vec<String>> {
    let mut logs = Vec::new();
    collect_log_exprs(query, &mut logs);
    let mut common: Option<Vec<String>> = None;
    for log in logs {
        let mut selected = None;
        for stage in &log.stages {
            match &stage.value {
                PipelineStage::Match(value) => {
                    let terms = query_terms(&DEFAULT_ANALYZER, value);
                    if terms.is_empty() {
                        return None;
                    }
                    selected = Some(terms);
                    break;
                }
                PipelineStage::LineFormat(_)
                | PipelineStage::Decolorize
                | PipelineStage::Parser(ParserStage::Unpack) => return None,
                _ => {}
            }
        }
        let selected = selected?;
        if common.as_ref().is_some_and(|current| *current != selected) {
            return None;
        }
        common = Some(selected);
    }
    common
}

fn direct_index_top_k(query: &Query, limit: usize) -> Option<usize> {
    let Expr::Log(log) = &query.value else {
        return None;
    };
    (log.stages.len() == 1
        && matches!(log.stages[0].value, PipelineStage::Match(_))
        && log
            .selector
            .value
            .matchers
            .iter()
            .all(|matcher| matcher.value.op == MatchOp::Equal))
    .then_some(limit)
}

fn match_score(row: &LogLine) -> f32 {
    row.metadata
        .get(SCORE_METADATA_FIELD)
        .and_then(|score| score.parse().ok())
        .unwrap_or(0.0)
}

/// How far before a step its read window reaches, for a range metric query
/// whose step results depend only on their own windows; `None` for any
/// other query.
pub(crate) fn step_lookback(request: &QueryRequest) -> Option<i64> {
    request.step_ns?;
    let query = logql::parse(&request.query).ok()?;
    if matches!(query.value, Expr::Log(_)) || uses_vector_op(&query, VectorOp::ApproxTopK) {
        return None;
    }
    let mut logs = Vec::new();
    collect_log_exprs(&query, &mut logs);
    for log in logs {
        if log_offset(log).ok()? < 0 {
            return None;
        }
    }
    max_lookback(&query).ok()
}

fn max_lookback(query: &Query) -> Result<i64> {
    let mut logs = Vec::new();
    collect_log_exprs(query, &mut logs);
    logs.into_iter().try_fold(0i64, |maximum, log| {
        let range = log
            .range
            .as_ref()
            .map(|value| parse_duration_ns(&value.value))
            .transpose()?
            .unwrap_or(0);
        let offset = log
            .offset
            .as_ref()
            .map(|value| parse_duration_ns(&value.value))
            .transpose()?
            .unwrap_or(0);
        Ok(maximum.max(range.saturating_add(offset)))
    })
}

/// Line tests a read applies as it decodes, so rows no log expression keeps
/// are never copied out of their blocks.
#[derive(Debug)]
pub(crate) struct LineKeep {
    /// Per log expression, its leading line tests.
    alternatives: Vec<Vec<PipelineStage>>,
}

impl LineKeep {
    /// Whether some expression's line tests pass `line`. A test that fails
    /// to run keeps the row, leaving the error to the query's pipelines.
    pub(crate) fn keeps(&self, line: &str) -> bool {
        self.alternatives.iter().any(|tests| {
            tests
                .iter()
                .all(|test| line_test(line, test).is_none_or(|passed| passed.unwrap_or(true)))
        })
    }
}

/// How each of a query's log expressions runs its pipeline.
struct Pipelines<'a> {
    logs: Vec<&'a LogExpr>,
    offsets: Vec<i64>,
    /// Log queries keep rows in `[start, end)` of the request; metric
    /// queries keep every row read and promote metadata to labels.
    log_window: Option<(i64, i64)>,
    /// Per log expression: whether its samples keep no labels and no stage
    /// reads one, so parsers can be skipped as Loki does: when nothing
    /// downstream needs a label, parsers leave the line alone, so they never
    /// flag errors either.
    skip_parsers: Vec<bool>,
    /// Per log expression, per stage: whether it runs after the line tests.
    runs: Vec<Vec<bool>>,
    /// Per log expression: positions of the running stages before any other
    /// that only test the stored line. They run first, so rows they drop
    /// are never copied or have their metadata promoted.
    line_tests: Vec<Vec<usize>>,
    /// Rows come from a lineless read, already deduplicated.
    lineless: bool,
}

impl<'a> Pipelines<'a> {
    fn new(query: &'a Query, request: &QueryRequest) -> Result<Self> {
        let mut logs = Vec::new();
        collect_log_exprs(query, &mut logs);
        let mut seen = HashSet::new();
        logs.retain(|log| seen.insert(*log as *const LogExpr));
        let offsets = logs
            .iter()
            .map(|log| log_offset(log))
            .collect::<Result<Vec<_>>>()?;
        let mut aggregations = Vec::new();
        collect_range_aggregations(query, &mut aggregations);
        let runs = logs
            .iter()
            .map(|log| {
                let sampled = aggregations
                    .iter()
                    .find_map(|(op, sampled, _)| std::ptr::eq(*sampled, *log).then_some(*op));
                running_stages(log, sampled)
            })
            .collect::<Vec<_>>();
        let running = |index: usize| {
            logs[index]
                .stages
                .iter()
                .zip(&runs[index])
                .filter(|(_, runs)| **runs)
                .map(|(stage, _)| &stage.value)
        };
        let mut label_free = HashSet::new();
        collect_label_free_logs(query, &mut label_free);
        let skip_parsers = (0..logs.len())
            .map(|index| {
                label_free.contains(&(logs[index] as *const LogExpr))
                    && !running(index).any(reads_labels)
            })
            .collect();
        let mut runs = runs;
        let line_tests = logs
            .iter()
            .zip(&mut runs)
            .map(|(log, runs)| {
                let leading = runs
                    .iter()
                    .enumerate()
                    .filter(|(_, runs)| **runs)
                    .map(|(position, _)| position)
                    .take_while(|&position| {
                        matches!(
                            log.stages[position].value,
                            PipelineStage::LineFilter(_) | PipelineStage::Match(_)
                        )
                    })
                    .collect::<Vec<_>>();
                for &position in &leading {
                    runs[position] = false;
                }
                leading
            })
            .collect();
        Ok(Self {
            lineless: lineless_read(query, request)?.is_some(),
            runs,
            line_tests,
            log_window: matches!(query.value, Expr::Log(_))
                .then_some((request.start_ns, request.end_ns)),
            logs,
            offsets,
            skip_parsers,
        })
    }

    /// The leading line tests a stored line must pass for some expression
    /// to keep its row; `None` when any line may be kept. Reads drop other
    /// rows before copying them.
    fn line_keep(&self) -> Option<LineKeep> {
        if self.lineless || self.logs.is_empty() {
            return None;
        }
        let mut alternatives = Vec::new();
        for (log, positions) in self.logs.iter().zip(&self.line_tests) {
            if positions.is_empty() {
                return None;
            }
            alternatives.push(
                positions
                    .iter()
                    .map(|&position| log.stages[position].value.clone())
                    .collect(),
            );
        }
        Some(LineKeep { alternatives })
    }

    /// Whether a log query's expression `index` keeps a row at `timestamp`.
    fn in_log_window(&self, index: usize, timestamp: i64) -> bool {
        self.log_window.is_none_or(|(start, end)| {
            let offset = self.offsets[index];
            timestamp >= start.saturating_sub(offset) && timestamp < end.saturating_sub(offset)
        })
    }
}

static BY_NOTHING: Grouping = Grouping {
    without: false,
    labels: Vec::new(),
};

fn collect_range_aggregations<'a>(
    query: &'a Query,
    result: &mut Vec<(RangeOp, &'a LogExpr, Option<&'a Grouping>)>,
) {
    match &query.value {
        Expr::RangeAggregation {
            op, expr, grouping, ..
        } => result.push((*op, expr, grouping.as_ref())),
        Expr::Vector(expr) | Expr::LabelReplace { expr, .. } => {
            collect_range_aggregations(expr, result);
        }
        Expr::VectorAggregation {
            op: VectorOp::Sum,
            expr,
            grouping,
            ..
        } if matches!(
            &expr.value,
            Expr::RangeAggregation {
                op: RangeOp::Bytes
                    | RangeOp::BytesRate
                    | RangeOp::Sum
                    | RangeOp::Rate
                    | RangeOp::Count,
                grouping: None,
                ..
            }
        ) =>
        {
            // Loki's `canInjectVectorGrouping`: summing these range ops is
            // linear, so grouping samples by the outer labels as they are
            // extracted gives the same sums without a series per label set
            // the parsers produced.
            let Expr::RangeAggregation { op, expr, .. } = &expr.value else {
                unreachable!("matched above")
            };
            result.push((*op, expr, Some(grouping.as_ref().unwrap_or(&BY_NOTHING))));
        }
        Expr::VectorAggregation { expr, .. } => collect_range_aggregations(expr, result),
        Expr::Binary { lhs, rhs, .. } => {
            collect_range_aggregations(lhs, result);
            collect_range_aggregations(rhs, result);
        }
        Expr::Log(_) | Expr::LabelAggregation { .. } | Expr::Number(_) | Expr::String(_) => {}
    }
}

/// What a metric query's pipelines kept, per log expression by address,
/// sorted by timestamp. Stages never change timestamps, so each step's range
/// window is a binary-searched slice rather than a fresh pipeline pass.
struct MetricRows {
    ranges: HashMap<usize, RangeSeries>,
    label_samples: HashMap<usize, LabelSamples>,
    /// Per binary or aggregation expression, by address, its operands'
    /// series keys, which steps share.
    label_keys: RefCell<HashMap<usize, LabelKeys>>,
    /// Per `label_replace`, by address, its rewrites, which steps share.
    relabels: RefCell<HashMap<usize, Relabel>>,
}

impl MetricRows {
    fn range_series(&self, log: &LogExpr) -> Result<&RangeSeries> {
        self.ranges
            .get(&(log as *const LogExpr as usize))
            .ok_or_else(|| Error::Query("range aggregation was not prepared".into()))
    }
}

fn log_offset(log: &LogExpr) -> Result<i64> {
    Ok(log
        .offset
        .as_ref()
        .map(|value| parse_duration_ns(&value.value))
        .transpose()?
        .unwrap_or(0))
}

/// The first evaluation timestamp, the step between them and their count.
fn evaluation_steps(request: &QueryRequest) -> (i64, i64, u64) {
    match request.step_ns {
        Some(step) => (
            request.start_ns,
            step,
            u64::try_from((request.end_ns - request.start_ns) / step).unwrap_or(0) + 1,
        ),
        None => (request.end_ns, 1, 1),
    }
}

/// The labels a stage of a lineless read filters on: a stage that compares
/// labels with strings, which sees only stream labels and structured
/// metadata and cannot fail. `None` for any other stage.
fn lineless_filter_labels(stage: &PipelineStage) -> Option<Vec<&str>> {
    fn collect<'a>(filter: &'a LabelFilterExpr, labels: &mut Vec<&'a str>) -> bool {
        match filter {
            LabelFilterExpr::And(lhs, rhs) | LabelFilterExpr::Or(lhs, rhs) => {
                collect(&lhs.value, labels) && collect(&rhs.value, labels)
            }
            LabelFilterExpr::Predicate(LabelPredicate {
                label,
                op:
                    ComparisonOp::Equal
                    | ComparisonOp::NotEqual
                    | ComparisonOp::Regex
                    | ComparisonOp::NotRegex,
                value: FilterValue::String(_),
            }) if !is_error_label(label) => {
                labels.push(label);
                true
            }
            LabelFilterExpr::Predicate(_) => false,
        }
    }
    let PipelineStage::LabelFilter(filter) = stage else {
        return None;
    };
    let mut labels = Vec::new();
    collect(&filter.value, &mut labels).then_some(labels)
}

/// Every label the stages of `logs` filter on, when all are lineless.
fn lineless_filters<'a>(logs: &[&'a LogExpr]) -> Option<Vec<&'a str>> {
    let mut labels = Vec::new();
    for log in logs {
        for stage in &log.stages {
            labels.extend(lineless_filter_labels(&stage.value)?);
        }
    }
    Some(labels)
}

/// The read of a metric query no stage of which sees a line: every log
/// expression is the input of a `count_over_time`, `rate`, `bytes_over_time`
/// or `bytes_rate` whose only stages filter labels with strings (such as
/// `| detected_level="error"`), so each row contributes only its timestamp,
/// line length and labels. Structured metadata, which becomes labels, is
/// read as [`lineless_metadata`] needs it.
fn lineless_read(query: &Query, request: &QueryRequest) -> Result<Option<SampleRead>> {
    let mut logs = Vec::new();
    collect_log_exprs(query, &mut logs);
    let mut aggregations = Vec::new();
    collect_range_aggregations(query, &mut aggregations);
    let Some(filtered) = lineless_filters(&logs) else {
        return Ok(None);
    };
    let qualifies = |log: &LogExpr| {
        aggregations.iter().any(|(op, aggregated, _)| {
            std::ptr::eq(*aggregated, log)
                && matches!(
                    op,
                    RangeOp::Count | RangeOp::Rate | RangeOp::Bytes | RangeOp::BytesRate
                )
        })
    };
    if logs.is_empty() || !logs.iter().all(|log| qualifies(log)) {
        return Ok(None);
    }
    let metadata = lineless_metadata(&aggregations, &filtered);
    let (first, step, count) = evaluation_steps(request);
    let mut boundaries = Vec::with_capacity(logs.len() * 2);
    for log in logs {
        let range = log
            .range
            .as_ref()
            .ok_or_else(|| Error::Query("range aggregation requires a range".into()))
            .and_then(|value| parse_duration_ns(&value.value))?;
        let end = first.saturating_sub(log_offset(log)?);
        for boundary in [end, end.saturating_sub(range)] {
            boundaries.push(Boundaries {
                first: boundary,
                step,
                count,
            });
        }
    }
    Ok(Some(SampleRead {
        metadata,
        boundaries,
    }))
}

/// The structured metadata a lineless read of `aggregations` needs. A range
/// aggregation's series keep only the labels it groups by, or, with grouping
/// pushed in from an outer `sum`, the sum's; every other expression sees
/// only those series. So `by (labels)` needs the metadata that can become
/// those labels, and any aggregation without grouping, or `without`, needs
/// all of it, as its series' identity depends on every label: a `max` over
/// them would see fewer, larger series were any metadata dropped. Labels
/// stages filter on, `filtered`, are needed too.
fn lineless_metadata(
    aggregations: &[(RangeOp, &LogExpr, Option<&Grouping>)],
    filtered: &[&str],
) -> MetadataNeeds {
    let mut names = filtered
        .iter()
        .map(|name| (*name).to_owned())
        .collect::<Vec<_>>();
    for (_, _, grouping) in aggregations {
        match grouping {
            Some(grouping) if !grouping.without => names.extend(grouping.labels.iter().cloned()),
            _ => return MetadataNeeds::All,
        }
    }
    if names.is_empty() {
        return MetadataNeeds::None;
    }
    names.sort_unstable();
    names.dedup();
    MetadataNeeds::Names(names)
}

/// The stream labels a lineless read of `query` depends on, when every range
/// aggregation groups `by` labels: those labels, each with its `_extracted`
/// suffixes stripped, since whether a stream has label `n` decides whether
/// metadata `n` is promoted to `n` or `n_extracted`; the error labels, which
/// errored series keep and failures read; and every label a stream selector
/// matches on, or a stage filters on. A stream labelled with only these
/// yields the same series, metadata reads and selection as with all of its
/// labels. `None` when an aggregation keeps every label.
fn lineless_labels(query: &Query) -> Option<Vec<String>> {
    let mut aggregations = Vec::new();
    collect_range_aggregations(query, &mut aggregations);
    let mut logs = Vec::new();
    collect_log_exprs(query, &mut logs);
    let mut names = [ERROR_LABEL, ERROR_DETAILS_LABEL, PRESERVE_ERROR_LABEL]
        .map(str::to_owned)
        .to_vec();
    let mut add = |label: &str| {
        let mut name = label;
        names.push(name.to_owned());
        while let Some(shorter) = name
            .strip_suffix("_extracted")
            .filter(|shorter| !shorter.is_empty())
        {
            names.push(shorter.to_owned());
            name = shorter;
        }
    };
    for (_, _, grouping) in &aggregations {
        let grouping = grouping.filter(|grouping| !grouping.without)?;
        for label in &grouping.labels {
            add(label);
        }
    }
    for label in lineless_filters(&logs).unwrap_or_default() {
        add(label);
    }
    names.extend(
        logs.iter()
            .flat_map(|log| &log.selector.value.matchers)
            .map(|matcher| matcher.value.label.clone()),
    );
    names.sort_unstable();
    names.dedup();
    Some(names)
}

/// Log expressions whose samples Loki extracts with no labels at all:
/// `absent_over_time`, and line-count or byte range aggregations directly
/// under a `sum` without grouping, which Loki pushes into the extractor.
fn collect_label_free_logs(query: &Query, result: &mut HashSet<*const LogExpr>) {
    match &query.value {
        Expr::RangeAggregation {
            op: RangeOp::Absent,
            expr,
            ..
        } => {
            result.insert(expr);
        }
        Expr::VectorAggregation {
            op: VectorOp::Sum,
            expr,
            grouping,
            ..
        } if grouping
            .as_ref()
            .is_none_or(|grouping| !grouping.without && grouping.labels.is_empty()) =>
        {
            if let Expr::RangeAggregation {
                op: RangeOp::Count | RangeOp::Rate | RangeOp::Bytes | RangeOp::BytesRate,
                expr: log,
                grouping: None,
                ..
            } = &expr.value
            {
                result.insert(log);
            } else {
                collect_label_free_logs(expr, result);
            }
        }
        Expr::Vector(expr)
        | Expr::LabelReplace { expr, .. }
        | Expr::VectorAggregation { expr, .. } => collect_label_free_logs(expr, result),
        Expr::Binary { lhs, rhs, .. } => {
            collect_label_free_logs(lhs, result);
            collect_label_free_logs(rhs, result);
        }
        Expr::Log(_)
        | Expr::RangeAggregation { .. }
        | Expr::LabelAggregation { .. }
        | Expr::Number(_)
        | Expr::String(_) => {}
    }
}

/// Loki's `removeLineformat`: samples other than byte counts never see the
/// line, so a `line_format` runs only when a later parser or line filter
/// reads what it wrote. `sampled` is the range aggregation over `log`.
fn running_stages(log: &LogExpr, sampled: Option<RangeOp>) -> Vec<bool> {
    let removes = sampled.is_some_and(|op| !matches!(op, RangeOp::Bytes | RangeOp::BytesRate));
    (0..log.stages.len())
        .map(|index| {
            !removes
                || !matches!(log.stages[index].value, PipelineStage::LineFormat(_))
                || log.stages[index + 1..].iter().any(|stage| {
                    matches!(
                        stage.value,
                        PipelineStage::Parser(_)
                            | PipelineStage::LineFilter(_)
                            | PipelineStage::Match(_)
                    )
                })
        })
        .collect()
}

/// Whether a stage reads labels, which makes Loki run its parsers even when
/// the samples keep no labels.
fn reads_labels(stage: &PipelineStage) -> bool {
    matches!(
        stage,
        PipelineStage::LabelFilter(_)
            | PipelineStage::LineFormat(_)
            | PipelineStage::LabelFormat(_)
            | PipelineStage::Unwrap(_)
    )
}

fn passes_line_tests(log: &LogExpr, positions: &[usize], line: &str) -> Result<bool> {
    for &position in positions {
        if !line_test(line, &log.stages[position].value).expect("only line tests are collected")? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn selector_matches(log: &LogExpr, labels: &BTreeMap<String, String>) -> Result<bool> {
    for matcher in &log.selector.value.matchers {
        let actual = labels.get(&matcher.value.label).map_or("", String::as_str);
        let matched = match matcher.value.op {
            MatchOp::Equal => actual == matcher.value.value,
            MatchOp::NotEqual => actual != matcher.value.value,
            MatchOp::Regex | MatchOp::NotRegex => {
                string_match(matcher.value.op, actual, &matcher.value.value)?
            }
        };
        if !matched {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod literal_regex_tests {
    use super::literal_regex;

    #[test]
    fn case_insensitive_literals_skip_letters_unicode_folds_elsewhere() {
        assert_eq!(literal_regex("Needle here"), Some("Needle here"));
        assert_eq!(literal_regex("(?i)needle here"), Some("needle here"));
        assert_eq!(literal_regex("status ok"), Some("status ok"));
        assert_eq!(literal_regex("(?i)status"), None);
        assert_eq!(literal_regex("(?i)kernel"), None);
        assert_eq!(literal_regex("(?i)café"), None);
        assert_eq!(literal_regex("(?i)err.r"), None);
    }
}
