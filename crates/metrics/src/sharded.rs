use std::collections::HashSet;
use std::future::Future;
use std::ops::RangeBounds;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use common::single_flight::SingleFlight;
use common::storage::compaction::CompactionMemory;
use common::storage::slate::warm::{WarmLedger, WarmPlan, WarmReport, WarmShares};
use common::{SharedDbCache, WarmWindow};
use futures::{FutureExt, Stream, StreamExt, stream};
use roaring::RoaringBitmap;
use sharding::{
    ShardDatabase, ShardId, ShardMap, ShardRole, ShardSet, ShardSetError, ShardingOptions,
    shard_opener, sorted_union,
};
use slatedb::config::DbReaderOptions;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

use crate::admission::QueryAdmission;
use crate::index::{ForwardIndexLookup, InvertedIndexLookup, SeriesSpec};
use crate::model::{SeriesId, TimeBucket};
use crate::promql::memory::QueryError as SourceQueryError;
use crate::promql::source::{
    ResolvedSeriesChunk, ResolvedSeriesRef, SampleBatch, SamplesRequest, SeriesSource, TimeRange,
};
use crate::promql::source_adapter::QueryReaderSource;
use crate::query::{CachedSeriesResolution, LimitedQueryReader, QueryLimits, QueryReader};
use crate::reader::ReaderQueryReader;
use crate::remote::{MetricsShardClient, RemoteShard, RemoteShardSource};
use crate::result_cache::{CachePlan, Generations, ResultCache, has_duplicate_labels, merge};
use crate::storage::{StorageRead, WarmStorage};
use crate::tsdb::{
    TsdbQueryReader, TsdbReadEngine, duration_to_ms, execute_query_source,
    preload_ranges_for_query, query_value_to_range_samples, system_time_to_ms,
};
use crate::tsdb_metrics;
use crate::{
    Config, Error, Label, Labels, MetricMetadata, Namespace, QueryCacheConfig, QueryError,
    QueryLimitsConfig, QueryValue, RangeSample, Result, Series, TimeSeriesDb, TimeSeriesDbReader,
    Visibility,
};

const SOURCE_BUCKET_BITS: u32 = 40;
const SOURCE_BUCKET_MASK: u64 = (1 << SOURCE_BUCKET_BITS) - 1;

async fn acquire_io_permit(permits: &Arc<Semaphore>) -> Result<OwnedSemaphorePermit> {
    let start = Instant::now();
    let permit = Arc::clone(permits)
        .acquire_owned()
        .await
        .map_err(|_| ShardSetError::Closed)?;
    crate::promql::trace::record_io_concurrency_wait(start.elapsed().as_nanos() as u64);
    Ok(permit)
}

/// One storage shard, opened either as the single writer or as a reader.
pub enum MetricsShard {
    Writer(TimeSeriesDb),
    Reader(Box<TimeSeriesDbReader>),
}

#[async_trait]
impl ShardDatabase for MetricsShard {
    type Error = Error;

    async fn flush_database(&self) -> Result<()> {
        match self {
            Self::Writer(db) => db.flush().await,
            Self::Reader(_) => Ok(()),
        }
    }

    async fn close_database(self: Arc<Self>) -> Result<()> {
        match Arc::try_unwrap(self) {
            Ok(Self::Writer(db)) => db.close().await,
            Ok(Self::Reader(db)) => db.close().await,
            Err(shared) => match &*shared {
                Self::Reader(db) => db.close().await,
                Self::Writer(_) => Err(Error::Internal(
                    "shard database still has in-flight references".into(),
                )),
            },
        }
    }
}

fn shard_storage(config: &Config, shard: ShardId) -> common::storage::config::SlateDbStorageConfig {
    let mut storage = config.storage.clone();
    storage.path = ShardingOptions::shard_path(&config.storage.path, shard);
    storage
}

/// Plans the buckets of `window` ending at `end`: samples of those inside
/// its payload window, metadata of the rest.
async fn plan_storage<S: StorageRead + WarmStorage>(
    storage: S,
    namespaces: &[Namespace],
    window: WarmWindow,
    end: i64,
    plan: &mut WarmPlan,
) -> Result<()> {
    let start = window.metadata.map(|_| window.metadata_since(end, 1));
    let payloads_since = window.payloads_since(end, 1);
    let mut recent = Vec::with_capacity(namespaces.len());
    let mut older = Vec::with_capacity(namespaces.len());
    for namespace in namespaces {
        let (with_samples, without): (HashSet<_>, HashSet<_>) = storage
            .get_buckets_in_range(namespace, start, Some(end))
            .await?
            .into_iter()
            .partition(|bucket| {
                payloads_since.is_some_and(|since| bucket.end_ms() / 1_000 > since)
            });
        recent.push((namespace.clone(), with_samples));
        older.push((namespace.clone(), without));
    }
    storage.plan_warm(&recent, true, plan);
    storage.plan_warm(&older, false, plan);
    Ok(())
}

/// Namespace-aware facade over locally owned storage shards.
///
/// Every shard shares one SlateDB block and metadata cache, so the configured
/// cache capacities bound the whole process rather than each shard.
pub struct ShardedMetrics {
    shards: Arc<ShardSet<MetricsShard>>,
    block_cache: SharedDbCache,
    result_cache: Option<ResultCache>,
    admission: QueryAdmission,
    instant_flights: SingleFlight<(Namespace, String, i64), InstantResult>,
    range_flights: SingleFlight<(Namespace, String, i64, i64, i64), RangeResult>,
    /// Reads the shards other reader groups serve; unset outside reader
    /// groups, where every shard is open locally.
    remote: OnceLock<Arc<dyn MetricsShardClient>>,
    /// Evaluates the pushable parts of queries on the shards.
    pushdown: std::sync::atomic::AtomicBool,
    /// Routing cutovers in milliseconds, once known.
    cutovers_ms: std::sync::Mutex<Option<Vec<i64>>>,
    /// The live routing map, from which cutovers are read per query.
    routing: OnceLock<Arc<tokio::sync::RwLock<sharding::ShardMap>>>,
    /// Queries this reader is coordinating, which gate splitting.
    inflight: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    label_projection: bool,
}

pub type ShardedTimeseries = ShardedMetrics;

struct InflightGuard<'a>(&'a std::sync::atomic::AtomicUsize);

impl<'a> InflightGuard<'a> {
    fn new(counter: &'a std::sync::atomic::AtomicUsize) -> Self {
        counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self(counter)
    }
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

type InstantResult = std::result::Result<QueryValue, QueryError>;
type RangeResult = std::result::Result<Vec<RangeSample>, QueryError>;

/// Records a query's count, duration and failure reason as `kind`.
async fn observed<T>(
    kind: &'static str,
    query: impl Future<Output = std::result::Result<T, QueryError>>,
) -> std::result::Result<T, QueryError> {
    let started = Instant::now();
    let result = query.await;
    ::metrics::counter!(tsdb_metrics::TSDB_QUERIES, "type" => kind).increment(1);
    ::metrics::histogram!(tsdb_metrics::TSDB_QUERY_DURATION_SECONDS, "type" => kind)
        .record(started.elapsed().as_secs_f64());
    if let Err(error) = &result {
        ::metrics::counter!(tsdb_metrics::TSDB_QUERY_ERRORS, "type" => kind, "reason" => error.reason())
            .increment(1);
    }
    result
}

impl ShardedMetrics {
    async fn new(
        shards: Result<ShardSet<MetricsShard>>,
        block_cache: SharedDbCache,
        caches: &QueryCacheConfig,
        limits: &QueryLimitsConfig,
    ) -> Result<Self> {
        let shards = block_cache.close_if_failed(shards).await?;
        Ok(Self {
            shards: Arc::new(shards),
            block_cache,
            result_cache: caches
                .result_cache_enabled
                .then(|| ResultCache::new(caches.result_capacity_bytes)),
            admission: QueryAdmission::new(limits),
            instant_flights: SingleFlight::new("metrics"),
            range_flights: SingleFlight::new("metrics"),
            remote: OnceLock::new(),
            pushdown: std::sync::atomic::AtomicBool::new(false),
            cutovers_ms: std::sync::Mutex::new(None),
            routing: OnceLock::new(),
            inflight: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            label_projection: true,
        })
    }

    #[cfg(test)]
    pub(crate) fn with_label_projection(mut self, label_projection: bool) -> Self {
        self.label_projection = label_projection;
        self
    }

    /// `plan` as this facade's test switches leave it.
    fn tuned(
        &self,
        plan: crate::promql::plan::LoweringContext,
    ) -> crate::promql::plan::LoweringContext {
        #[cfg(test)]
        let plan = plan.with_label_projection(self.label_projection);
        plan
    }

    pub async fn open_writers(
        config: Config,
        options: ShardingOptions,
        owned_shards: impl IntoIterator<Item = ShardId>,
    ) -> Result<Self> {
        let caches = config.query_cache;
        let limits = config.query_limits;
        let block_cache = SharedDbCache::from_slatedb_config(&config.storage).await?;
        let shard_cache = block_cache.clone();
        let compaction = CompactionMemory::new(config.compaction_memory_bytes);
        let budget = common::write_budget::WriteBudget::new("metrics", config.write_budget_bytes);
        let opener = shard_opener(move |shard| {
            let mut config = config.clone();
            config.storage = shard_storage(&config, shard);
            let cache = shard_cache.clone();
            let compaction = compaction.clone();
            let budget = budget.clone();
            async move {
                TimeSeriesDb::open_with_cache(config, &cache, &compaction, &budget)
                    .await
                    .map(MetricsShard::Writer)
            }
        });
        let shards = ShardSet::open(ShardRole::Writer, options, opener, owned_shards).await;
        Self::new(shards, block_cache, &caches, &limits).await
    }

    pub async fn open_readers(
        config: Config,
        options: ShardingOptions,
        local_shards: impl IntoIterator<Item = ShardId>,
        reader_options: DbReaderOptions,
        cache_capacity: u64,
    ) -> Result<Self> {
        Self::open_readers_over(
            config,
            options,
            local_shards,
            reader_options,
            cache_capacity,
            None,
        )
        .await
    }

    /// [`Self::open_readers`] with every shard read through `object_store`
    /// when given.
    pub(crate) async fn open_readers_over(
        config: Config,
        options: ShardingOptions,
        local_shards: impl IntoIterator<Item = ShardId>,
        reader_options: DbReaderOptions,
        cache_capacity: u64,
        object_store: Option<Arc<dyn slatedb::object_store::ObjectStore>>,
    ) -> Result<Self> {
        let caches = config.query_cache;
        let limits = config.query_limits;
        let matcher_capacity = caches.matcher_capacity_bytes;
        let forward_index_capacity = caches.forward_index_capacity_bytes;
        let block_cache = SharedDbCache::from_slatedb_config(&config.storage).await?;
        let shard_cache = block_cache.clone();
        let opener = shard_opener(move |shard| {
            let storage = shard_storage(&config, shard);
            let mut reader_options = reader_options.clone();
            // A disk cache evicts by scanning its whole directory, so
            // shards sharing one would evict each other's parts.
            let disk_cache = &mut reader_options.object_store_cache_options.root_folder;
            if let Some(root) = disk_cache.take() {
                *disk_cache = Some(root.join(&storage.path));
            }
            let cache = shard_cache.clone();
            let object_store = object_store.clone();
            async move {
                let object_store = match object_store {
                    Some(object_store) => object_store,
                    None => common::create_object_store(&storage.object_store)?,
                };
                TimeSeriesDbReader::open_over(
                    storage,
                    reader_options,
                    cache_capacity,
                    None,
                    &cache,
                    object_store,
                )
                .await
                .map(|db| {
                    MetricsShard::Reader(Box::new(
                        db.with_matcher_cache_capacity(matcher_capacity)
                            .with_forward_index_cache_capacity(forward_index_capacity),
                    ))
                })
            }
        });
        let shards = ShardSet::open(ShardRole::Reader, options, opener, local_shards).await;
        Self::new(shards, block_cache, &caches, &limits).await
    }

    /// The open storage shards, for ownership lifecycle management.
    pub fn shards(&self) -> &Arc<ShardSet<MetricsShard>> {
        &self.shards
    }

    /// Reads every shard outside this reader's scope through `client`.
    /// Returns false when a client was already connected.
    pub fn connect_remote_shards(&self, client: Arc<dyn MetricsShardClient>) -> bool {
        self.remote.set(client).is_ok()
    }

    /// The block and metadata cache every shard shares.
    pub fn db_cache(&self) -> &SharedDbCache {
        &self.block_cache
    }

    /// The shards this reader reads remotely. Never includes an open shard:
    /// a local shard is always read in process.
    pub(crate) fn remote_shards(&self) -> Vec<RemoteShard> {
        let Some(client) = self.remote.get() else {
            return Vec::new();
        };
        self.shards
            .remote_shards()
            .into_iter()
            .map(|shard| RemoteShard {
                shard,
                client: Arc::clone(client),
            })
            .collect()
    }

    /// Warms the SSTs of `window` across every open shard and namespace,
    /// newest bucket first, into `shares` of the caches.
    /// SSTs `ledger` holds are skipped, and those compaction removed are
    /// evicted; see [`ShardSet::start_warm`].
    pub async fn warm_recent(
        &self,
        namespaces: &[Namespace],
        window: WarmWindow,
        concurrency: usize,
        cancel: &CancellationToken,
        ledger: &WarmLedger,
        shares: WarmShares,
    ) -> Result<WarmReport> {
        let Some(pass) = self
            .shards
            .start_warm(&self.block_cache, window, concurrency, cancel, shares)
            .await?
        else {
            return Ok(WarmReport::default());
        };
        let end = common::time::now_secs();
        let mut plan = WarmPlan::default();
        for shard in pass.databases() {
            if cancel.is_cancelled() {
                return Ok(WarmReport::default());
            }
            shard
                .plan_warm(namespaces, pass.window, end, &mut plan)
                .await?;
        }
        Ok(pass.finish("metrics", plan, cancel, ledger).await)
    }

    pub async fn write_shard(
        &self,
        namespace: &Namespace,
        shard: ShardId,
        series: Vec<Series>,
        visibility: Visibility,
    ) -> Result<()> {
        match &*self.shards.require(shard).await? {
            MetricsShard::Writer(db) => {
                db.write_with_visibility(namespace, series, visibility)
                    .await
            }
            MetricsShard::Reader(_) => Err(Error::InvalidInput(format!(
                "shard {} is not owned by this writer",
                shard.get()
            ))),
        }
    }

    /// Writes to locally opened shards. Every routed shard must be open, and
    /// nothing is written unless all of them are.
    pub async fn write(
        &self,
        assignment: &ShardMap,
        namespace: &Namespace,
        series: Vec<Series>,
        visibility: Visibility,
    ) -> Result<()> {
        let grouped = crate::routing::split(assignment, namespace, series);
        for shard in grouped.keys() {
            self.shards.require(*shard).await?;
        }
        let writes = grouped.into_iter().map(|(shard, batch)| async move {
            self.write_shard(namespace, shard, batch, visibility).await
        });
        futures::future::try_join_all(writes).await?;
        Ok(())
    }

    pub async fn flush(&self) -> Result<()> {
        self.shards.flush_all().await
    }

    /// Closes every shard, then the block cache they share.
    pub async fn close(&self) -> Result<()> {
        let closed = self.shards.close_all().await;
        self.block_cache.close().await?;
        closed
    }

    pub async fn query(
        &self,
        namespace: &Namespace,
        query: &str,
        time: Option<SystemTime>,
    ) -> std::result::Result<QueryValue, QueryError> {
        self.query_with_trace(namespace, query, time, false)
            .await
            .map(|(value, _)| value)
    }

    /// [`Self::query`], plus the per-query trace as JSON when `trace` is set.
    pub async fn query_with_trace(
        &self,
        namespace: &Namespace,
        query: &str,
        time: Option<SystemTime>,
        trace: bool,
    ) -> std::result::Result<(QueryValue, Option<serde_json::Value>), QueryError> {
        let at_ms = system_time_to_ms(time.unwrap_or_else(SystemTime::now));
        observed("instant", async {
            if trace {
                return self.evaluate_instant(namespace, query, at_ms, true).await;
            }
            let key = (namespace.clone(), query.to_owned(), at_ms);
            self.instant_flights
                .run(key, || async {
                    self.evaluate_instant(namespace, query, at_ms, false)
                        .await
                        .map(|(value, _)| value)
                })
                .await
                .map(|value| (value, None))
        })
        .await
    }

    async fn evaluate_instant(
        &self,
        namespace: &Namespace,
        query: &str,
        at_ms: i64,
        trace: bool,
    ) -> std::result::Result<(QueryValue, Option<serde_json::Value>), QueryError> {
        let options = crate::QueryOptions::default();
        let plan = self.tuned(crate::promql::plan::LoweringContext::for_instant(
            at_ms,
            duration_to_ms(options.lookback_delta),
        ));
        let ranges = preload_ranges_for_query(query, at_ms, at_ms, options.lookback_delta)?;
        let outcome = self
            .admission
            .run(|reservation| {
                let plan = plan.clone();
                let (ranges, options) = (&ranges, &options);
                async move {
                    let _inflight = InflightGuard::new(&self.inflight);
                    let (query, plan, ranges) = match self
                        .pushdown(namespace, query, (at_ms, at_ms, 0), ranges, &reservation)
                        .await?
                    {
                        Some(pushed) => {
                            let ranges = preload_ranges_for_query(
                                &pushed.query,
                                at_ms,
                                at_ms,
                                options.lookback_delta,
                            )?;
                            (pushed.query, plan.with_precomputed(pushed.partials), ranges)
                        }
                        None => (query.to_owned(), plan, ranges.clone()),
                    };
                    let (source, plan) = self
                        .traced_query_source(namespace, &ranges, options, plan, trace)
                        .await?;
                    execute_query_source(&query, source, plan, true, reservation).await
                }
            })
            .await?;
        Ok((outcome.value, trace_json(outcome.trace)))
    }

    pub async fn query_range(
        &self,
        namespace: &Namespace,
        query: &str,
        range: impl RangeBounds<SystemTime> + Clone + Send,
        step: Duration,
    ) -> std::result::Result<Vec<RangeSample>, QueryError> {
        self.query_range_with_trace(namespace, query, range, step, false)
            .await
            .map(|(samples, _)| samples)
    }

    /// [`Self::query_range`], plus the per-query trace as JSON when `trace`
    /// is set.
    pub async fn query_range_with_trace(
        &self,
        namespace: &Namespace,
        query: &str,
        range: impl RangeBounds<SystemTime> + Clone + Send,
        step: Duration,
        trace: bool,
    ) -> std::result::Result<(Vec<RangeSample>, Option<serde_json::Value>), QueryError> {
        let (start, end) = crate::util::range_bounds_to_system_time(range);
        let start_ms = system_time_to_ms(start);
        let end_ms = system_time_to_ms(end);
        let step_ms = duration_to_ms(step);
        if step_ms <= 0 {
            return Err(QueryError::InvalidQuery(
                "step must be greater than zero".to_string(),
            ));
        }
        observed("range", async {
            if trace {
                return self
                    .evaluate_range(namespace, query, start_ms, end_ms, step_ms, true)
                    .await;
            }
            let key = (
                namespace.clone(),
                query.to_owned(),
                start_ms,
                end_ms,
                step_ms,
            );
            self.range_flights
                .run(key, || async {
                    self.evaluate_range(namespace, query, start_ms, end_ms, step_ms, false)
                        .await
                        .map(|(series, _)| series)
                })
                .await
                .map(|series| (series, None))
        })
        .await
    }

    async fn evaluate_range(
        &self,
        namespace: &Namespace,
        query: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
        trace: bool,
    ) -> std::result::Result<(Vec<RangeSample>, Option<serde_json::Value>), QueryError> {
        let lookback = crate::QueryOptions::default().lookback_delta;
        let now_ms = common::time::now_ms();
        let plan = self
            .result_cache
            .as_ref()
            .filter(|_| start_ms <= end_ms && start_ms <= now_ms)
            .and_then(|cache| {
                let plan = CachePlan::new(namespace, query, start_ms, step_ms, lookback)?;
                Some((cache, plan))
            });
        let (mut series, trace_value) = match plan {
            Some((cache, plan)) => {
                self.query_range_cached(
                    cache, &plan, namespace, query, start_ms, end_ms, step_ms, now_ms, trace,
                )
                .await?
            }
            None => {
                self.query_range_uncached(namespace, query, start_ms, end_ms, step_ms, trace)
                    .await?
            }
        };
        // Prometheus sorts range results by labels; doing the same makes a
        // cached answer's order match a cold one's.
        series.sort_by(|left, right| left.labels.cmp(&right.labels));
        Ok((series, trace_value))
    }

    /// Range query served by reusing the longest still-valid prefix of
    /// cached steps and evaluating the rest. Steps after `now_ms` are
    /// evaluated but never stored, nor is anything when evaluation fails.
    #[allow(clippy::too_many_arguments)]
    async fn query_range_cached(
        &self,
        cache: &ResultCache,
        plan: &CachePlan,
        namespace: &Namespace,
        query: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
        now_ms: i64,
        trace: bool,
    ) -> std::result::Result<(Vec<RangeSample>, Option<serde_json::Value>), QueryError> {
        let started = std::time::Instant::now();
        let step_count = usize::try_from((end_ms - start_ms) / step_ms + 1).unwrap_or(usize::MAX);
        let last_cacheable = start_ms + (now_ms.min(end_ms) - start_ms) / step_ms * step_ms;
        // Generations are read before evaluation: a write racing the query
        // can only make the stored generations older than what was read.
        let buckets = plan.buckets(start_ms, last_cacheable);
        let current = match self.bucket_generations(namespace, &buckets).await {
            Ok(per_shard) => Generations::new(&buckets, per_shard),
            Err(_) => {
                return self
                    .query_range_uncached(namespace, query, start_ms, end_ms, step_ms, trace)
                    .await;
            }
        };
        let lookup = cache.lookup(plan, start_ms, last_cacheable, &current).await;
        let reused = lookup.reused_steps;
        let computed = step_count - reused;
        let tail_start = start_ms + reused as i64 * step_ms;
        let head = ResultCache::reused(&lookup, start_ms, tail_start - step_ms);

        let (series, trace_value) = if computed == 0 {
            let trace_value = trace.then(|| {
                serde_json::json!({
                    "totalMs": started.elapsed().as_secs_f64() * 1000.0,
                    "phases": [],
                    "operators": [],
                })
            });
            (head, trace_value)
        } else {
            let (tail, trace_value) = self
                .query_range_uncached(namespace, query, tail_start, end_ms, step_ms, trace)
                .await?;
            if has_duplicate_labels(&tail) || has_duplicate_labels(&head) {
                cache.record(0, step_count);
                if reused == 0 {
                    return Ok((tail, trace_value));
                }
                return self
                    .query_range_uncached(namespace, query, start_ms, end_ms, step_ms, trace)
                    .await;
            }
            (merge(head, tail), trace_value)
        };

        cache.record(reused, computed);
        if computed > 0 {
            cache
                .insert(plan, start_ms, last_cacheable, &series, current)
                .await;
        }
        let trace_value = trace_value.map(|mut value| {
            if let Some(object) = value.as_object_mut() {
                object.insert(
                    "resultCache".to_string(),
                    serde_json::json!({ "reusedSteps": reused, "computedSteps": computed }),
                );
            }
            value
        });
        Ok((series, trace_value))
    }

    async fn query_range_uncached(
        &self,
        namespace: &Namespace,
        query: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
        trace: bool,
    ) -> std::result::Result<(Vec<RangeSample>, Option<serde_json::Value>), QueryError> {
        let options = crate::QueryOptions::default();
        let plan = self.tuned(crate::promql::plan::LoweringContext::new(
            start_ms,
            end_ms,
            step_ms,
            duration_to_ms(options.lookback_delta),
        ));
        let ranges = preload_ranges_for_query(query, start_ms, end_ms, options.lookback_delta)?;
        let outcome = self
            .admission
            .run(|reservation| {
                let plan = plan.clone();
                let (ranges, options) = (&ranges, &options);
                async move {
                    let _inflight = InflightGuard::new(&self.inflight);
                    let (query, plan, ranges) = match self
                        .pushdown(
                            namespace,
                            query,
                            (start_ms, end_ms, step_ms),
                            ranges,
                            &reservation,
                        )
                        .await?
                    {
                        Some(pushed) => {
                            let ranges = preload_ranges_for_query(
                                &pushed.query,
                                start_ms,
                                end_ms,
                                options.lookback_delta,
                            )?;
                            (pushed.query, plan.with_precomputed(pushed.partials), ranges)
                        }
                        None => (query.to_owned(), plan, ranges.clone()),
                    };
                    let (source, plan) = self
                        .traced_query_source(namespace, &ranges, options, plan, trace)
                        .await?;
                    execute_query_source(&query, source, plan, false, reservation).await
                }
            })
            .await?;
        Ok((
            query_value_to_range_samples(outcome.value)?,
            trace_json(outcome.trace),
        ))
    }

    /// `(reused, computed)` range-query steps since open, when the result
    /// cache is enabled.
    #[cfg(test)]
    pub(crate) fn result_cache_steps(&self) -> Option<(u64, u64)> {
        self.result_cache.as_ref().map(ResultCache::step_counts)
    }

    /// The query source, with reader setup recorded into a fresh trace
    /// collector that `plan` then carries when `trace` is set.
    async fn traced_query_source(
        &self,
        namespace: &Namespace,
        ranges: &[(i64, i64)],
        options: &crate::QueryOptions,
        plan: crate::promql::plan::LoweringContext,
        trace: bool,
    ) -> std::result::Result<
        (
            Arc<MultiShardSeriesSource>,
            crate::promql::plan::LoweringContext,
        ),
        QueryError,
    > {
        use crate::promql::trace::{Phase, TraceCollector, with_trace};
        if !trace {
            let source = self.query_source(namespace, ranges, options).await?;
            return Ok((Arc::new(source), plan));
        }
        let collector = TraceCollector::new();
        let started = std::time::Instant::now();
        let source = with_trace(
            collector.clone(),
            self.query_source(namespace, ranges, options),
        )
        .await?;
        collector.record_phase(Phase::ReaderSetup, started.elapsed().as_nanos() as u64);
        Ok((Arc::new(source), plan.with_trace(collector)))
    }

    /// Runs `read` on every open shard, passing the I/O permits it must take
    /// for each read, and `read_remote` on every shard other reader groups
    /// serve, all concurrently. Local results come first.
    async fn read_every_shard<'a, T, F, Fut, G, RemoteFut>(
        &self,
        remotes: &'a [RemoteShard],
        read: F,
        read_remote: G,
    ) -> std::result::Result<Vec<T>, QueryError>
    where
        F: Fn(Arc<MetricsShard>, Arc<Semaphore>) -> Fut,
        Fut: Future<Output = std::result::Result<T, QueryError>>,
        G: Fn(&'a RemoteShard) -> RemoteFut,
        RemoteFut: Future<Output = std::result::Result<T, QueryError>>,
    {
        let local = self
            .shards
            .databases()
            .await
            .into_iter()
            .map(|shard| read(shard, self.shards.io_permits()).left_future());
        let remote = remotes
            .iter()
            .map(|shard| read_remote(shard).right_future());
        futures::future::try_join_all(local.chain(remote)).await
    }

    pub async fn series(
        &self,
        namespace: &Namespace,
        matchers: &[&str],
        range: impl RangeBounds<SystemTime> + Clone,
    ) -> std::result::Result<Vec<Labels>, QueryError> {
        let (start, end) = crate::util::range_bounds_to_system_time(range);
        let range = start..=end;
        let remote = self.remote_shards();
        let remote_range = remote_range(&remote, range.clone())?;
        let series = self
            .read_every_shard(
                &remote,
                |shard, permits| {
                    let range = range.clone();
                    async move { shard.series(namespace, matchers, range, permits).await }
                },
                |shard| shard.series(namespace, matchers, remote_range),
            )
            .await?;
        Ok(sorted_union(series))
    }

    pub async fn labels(
        &self,
        namespace: &Namespace,
        matchers: Option<&[&str]>,
        range: impl RangeBounds<SystemTime> + Clone,
    ) -> std::result::Result<Vec<String>, QueryError> {
        let (start, end) = crate::util::range_bounds_to_system_time(range);
        let range = start..=end;
        let remote = self.remote_shards();
        let remote_range = remote_range(&remote, range.clone())?;
        let labels = self
            .read_every_shard(
                &remote,
                |shard, permits| {
                    let range = range.clone();
                    async move { shard.labels(namespace, matchers, range, permits).await }
                },
                |shard| shard.labels(namespace, matchers, remote_range),
            )
            .await?;
        Ok(sorted_union(labels))
    }

    pub async fn label_values(
        &self,
        namespace: &Namespace,
        label_name: &str,
        matchers: Option<&[&str]>,
        range: impl RangeBounds<SystemTime> + Clone,
    ) -> std::result::Result<Vec<String>, QueryError> {
        let (start, end) = crate::util::range_bounds_to_system_time(range);
        let range = start..=end;
        let remote = self.remote_shards();
        let remote_range = remote_range(&remote, range.clone())?;
        let values = self
            .read_every_shard(
                &remote,
                |shard, permits| {
                    let range = range.clone();
                    async move {
                        shard
                            .label_values(namespace, label_name, matchers, range, permits)
                            .await
                    }
                },
                |shard| shard.label_values(namespace, label_name, matchers, remote_range),
            )
            .await?;
        Ok(sorted_union(values))
    }

    pub async fn metadata(
        &self,
        namespace: &Namespace,
        metric: Option<&str>,
    ) -> std::result::Result<Vec<MetricMetadata>, QueryError> {
        let metadata = self
            .read_every_shard(
                &self.remote_shards(),
                |shard, permits| async move {
                    let _permit = acquire_io_permit(&permits).await?;
                    shard.metadata(namespace, metric).await
                },
                |shard| shard.metadata(namespace, metric),
            )
            .await?;
        Ok(crate::discovery::dedup_metadata(
            metadata.into_iter().flatten().collect(),
        ))
    }

    /// The write generations of `buckets` in `namespace` on every open shard,
    /// sorted by shard; each shard's list follows `buckets`, with `None` for
    /// a bucket the shard has never flushed.
    pub(crate) async fn bucket_generations(
        &self,
        namespace: &Namespace,
        buckets: &[TimeBucket],
    ) -> Result<Vec<(ShardId, Vec<Option<u64>>)>> {
        let remote = self.remote_shards();
        let local = self.shards.entries().await.into_iter().map(|(id, shard)| {
            self.shards
                .with_io(async move {
                    let generations = shard.bucket_generations(namespace, buckets).await?;
                    Ok::<_, Error>((id, generations))
                })
                .boxed()
        });
        let remote = remote.iter().map(|shard| {
            async move {
                let generations = shard.bucket_generations(namespace, buckets).await?;
                Ok::<_, Error>((shard.shard, generations))
            }
            .boxed()
        });
        let mut generations = futures::future::try_join_all(local.chain(remote)).await?;
        generations.sort_unstable_by_key(|(id, _)| *id);
        Ok(generations)
    }

    async fn query_source(
        &self,
        namespace: &Namespace,
        ranges: &[(i64, i64)],
        options: &crate::QueryOptions,
    ) -> Result<MultiShardSeriesSource> {
        let entries = self.shards.entries().await;
        let readers = futures::future::try_join_all(entries.into_iter().map(|(id, shard)| {
            self.shards.with_io(async move {
                shard_query_reader(&shard, namespace, ranges)
                    .await
                    .map(|reader| (id, reader))
            })
        }))
        .await?;
        let limits = QueryLimits::new(options);
        let mut sources: Vec<(ShardId, ShardSource)> = readers
            .into_iter()
            .map(|(id, reader)| {
                let source = local_source(reader, self.shards.io_permits(), limits.clone());
                (id, ShardSource::Local(source))
            })
            .collect();
        for shard in self.remote_shards() {
            let fragments = self.time_fragments(shard.shard, ranges).await;
            if fragments.is_empty() {
                sources.push((
                    shard.shard,
                    ShardSource::Remote(shard.source(namespace, ranges)),
                ));
                continue;
            }
            ::metrics::counter!("metrics_split_reads_total").increment(1);
            for (from_ms, to_ms, key) in fragments {
                let narrowed = narrow_ranges(ranges, from_ms, to_ms);
                let source = shard.fragment_source(namespace, &narrowed, key);
                sources.push((
                    shard.shard,
                    ShardSource::Clipped(
                        Box::new(ShardSource::Remote(source)),
                        TimeRange::new(from_ms, to_ms),
                    ),
                ));
            }
        }
        sources.sort_by_key(|(id, _)| *id);
        Ok(MultiShardSeriesSource::new(
            sources.into_iter().map(|(_, source)| source).collect(),
        ))
    }

    /// The hour-aligned time slices to read `shard` in, one per fragment, or
    /// none to read it whole. Slices are logical addresses: they follow the
    /// 1h bucket layout, never one replica's storage ids, and the outer two
    /// are open-ended so together they cover every possible read.
    /// Each slice comes with its replica key, the start of its first hour.
    async fn time_fragments(&self, shard: ShardId, ranges: &[(i64, i64)]) -> Vec<(i64, i64, u64)> {
        const HOUR_MS: i64 = 3_600_000;
        let Some(client) = self.remote.get() else {
            return Vec::new();
        };
        let (Some(first), Some(last)) = (
            ranges.iter().map(|r| r.0).min(),
            ranges.iter().map(|r| r.1).max(),
        ) else {
            return Vec::new();
        };
        let (first_hour, last_hour) = (
            first.saturating_mul(1000).div_euclid(HOUR_MS),
            last.saturating_mul(1000).div_euclid(HOUR_MS),
        );
        let hours = u64::try_from(last_hour - first_hour + 1).unwrap_or(0);
        let Some(ways) = client
            .split_ways(
                shard,
                hours.saturating_mul(60),
                self.inflight.load(std::sync::atomic::Ordering::Relaxed),
            )
            .await
        else {
            return Vec::new();
        };
        let ways = (ways as u64).min(hours);
        if ways < 2 {
            return Vec::new();
        }
        let per = hours.div_ceil(ways) as i64;
        let mut fragments = Vec::new();
        let mut hour = first_hour;
        while hour <= last_hour {
            let next = (hour + per).min(last_hour + 1);
            fragments.push((
                if hour == first_hour {
                    i64::MIN
                } else {
                    hour * HOUR_MS
                },
                if next > last_hour {
                    i64::MAX
                } else {
                    next * HOUR_MS
                },
                (hour * HOUR_MS) as u64,
            ));
            hour = next;
        }
        fragments
    }

    /// A slot to serve one shard read to another reader group.
    pub(crate) async fn admit_shard_read(
        &self,
    ) -> std::result::Result<OwnedSemaphorePermit, QueryError> {
        self.admission.admit_shard_read().await
    }

    /// The local shard `shard`, which must be open here.
    async fn local_shard(&self, shard: ShardId) -> Result<Arc<MetricsShard>> {
        Ok(self.shards.require(shard).await?)
    }

    /// A query source over the local shard `shard` alone.
    pub(crate) async fn local_source(
        &self,
        shard: ShardId,
        namespace: &Namespace,
        ranges: &[(i64, i64)],
    ) -> Result<QueryReaderSource<ShardSourceReader>> {
        let database = self.local_shard(shard).await?;
        let reader = self
            .shards
            .with_io(shard_query_reader(&database, namespace, ranges))
            .await?;
        Ok(local_source(
            reader,
            self.shards.io_permits(),
            QueryLimits::new(&crate::QueryOptions::default()),
        ))
    }

    pub(crate) async fn local_series(
        &self,
        shard: ShardId,
        namespace: &Namespace,
        matchers: &[&str],
        range: impl RangeBounds<SystemTime>,
    ) -> std::result::Result<Vec<Labels>, QueryError> {
        let database = self.local_shard(shard).await?;
        database
            .series(namespace, matchers, range, self.shards.io_permits())
            .await
    }

    pub(crate) async fn local_labels(
        &self,
        shard: ShardId,
        namespace: &Namespace,
        matchers: Option<&[&str]>,
        range: impl RangeBounds<SystemTime>,
    ) -> std::result::Result<Vec<String>, QueryError> {
        let database = self.local_shard(shard).await?;
        database
            .labels(namespace, matchers, range, self.shards.io_permits())
            .await
    }

    pub(crate) async fn local_label_values(
        &self,
        shard: ShardId,
        namespace: &Namespace,
        label_name: &str,
        matchers: Option<&[&str]>,
        range: impl RangeBounds<SystemTime>,
    ) -> std::result::Result<Vec<String>, QueryError> {
        let database = self.local_shard(shard).await?;
        database
            .label_values(
                namespace,
                label_name,
                matchers,
                range,
                self.shards.io_permits(),
            )
            .await
    }

    pub(crate) async fn local_metadata(
        &self,
        shard: ShardId,
        namespace: &Namespace,
        metric: Option<&str>,
    ) -> std::result::Result<Vec<MetricMetadata>, QueryError> {
        let database = self.local_shard(shard).await?;
        let _permit = acquire_io_permit(&self.shards.io_permits()).await?;
        database.metadata(namespace, metric).await
    }

    pub(crate) async fn local_bucket_generations(
        &self,
        shard: ShardId,
        namespace: &Namespace,
        buckets: &[TimeBucket],
    ) -> Result<Vec<Option<u64>>> {
        let database = self.local_shard(shard).await?;
        self.shards
            .with_io(database.bucket_generations(namespace, buckets))
            .await
    }
}

/// The time range remote shards read, in Unix seconds; unused (and not
/// validated) when every shard is local.
fn remote_range(
    remote: &[RemoteShard],
    range: impl RangeBounds<SystemTime>,
) -> std::result::Result<(i64, i64), QueryError> {
    if remote.is_empty() {
        return Ok((0, 0));
    }
    crate::util::range_bounds_to_secs(range)
}

async fn shard_query_reader(
    shard: &MetricsShard,
    namespace: &Namespace,
    ranges: &[(i64, i64)],
) -> Result<ShardQueryReader> {
    match shard {
        MetricsShard::Writer(db) => db
            .read_engine(namespace)
            .await
            .make_query_reader_for_ranges(ranges)
            .await
            .map(ShardQueryReader::Writer),
        MetricsShard::Reader(db) => db
            .make_query_reader_for_ranges(namespace, ranges)
            .await
            .map(ShardQueryReader::Reader),
    }
}

fn local_source(
    reader: ShardQueryReader,
    permits: Arc<Semaphore>,
    limits: QueryLimits,
) -> QueryReaderSource<ShardSourceReader> {
    QueryReaderSource::new(Arc::new(LimitedQueryReader::new(
        IoLimitedQueryReader::new(reader, permits),
        limits,
    )))
}

fn trace_json(trace: Option<crate::promql::trace::QueryTrace>) -> Option<serde_json::Value> {
    trace.and_then(|trace| serde_json::to_value(trace).ok())
}

pub(crate) enum ShardQueryReader {
    Writer(TsdbQueryReader),
    Reader(ReaderQueryReader),
}

#[async_trait]
impl QueryReader for ShardQueryReader {
    async fn list_buckets(&self) -> Result<Vec<TimeBucket>> {
        match self {
            Self::Writer(reader) => reader.list_buckets().await,
            Self::Reader(reader) => reader.list_buckets().await,
        }
    }

    async fn forward_index(
        &self,
        bucket: &TimeBucket,
        series_ids: &[SeriesId],
    ) -> Result<Box<dyn ForwardIndexLookup + Send + Sync + 'static>> {
        match self {
            Self::Writer(reader) => reader.forward_index(bucket, series_ids).await,
            Self::Reader(reader) => reader.forward_index(bucket, series_ids).await,
        }
    }

    async fn inverted_index(
        &self,
        bucket: &TimeBucket,
        terms: &[Label],
    ) -> Result<Box<dyn InvertedIndexLookup + Send + Sync + 'static>> {
        match self {
            Self::Writer(reader) => reader.inverted_index(bucket, terms).await,
            Self::Reader(reader) => reader.inverted_index(bucket, terms).await,
        }
    }

    async fn all_inverted_index(
        &self,
        bucket: &TimeBucket,
    ) -> Result<Box<dyn InvertedIndexLookup + Send + Sync + 'static>> {
        match self {
            Self::Writer(reader) => reader.all_inverted_index(bucket).await,
            Self::Reader(reader) => reader.all_inverted_index(bucket).await,
        }
    }

    async fn label_values(&self, bucket: &TimeBucket, label_name: &str) -> Result<Vec<String>> {
        match self {
            Self::Writer(reader) => reader.label_values(bucket, label_name).await,
            Self::Reader(reader) => reader.label_values(bucket, label_name).await,
        }
    }

    async fn samples(
        &self,
        bucket: &TimeBucket,
        series_id: SeriesId,
        metric_name: &str,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<crate::model::SeriesData> {
        match self {
            Self::Writer(reader) => {
                reader
                    .samples(bucket, series_id, metric_name, start_ms, end_ms)
                    .await
            }
            Self::Reader(reader) => {
                reader
                    .samples(bucket, series_id, metric_name, start_ms, end_ms)
                    .await
            }
        }
    }

    async fn samples_many(
        &self,
        bucket: &TimeBucket,
        metric_name: &str,
        series_ids: &[SeriesId],
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Vec<crate::model::SeriesData>> {
        match self {
            Self::Writer(reader) => {
                reader
                    .samples_many(bucket, metric_name, series_ids, start_ms, end_ms)
                    .await
            }
            Self::Reader(reader) => {
                reader
                    .samples_many(bucket, metric_name, series_ids, start_ms, end_ms)
                    .await
            }
        }
    }

    async fn forward_index_one(
        &self,
        bucket: &TimeBucket,
        series_id: SeriesId,
    ) -> Result<Option<SeriesSpec>> {
        match self {
            Self::Writer(reader) => reader.forward_index_one(bucket, series_id).await,
            Self::Reader(reader) => reader.forward_index_one(bucket, series_id).await,
        }
    }

    async fn forward_index_many(
        &self,
        bucket: &TimeBucket,
        series_ids: &[SeriesId],
    ) -> Result<Vec<Option<SeriesSpec>>> {
        match self {
            Self::Writer(reader) => reader.forward_index_many(bucket, series_ids).await,
            Self::Reader(reader) => reader.forward_index_many(bucket, series_ids).await,
        }
    }

    async fn series_fingerprints(
        &self,
        bucket: &TimeBucket,
        series_ids: &[SeriesId],
    ) -> Result<Option<Vec<Option<u128>>>> {
        match self {
            Self::Writer(reader) => reader.series_fingerprints(bucket, series_ids).await,
            Self::Reader(reader) => reader.series_fingerprints(bucket, series_ids).await,
        }
    }

    async fn label_postings(
        &self,
        bucket: &TimeBucket,
        label_name: &str,
    ) -> Result<Vec<(String, RoaringBitmap)>> {
        match self {
            Self::Writer(reader) => reader.label_postings(bucket, label_name).await,
            Self::Reader(reader) => reader.label_postings(bucket, label_name).await,
        }
    }

    async fn inverted_index_term(
        &self,
        bucket: &TimeBucket,
        term: &Label,
    ) -> Result<Option<RoaringBitmap>> {
        match self {
            Self::Writer(reader) => reader.inverted_index_term(bucket, term).await,
            Self::Reader(reader) => reader.inverted_index_term(bucket, term).await,
        }
    }

    async fn cached_selector(
        &self,
        bucket: &TimeBucket,
        key: &Arc<str>,
    ) -> Option<Arc<RoaringBitmap>> {
        match self {
            Self::Writer(reader) => reader.cached_selector(bucket, key).await,
            Self::Reader(reader) => reader.cached_selector(bucket, key).await,
        }
    }

    async fn cache_selector(&self, bucket: &TimeBucket, key: &Arc<str>, postings: &RoaringBitmap) {
        match self {
            Self::Writer(reader) => reader.cache_selector(bucket, key, postings).await,
            Self::Reader(reader) => reader.cache_selector(bucket, key, postings).await,
        }
    }

    async fn cached_series_set(
        &self,
        bucket: &TimeBucket,
        key: &Arc<str>,
    ) -> Option<Arc<[Labels]>> {
        match self {
            Self::Writer(reader) => reader.cached_series_set(bucket, key).await,
            Self::Reader(reader) => reader.cached_series_set(bucket, key).await,
        }
    }

    async fn cache_series_set(&self, bucket: &TimeBucket, key: &Arc<str>, series: Arc<[Labels]>) {
        match self {
            Self::Writer(reader) => reader.cache_series_set(bucket, key, series).await,
            Self::Reader(reader) => reader.cache_series_set(bucket, key, series).await,
        }
    }

    async fn cached_selector_resolution(
        &self,
        bucket: &TimeBucket,
        key: &Arc<str>,
    ) -> Option<Arc<CachedSeriesResolution>> {
        match self {
            Self::Writer(reader) => reader.cached_selector_resolution(bucket, key).await,
            Self::Reader(reader) => reader.cached_selector_resolution(bucket, key).await,
        }
    }

    async fn cache_selector_resolution(
        &self,
        bucket: &TimeBucket,
        key: &Arc<str>,
        resolution: Arc<CachedSeriesResolution>,
    ) {
        match self {
            Self::Writer(reader) => {
                reader
                    .cache_selector_resolution(bucket, key, resolution)
                    .await
            }
            Self::Reader(reader) => {
                reader
                    .cache_selector_resolution(bucket, key, resolution)
                    .await
            }
        }
    }
}

pub(crate) struct IoLimitedQueryReader<R> {
    inner: R,
    permits: Arc<Semaphore>,
}

impl<R> IoLimitedQueryReader<R> {
    fn new(inner: R, permits: Arc<Semaphore>) -> Self {
        Self { inner, permits }
    }

    async fn acquire(&self) -> Result<OwnedSemaphorePermit> {
        acquire_io_permit(&self.permits).await
    }
}

#[async_trait]
impl<R: QueryReader> QueryReader for IoLimitedQueryReader<R> {
    async fn list_buckets(&self) -> Result<Vec<TimeBucket>> {
        let _permit = self.acquire().await?;
        self.inner.list_buckets().await
    }

    async fn forward_index(
        &self,
        bucket: &TimeBucket,
        series_ids: &[SeriesId],
    ) -> Result<Box<dyn ForwardIndexLookup + Send + Sync + 'static>> {
        let _permit = self.acquire().await?;
        self.inner.forward_index(bucket, series_ids).await
    }

    async fn inverted_index(
        &self,
        bucket: &TimeBucket,
        terms: &[Label],
    ) -> Result<Box<dyn InvertedIndexLookup + Send + Sync + 'static>> {
        let _permit = self.acquire().await?;
        self.inner.inverted_index(bucket, terms).await
    }

    async fn all_inverted_index(
        &self,
        bucket: &TimeBucket,
    ) -> Result<Box<dyn InvertedIndexLookup + Send + Sync + 'static>> {
        let _permit = self.acquire().await?;
        self.inner.all_inverted_index(bucket).await
    }

    async fn label_values(&self, bucket: &TimeBucket, label_name: &str) -> Result<Vec<String>> {
        let _permit = self.acquire().await?;
        self.inner.label_values(bucket, label_name).await
    }

    async fn samples(
        &self,
        bucket: &TimeBucket,
        series_id: SeriesId,
        metric_name: &str,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<crate::model::SeriesData> {
        let _permit = self.acquire().await?;
        self.inner
            .samples(bucket, series_id, metric_name, start_ms, end_ms)
            .await
    }

    async fn samples_many(
        &self,
        bucket: &TimeBucket,
        metric_name: &str,
        series_ids: &[SeriesId],
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Vec<crate::model::SeriesData>> {
        let _permit = self.acquire().await?;
        self.inner
            .samples_many(bucket, metric_name, series_ids, start_ms, end_ms)
            .await
    }

    async fn forward_index_one(
        &self,
        bucket: &TimeBucket,
        series_id: SeriesId,
    ) -> Result<Option<SeriesSpec>> {
        let _permit = self.acquire().await?;
        self.inner.forward_index_one(bucket, series_id).await
    }

    async fn forward_index_many(
        &self,
        bucket: &TimeBucket,
        series_ids: &[SeriesId],
    ) -> Result<Vec<Option<SeriesSpec>>> {
        let _permit = self.acquire().await?;
        self.inner.forward_index_many(bucket, series_ids).await
    }

    async fn series_fingerprints(
        &self,
        bucket: &TimeBucket,
        series_ids: &[SeriesId],
    ) -> Result<Option<Vec<Option<u128>>>> {
        let _permit = self.acquire().await?;
        self.inner.series_fingerprints(bucket, series_ids).await
    }

    async fn label_postings(
        &self,
        bucket: &TimeBucket,
        label_name: &str,
    ) -> Result<Vec<(String, RoaringBitmap)>> {
        let _permit = self.acquire().await?;
        self.inner.label_postings(bucket, label_name).await
    }

    async fn inverted_index_term(
        &self,
        bucket: &TimeBucket,
        term: &Label,
    ) -> Result<Option<RoaringBitmap>> {
        let _permit = self.acquire().await?;
        self.inner.inverted_index_term(bucket, term).await
    }

    async fn cached_selector(
        &self,
        bucket: &TimeBucket,
        key: &Arc<str>,
    ) -> Option<Arc<RoaringBitmap>> {
        self.inner.cached_selector(bucket, key).await
    }

    async fn cache_selector(&self, bucket: &TimeBucket, key: &Arc<str>, postings: &RoaringBitmap) {
        self.inner.cache_selector(bucket, key, postings).await
    }

    async fn cached_series_set(
        &self,
        bucket: &TimeBucket,
        key: &Arc<str>,
    ) -> Option<Arc<[Labels]>> {
        self.inner.cached_series_set(bucket, key).await
    }

    async fn cache_series_set(&self, bucket: &TimeBucket, key: &Arc<str>, series: Arc<[Labels]>) {
        self.inner.cache_series_set(bucket, key, series).await
    }

    async fn cached_selector_resolution(
        &self,
        bucket: &TimeBucket,
        key: &Arc<str>,
    ) -> Option<Arc<CachedSeriesResolution>> {
        self.inner.cached_selector_resolution(bucket, key).await
    }

    async fn cache_selector_resolution(
        &self,
        bucket: &TimeBucket,
        key: &Arc<str>,
        resolution: Arc<CachedSeriesResolution>,
    ) {
        self.inner
            .cache_selector_resolution(bucket, key, resolution)
            .await
    }
}

/// Query limits are taken before the pod-wide I/O permit so a query waiting
/// on its own cap never holds shared I/O capacity.
pub(crate) type ShardSourceReader = LimitedQueryReader<IoLimitedQueryReader<ShardQueryReader>>;

/// One shard of a query: read in process when open here, otherwise through
/// the reader group serving it.
enum ShardSource {
    Local(QueryReaderSource<ShardSourceReader>),
    Remote(RemoteShardSource),
    /// One time fragment of a shard's read: only what lies inside `range`,
    /// so fragments of a shard together read each sample once. They join as
    /// separate sources, as the two shards of a routing-epoch cutover do.
    Clipped(Box<ShardSource>, TimeRange),
}

/// `range` limited to `to`, or `None` when nothing is left.
fn clip(range: TimeRange, to: TimeRange) -> Option<TimeRange> {
    let start = range.start_ms.max(to.start_ms);
    let end = range.end_ms_exclusive.min(to.end_ms_exclusive);
    (start < end).then(|| TimeRange::new(start, end))
}

impl ShardSource {
    /// Remote shards resolve a deferred projection as a plain one: their
    /// sample reads carry no edges.
    async fn resolve_all(
        &self,
        selector: &promql_parser::parser::VectorSelector,
        time_range: TimeRange,
        projection: Option<(Arc<[String]>, bool)>,
    ) -> Vec<std::result::Result<ResolvedSeriesChunk, SourceQueryError>> {
        if let Self::Clipped(inner, to) = self {
            let Some(time_range) = clip(time_range, *to) else {
                return Vec::new();
            };
            // A fragment is one of several sources of a shard, so a series'
            // rows join by fingerprint, never deferred to its identity.
            let projection = projection.map(|(projection, _)| (projection, false));
            return Box::pin(inner.resolve_all(selector, time_range, projection)).await;
        }
        match (self, projection) {
            (Self::Clipped(..), _) => unreachable!("handled above"),
            (Self::Local(source), None) => source.resolve(selector, time_range).collect().await,
            (Self::Remote(source), None) => source.resolve(selector, time_range).collect().await,
            (Self::Local(source), Some((projection, true))) => {
                source
                    .resolve_deferred(selector, time_range, projection)
                    .collect()
                    .await
            }
            (Self::Local(source), Some((projection, false))) => {
                source
                    .resolve_projected(selector, time_range, projection)
                    .collect()
                    .await
            }
            (Self::Remote(source), Some((projection, _))) => {
                source
                    .resolve_projected(selector, time_range, projection)
                    .collect()
                    .await
            }
        }
    }

    async fn samples_all(
        &self,
        request: SamplesRequest,
    ) -> Vec<std::result::Result<SampleBatch, SourceQueryError>> {
        match self {
            Self::Local(source) => source.samples(request).collect().await,
            Self::Remote(source) => source.samples(request).collect().await,
            Self::Clipped(inner, to) => {
                let Some(time_range) = clip(request.time_range, *to) else {
                    return Vec::new();
                };
                let request = SamplesRequest {
                    time_range,
                    ..request
                };
                Box::pin(inner.samples_all(request)).await
            }
        }
    }
}

/// The parts of `ranges` (seconds) within `[from_ms, to_ms)`, so a fragment's
/// replica opens only the buckets of its own slice.
fn narrow_ranges(ranges: &[(i64, i64)], from_ms: i64, to_ms: i64) -> Vec<(i64, i64)> {
    let from = from_ms.div_euclid(1000);
    let to = to_ms.saturating_add(999).div_euclid(1000);
    ranges
        .iter()
        .filter_map(|&(start, end)| {
            let (start, end) = (start.max(from), end.min(to));
            (start <= end).then_some((start, end))
        })
        .collect()
}

struct MultiShardSeriesSource {
    sources: Arc<[Arc<ShardSource>]>,
}

impl MultiShardSeriesSource {
    /// Local shards share one set of query limits, so they cap the whole
    /// query's local reads.
    fn new(sources: Vec<ShardSource>) -> Self {
        Self {
            sources: sources.into_iter().map(Arc::new).collect(),
        }
    }

    fn encode_bucket(source_index: usize, bucket_id: u64) -> u64 {
        debug_assert_eq!(bucket_id & !SOURCE_BUCKET_MASK, 0);
        ((source_index as u64) << SOURCE_BUCKET_BITS) | bucket_id
    }

    fn decode_bucket(bucket_id: u64) -> (usize, u64) {
        (
            (bucket_id >> SOURCE_BUCKET_BITS) as usize,
            bucket_id & SOURCE_BUCKET_MASK,
        )
    }

    fn resolve_shards(
        &self,
        selector: &promql_parser::parser::VectorSelector,
        time_range: TimeRange,
        projection: Option<(Arc<[String]>, bool)>,
    ) -> impl Stream<Item = std::result::Result<ResolvedSeriesChunk, SourceQueryError>> + Send + use<>
    {
        let selector = selector.clone();
        let sources: Vec<_> = self.sources.iter().cloned().enumerate().collect();
        let width = sources.len().max(1);
        stream::iter(sources.into_iter().map(move |(source_index, source)| {
            let selector = selector.clone();
            let projection = projection.clone();
            async move {
                source
                    .resolve_all(&selector, time_range, projection)
                    .await
                    .into_iter()
                    .map(move |chunk| {
                        chunk.map(|chunk| {
                            let bucket_id = Self::encode_bucket(source_index, chunk.bucket_id);
                            ResolvedSeriesChunk {
                                bucket_id,
                                labels: chunk.labels,
                                series: chunk
                                    .series
                                    .iter()
                                    .map(|series| ResolvedSeriesRef {
                                        bucket_id,
                                        series_id: series.series_id,
                                        metric_name: Arc::clone(&series.metric_name),
                                    })
                                    .collect(),
                                fingerprints: chunk.fingerprints,
                                span: chunk.span,
                            }
                        })
                    })
                    .collect::<Vec<_>>()
            }
        }))
        .buffered(width)
        .flat_map(stream::iter)
    }
}

impl SeriesSource for MultiShardSeriesSource {
    fn resolve(
        &self,
        selector: &promql_parser::parser::VectorSelector,
        time_range: TimeRange,
    ) -> impl Stream<Item = std::result::Result<ResolvedSeriesChunk, SourceQueryError>> + Send {
        self.resolve_shards(selector, time_range, None)
    }

    fn resolve_projected(
        &self,
        selector: &promql_parser::parser::VectorSelector,
        time_range: TimeRange,
        projection: Arc<[String]>,
    ) -> impl Stream<Item = std::result::Result<ResolvedSeriesChunk, SourceQueryError>> + Send {
        self.resolve_shards(selector, time_range, Some((projection, false)))
    }

    fn resolve_deferred(
        &self,
        selector: &promql_parser::parser::VectorSelector,
        time_range: TimeRange,
        projection: Arc<[String]>,
    ) -> impl Stream<Item = std::result::Result<ResolvedSeriesChunk, SourceQueryError>> + Send {
        // A series can sit in several sources within one bucket (an epoch
        // cutover), and only its fingerprints join those rows.
        let defer = self.sources.len() == 1;
        self.resolve_shards(selector, time_range, Some((projection, defer)))
    }

    fn samples(
        &self,
        request: SamplesRequest,
    ) -> impl Stream<Item = std::result::Result<SampleBatch, SourceQueryError>> + Send {
        let mut runs = Vec::new();
        let mut start = 0;
        while start < request.series.len() {
            let (source_index, _) = Self::decode_bucket(request.series[start].bucket_id);
            let mut end = start + 1;
            while end < request.series.len()
                && Self::decode_bucket(request.series[end].bucket_id).0 == source_index
            {
                end += 1;
            }
            runs.push((source_index, start..end));
            start = end;
        }

        let sources = Arc::clone(&self.sources);
        let width = sources.len().max(1);
        stream::iter(runs.into_iter().map(move |(source_index, range)| {
            let sources = Arc::clone(&sources);
            let series: Arc<[ResolvedSeriesRef]> = request.series[range.clone()]
                .iter()
                .map(|series| {
                    let (_, bucket_id) = Self::decode_bucket(series.bucket_id);
                    ResolvedSeriesRef {
                        bucket_id,
                        series_id: series.series_id,
                        metric_name: Arc::clone(&series.metric_name),
                    }
                })
                .collect();
            async move {
                let Some(source) = sources.get(source_index) else {
                    return vec![Err(SourceQueryError::Internal(format!(
                        "invalid shard source index {source_index}"
                    )))];
                };
                source
                    .samples_all(
                        SamplesRequest::new(series, request.time_range)
                            .with_edge_window(request.edge_window_ms),
                    )
                    .await
                    .into_iter()
                    .map(|batch| {
                        batch.map(|batch| SampleBatch {
                            series_range: (batch.series_range.start + range.start)
                                ..(batch.series_range.end + range.start),
                            samples: batch.samples,
                            edges: batch.edges,
                        })
                    })
                    .collect::<Vec<_>>()
            }
        }))
        .buffered(width)
        .flat_map(stream::iter)
    }
}

impl MetricsShard {
    /// A reader of `namespace` over `range` for discovery queries, whose
    /// reads each take one of `permits`.
    async fn discovery_reader<R: RangeBounds<SystemTime>>(
        &self,
        namespace: &Namespace,
        range: R,
        permits: Arc<Semaphore>,
    ) -> std::result::Result<IoLimitedQueryReader<ShardQueryReader>, QueryError> {
        let (start, end) = crate::util::range_bounds_to_secs(range)?;
        let reader = match self {
            Self::Writer(db) => ShardQueryReader::Writer(
                db.read_engine(namespace)
                    .await
                    .make_query_reader(start, end)
                    .await?,
            ),
            Self::Reader(db) => ShardQueryReader::Reader(
                db.make_query_reader_for_ranges(namespace, &[(start, end)])
                    .await?,
            ),
        };
        Ok(IoLimitedQueryReader::new(reader, permits))
    }

    async fn series<R: RangeBounds<SystemTime>>(
        &self,
        namespace: &Namespace,
        matchers: &[&str],
        range: R,
        permits: Arc<Semaphore>,
    ) -> std::result::Result<Vec<Labels>, QueryError> {
        let reader = self.discovery_reader(namespace, range, permits).await?;
        crate::tsdb::discover_series(&reader, matchers).await
    }

    async fn labels<R: RangeBounds<SystemTime>>(
        &self,
        namespace: &Namespace,
        matchers: Option<&[&str]>,
        range: R,
        permits: Arc<Semaphore>,
    ) -> std::result::Result<Vec<String>, QueryError> {
        if matchers.is_none_or(<[&str]>::is_empty) {
            let _permit = acquire_io_permit(&permits).await?;
            return match self {
                Self::Writer(db) => db.labels(namespace, None, range).await,
                Self::Reader(db) => db.labels(namespace, None, range).await,
            };
        }
        let reader = self.discovery_reader(namespace, range, permits).await?;
        crate::tsdb::discover_labels(&reader, matchers).await
    }

    async fn label_values<R: RangeBounds<SystemTime>>(
        &self,
        namespace: &Namespace,
        label_name: &str,
        matchers: Option<&[&str]>,
        range: R,
        permits: Arc<Semaphore>,
    ) -> std::result::Result<Vec<String>, QueryError> {
        if matchers.is_none_or(<[&str]>::is_empty) {
            let _permit = acquire_io_permit(&permits).await?;
            return match self {
                Self::Writer(db) => db.label_values(namespace, label_name, None, range).await,
                Self::Reader(db) => db.label_values(namespace, label_name, None, range).await,
            };
        }
        let reader = self.discovery_reader(namespace, range, permits).await?;
        crate::tsdb::discover_label_values(&reader, label_name, matchers).await
    }

    async fn metadata(
        &self,
        namespace: &Namespace,
        metric: Option<&str>,
    ) -> std::result::Result<Vec<MetricMetadata>, QueryError> {
        match self {
            Self::Writer(db) => db.metadata(namespace, metric).await,
            Self::Reader(db) => db.metadata(namespace, metric).await,
        }
    }

    async fn bucket_generations(
        &self,
        namespace: &Namespace,
        buckets: &[TimeBucket],
    ) -> Result<Vec<Option<u64>>> {
        match self {
            Self::Writer(db) => db.bucket_generations(namespace, buckets).await,
            Self::Reader(db) => db.bucket_generations(namespace, buckets).await,
        }
    }

    /// Plans warming the buckets of `window` ending at `end`.
    async fn plan_warm(
        &self,
        namespaces: &[Namespace],
        window: WarmWindow,
        end: i64,
        plan: &mut WarmPlan,
    ) -> Result<()> {
        match self {
            Self::Writer(db) => {
                plan_storage(db.storage_read(), namespaces, window, end, plan).await
            }
            Self::Reader(db) => {
                plan_storage(db.storage_read(), namespaces, window, end, plan).await
            }
        }
    }
}

mod pushdown;

#[cfg(test)]
mod tests;
