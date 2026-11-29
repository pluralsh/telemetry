use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, OnceLock},
};

use async_trait::async_trait;
use common::discovery::DiscoveryValue;
use common::single_flight::SingleFlight;
use common::storage::compaction::CompactionMemory;
use common::storage::slate::warm::{WarmLedger, WarmPlan, WarmReport, WarmShares};
use common::write_budget::WriteBudget;
use common::{SharedDbCache, WarmWindow};
use sharding::{
    ShardDatabase, ShardId, ShardMap, ShardRole, ShardSet, ShardingOptions, shard_opener,
    sorted_union,
};
use slatedb::config::DbReaderOptions;
use tokio_util::sync::CancellationToken;

use futures::FutureExt;
use futures::future::{try_join, try_join_all};
use proto::traces::internal::v1 as pb;

use crate::db::Hit;
use crate::remote::{
    LocalRun, RemoteShard, SEARCH_CHUNK_TRACES, TracesShardClient, discovery_to_wire,
    matcher_from_wire, options_from_wire, read_from_wire, scope_from_wire, trace_to_wire,
    traceql_request,
};
use crate::routing::{may_be_split, route_trace, trace_shards};
use crate::{
    AttributeMatcher, AttributeScope, Config, Durability, Error, Namespace, QueryOptions, Result,
    Trace, TraceBatch, TraceDb, TraceId, TraceQlResult, TraceSummary, WriteReport,
};

#[async_trait]
impl ShardDatabase for TraceDb {
    type Error = Error;

    async fn flush_database(&self) -> Result<()> {
        self.flush().await
    }

    async fn close_database(self: Arc<Self>) -> Result<()> {
        self.close().await
    }
}

struct InflightGuard<'a>(&'a std::sync::atomic::AtomicUsize);

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

fn shard_config(config: &Config, shard: ShardId) -> Config {
    let mut config = config.clone();
    config.storage = config
        .storage
        .with_path_suffix(&ShardingOptions::shard_suffix(shard));
    config
}

/// Where a scanned trace came from: the index of an open shard, which
/// returns only IDs, or of a remote shard's trace, which arrives loaded.
/// Among equal trace IDs, local sources sort first.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum ScanSource {
    Local(usize),
    Remote(usize),
}

/// A facade over independently opened storage-shard trace databases.
///
/// Every shard shares one SlateDB block and metadata cache, so the configured
/// cache capacities bound the whole process rather than each shard.
pub struct ShardedTraces {
    shards: Arc<ShardSet<TraceDb>>,
    cache: SharedDbCache,
    /// Reads the shards other reader groups serve.
    remote: OnceLock<Arc<dyn TracesShardClient>>,
    searches: SingleFlight<SearchKey, SharedSearch>,
    /// TraceQL reads this reader is coordinating, which gate splitting.
    inflight: std::sync::atomic::AtomicUsize,
}

type SearchKey = (Namespace, String, u64, u64, QueryOptions);
type SharedSearch = std::result::Result<Vec<TraceSummary>, Arc<Error>>;

impl ShardedTraces {
    pub async fn open(
        config: Config,
        options: ShardingOptions,
        shards: impl IntoIterator<Item = ShardId>,
    ) -> Result<Self> {
        config.validate()?;
        let cache = SharedDbCache::from_config(&config.storage).await?;
        let shard_cache = cache.clone();
        let compaction = CompactionMemory::new(config.compaction_memory_bytes);
        let budget = WriteBudget::new("traces", config.write_budget_bytes);
        let opener = shard_opener(move |shard| {
            let config = shard_config(&config, shard);
            let cache = shard_cache.clone();
            let compaction = compaction.clone();
            let budget = budget.clone();
            async move { TraceDb::open_with_cache(config, &cache, &compaction, &budget).await }
        });
        Self::new(
            ShardSet::open(ShardRole::Writer, options, opener, shards).await,
            cache,
        )
        .await
    }

    pub async fn open_readers(
        config: Config,
        options: ShardingOptions,
        shards: impl IntoIterator<Item = ShardId>,
        reader_options: DbReaderOptions,
    ) -> Result<Self> {
        config.validate()?;
        let cache = SharedDbCache::from_config(&config.storage).await?;
        let shard_cache = cache.clone();
        let opener = shard_opener(move |shard| {
            let config = shard_config(&config, shard);
            let reader_options = reader_options.clone();
            let cache = shard_cache.clone();
            async move { TraceDb::open_reader_with_cache(config, reader_options, &cache).await }
        });
        Self::new(
            ShardSet::open(ShardRole::Reader, options, opener, shards).await,
            cache,
        )
        .await
    }

    async fn new(shards: Result<ShardSet<TraceDb>>, cache: SharedDbCache) -> Result<Self> {
        let shards = cache.close_if_failed(shards).await?;
        Ok(Self {
            shards: Arc::new(shards),
            cache,
            remote: OnceLock::new(),
            searches: SingleFlight::new("traces"),
            inflight: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    /// The open storage shards, for ownership lifecycle management.
    pub fn shards(&self) -> &Arc<ShardSet<TraceDb>> {
        &self.shards
    }

    /// Reads every shard outside this reader's scope through `client`.
    /// Returns false when a client is already connected.
    pub fn connect_remote_shards(&self, client: Arc<dyn TracesShardClient>) -> bool {
        self.remote.set(client).is_ok()
    }

    /// The shards this reader reads remotely. Never includes an open shard:
    /// a local shard is always read in process.
    fn remote_shards(&self) -> Vec<RemoteShard> {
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

    fn remote_shard(&self, shard: ShardId) -> Option<RemoteShard> {
        self.remote_shards()
            .into_iter()
            .find(|remote| remote.shard == shard)
    }

    /// Warms the SSTs of `window` across every open shard and namespace,
    /// newest segment first, into `shares` of the caches.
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
            .start_warm(&self.cache, window, concurrency, cancel, shares)
            .await?
        else {
            return Ok(WarmReport::default());
        };
        let mut plan = WarmPlan::default();
        for database in pass.databases() {
            if cancel.is_cancelled() {
                return Ok(WarmReport::default());
            }
            database
                .plan_warm(namespaces, pass.window, &mut plan)
                .await?;
        }
        Ok(pass.finish("traces", plan, cancel, ledger).await)
    }

    /// Writes to shards opened locally; every routed shard must be open.
    pub async fn write(
        &self,
        assignment: &ShardMap,
        namespace: &Namespace,
        batches: Vec<TraceBatch>,
        durability: Durability,
    ) -> Result<WriteReport> {
        let mut grouped = BTreeMap::<ShardId, Vec<Trace>>::new();
        for trace in batches.into_iter().flat_map(|batch| batch.traces) {
            grouped
                .entry(route_trace(assignment, namespace, &trace))
                .or_default()
                .push(trace);
        }
        let mut report = WriteReport::default();
        for (shard, traces) in grouped {
            let written = self
                .shards
                .require(shard)
                .await?
                .write_with_durability(namespace, vec![TraceBatch::new(traces)], durability)
                .await?;
            report.traces = report.traces.saturating_add(written.traces);
            report.pages = report.pages.saturating_add(written.pages);
            report.spans = report.spans.saturating_add(written.spans);
        }
        Ok(report)
    }

    /// Loads a trace from every shard it may have been routed to across
    /// routing epochs and merges the partial traces.
    pub async fn get_trace(
        &self,
        assignment: &ShardMap,
        namespace: &Namespace,
        trace_id: TraceId,
    ) -> Result<Option<Trace>> {
        let mut parts = Vec::new();
        for shard in trace_shards(assignment, namespace, trace_id) {
            if let Some(database) = self.shards.get(shard).await {
                parts.extend(
                    self.shards
                        .with_io(database.get_trace(namespace, trace_id))
                        .await?,
                );
            } else if let Some(remote) = self.remote_shard(shard) {
                parts.extend(remote.get_trace(namespace, trace_id).await?);
            } else {
                self.shards.require(shard).await?;
            }
        }
        Ok(crate::db::merge_traces(parts)?.pop())
    }

    pub async fn search(
        &self,
        namespace: &Namespace,
        start_ns: u64,
        end_ns: u64,
        matchers: &[AttributeMatcher],
    ) -> Result<Vec<Trace>> {
        let per_shard =
            self.shards
                .fan_out_with_remote(
                    &self.remote_shards(),
                    |database| async move {
                        database.search(namespace, start_ns, end_ns, matchers).await
                    },
                    |shard| shard.search(namespace, start_ns, end_ns, matchers),
                )
                .await?;
        let multiple_shards = per_shard.len() > 1;
        let mut results = per_shard.into_iter().flatten().collect::<Vec<_>>();
        if multiple_shards {
            results = crate::db::merge_traces(results)?;
        }
        results.sort_by_key(|trace| (trace.timestamp_range().0, trace.trace_id));
        Ok(results)
    }

    pub async fn scan_traces(&self, namespace: &Namespace, limit: usize) -> Result<Vec<Trace>> {
        if limit == 0 {
            return Err(Error::Invalid(
                "trace scan limit must be greater than zero".to_owned(),
            ));
        }
        // Select the globally first `limit` IDs from locators alone, then
        // load only those, so S shards never materialize S × limit traces.
        // A remote shard returns its own first `limit`, loaded.
        let remote = self.remote_shards();
        let (mut scanned, remote) = try_join(
            self.shards.fan_out(|database| async move {
                let ids = database.scan_trace_ids(namespace, limit).await?;
                Ok::<_, Error>((database, ids))
            }),
            try_join_all(remote.iter().map(|shard| shard.scan(namespace, limit))),
        )
        .await?;
        let remote = remote.into_iter().flatten().collect::<Vec<_>>();

        let mut selected = scanned
            .iter()
            .enumerate()
            .flat_map(|(shard, (_, ids))| {
                ids.iter()
                    .map(move |id| (id.trace_id, ScanSource::Local(shard)))
            })
            .chain(
                remote
                    .iter()
                    .enumerate()
                    .map(|(index, trace)| (trace.trace_id, ScanSource::Remote(index))),
            )
            .collect::<Vec<_>>();
        selected.sort_unstable();
        selected.truncate(limit);
        let keep = selected.into_iter().collect::<HashSet<_>>();
        for (shard, (_, ids)) in scanned.iter_mut().enumerate() {
            ids.retain(|id| keep.contains(&(id.trace_id, ScanSource::Local(shard))));
        }

        let loaded = try_join_all(scanned.into_iter().filter(|(_, ids)| !ids.is_empty()).map(
            |(database, ids)| async move {
                self.shards
                    .with_io(database.load_scanned(namespace, ids))
                    .await
            },
        ))
        .await?;
        let mut results = loaded.into_iter().flatten().collect::<Vec<_>>();
        results.extend(
            remote
                .into_iter()
                .enumerate()
                .filter(|(index, trace)| {
                    keep.contains(&(trace.trace_id, ScanSource::Remote(*index)))
                })
                .map(|(_, trace)| trace),
        );
        results.sort_by_key(|trace| (trace.timestamp_range().0, trace.trace_id));
        Ok(results)
    }

    pub async fn catalog_names(
        &self,
        namespace: &Namespace,
        start_ns: u64,
        end_ns: u64,
        scope: Option<AttributeScope>,
    ) -> Result<Vec<String>> {
        let names = self
            .shards
            .fan_out_with_remote(
                &self.remote_shards(),
                |database| async move {
                    database
                        .catalog_names(namespace, start_ns, end_ns, scope)
                        .await
                },
                |shard| shard.catalog_names(namespace, start_ns, end_ns, scope),
            )
            .await?;
        Ok(sorted_union(names))
    }

    pub async fn catalog_values(
        &self,
        namespace: &Namespace,
        start_ns: u64,
        end_ns: u64,
        scope: Option<AttributeScope>,
        name: &str,
    ) -> Result<Vec<DiscoveryValue>> {
        let values = self
            .shards
            .fan_out_with_remote(
                &self.remote_shards(),
                |database| async move {
                    database
                        .catalog_values(namespace, start_ns, end_ns, scope, name)
                        .await
                },
                |shard| shard.catalog_values(namespace, start_ns, end_ns, scope, name),
            )
            .await?;
        Ok(sorted_union(values))
    }

    pub async fn query_traceql(
        &self,
        assignment: &ShardMap,
        namespace: &Namespace,
        start_ns: u64,
        end_ns: u64,
        source: &str,
        options: QueryOptions,
    ) -> Result<Vec<TraceQlResult>> {
        self.traceql(assignment, namespace, (start_ns, end_ns), source, options)
            .await
    }

    /// [`Self::query_traceql`] without matched spans, as a search response
    /// lists them.
    pub async fn search_traceql(
        &self,
        assignment: &ShardMap,
        namespace: &Namespace,
        start_ns: u64,
        end_ns: u64,
        source: &str,
        options: QueryOptions,
    ) -> Result<Vec<TraceSummary>> {
        let started = std::time::Instant::now();
        let key = (
            namespace.clone(),
            source.to_owned(),
            start_ns,
            end_ns,
            options,
        );
        let result = self
            .searches
            .run(key, || async {
                self.traceql(assignment, namespace, (start_ns, end_ns), source, options)
                    .await
                    .map_err(Arc::new)
            })
            .await
            .map_err(|error| Arc::try_unwrap(error).unwrap_or_else(|error| error.duplicate()));
        ::metrics::counter!("traces_queries_total", "type" => "search").increment(1);
        ::metrics::histogram!("traces_query_duration_seconds", "type" => "search")
            .record(started.elapsed().as_secs_f64());
        if let Err(error) = &result {
            ::metrics::counter!("traces_query_errors_total", "type" => "search", "reason" => error.reason())
                .increment(1);
        }
        result
    }

    async fn local_traceql<T: Hit>(
        &self,
        namespace: &Namespace,
        range: (u64, u64),
        source: &str,
        options: QueryOptions,
    ) -> Result<Vec<T>> {
        let databases = self.shards.databases().await;
        let shards = databases.iter().map(Arc::as_ref).collect::<Vec<_>>();
        let permits = self.shards.io_permits();
        crate::db::execute_traceql(&shards, Some(&permits), namespace, range, source, options).await
    }

    /// Open shards run the query together, exactly; each remote shard runs
    /// it alone and returns its first `limit` hits, which merge into global
    /// result order. A hit whose trace may be split across shards, because
    /// its spans run within [`crate::routing::SPLIT_TRACE_SLACK_NS`] of a cutover that moves
    /// its ID, is evaluated whole again, since each shard saw only its part.
    async fn traceql<T: Hit>(
        &self,
        assignment: &ShardMap,
        namespace: &Namespace,
        range: (u64, u64),
        source: &str,
        options: QueryOptions,
    ) -> Result<Vec<T>> {
        let remote = self.remote_shards();
        if remote.is_empty() {
            return self.local_traceql(namespace, range, source, options).await;
        }
        let inflight = self
            .inflight
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let _guard = InflightGuard(&self.inflight);
        if let Some(hits) = self
            .split_traceql::<T>(namespace, range, source, options, &remote, inflight)
            .await?
        {
            return self
                .finish_traceql(assignment, namespace, source, options, hits)
                .await;
        }
        let (mut hits, remote) = try_join(
            self.local_traceql::<T>(namespace, range, source, options),
            try_join_all(
                remote
                    .iter()
                    .map(|shard| shard.traceql::<T>(namespace, range, source, &options)),
            ),
        )
        .await?;
        hits.extend(remote.into_iter().flatten());
        self.finish_traceql(assignment, namespace, source, options, hits)
            .await
    }

    /// Reads every shard as two phases when the local shard's candidate
    /// count is large enough to be worth dividing across replicas: one
    /// replica of each shard lists its candidate trace ids, then runs of
    /// them go to the group's replicas to be evaluated. Each remote shard
    /// is split by its own count; one whose replica predates split reads is
    /// read whole. `None` reads every shard whole instead.
    async fn split_traceql<T: Hit>(
        &self,
        namespace: &Namespace,
        range: (u64, u64),
        source: &str,
        options: QueryOptions,
        remote: &[RemoteShard],
        inflight: usize,
    ) -> Result<Option<Vec<T>>> {
        let Some(client) = self.remote.get() else {
            return Ok(None);
        };
        if !client.may_split(inflight) {
            return Ok(None);
        }
        let entries = self.shards.entries().await;
        let [(local_shard, database)] = entries.as_slice() else {
            return Ok(None);
        };
        let local_shard = *local_shard;
        let permits = self.shards.io_permits();
        let local_ids = crate::db::traceql_candidate_ids(
            &[database.as_ref()],
            Some(&permits),
            namespace,
            range,
            source,
            options,
        )
        .await?;
        let Some(ways) = client
            .split_ways(local_shard, local_ids.len() as u64, inflight)
            .await
        else {
            return Ok(None);
        };
        ::metrics::counter!("traces_split_queries_total").increment(1);
        let client = client.as_ref();
        let local = self.split_shard::<T>(
            client,
            local_shard,
            local_ids,
            namespace,
            range,
            source,
            options,
            ways,
            true,
        );
        let remotes = try_join_all(remote.iter().map(|shard| async move {
            let Some(ids) = shard
                .candidate_ids(namespace, range, source, &options)
                .await?
            else {
                return shard.traceql::<T>(namespace, range, source, &options).await;
            };
            let ways = client
                .split_ways(shard.shard, ids.len() as u64, inflight)
                .await
                .unwrap_or(1);
            self.split_shard::<T>(
                client,
                shard.shard,
                ids,
                namespace,
                range,
                source,
                options,
                ways,
                false,
            )
            .await
        }));
        let (mut hits, remote_hits) = try_join(local, remotes).await?;
        hits.extend(remote_hits.into_iter().flatten());
        Ok(Some(hits))
    }

    /// One shard's `ids` evaluated in waves sized as a whole read's batches
    /// are, each wave cut into contiguous runs across the group's replicas,
    /// stopping once `limit` hits are found. `max_candidate_traces` counts
    /// the candidates dispatched, as it counts those loaded by a whole read.
    #[allow(clippy::too_many_arguments)]
    async fn split_shard<T: Hit>(
        &self,
        client: &dyn TracesShardClient,
        shard: ShardId,
        ids: Vec<TraceId>,
        namespace: &Namespace,
        range: (u64, u64),
        source: &str,
        options: QueryOptions,
        ways: usize,
        is_local: bool,
    ) -> Result<Vec<T>> {
        let run_local =
            |request: pb::TraceQlRequest| async move { self.serve_traceql(&request).await }.boxed();
        let local: Option<LocalRun<'_>> = is_local.then_some(&run_local as _);
        let mut results = Vec::<T>::new();
        let (mut loaded, mut previous) = (0, 0);
        let mut remaining = ids.into_iter();
        while results.len() < options.limit {
            let wanted = (options.limit - results.len())
                .max(options.max_concurrency)
                .max(previous * 2)
                .min(crate::db::search_batch_max());
            previous = wanted;
            let batch = remaining.by_ref().take(wanted).collect::<Vec<_>>();
            if batch.is_empty() {
                break;
            }
            loaded += batch.len();
            if loaded > options.max_candidate_traces {
                return Err(crate::traceql::QueryError::Limit(format!(
                    "{loaded} candidate traces exceeds maximum {}",
                    options.max_candidate_traces
                ))
                .into());
            }
            let needed = options.limit - results.len();
            let runs = batch.chunks(batch.len().div_ceil(ways.clamp(1, batch.len())));
            let requests = runs
                .clone()
                .map(|run| {
                    let mut request =
                        traceql_request(shard, namespace, range, source, &options, T::SUMMARIES);
                    request.limit = needed as u64;
                    request.candidate_ids = run.iter().map(|id| id.as_bytes().to_vec()).collect();
                    request
                })
                .collect::<Vec<_>>();
            let responses = client.traceql_runs(requests.clone(), local).await?;
            // A run's hits come back in result order; the wave keeps the
            // first `needed` in candidate order, as a whole read's batch does.
            // A whole read never evaluates a candidate past its limit, so a
            // trace there over `max_spans_per_trace` must not fail it. Runs
            // are in candidate order: once earlier runs hold the hits the
            // wave needs, later runs are cut, failures and all. A run that
            // failed while asked for more hits than were still missing is
            // asked again for just those, so only a failure within the
            // limit fails the query.
            let mut found = Vec::new();
            for ((run, response), mut request) in runs.zip(responses).zip(requests) {
                let missing = needed.saturating_sub(found.len());
                if missing == 0 {
                    break;
                }
                let response = match response {
                    Err(_) if (missing as u64) < request.limit => {
                        request.limit = missing as u64;
                        client
                            .traceql_runs(vec![request], local)
                            .await?
                            .pop()
                            .ok_or_else(|| {
                                Error::Unavailable("a split run returned no response".to_owned())
                            })??
                    }
                    response => response?,
                };
                if !response.split_reader {
                    return Err(Error::Unavailable(
                        "a shard replica predates split reads; upgrade every reader before enabling sharding.read_groups.split".to_owned(),
                    ));
                }
                let position = run
                    .iter()
                    .enumerate()
                    .map(|(index, id)| (*id, index))
                    .collect::<HashMap<_, _>>();
                let mut hits = response
                    .hits
                    .into_iter()
                    .map(T::from_wire)
                    .collect::<Result<Vec<_>>>()?;
                hits.sort_by_key(|hit| position.get(&hit.order().1).copied());
                found.extend(hits);
            }
            found.truncate(needed);
            results.extend(found);
        }
        results.sort_by_key(T::order);
        Ok(results)
    }

    /// Merges hits of every shard into result order, evaluating whole again
    /// the traces that may have been split across shards by a cutover.
    async fn finish_traceql<T: Hit>(
        &self,
        assignment: &ShardMap,
        namespace: &Namespace,
        source: &str,
        options: QueryOptions,
        mut hits: Vec<T>,
    ) -> Result<Vec<T>> {
        let mut split = HashMap::<TraceId, Option<T>>::new();
        for hit in &hits {
            let trace_id = hit.order().1;
            let (start, end) = hit.span_range();
            if !split.contains_key(&trace_id)
                && may_be_split(assignment, namespace, trace_id, start, end)
            {
                split.insert(trace_id, None);
            }
        }
        for (trace_id, whole) in &mut split {
            if let Some(trace) = self.get_trace(assignment, namespace, *trace_id).await? {
                *whole = crate::db::evaluate_traceql(&trace, source, &options)?;
            }
        }
        if !split.is_empty() {
            let mut seen = HashSet::new();
            hits = hits
                .into_iter()
                .filter_map(|hit| {
                    let trace_id = hit.order().1;
                    match split.get_mut(&trace_id) {
                        Some(whole) => seen.insert(trace_id).then(|| whole.take()).flatten(),
                        None => Some(hit),
                    }
                })
                .collect();
        }
        hits.sort_by_key(T::order);
        hits.truncate(options.limit);
        Ok(hits)
    }

    /// The shard a reader coordinating a query asks this one to read, which
    /// must be the shard this reader serves.
    async fn served(&self, read: Option<&pb::ShardRead>) -> Result<(Arc<TraceDb>, Namespace)> {
        let (shard, namespace) = read_from_wire(read)?;
        Ok((self.shards.require_served(shard).await?, namespace))
    }

    pub async fn serve_get_trace(
        &self,
        request: &pb::GetTraceRequest,
    ) -> Result<pb::TracesResponse> {
        let (database, namespace) = self.served(request.read.as_ref()).await?;
        let trace_id = TraceId::from_slice(&request.trace_id)?;
        let parts = self
            .shards
            .with_io(database.get_trace(&namespace, trace_id))
            .await?;
        Ok(pb::TracesResponse {
            traces: parts.iter().map(trace_to_wire).collect(),
        })
    }

    /// The shard's search hits, in bounded messages.
    pub async fn serve_search(
        &self,
        request: &pb::SearchRequest,
    ) -> Result<Vec<pb::TracesResponse>> {
        let (database, namespace) = self.served(request.read.as_ref()).await?;
        let matchers = request
            .matchers
            .iter()
            .cloned()
            .map(matcher_from_wire)
            .collect::<Result<Vec<_>>>()?;
        let traces = self
            .shards
            .with_io(database.search(&namespace, request.start_ns, request.end_ns, &matchers))
            .await?;
        Ok(traces
            .chunks(SEARCH_CHUNK_TRACES)
            .map(|chunk| pb::TracesResponse {
                traces: chunk.iter().map(trace_to_wire).collect(),
            })
            .collect())
    }

    pub async fn serve_scan(&self, request: &pb::ScanRequest) -> Result<pb::TracesResponse> {
        let (database, namespace) = self.served(request.read.as_ref()).await?;
        let limit = usize::try_from(request.limit).unwrap_or(usize::MAX);
        if limit == 0 {
            return Err(Error::Invalid(
                "trace scan limit must be greater than zero".to_owned(),
            ));
        }
        let traces = self
            .shards
            .with_io(async {
                let ids = database.scan_trace_ids(&namespace, limit).await?;
                database.load_scanned(&namespace, ids).await
            })
            .await?;
        Ok(pb::TracesResponse {
            traces: traces.iter().map(trace_to_wire).collect(),
        })
    }

    pub async fn serve_catalog_names(
        &self,
        request: &pb::CatalogNamesRequest,
    ) -> Result<pb::StringsResponse> {
        let (database, namespace) = self.served(request.read.as_ref()).await?;
        let scope = scope_from_wire(request.scope)?;
        let values = self
            .shards
            .with_io(database.catalog_names(&namespace, request.start_ns, request.end_ns, scope))
            .await?;
        Ok(pb::StringsResponse { values })
    }

    pub async fn serve_catalog_values(
        &self,
        request: &pb::CatalogValuesRequest,
    ) -> Result<pb::CatalogValuesResponse> {
        let (database, namespace) = self.served(request.read.as_ref()).await?;
        let scope = scope_from_wire(request.scope)?;
        let values = self
            .shards
            .with_io(database.catalog_values(
                &namespace,
                request.start_ns,
                request.end_ns,
                scope,
                &request.name,
            ))
            .await?;
        Ok(pb::CatalogValuesResponse {
            values: values.iter().map(discovery_to_wire).collect(),
        })
    }

    /// The query's first hits on the shard this reader serves.
    pub async fn serve_traceql(&self, request: &pb::TraceQlRequest) -> Result<pb::TraceQlResponse> {
        let (database, namespace) = self.served(request.read.as_ref()).await?;
        let options = options_from_wire(request);
        let range = (request.start_ns, request.end_ns);
        let permits = self.shards.io_permits();
        let shards = [database.as_ref()];
        if request.candidates_only {
            let ids = crate::db::traceql_candidate_ids(
                &shards,
                Some(&permits),
                &namespace,
                range,
                &request.query,
                options,
            )
            .await?;
            return Ok(pb::TraceQlResponse {
                hits: Vec::new(),
                candidate_ids: ids.iter().map(|id| id.as_bytes().to_vec()).collect(),
                split_reader: true,
            });
        }
        if !request.candidate_ids.is_empty() {
            let ids = request
                .candidate_ids
                .iter()
                .map(|id| TraceId::from_slice(id))
                .collect::<Result<Vec<_>>>()?;
            let query = &request.query;
            let hits = if request.summaries {
                crate::db::execute_traceql_ids::<TraceSummary>(
                    &shards,
                    Some(&permits),
                    &namespace,
                    range,
                    &ids,
                    query,
                    options,
                )
                .await?
                .into_iter()
                .map(Hit::to_wire)
                .collect()
            } else {
                crate::db::execute_traceql_ids::<TraceQlResult>(
                    &shards,
                    Some(&permits),
                    &namespace,
                    range,
                    &ids,
                    query,
                    options,
                )
                .await?
                .into_iter()
                .map(Hit::to_wire)
                .collect()
            };
            return Ok(pb::TraceQlResponse {
                hits,
                candidate_ids: Vec::new(),
                split_reader: true,
            });
        }
        let hits = if request.summaries {
            crate::db::execute_traceql::<TraceSummary>(
                &shards,
                Some(&permits),
                &namespace,
                range,
                &request.query,
                options,
            )
            .await?
            .into_iter()
            .map(Hit::to_wire)
            .collect()
        } else {
            crate::db::execute_traceql::<TraceQlResult>(
                &shards,
                Some(&permits),
                &namespace,
                range,
                &request.query,
                options,
            )
            .await?
            .into_iter()
            .map(Hit::to_wire)
            .collect()
        };
        Ok(pb::TraceQlResponse {
            hits,
            candidate_ids: Vec::new(),
            split_reader: true,
        })
    }

    pub async fn flush(&self) -> Result<()> {
        self.shards.flush_all().await
    }

    /// Rolls up closed days in every shard opened for writing; see
    /// [`TraceDb::rollup`].
    pub async fn rollup(&self, config: &common::storage::rollup::RollupConfig) -> Result<usize> {
        let mut sealed = 0;
        for database in self.shards.databases().await {
            sealed += database.rollup(config).await?;
        }
        Ok(sealed)
    }

    /// Closes every shard, then the cache they share.
    pub async fn close(&self) -> Result<()> {
        let closed = self.shards.close_all().await;
        self.cache.close().await?;
        closed
    }
}

#[cfg(test)]
mod tests {
    use common::storage::config::StorageConfig;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};

    use super::*;
    use crate::routing::route;

    fn trace(id: u8, timestamp: u64) -> Trace {
        let trace_id = TraceId::new([id; 16]).unwrap();
        Trace::new(
            trace_id,
            vec![ResourceSpans {
                scope_spans: vec![ScopeSpans {
                    spans: vec![Span {
                        trace_id: trace_id.as_bytes().to_vec(),
                        span_id: vec![id; 8],
                        name: format!("span-{id}"),
                        start_time_unix_nano: timestamp,
                        end_time_unix_nano: timestamp + 1,
                        attributes: vec![KeyValue {
                            key: "shard".to_owned(),
                            value: Some(AnyValue {
                                value: Some(any_value::Value::IntValue(i64::from(id))),
                            }),
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        )
        .unwrap()
    }

    fn config() -> Config {
        Config {
            storage: StorageConfig::InMemory,
            ..Config::default()
        }
    }

    fn assignment(shards: u32) -> ShardMap {
        ShardMap::new(
            sharding::AssignmentGeneration::new(1),
            shards,
            vec![sharding::Assignment::new(
                sharding::Owner::new("traces-0", 0),
                sharding::ShardRange::within(0, shards, shards).unwrap(),
                sharding::AssignmentState::Active,
            )],
        )
        .unwrap()
    }

    fn scaled(previous: &ShardMap, shards: u32, cutover_ns: i64) -> ShardMap {
        let mut epochs = previous.epochs.clone();
        epochs.push(sharding::RoutingEpoch {
            effective_from_ns: cutover_ns,
            routing: sharding::HashRangeMap::bootstrap(shards).unwrap(),
        });
        ShardMap::with_epochs(
            previous.generation.next(),
            epochs,
            vec![sharding::Assignment::new(
                sharding::Owner::new("traces-0", 0),
                sharding::ShardRange::within(0, shards, shards).unwrap(),
                sharding::AssignmentState::Active,
            )],
        )
        .unwrap()
    }

    #[test]
    fn routing_is_stable_and_namespace_scoped() {
        let options = ShardingOptions::new(64, 4).unwrap();
        let routing = assignment(options.shard_count());
        let id = TraceId::new([3; 16]).unwrap();
        let a = Namespace::new("a").unwrap();
        let b = Namespace::new("b").unwrap();
        assert_eq!(route(&routing, &a, id, 0), route(&routing, &a, id, 0));
        assert_ne!(route(&routing, &a, id, 0), route(&routing, &b, id, 0));
    }

    #[tokio::test]
    async fn trace_split_across_a_cutover_is_merged_on_read() {
        let namespace = Namespace::new("tenant").unwrap();
        let options = ShardingOptions::new(2, 2).unwrap();
        let database = ShardedTraces::open(config(), options, [ShardId::new(0), ShardId::new(1)])
            .await
            .unwrap();
        let id = (1..=u8::MAX)
            .find(|id| {
                let trace_id = TraceId::new([*id; 16]).unwrap();
                route(&scaled(&assignment(1), 2, 100), &namespace, trace_id, 100) == ShardId::new(1)
            })
            .unwrap();
        let routing = scaled(&assignment(1), 2, 100);
        let early = trace(id, 10);
        let mut late = trace(id, 200);
        late.resource_spans[0].scope_spans[0].spans[0].span_id = vec![0xAB; 8];
        for part in [&early, &late] {
            database
                .write(
                    &routing,
                    &namespace,
                    vec![TraceBatch::new(vec![part.clone()])],
                    Durability::Written,
                )
                .await
                .unwrap();
        }
        let merged = database
            .get_trace(&routing, &namespace, early.trace_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(merged.spans().count(), 2);
        let found = database.search(&namespace, 0, 1_000, &[]).await.unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].spans().count(), 2);
        let counted = database
            .query_traceql(
                &routing,
                &namespace,
                0,
                1_000,
                "{} | count() > 1",
                QueryOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(counted.len(), 1);
        database.close().await.unwrap();
    }

    #[tokio::test]
    async fn writes_reads_flushes_and_manages_shards() {
        let options = ShardingOptions::new(2, 2).unwrap();
        let routing = assignment(options.shard_count());
        let namespace = Namespace::new("tenant").unwrap();
        let database = ShardedTraces::open(config(), options, [ShardId::new(0), ShardId::new(1)])
            .await
            .unwrap();
        let traces = vec![trace(1, 1), trace(2, 2)];
        database
            .write(
                &routing,
                &namespace,
                vec![TraceBatch::new(traces.clone())],
                Durability::Written,
            )
            .await
            .unwrap();
        assert_eq!(
            database
                .catalog_names(&namespace, 0, 10, Some(AttributeScope::Span))
                .await
                .unwrap(),
            vec!["shard"]
        );
        assert_eq!(
            database
                .catalog_values(&namespace, 0, 10, Some(AttributeScope::Span), "shard")
                .await
                .unwrap()
                .len(),
            2
        );
        for trace in traces {
            assert_eq!(
                database
                    .get_trace(&routing, &namespace, trace.trace_id)
                    .await
                    .unwrap(),
                Some(trace)
            );
        }
        database.flush().await.unwrap();

        let extra = ShardedTraces::open(config(), options, []).await.unwrap();
        extra.shards().open_shard(ShardId::new(1)).await.unwrap();
        let reference = extra.shards().get(ShardId::new(1)).await.unwrap();
        assert!(extra.shards().close_shard(ShardId::new(1)).await.is_err());
        drop(reference);
        extra.shards().flush_shard(ShardId::new(1)).await.unwrap();
        extra.shards().close_shard(ShardId::new(1)).await.unwrap();
        database.close().await.unwrap();
        extra.close().await.unwrap();
    }

    #[tokio::test]
    async fn reconciliation_opens_new_reader_shards() {
        let options = ShardingOptions::new(1, 2).unwrap();
        let database = ShardedTraces::open_readers(
            config(),
            options,
            [ShardId::new(0)],
            DbReaderOptions::default(),
        )
        .await
        .unwrap();

        database
            .shards()
            .reconcile(&scaled(&assignment(1), 2, 1_000))
            .await
            .unwrap();
        assert_eq!(
            database.shards().ids().await,
            vec![ShardId::new(0), ShardId::new(1)]
        );
        database.close().await.unwrap();
    }

    #[tokio::test]
    async fn sharded_scan_selects_the_same_traces_as_unsharded() {
        let namespace = Namespace::new("tenant").unwrap();
        // Start times run opposite to ID order, so the selection is by ID.
        let traces = (1..=12)
            .map(|id| trace(id, 1_000 - u64::from(id)))
            .collect::<Vec<_>>();
        let oracle = TraceDb::open(config()).await.unwrap();
        oracle
            .write(&namespace, vec![TraceBatch::new(traces.clone())])
            .await
            .unwrap();
        let sharded = ShardedTraces::open(
            config(),
            ShardingOptions::new(4, 2).unwrap(),
            (0..4).map(ShardId::new),
        )
        .await
        .unwrap();
        let routing = assignment(4);
        sharded
            .write(
                &routing,
                &namespace,
                vec![TraceBatch::new(traces)],
                Durability::Written,
            )
            .await
            .unwrap();
        for limit in [1, 5, 12, 20] {
            assert_eq!(
                sharded.scan_traces(&namespace, limit).await.unwrap(),
                oracle.scan_traces(&namespace, limit).await.unwrap(),
                "limit {limit}"
            );
        }
    }

    #[tokio::test]
    async fn sharded_query_matches_unsharded_oracle_with_global_limit() {
        let namespace = Namespace::new("tenant").unwrap();
        let traces = vec![trace(3, 30), trace(1, 10), trace(2, 20)];
        let oracle = TraceDb::open(config()).await.unwrap();
        oracle
            .write(&namespace, vec![TraceBatch::new(traces.clone())])
            .await
            .unwrap();
        let sharded = ShardedTraces::open(
            config(),
            ShardingOptions::new(4, 2).unwrap(),
            (0..4).map(ShardId::new),
        )
        .await
        .unwrap();
        let routing = assignment(4);
        sharded
            .write(
                &routing,
                &namespace,
                vec![TraceBatch::new(traces)],
                Durability::Written,
            )
            .await
            .unwrap();
        let options = QueryOptions {
            limit: 2,
            ..QueryOptions::default()
        };
        assert_eq!(
            sharded
                .query_traceql(&routing, &namespace, 0, 100, "{}", options)
                .await
                .unwrap(),
            oracle
                .query_traceql(&namespace, 0, 100, "{}", options)
                .await
                .unwrap()
        );
        sharded.close().await.unwrap();
        oracle.close().await.unwrap();
    }

    #[tokio::test]
    async fn unscoped_numeric_equality_uses_postings_across_shards() {
        let namespace = Namespace::new("tenant").unwrap();
        let sharded = ShardedTraces::open(
            config(),
            ShardingOptions::new(4, 2).unwrap(),
            (0..4).map(ShardId::new),
        )
        .await
        .unwrap();
        sharded
            .write(
                &assignment(4),
                &namespace,
                vec![TraceBatch::new(vec![
                    trace(1, 10),
                    trace(2, 20),
                    trace(3, 30),
                ])],
                Durability::Written,
            )
            .await
            .unwrap();
        // One candidate budget: only the posting-selected trace may load.
        let options = QueryOptions {
            max_candidate_traces: 1,
            ..QueryOptions::default()
        };
        for query in ["{ .shard = 2 }", "{ .shard = 2.0 }"] {
            let results = sharded
                .query_traceql(&assignment(4), &namespace, 0, 100, query, options)
                .await
                .unwrap();
            assert_eq!(results.len(), 1, "{query}");
            assert_eq!(results[0].trace_id, TraceId::new([2; 16]).unwrap());
        }
        assert!(
            sharded
                .query_traceql(&assignment(4), &namespace, 0, 100, "{}", options)
                .await
                .is_err()
        );
        sharded.close().await.unwrap();
    }

    /// Serves another reader's shard in process, recording what was asked.
    struct InProcessShards {
        reader: Arc<ShardedTraces>,
        asked: std::sync::Mutex<Vec<u32>>,
        /// Runs each shard read is split into; below 2, reads are whole.
        ways: std::sync::atomic::AtomicUsize,
        /// Requests that evaluated a run of candidate ids.
        runs: std::sync::atomic::AtomicUsize,
    }

    impl InProcessShards {
        fn record(&self, read: Option<&pb::ShardRead>) {
            self.asked.lock().unwrap().push(read.unwrap().shard);
        }
    }

    #[async_trait]
    impl TracesShardClient for InProcessShards {
        async fn get_trace(&self, request: pb::GetTraceRequest) -> Result<pb::TracesResponse> {
            self.record(request.read.as_ref());
            self.reader.serve_get_trace(&request).await
        }

        async fn search(&self, request: pb::SearchRequest) -> Result<Vec<pb::TracesResponse>> {
            self.record(request.read.as_ref());
            self.reader.serve_search(&request).await
        }

        async fn scan(&self, request: pb::ScanRequest) -> Result<pb::TracesResponse> {
            self.record(request.read.as_ref());
            self.reader.serve_scan(&request).await
        }

        async fn catalog_names(
            &self,
            request: pb::CatalogNamesRequest,
        ) -> Result<pb::StringsResponse> {
            self.record(request.read.as_ref());
            self.reader.serve_catalog_names(&request).await
        }

        async fn catalog_values(
            &self,
            request: pb::CatalogValuesRequest,
        ) -> Result<pb::CatalogValuesResponse> {
            self.record(request.read.as_ref());
            self.reader.serve_catalog_values(&request).await
        }

        async fn traceql(&self, request: pb::TraceQlRequest) -> Result<pb::TraceQlResponse> {
            self.record(request.read.as_ref());
            if !request.candidate_ids.is_empty() {
                self.runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            self.reader.serve_traceql(&request).await
        }

        fn may_split(&self, _: usize) -> bool {
            self.ways.load(std::sync::atomic::Ordering::SeqCst) >= 2
        }

        async fn split_ways(&self, _: ShardId, _: u64, _: usize) -> Option<usize> {
            Some(self.ways.load(std::sync::atomic::Ordering::SeqCst)).filter(|ways| *ways >= 2)
        }
    }

    /// A reader holding only shard 0, reading shard 1 from `everything`.
    async fn reader_group(
        everything: &Arc<ShardedTraces>,
        routing: &ShardMap,
        namespace: &Namespace,
        traces: &[Trace],
    ) -> (ShardedTraces, Arc<InProcessShards>) {
        let options = ShardingOptions::new(2, 2).unwrap();
        let coordinator = ShardedTraces::open(config(), options, [ShardId::new(0)])
            .await
            .unwrap();
        for trace in traces {
            let local = trace_shards(routing, namespace, trace.trace_id)
                .into_iter()
                .all(|shard| shard == ShardId::new(0));
            if local || route_trace(routing, namespace, trace) == ShardId::new(0) {
                coordinator
                    .write(
                        routing,
                        namespace,
                        vec![TraceBatch::new(vec![trace.clone()])],
                        Durability::Written,
                    )
                    .await
                    .unwrap();
            }
        }
        assert!(coordinator.shards().scope_readers_to(ShardId::new(0)));
        let shards = Arc::new(InProcessShards {
            reader: Arc::clone(everything),
            asked: Default::default(),
            ways: Default::default(),
            runs: Default::default(),
        });
        assert!(coordinator.connect_remote_shards(shards.clone()));
        (coordinator, shards)
    }

    #[tokio::test]
    async fn reader_groups_answer_like_a_reader_with_every_shard_open() {
        let namespace = Namespace::new("tenant").unwrap();
        let routing = assignment(2);
        let traces = (1..=16)
            .map(|id| trace(id, 1_000 - u64::from(id) * 10))
            .collect::<Vec<_>>();
        let everything = Arc::new(
            ShardedTraces::open(
                config(),
                ShardingOptions::new(2, 2).unwrap(),
                [ShardId::new(0), ShardId::new(1)],
            )
            .await
            .unwrap(),
        );
        everything
            .write(
                &routing,
                &namespace,
                vec![TraceBatch::new(traces.clone())],
                Durability::Written,
            )
            .await
            .unwrap();
        let (coordinator, shards) = reader_group(&everything, &routing, &namespace, &traces).await;
        assert!(
            traces
                .iter()
                .any(|trace| route_trace(&routing, &namespace, trace) == ShardId::new(1))
        );

        for ways in [0usize, 2, 3] {
            shards.ways.store(ways, std::sync::atomic::Ordering::SeqCst);
            shards.runs.store(0, std::sync::atomic::Ordering::SeqCst);
            for limit in [1, 5, 20] {
                let options = QueryOptions {
                    limit,
                    ..QueryOptions::default()
                };
                for query in ["{}", "{ .shard > 4 }", "{ .shard = 3 }"] {
                    let expected = everything
                        .query_traceql(&routing, &namespace, 0, 2_000, query, options)
                        .await
                        .unwrap();
                    assert!(!expected.is_empty(), "{query}");
                    assert_eq!(
                        coordinator
                            .query_traceql(&routing, &namespace, 0, 2_000, query, options)
                            .await
                            .unwrap(),
                        expected,
                        "{query} limit {limit}"
                    );
                    assert_eq!(
                        coordinator
                            .search_traceql(&routing, &namespace, 0, 2_000, query, options)
                            .await
                            .unwrap(),
                        everything
                            .search_traceql(&routing, &namespace, 0, 2_000, query, options)
                            .await
                            .unwrap(),
                        "{query} limit {limit}"
                    );
                }
                assert_eq!(
                    coordinator.scan_traces(&namespace, limit).await.unwrap(),
                    everything.scan_traces(&namespace, limit).await.unwrap(),
                    "limit {limit}"
                );
            }
            let runs = shards.runs.load(std::sync::atomic::Ordering::SeqCst);
            assert_eq!(runs > 0, ways >= 2, "ways {ways}: {runs} runs");
        }
        assert_eq!(
            coordinator.search(&namespace, 0, 2_000, &[]).await.unwrap(),
            everything.search(&namespace, 0, 2_000, &[]).await.unwrap(),
        );
        assert_eq!(
            coordinator
                .catalog_values(&namespace, 0, 2_000, Some(AttributeScope::Span), "shard")
                .await
                .unwrap()
                .len(),
            16
        );
        assert_eq!(
            coordinator
                .catalog_names(&namespace, 0, 2_000, None)
                .await
                .unwrap(),
            everything
                .catalog_names(&namespace, 0, 2_000, None)
                .await
                .unwrap(),
        );
        for trace in &traces {
            assert_eq!(
                coordinator
                    .get_trace(&routing, &namespace, trace.trace_id)
                    .await
                    .unwrap()
                    .as_ref(),
                Some(trace)
            );
        }
        assert!(!shards.asked.lock().unwrap().is_empty());
        assert!(shards.asked.lock().unwrap().iter().all(|shard| *shard == 1));

        let error = coordinator
            .serve_catalog_names(&pb::CatalogNamesRequest {
                read: Some(crate::remote::shard_read(ShardId::new(1), &namespace)),
                start_ns: 0,
                end_ns: 2_000,
                scope: 0,
            })
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            Error::Shard(sharding::ShardSetError::NotServed(_))
        ));
        coordinator.close().await.unwrap();
        everything.close().await.unwrap();
    }

    /// A whole read stops once it has `limit` hits and never evaluates the
    /// candidates after them, so a later trace over `max_spans_per_trace`
    /// cannot fail it. A split read evaluates such a trace in another run,
    /// or in the same run past the hits earlier runs found; its failure must
    /// not fail the query either. Each trace of shard 1 is made too big in
    /// turn, so every position in candidate order and in the runs is tried.
    #[tokio::test]
    async fn split_reads_fail_only_where_whole_reads_do() {
        let namespace = Namespace::new("tenant").unwrap();
        let routing = assignment(2);
        let traces = (1..=16)
            .map(|id| trace(id, 1_000 - u64::from(id) * 10))
            .collect::<Vec<_>>();
        let remote = (0..traces.len())
            .filter(|&index| route_trace(&routing, &namespace, &traces[index]) == ShardId::new(1))
            .collect::<Vec<_>>();
        assert!(remote.len() >= 4);
        let mut checked = 0;
        for fat in remote {
            let mut traces = traces.clone();
            let spans = &mut traces[fat].resource_spans[0].scope_spans[0].spans;
            let first = spans[0].clone();
            for extra in 1..=3u8 {
                let mut span = first.clone();
                span.span_id = vec![0xF0 + extra; 8];
                spans.push(span);
            }
            let everything = Arc::new(
                ShardedTraces::open(
                    config(),
                    ShardingOptions::new(2, 2).unwrap(),
                    [ShardId::new(0), ShardId::new(1)],
                )
                .await
                .unwrap(),
            );
            everything
                .write(
                    &routing,
                    &namespace,
                    vec![TraceBatch::new(traces.clone())],
                    Durability::Written,
                )
                .await
                .unwrap();
            let (coordinator, shards) =
                reader_group(&everything, &routing, &namespace, &traces).await;
            for limit in [1, 2, 3] {
                let options = QueryOptions {
                    limit,
                    max_spans_per_trace: 2,
                    ..QueryOptions::default()
                };
                for query in ["{}", "{ .shard > 0 }"] {
                    // The reader group read whole: limits apply per shard.
                    shards.ways.store(0, std::sync::atomic::Ordering::SeqCst);
                    let Ok(expected) = coordinator
                        .query_traceql(&routing, &namespace, 0, 2_000, query, options)
                        .await
                    else {
                        continue;
                    };
                    for ways in [2usize, 3, 4, 8] {
                        shards.ways.store(ways, std::sync::atomic::Ordering::SeqCst);
                        shards.runs.store(0, std::sync::atomic::Ordering::SeqCst);
                        assert_eq!(
                            coordinator
                                .query_traceql(&routing, &namespace, 0, 2_000, query, options)
                                .await
                                .unwrap(),
                            expected,
                            "{query} limit {limit} ways {ways} fat {fat}"
                        );
                        assert!(shards.runs.load(std::sync::atomic::Ordering::SeqCst) > 0);
                        checked += 1;
                    }
                }
            }
            coordinator.close().await.unwrap();
            everything.close().await.unwrap();
        }
        assert!(checked > 0);
    }

    #[test]
    fn only_traces_near_a_cutover_that_moves_them_may_be_split() {
        use crate::routing::SPLIT_TRACE_SLACK_NS;

        let namespace = Namespace::new("tenant").unwrap();
        let cutover = 10 * SPLIT_TRACE_SLACK_NS;
        let routing = scaled(&assignment(1), 2, cutover as i64);
        let moves = |id: u8| {
            route(
                &routing,
                &namespace,
                TraceId::new([id; 16]).unwrap(),
                cutover,
            ) != ShardId::new(0)
        };
        let moved = TraceId::new([(1..=u8::MAX).find(|id| moves(*id)).unwrap(); 16]).unwrap();
        let stayed = TraceId::new([(1..=u8::MAX).find(|id| !moves(*id)).unwrap(); 16]).unwrap();
        let split = |trace_id, start, end| may_be_split(&routing, &namespace, trace_id, start, end);

        assert!(split(moved, cutover - 5, cutover + 5));
        assert!(split(
            moved,
            cutover + SPLIT_TRACE_SLACK_NS - 1,
            cutover + SPLIT_TRACE_SLACK_NS
        ));
        assert!(!split(
            moved,
            cutover + SPLIT_TRACE_SLACK_NS,
            cutover + 2 * SPLIT_TRACE_SLACK_NS
        ));
        assert!(!split(moved, 0, cutover - SPLIT_TRACE_SLACK_NS - 1));
        assert!(!split(stayed, cutover - 5, cutover + 5));
    }

    #[tokio::test]
    async fn reader_groups_evaluate_a_trace_split_across_shards_whole() {
        let namespace = Namespace::new("tenant").unwrap();
        let routing = scaled(&assignment(1), 2, 100);
        let id = (1..=u8::MAX)
            .find(|id| {
                let trace_id = TraceId::new([*id; 16]).unwrap();
                route(&routing, &namespace, trace_id, 100) == ShardId::new(1)
            })
            .unwrap();
        let early = trace(id, 10);
        let mut late = trace(id, 200);
        late.resource_spans[0].scope_spans[0].spans[0].span_id = vec![0xAB; 8];
        let everything = Arc::new(
            ShardedTraces::open(
                config(),
                ShardingOptions::new(2, 2).unwrap(),
                [ShardId::new(0), ShardId::new(1)],
            )
            .await
            .unwrap(),
        );
        for part in [&early, &late] {
            everything
                .write(
                    &routing,
                    &namespace,
                    vec![TraceBatch::new(vec![part.clone()])],
                    Durability::Written,
                )
                .await
                .unwrap();
        }
        let (coordinator, _) = reader_group(&everything, &routing, &namespace, &[early]).await;
        for query in ["{}", "{ .shard > 0 }"] {
            let expected = everything
                .query_traceql(
                    &routing,
                    &namespace,
                    0,
                    1_000,
                    query,
                    QueryOptions::default(),
                )
                .await
                .unwrap();
            assert_eq!(expected.len(), 1);
            assert_eq!(
                coordinator
                    .query_traceql(
                        &routing,
                        &namespace,
                        0,
                        1_000,
                        query,
                        QueryOptions::default()
                    )
                    .await
                    .unwrap(),
                expected,
                "{query}"
            );
        }
        coordinator.close().await.unwrap();
        everything.close().await.unwrap();
    }
}
