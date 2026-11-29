use super::*;
use crate::routing::{route, split};
use crate::{Label, Sample};
use common::storage::config::{LocalObjectStoreConfig, ObjectStoreConfig, SlateDbStorageConfig};
use futures::TryStreamExt;
use sharding::{DEFAULT_IO_CONCURRENCY_LIMIT, DEFAULT_SHARDS};

const TEST_TIME_MS: i64 = 1_700_000_060_000;

async fn test_databases() -> (ShardedMetrics, TimeSeriesDb) {
    let config = |path: &str| Config {
        storage: SlateDbStorageConfig {
            path: path.to_string(),
            object_store: ObjectStoreConfig::InMemory,
            settings_path: None,
            l0_flush_parallelism: None,
            block_cache: None,
            meta_cache: None,
            disk: Default::default(),
        },
        ..Default::default()
    };
    let sharded = ShardedMetrics::open_writers(
        config("sharded"),
        ShardingOptions::new(2, DEFAULT_IO_CONCURRENCY_LIMIT).unwrap(),
        [ShardId::new(0), ShardId::new(1)],
    )
    .await
    .unwrap();
    let unsharded = TimeSeriesDb::open(config("unsharded")).await.unwrap();
    (sharded, unsharded)
}

fn assignment(shards: u32) -> ShardMap {
    ShardMap::new(
        sharding::AssignmentGeneration::new(1),
        shards,
        vec![sharding::Assignment::new(
            sharding::Owner::new("metrics-0", 0),
            sharding::ShardRange::within(0, shards, shards).unwrap(),
            sharding::AssignmentState::Active,
        )],
    )
    .unwrap()
}

fn scaled(previous: &ShardMap, shards: u32, cutover_ms: i64) -> ShardMap {
    let mut epochs = previous.epochs.clone();
    epochs.push(sharding::RoutingEpoch {
        effective_from_ns: cutover_ms * 1_000_000,
        routing: sharding::HashRangeMap::bootstrap(shards).unwrap(),
    });
    ShardMap::with_epochs(
        previous.generation.next(),
        epochs,
        vec![sharding::Assignment::new(
            sharding::Owner::new("metrics-0", 0),
            sharding::ShardRange::within(0, shards, shards).unwrap(),
            sharding::AssignmentState::Active,
        )],
    )
    .unwrap()
}

#[tokio::test]
async fn reader_reconciliation_opens_new_shards() {
    let directory = tempfile::tempdir().unwrap();
    let config = Config {
        storage: SlateDbStorageConfig {
            path: "reader-reconcile".to_owned(),
            object_store: ObjectStoreConfig::Local(LocalObjectStoreConfig {
                path: directory.path().to_string_lossy().into_owned(),
            }),
            settings_path: None,
            l0_flush_parallelism: None,
            block_cache: None,
            meta_cache: None,
            disk: Default::default(),
        },
        ..Default::default()
    };
    let options = ShardingOptions::new(1, DEFAULT_IO_CONCURRENCY_LIMIT).unwrap();
    let writers =
        ShardedMetrics::open_writers(config.clone(), options, [ShardId::new(0), ShardId::new(1)])
            .await
            .unwrap();
    writers.close().await.unwrap();

    let readers = ShardedMetrics::open_readers(
        config,
        options,
        [ShardId::new(0)],
        DbReaderOptions::default(),
        17,
    )
    .await
    .unwrap();
    readers
        .shards()
        .reconcile(&scaled(&assignment(1), 2, TEST_TIME_MS))
        .await
        .unwrap();
    assert_eq!(
        readers.shards().ids().await,
        vec![ShardId::new(0), ShardId::new(1)]
    );
    readers.close().await.unwrap();
}

fn series_on_shard(
    db: &ShardedMetrics,
    metric: &str,
    shard: u32,
    extra_labels: &[(&str, &str)],
    samples: Vec<Sample>,
) -> Series {
    let routing = assignment(db.shards().options().shard_count());
    for candidate in 0..10_000 {
        let mut labels = extra_labels
            .iter()
            .map(|(name, value)| Label::new(*name, *value))
            .collect::<Vec<_>>();
        labels.push(Label::new("instance", format!("instance-{candidate}")));
        let series = Series::new(metric, labels, samples.clone());
        if route(
            &routing,
            &Namespace::new("global-query-regression").unwrap(),
            &series.labels,
            TEST_TIME_MS,
        )
        .get()
            == shard
        {
            return series;
        }
    }
    panic!("failed to find labels routed to shard {shard}");
}

fn binary_join_series(db: &ShardedMetrics) -> (Series, Series) {
    let routing = assignment(db.shards().options().shard_count());
    for candidate in 0..10_000 {
        let instance = format!("join-{candidate}");
        let left = Series::new(
            "left_metric",
            vec![Label::new("instance", &instance)],
            vec![Sample::new(TEST_TIME_MS, 2.0)],
        );
        let right = Series::new(
            "right_metric",
            vec![Label::new("instance", &instance)],
            vec![Sample::new(TEST_TIME_MS, 3.0)],
        );
        let namespace = Namespace::new("global-query-regression").unwrap();
        if route(&routing, &namespace, &left.labels, TEST_TIME_MS)
            != route(&routing, &namespace, &right.labels, TEST_TIME_MS)
        {
            return (left, right);
        }
    }
    panic!("failed to find binary operands routed to different shards");
}

fn normalized(value: QueryValue) -> Vec<(String, Vec<(i64, u64)>)> {
    let mut result = value
        .into_matrix()
        .into_iter()
        .map(|sample| {
            (
                format!("{:?}", sample.labels),
                sample
                    .samples
                    .into_iter()
                    .map(|(timestamp, value)| (timestamp, value.to_bits()))
                    .collect(),
            )
        })
        .collect::<Vec<_>>();
    result.sort();
    result
}

async fn assert_matches_unsharded(sharded: &ShardedMetrics, unsharded: &TimeSeriesDb, query: &str) {
    let time = SystemTime::UNIX_EPOCH + Duration::from_millis((TEST_TIME_MS + 1_000) as u64);
    let namespace = Namespace::new("global-query-regression").unwrap();
    let actual = sharded.query(&namespace, query, Some(time)).await.unwrap();
    let expected = unsharded
        .query(&namespace, query, Some(time))
        .await
        .unwrap();
    assert_eq!(normalized(actual), normalized(expected), "query: {query}");
}

async fn write_both(sharded: &ShardedMetrics, unsharded: &TimeSeriesDb, series: Vec<Series>) {
    let routing = assignment(sharded.shards().options().shard_count());
    sharded
        .write(
            &routing,
            &Namespace::new("global-query-regression").unwrap(),
            series.clone(),
            Visibility::Written,
        )
        .await
        .unwrap();
    unsharded
        .write_with_visibility(
            &Namespace::new("global-query-regression").unwrap(),
            series,
            Visibility::Written,
        )
        .await
        .unwrap();
}

#[test]
fn routing_is_canonical_and_namespace_sensitive() {
    let options = ShardingOptions::new(64, DEFAULT_IO_CONCURRENCY_LIMIT).unwrap();
    let routing = assignment(options.shard_count());
    let a = Namespace::new("a").unwrap();
    let b = Namespace::new("b").unwrap();
    let labels = vec![Label::new("z", "1"), Label::new("a", "2")];
    let reversed = labels.iter().cloned().rev().collect::<Vec<_>>();
    assert_eq!(
        route(&routing, &a, &labels, 0),
        route(&routing, &a, &reversed, 0)
    );
    assert_ne!(
        route(&routing, &a, &labels, 0),
        route(&routing, &b, &labels, 0)
    );
}

#[test]
fn shard_paths_are_stable() {
    assert_eq!(
        ShardingOptions::shard_path("metrics", ShardId::new(3)),
        "metrics/shard-0003"
    );
    assert!(ShardingOptions::new(0, DEFAULT_IO_CONCURRENCY_LIMIT).is_err());
    assert!(ShardingOptions::new(DEFAULT_SHARDS, 0).is_err());
}

#[test]
fn split_writes_samples_straddling_a_cutover_to_both_epochs() {
    let namespace = Namespace::new("global-query-regression").unwrap();
    let cutover = TEST_TIME_MS;
    let routing = scaled(&assignment(1), 4, cutover);
    let series = (0..100)
        .map(|index| {
            Series::new(
                "requests_total",
                vec![Label::new("instance", format!("instance-{index}"))],
                vec![
                    Sample::new(cutover - 1_000, 1.0),
                    Sample::new(cutover + 1_000, 2.0),
                ],
            )
        })
        .collect::<Vec<_>>();
    let grouped = split(&routing, &namespace, series);
    let before = grouped[&ShardId::new(0)]
        .iter()
        .flat_map(|series| &series.samples)
        .filter(|sample| sample.timestamp_ms < cutover)
        .count();
    assert_eq!(before, 100);
    let after = grouped
        .values()
        .flatten()
        .flat_map(|series| &series.samples)
        .filter(|sample| sample.timestamp_ms >= cutover)
        .count();
    assert_eq!(after, 100);
    assert!(grouped.len() > 2);
}

#[tokio::test]
async fn range_query_merges_a_series_split_across_epochs() {
    let (sharded, unsharded) = test_databases().await;
    let cutover = TEST_TIME_MS - 20_000;
    let routing = scaled(&assignment(1), 2, cutover);
    let namespace = Namespace::new("global-query-regression").unwrap();
    let series = (0..20)
        .map(|index| {
            Series::new(
                "requests_total",
                vec![Label::new("instance", format!("instance-{index}"))],
                vec![
                    Sample::new(TEST_TIME_MS - 50_000, 1.0),
                    Sample::new(TEST_TIME_MS - 10_000, 5.0),
                ],
            )
        })
        .collect::<Vec<_>>();
    assert!(split(&routing, &namespace, series.clone()).len() == 2);
    sharded
        .write(&routing, &namespace, series.clone(), Visibility::Written)
        .await
        .unwrap();
    unsharded
        .write_with_visibility(&namespace, series, Visibility::Written)
        .await
        .unwrap();
    assert_matches_unsharded(&sharded, &unsharded, "sum(rate(requests_total[1m]))").await;
    assert_matches_unsharded(&sharded, &unsharded, "count(requests_total)").await;
}

#[tokio::test]
async fn global_sum_matches_unsharded_database() {
    let (sharded, unsharded) = test_databases().await;
    let series = vec![
        series_on_shard(
            &sharded,
            "requests_total",
            0,
            &[],
            vec![Sample::new(TEST_TIME_MS, 2.0)],
        ),
        series_on_shard(
            &sharded,
            "requests_total",
            1,
            &[],
            vec![Sample::new(TEST_TIME_MS, 3.0)],
        ),
    ];
    write_both(&sharded, &unsharded, series).await;
    assert_matches_unsharded(&sharded, &unsharded, "sum(requests_total)").await;
}

#[tokio::test]
async fn grouped_aggregation_matches_unsharded_database() {
    let (sharded, unsharded) = test_databases().await;
    let series = vec![
        series_on_shard(
            &sharded,
            "requests_total",
            0,
            &[("region", "east")],
            vec![Sample::new(TEST_TIME_MS, 2.0)],
        ),
        series_on_shard(
            &sharded,
            "requests_total",
            1,
            &[("region", "east")],
            vec![Sample::new(TEST_TIME_MS, 3.0)],
        ),
        series_on_shard(
            &sharded,
            "requests_total",
            1,
            &[("region", "west")],
            vec![Sample::new(TEST_TIME_MS, 7.0)],
        ),
    ];
    write_both(&sharded, &unsharded, series).await;
    let start =
        SystemTime::UNIX_EPOCH + std::time::Duration::from_millis((TEST_TIME_MS - 1_000) as u64);
    let end =
        SystemTime::UNIX_EPOCH + std::time::Duration::from_millis((TEST_TIME_MS + 1_000) as u64);
    assert_eq!(
        sharded
            .label_values(
                &Namespace::new("global-query-regression").unwrap(),
                "region",
                None,
                start..=end,
            )
            .await
            .unwrap(),
        vec!["east", "west"]
    );
    assert_matches_unsharded(&sharded, &unsharded, "sum by (region) (requests_total)").await;
}

#[tokio::test]
async fn rate_then_sum_matches_unsharded_database() {
    let (sharded, unsharded) = test_databases().await;
    let samples = |start, end| {
        vec![
            Sample::new(TEST_TIME_MS - 50_000, start),
            Sample::new(TEST_TIME_MS - 10_000, end),
        ]
    };
    let series = vec![
        series_on_shard(&sharded, "requests_total", 0, &[], samples(1.0, 5.0)),
        series_on_shard(&sharded, "requests_total", 1, &[], samples(2.0, 10.0)),
    ];
    write_both(&sharded, &unsharded, series).await;
    assert_matches_unsharded(&sharded, &unsharded, "sum(rate(requests_total[1m]))").await;
}

const HOUR_MS: i64 = 3_600_000;
/// Start of the hour holding [`TEST_TIME_MS`].
const BASE_MS: i64 = TEST_TIME_MS / HOUR_MS * HOUR_MS;
const QUARTER_MS: i64 = 15 * 60_000;

fn at(ms: i64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_millis(ms as u64)
}

/// One sample a minute from `from_ms` up to (excluding) `to_ms`.
fn minutely(from_ms: i64, to_ms: i64) -> Vec<Sample> {
    (from_ms..to_ms)
        .step_by(60_000)
        .map(|t| Sample::new(t, ((t - from_ms) / 60_000) as f64))
        .collect()
}

fn range_normalized(series: Vec<RangeSample>) -> Vec<(String, Vec<(i64, u64)>)> {
    normalized(QueryValue::Matrix(series))
}

async fn quarter_hour_range(
    db: &ShardedMetrics,
    namespace: &Namespace,
    query: &str,
    start_ms: i64,
    end_ms: i64,
) -> (Vec<RangeSample>, Option<serde_json::Value>) {
    db.query_range_with_trace(
        namespace,
        query,
        at(start_ms)..=at(end_ms),
        Duration::from_millis(QUARTER_MS as u64),
        true,
    )
    .await
    .unwrap()
}

async fn uncached_range(
    db: &ShardedMetrics,
    namespace: &Namespace,
    query: &str,
    start_ms: i64,
    end_ms: i64,
) -> Vec<RangeSample> {
    db.query_range_uncached(namespace, query, start_ms, end_ms, QUARTER_MS, false)
        .await
        .unwrap()
        .0
}

fn reuse(trace: &Option<serde_json::Value>) -> (u64, u64) {
    let cache = &trace.as_ref().expect("trace")["resultCache"];
    (
        cache["reusedSteps"].as_u64().unwrap(),
        cache["computedSteps"].as_u64().unwrap(),
    )
}

#[tokio::test]
async fn late_write_recomputes_only_steps_reading_its_bucket() {
    // given: three hours of minutely samples on both shards and a cached
    // range query over them, one step every 15 minutes
    let (sharded, _) = test_databases().await;
    let namespace = Namespace::new("global-query-regression").unwrap();
    let samples = minutely(BASE_MS - 2 * HOUR_MS, BASE_MS + HOUR_MS);
    let series = vec![
        series_on_shard(&sharded, "late_metric", 0, &[], samples.clone()),
        series_on_shard(&sharded, "late_metric", 1, &[], samples),
    ];
    let late_shard_series = series[0].clone();
    let routing = assignment(sharded.shards().options().shard_count());
    sharded
        .write(&routing, &namespace, series, Visibility::Written)
        .await
        .unwrap();
    let (start, end) = (BASE_MS - 2 * HOUR_MS, BASE_MS + HOUR_MS - QUARTER_MS);
    let query = "sum(sum_over_time(late_metric[15m]))";
    let (cold, trace) = quarter_hour_range(&sharded, &namespace, query, start, end).await;
    assert_eq!(reuse(&trace), (0, 12));

    // when: a late sample lands in the middle hour on one shard
    let late_time = BASE_MS - HOUR_MS + 20 * 60_000 + 30_000;
    let mut late = late_shard_series;
    late.samples = vec![Sample::new(late_time, 1_000.0)];
    sharded
        .write(&routing, &namespace, vec![late], Visibility::Written)
        .await
        .unwrap();
    let (warm, trace) = quarter_hour_range(&sharded, &namespace, query, start, end).await;

    // then: the first step reading the middle hour is its start (whose 15m
    // window ends there), so the four steps before it are reused
    assert_eq!(reuse(&trace), (4, 8));
    assert_eq!(
        range_normalized(warm),
        range_normalized(uncached_range(&sharded, &namespace, query, start, end).await)
    );
    assert_ne!(
        range_normalized(cold.clone()),
        range_normalized(uncached_range(&sharded, &namespace, query, start, end).await)
    );
    let (_, trace) = quarter_hour_range(&sharded, &namespace, query, start, end).await;
    assert_eq!(reuse(&trace), (12, 0));
}

#[tokio::test]
async fn moving_end_refresh_reuses_the_cached_prefix() {
    // given: a cached two-hour range query
    let (sharded, _) = test_databases().await;
    let namespace = Namespace::new("global-query-regression").unwrap();
    let series = vec![
        series_on_shard(
            &sharded,
            "refresh_metric",
            0,
            &[],
            minutely(BASE_MS - 3 * HOUR_MS, BASE_MS),
        ),
        series_on_shard(
            &sharded,
            "refresh_metric",
            1,
            &[("region", "west")],
            minutely(BASE_MS - 3 * HOUR_MS, BASE_MS),
        ),
    ];
    let routing = assignment(sharded.shards().options().shard_count());
    sharded
        .write(&routing, &namespace, series, Visibility::Written)
        .await
        .unwrap();
    let query = "sum by (region) (rate(refresh_metric[10m]))";
    let (start, end) = (BASE_MS - 3 * HOUR_MS, BASE_MS - HOUR_MS);
    quarter_hour_range(&sharded, &namespace, query, start, end).await;
    let before = sharded.result_cache_steps().unwrap();

    // when: the dashboard refreshes with its window moved forward an hour
    let (start, end) = (start + HOUR_MS, end + HOUR_MS);
    let (refreshed, trace) = quarter_hour_range(&sharded, &namespace, query, start, end).await;

    // then: the overlapping hour is reused and only the new hour evaluated
    let after = sharded.result_cache_steps().unwrap();
    assert_eq!((after.0 - before.0, after.1 - before.1), (5, 4));
    assert_eq!(reuse(&trace), (5, 4));
    assert_eq!(
        range_normalized(refreshed),
        range_normalized(uncached_range(&sharded, &namespace, query, start, end).await)
    );
}

#[tokio::test]
async fn result_cache_skips_at_modifiers_future_steps_and_errors() {
    let (sharded, _) = test_databases().await;
    let namespace = Namespace::new("global-query-regression").unwrap();
    let series = vec![series_on_shard(
        &sharded,
        "skip_metric",
        0,
        &[],
        minutely(BASE_MS - HOUR_MS, BASE_MS),
    )];
    let routing = assignment(sharded.shards().options().shard_count());
    sharded
        .write(&routing, &namespace, series, Visibility::Written)
        .await
        .unwrap();
    let (start, end) = (BASE_MS - HOUR_MS, BASE_MS);

    // `@` pins reads to absolute times: never cached
    let pinned = format!("skip_metric @ {}", (BASE_MS - HOUR_MS) / 1000);
    for _ in 0..2 {
        let (_, trace) = quarter_hour_range(&sharded, &namespace, &pinned, start, end).await;
        assert!(trace.unwrap().get("resultCache").is_none());
    }

    // errors store nothing and still surface
    for _ in 0..2 {
        let error = sharded
            .query_range(
                &namespace,
                "label_replace(skip_metric, \"x\", \"$1\", \"y\", \"(\")",
                at(start)..=at(end),
                Duration::from_millis(QUARTER_MS as u64),
            )
            .await;
        assert!(error.is_err());
    }

    // steps after now are evaluated every time
    let now = common::time::now_ms();
    let future_start = now - 2 * QUARTER_MS;
    let query = "vector(1)";
    for _ in 0..2 {
        let (series, trace) = quarter_hour_range(
            &sharded,
            &namespace,
            query,
            future_start,
            now + 2 * QUARTER_MS,
        )
        .await;
        let (reused, computed) = reuse(&trace);
        assert!(
            computed >= 2,
            "future steps must be evaluated: {reused}/{computed}"
        );
        assert_eq!(series[0].samples.len(), 5);
    }
}

#[tokio::test]
async fn db_reader_result_cache_sees_late_writes_after_a_manifest_poll() {
    // given: a sharded reader over a writer's storage, with a cached range
    let shared = Arc::new(crate::storage::in_memory_shared_storage().await);
    let writer = crate::tsdb::Tsdb::new(shared.storage.clone());
    let namespace = Namespace::default();
    let series = |samples| Series::new("polled_metric", vec![Label::new("job", "a")], samples);
    writer
        .ingest_samples(vec![series(minutely(BASE_MS - 2 * HOUR_MS, BASE_MS))], None)
        .await
        .unwrap();
    writer.flush().await.unwrap();
    let opened = Arc::clone(&shared);
    let opener = shard_opener(move |_| {
        let shared = Arc::clone(&opened);
        async move {
            Ok::<_, Error>(MetricsShard::Reader(Box::new(
                TimeSeriesDbReader::from_storage(shared.reader().await),
            )))
        }
    });
    let shards = ShardSet::open(
        ShardRole::Reader,
        ShardingOptions::new(1, DEFAULT_IO_CONCURRENCY_LIMIT).unwrap(),
        opener,
        [ShardId::new(0)],
    )
    .await;
    let reader = ShardedMetrics::new(
        shards,
        SharedDbCache::default(),
        &QueryCacheConfig::default(),
        &crate::QueryLimitsConfig::default(),
    )
    .await
    .unwrap();
    let (start, end) = (BASE_MS - 2 * HOUR_MS, BASE_MS - QUARTER_MS);
    let query = "max(max_over_time(polled_metric[15m]))";
    let (cold, _) = quarter_hour_range(&reader, &namespace, query, start, end).await;
    let (_, trace) = quarter_hour_range(&reader, &namespace, query, start, end).await;
    assert_eq!(reuse(&trace), (8, 0));

    // when: a late sample lands in the first hour
    let late_time = BASE_MS - 2 * HOUR_MS + 40 * 60_000 + 30_000;
    writer
        .ingest_samples(vec![series(vec![Sample::new(late_time, 1_000.0)])], None)
        .await
        .unwrap();
    writer.flush().await.unwrap();

    // then: once the reader polls the manifest, the dependent steps are
    // recomputed and show the late sample
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let (warm, trace) = quarter_hour_range(&reader, &namespace, query, start, end).await;
        if range_normalized(warm.clone()) != range_normalized(cold.clone()) {
            assert!(reuse(&trace).1 > 0, "late sample served from cache");
            assert_eq!(
                range_normalized(warm),
                range_normalized(uncached_range(&reader, &namespace, query, start, end).await)
            );
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "late write stayed hidden behind the result cache"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test]
async fn binary_join_across_shards_matches_unsharded_database() {
    let (sharded, unsharded) = test_databases().await;
    let (left, right) = binary_join_series(&sharded);
    write_both(&sharded, &unsharded, vec![left, right]).await;
    assert_matches_unsharded(
        &sharded,
        &unsharded,
        "left_metric * on(instance) right_metric",
    )
    .await;
}

/// Serves remote shard reads from in-process readers, recording every shard
/// asked for.
#[derive(Clone, Default)]
struct InProcessShards {
    peers: Arc<std::sync::OnceLock<std::collections::BTreeMap<ShardId, Arc<ShardedMetrics>>>>,
    requested: Arc<std::sync::Mutex<Vec<ShardId>>>,
    /// Drops label projections, as a server or client predating them would.
    unprojected: Arc<std::sync::atomic::AtomicBool>,
    fingerprinted_chunks: Arc<std::sync::atomic::AtomicUsize>,
    /// Fragments each shard's pushed-down read is cut into; below 2, whole.
    ways: Arc<std::sync::atomic::AtomicUsize>,
    /// Pushed-down fragments evaluated.
    evaluations: Arc<std::sync::atomic::AtomicUsize>,
    /// Time fragments of raw reads opened.
    fragments: Arc<std::sync::atomic::AtomicUsize>,
}

impl InProcessShards {
    fn peer(&self, read: Option<&proto::metrics::internal::v1::ShardRead>) -> Arc<ShardedMetrics> {
        let shard = ShardId::new(read.unwrap().shard);
        self.requested.lock().unwrap().push(shard);
        Arc::clone(&self.peers.get().unwrap()[&shard])
    }
}

impl crate::MetricsShardQuery for InProcessShards {
    fn resolve(
        &self,
        mut request: proto::metrics::internal::v1::ResolveRequest,
    ) -> crate::WireStream<proto::metrics::internal::v1::ResolvedChunk> {
        use std::sync::atomic::Ordering;
        let peer = self.peer(request.read.as_ref());
        if self.unprojected.load(Ordering::Relaxed) {
            request.projection = None;
        }
        let fingerprinted = Arc::clone(&self.fingerprinted_chunks);
        stream::once(async move { peer.serve_resolve(request).await })
            .try_flatten()
            .inspect_ok(move |chunk| {
                if !chunk.fingerprints.is_empty() {
                    fingerprinted.fetch_add(1, Ordering::Relaxed);
                }
            })
            .boxed()
    }

    fn samples(
        &self,
        request: proto::metrics::internal::v1::ReadSamplesRequest,
    ) -> crate::WireStream<proto::metrics::internal::v1::SampleBatch> {
        let peer = self.peer(request.read.as_ref());
        stream::once(async move { peer.serve_samples(request).await })
            .try_flatten()
            .boxed()
    }
}

#[async_trait]
impl crate::MetricsShardClient for InProcessShards {
    fn query(&self, _shard: ShardId) -> Arc<dyn crate::MetricsShardQuery> {
        Arc::new(self.clone())
    }

    fn query_keyed(&self, _shard: ShardId, _key: u64) -> Arc<dyn crate::MetricsShardQuery> {
        self.fragments
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Arc::new(self.clone())
    }

    async fn series(
        &self,
        request: proto::metrics::internal::v1::SeriesRequest,
    ) -> std::result::Result<proto::metrics::internal::v1::SeriesResponse, QueryError> {
        self.peer(request.read.as_ref()).serve_series(request).await
    }

    async fn label_names(
        &self,
        request: proto::metrics::internal::v1::LabelNamesRequest,
    ) -> std::result::Result<proto::metrics::internal::v1::StringsResponse, QueryError> {
        self.peer(request.read.as_ref())
            .serve_label_names(request)
            .await
    }

    async fn label_values(
        &self,
        request: proto::metrics::internal::v1::LabelValuesRequest,
    ) -> std::result::Result<proto::metrics::internal::v1::StringsResponse, QueryError> {
        self.peer(request.read.as_ref())
            .serve_label_values(request)
            .await
    }

    async fn metadata(
        &self,
        request: proto::metrics::internal::v1::MetadataRequest,
    ) -> std::result::Result<proto::metrics::internal::v1::MetadataResponse, QueryError> {
        self.peer(request.read.as_ref())
            .serve_metadata(request)
            .await
    }

    async fn bucket_generations(
        &self,
        request: proto::metrics::internal::v1::BucketGenerationsRequest,
    ) -> std::result::Result<proto::metrics::internal::v1::BucketGenerationsResponse, QueryError>
    {
        self.peer(request.read.as_ref())
            .serve_bucket_generations(request)
            .await
    }

    fn pushdown(&self) -> bool {
        true
    }

    async fn split_ways(&self, _: ShardId, _: u64, _: usize) -> Option<usize> {
        let ways = self.ways.load(std::sync::atomic::Ordering::SeqCst);
        (ways >= 2).then_some(ways)
    }

    async fn evaluate(
        &self,
        requests: Vec<proto::metrics::internal::v1::EvaluateRequest>,
        local: Option<crate::LocalEvaluation<'_>>,
    ) -> std::result::Result<Vec<proto::metrics::internal::v1::EvaluateResponse>, QueryError> {
        let mut responses = Vec::new();
        for (index, request) in requests.into_iter().enumerate() {
            self.evaluations
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let shard = ShardId::new(request.read.as_ref().unwrap().shard);
            responses.push(match local {
                // Odd fragments of the local shard go to a peer replica.
                Some(local) if index % 2 == 0 => local(request).await?,
                _ => {
                    self.peers.get().unwrap()[&shard]
                        .serve_evaluate(request)
                        .await?
                }
            });
        }
        Ok(responses)
    }
}

#[tokio::test]
async fn reader_groups_answer_like_a_reader_with_every_shard_open() {
    let directory = tempfile::tempdir().unwrap();
    let config = Config {
        storage: SlateDbStorageConfig {
            path: "reader-groups".to_owned(),
            object_store: ObjectStoreConfig::Local(LocalObjectStoreConfig {
                path: directory.path().to_string_lossy().into_owned(),
            }),
            settings_path: None,
            l0_flush_parallelism: None,
            block_cache: None,
            meta_cache: None,
            disk: Default::default(),
        },
        ..Default::default()
    };
    let options = ShardingOptions::new(2, DEFAULT_IO_CONCURRENCY_LIMIT).unwrap();
    let namespace = Namespace::new("global-query-regression").unwrap();
    let writers =
        ShardedMetrics::open_writers(config.clone(), options, [ShardId::new(0), ShardId::new(1)])
            .await
            .unwrap();
    // Recent enough that retention has not expired the samples.
    let now = common::time::now_ms() / 60_000 * 60_000;
    let samples = minutely(now - 30 * 60_000, now);
    let mut series = vec![
        series_on_shard(
            &writers,
            "requests_total",
            0,
            &[("job", "api")],
            samples.clone(),
        ),
        series_on_shard(
            &writers,
            "requests_total",
            1,
            &[("job", "api")],
            samples.clone(),
        ),
        series_on_shard(&writers, "requests_total", 1, &[("job", "web")], samples),
    ];
    let (mut left, mut right) = binary_join_series(&writers);
    left.samples = vec![Sample::new(now - 60_000, 2.0)];
    right.samples = vec![Sample::new(now - 60_000, 3.0)];
    series.extend([left, right]);
    writers
        .write(&assignment(2), &namespace, series, Visibility::Durable)
        .await
        .unwrap();
    writers.close().await.unwrap();

    let open = |shards: Vec<ShardId>| {
        ShardedMetrics::open_readers(
            config.clone(),
            options,
            shards,
            DbReaderOptions {
                skip_wal_replay: false,
                ..DbReaderOptions::default()
            },
            64 * 1024 * 1024,
        )
    };
    let everything = open(vec![ShardId::new(0), ShardId::new(1)]).await.unwrap();
    let transport = InProcessShards::default();
    let mut groups = std::collections::BTreeMap::new();
    for shard in [ShardId::new(0), ShardId::new(1)] {
        let group = open(vec![shard]).await.unwrap();
        assert!(group.shards().scope_readers_to(shard));
        assert!(group.connect_remote_shards(Arc::new(transport.clone())));
        groups.insert(shard, Arc::new(group));
    }
    assert!(transport.peers.set(groups.clone()).is_ok());
    let coordinator = &groups[&ShardId::new(0)];

    let time = Some(at(now));
    for query in [
        "sum(requests_total)",
        "sum by (job) (rate(requests_total[5m]))",
        "requests_total",
        "left_metric * on(instance) right_metric",
    ] {
        let expected = normalized(everything.query(&namespace, query, time).await.unwrap());
        let actual = normalized(coordinator.query(&namespace, query, time).await.unwrap());
        assert!(!expected.is_empty(), "query: {query}");
        assert_eq!(actual, expected, "query: {query}");
    }
    let (start, end) = (now - 20 * 60_000, now);
    async fn rate_range(
        db: &ShardedMetrics,
        namespace: &Namespace,
        start: i64,
        end: i64,
    ) -> Vec<RangeSample> {
        db.query_range(
            namespace,
            "sum(rate(requests_total[5m]))",
            at(start)..=at(end),
            Duration::from_secs(60),
        )
        .await
        .unwrap()
    }
    assert_eq!(
        range_normalized(rate_range(coordinator, &namespace, start, end).await),
        range_normalized(rate_range(&everything, &namespace, start, end).await)
    );
    let window = at(now - HOUR_MS)..=at(now);
    assert_eq!(
        coordinator
            .series(&namespace, &["requests_total"], window.clone())
            .await
            .unwrap(),
        everything
            .series(&namespace, &["requests_total"], window.clone())
            .await
            .unwrap()
    );
    assert_eq!(
        coordinator
            .label_values(&namespace, "job", None, window.clone())
            .await
            .unwrap(),
        everything
            .label_values(&namespace, "job", None, window.clone())
            .await
            .unwrap()
    );
    assert_eq!(
        coordinator
            .label_values(&namespace, "job", Some(&["requests_total"]), window.clone())
            .await
            .unwrap(),
        vec!["api".to_owned(), "web".to_owned()]
    );
    assert_eq!(
        coordinator
            .series(&namespace, &["requests_total"], window.clone())
            .await
            .unwrap()
            .len(),
        3
    );
    let requested = transport.requested.lock().unwrap().clone();
    assert!(!requested.is_empty());
    assert!(
        requested.iter().all(|shard| *shard == ShardId::new(1)),
        "the coordinator's own shard went over the transport: {requested:?}"
    );
    everything.close().await.unwrap();
    for group in groups.values() {
        group.close().await.unwrap();
    }
}

#[tokio::test]
async fn remote_shards_answer_projected_aggregations_whether_or_not_they_project() {
    use std::sync::atomic::Ordering;
    let _tuning = crate::read_tuning::override_index_projection().await;
    let directory = tempfile::tempdir().unwrap();
    let config = Config {
        storage: SlateDbStorageConfig {
            path: "projection".to_owned(),
            object_store: ObjectStoreConfig::Local(LocalObjectStoreConfig {
                path: directory.path().to_string_lossy().into_owned(),
            }),
            settings_path: None,
            l0_flush_parallelism: None,
            block_cache: None,
            meta_cache: None,
            disk: Default::default(),
        },
        ..Default::default()
    };
    let options = ShardingOptions::new(2, DEFAULT_IO_CONCURRENCY_LIMIT).unwrap();
    let namespace = Namespace::new("projection").unwrap();
    let writers =
        ShardedMetrics::open_writers(config.clone(), options, [ShardId::new(0), ShardId::new(1)])
            .await
            .unwrap();
    let now = common::time::now_ms() / 60_000 * 60_000;
    let samples = minutely(now - 30 * 60_000, now);
    // Each shard holds several series per job.
    let mut series = Vec::new();
    for shard in [0, 1] {
        for (job, replica) in [("api", "0"), ("api", "1"), ("web", "0")] {
            series.push(series_on_shard(
                &writers,
                "requests_total",
                shard,
                &[("job", job), ("replica", replica)],
                samples.clone(),
            ));
        }
    }
    writers
        .write(&assignment(2), &namespace, series, Visibility::Durable)
        .await
        .unwrap();
    writers.close().await.unwrap();

    let open = |shards: Vec<ShardId>| {
        ShardedMetrics::open_readers(
            config.clone(),
            options,
            shards,
            DbReaderOptions {
                skip_wal_replay: false,
                ..DbReaderOptions::default()
            },
            64 * 1024 * 1024,
        )
    };
    let everything = open(vec![ShardId::new(0), ShardId::new(1)]).await.unwrap();
    let transport = InProcessShards::default();
    let mut groups = std::collections::BTreeMap::new();
    for shard in [ShardId::new(0), ShardId::new(1)] {
        let group = open(vec![shard]).await.unwrap();
        assert!(group.shards().scope_readers_to(shard));
        assert!(group.connect_remote_shards(Arc::new(transport.clone())));
        groups.insert(shard, Arc::new(group));
    }
    assert!(transport.peers.set(groups.clone()).is_ok());
    let coordinator = &groups[&ShardId::new(0)];

    let queries = [
        "sum by (job) (rate(requests_total[5m]))",
        "count by (job) (requests_total)",
        "max by (job) (sum by (job, instance) (requests_total))",
        "avg(requests_total)",
    ];
    // Projecting servers first: their selector caches then cannot serve the
    // projected reads from full resolutions.
    for unprojected in [false, true] {
        transport.unprojected.store(unprojected, Ordering::Relaxed);
        let fingerprinted = transport.fingerprinted_chunks.load(Ordering::Relaxed);
        for query in queries {
            let expected = normalized(
                everything
                    .query(&namespace, query, Some(at(now)))
                    .await
                    .unwrap(),
            );
            let actual = normalized(
                coordinator
                    .query(&namespace, query, Some(at(now)))
                    .await
                    .unwrap(),
            );
            assert!(!expected.is_empty(), "query: {query}");
            assert_eq!(
                actual, expected,
                "query: {query}, unprojected: {unprojected}"
            );
            let range = at(now - 20 * 60_000)..=at(now);
            let step = Duration::from_secs(60);
            assert_eq!(
                range_normalized(
                    coordinator
                        .query_range(&namespace, query, range.clone(), step)
                        .await
                        .unwrap()
                ),
                range_normalized(
                    everything
                        .query_range(&namespace, query, range, step)
                        .await
                        .unwrap()
                ),
                "query: {query}, unprojected: {unprojected}"
            );
        }
        let sent = transport.fingerprinted_chunks.load(Ordering::Relaxed) - fingerprinted;
        assert_eq!(sent > 0, !unprojected, "fingerprinted chunks: {sent}");
    }
    everything.close().await.unwrap();
    for group in groups.values() {
        group.close().await.unwrap();
    }
}

/// Whether two range results have the same series and steps, with values
/// equal up to the rounding of summing in a different order.
fn approx_equal(left: &[RangeSample], right: &[RangeSample]) -> bool {
    let key = |series: &RangeSample| format!("{:?}", series.labels);
    let mut left = left.iter().collect::<Vec<_>>();
    let mut right = right.iter().collect::<Vec<_>>();
    left.sort_by_key(|series| key(series));
    right.sort_by_key(|series| key(series));
    left.len() == right.len()
        && left.iter().zip(&right).all(|(a, b)| {
            key(a) == key(b)
                && a.samples.len() == b.samples.len()
                && a.samples.iter().zip(&b.samples).all(|(x, y)| {
                    x.0 == y.0
                        && (x.1 == y.1
                            || (x.1.is_nan() && y.1.is_nan())
                            || (x.1 - y.1).abs() <= 1e-9 * x.1.abs().max(y.1.abs()).max(1e-300))
                })
        })
}

#[tokio::test]
async fn pushed_down_queries_answer_like_raw_evaluation() {
    use std::sync::atomic::Ordering;
    let directory = tempfile::tempdir().unwrap();
    let config = Config {
        storage: SlateDbStorageConfig {
            path: "pushdown".to_owned(),
            object_store: ObjectStoreConfig::Local(LocalObjectStoreConfig {
                path: directory.path().to_string_lossy().into_owned(),
            }),
            settings_path: None,
            l0_flush_parallelism: None,
            block_cache: None,
            meta_cache: None,
            disk: Default::default(),
        },
        // Range results would otherwise come from the cache the other
        // mode's run filled, as both modes answer one query text.
        query_cache: crate::config::QueryCacheConfig {
            result_cache_enabled: false,
            ..Default::default()
        },
        ..Default::default()
    };
    let options = ShardingOptions::new(2, DEFAULT_IO_CONCURRENCY_LIMIT).unwrap();
    let namespace = Namespace::new("pushdown").unwrap();
    let writers =
        ShardedMetrics::open_writers(config.clone(), options, [ShardId::new(0), ShardId::new(1)])
            .await
            .unwrap();
    let now = common::time::now_ms() / 60_000 * 60_000;
    let from = now - 30 * 60_000;
    let mut series = Vec::new();
    for (shard, job, scale) in [
        (0, "api", 1.0),
        (1, "api", 2.0),
        (0, "web", 3.0),
        (1, "web", 5.0),
        (1, "db", 7.0),
    ] {
        let samples = (from..=now)
            .step_by(60_000)
            .map(|t| Sample::new(t, ((t - from) / 60_000) as f64 * scale + scale))
            .collect();
        series.push(series_on_shard(
            &writers,
            "requests_total",
            shard,
            &[("job", job), ("zone", if scale > 2.5 { "a" } else { "b" })],
            samples,
        ));
    }
    writers
        .write(&assignment(2), &namespace, series, Visibility::Durable)
        .await
        .unwrap();
    writers.close().await.unwrap();

    let open = |shards: Vec<ShardId>| {
        ShardedMetrics::open_readers(
            config.clone(),
            options,
            shards,
            DbReaderOptions {
                skip_wal_replay: false,
                ..DbReaderOptions::default()
            },
            64 * 1024 * 1024,
        )
    };
    let transport = InProcessShards::default();
    let mut groups = std::collections::BTreeMap::new();
    for shard in [ShardId::new(0), ShardId::new(1)] {
        let group = open(vec![shard]).await.unwrap();
        assert!(group.shards().scope_readers_to(shard));
        assert!(group.connect_remote_shards(Arc::new(transport.clone())));
        groups.insert(shard, Arc::new(group));
    }
    assert!(transport.peers.set(groups.clone()).is_ok());
    let coordinator = &groups[&ShardId::new(0)];
    coordinator.set_routing_cutovers(Vec::new());

    let queries = [
        "sum(requests_total)",
        "sum by (job) (rate(requests_total[5m]))",
        "sum without (zone) (requests_total)",
        "count by (job) (requests_total)",
        "avg by (zone) (requests_total)",
        "min(requests_total)",
        "max by (job) (requests_total)",
        "group by (job) (requests_total)",
        "stddev by (zone) (requests_total)",
        "stdvar(requests_total)",
        "topk(2, requests_total)",
        "bottomk by (zone) (1, rate(requests_total[5m]))",
        "sum(rate(requests_total{job=\"api\"}[5m])) / sum(rate(requests_total[5m]))",
        "sum by (job) (requests_total) > 100",
        "sum(abs(requests_total - 50))",
        "sum(rate(requests_total[5m])) + 1",
        "sum(requests_total{job=\"missing\"})",
        "requests_total",
        "quantile(0.5, requests_total)",
    ];
    let (start, end) = (now - 20 * 60_000, now);
    for ways in [0usize, 2, 3] {
        transport.ways.store(ways, Ordering::SeqCst);
        for pushdown in [false, true] {
            coordinator.set_pushdown(pushdown);
            transport.evaluations.store(0, Ordering::SeqCst);
            for query in queries {
                coordinator.set_pushdown(false);
                let expected_range = coordinator
                    .query_range(
                        &namespace,
                        query,
                        at(start)..=at(end),
                        Duration::from_secs(60),
                    )
                    .await
                    .unwrap();
                let expected_instant = coordinator.query(&namespace, query, Some(at(now))).await;
                coordinator.set_pushdown(pushdown);
                let actual_range = coordinator
                    .query_range(
                        &namespace,
                        query,
                        at(start)..=at(end),
                        Duration::from_secs(60),
                    )
                    .await
                    .unwrap();
                assert!(
                    approx_equal(&actual_range, &expected_range),
                    "range {query} ways {ways}: {actual_range:?} != {expected_range:?}"
                );
                let actual_instant = coordinator.query(&namespace, query, Some(at(now))).await;
                let (expected, actual) = (
                    expected_instant.unwrap().into_matrix(),
                    actual_instant.unwrap().into_matrix(),
                );
                assert!(
                    approx_equal(&actual, &expected),
                    "instant {query}: {actual:?} != {expected:?}"
                );
            }
            let evaluations = transport.evaluations.load(Ordering::SeqCst);
            assert_eq!(evaluations > 0, pushdown, "ways {ways}: {evaluations}");
        }
    }

    // A cutover inside the data a query reads sends it down the raw path.
    coordinator.set_pushdown(true);
    coordinator.set_routing_cutovers(vec![(now - 10 * 60_000) * 1_000_000]);
    transport.evaluations.store(0, Ordering::SeqCst);
    let raw = coordinator
        .query_range(
            &namespace,
            "sum(requests_total)",
            at(start)..=at(end),
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    assert_eq!(transport.evaluations.load(Ordering::SeqCst), 0);
    assert!(!raw.is_empty());
    // Unknown cutovers never push down either.
    for group in groups.values() {
        group.close().await.unwrap();
    }
}

#[tokio::test]
async fn raw_reads_split_by_time_answer_exactly_like_unsplit_reads() {
    use std::sync::atomic::Ordering;
    let directory = tempfile::tempdir().unwrap();
    let config = Config {
        storage: SlateDbStorageConfig {
            path: "time-split".to_owned(),
            object_store: ObjectStoreConfig::Local(LocalObjectStoreConfig {
                path: directory.path().to_string_lossy().into_owned(),
            }),
            settings_path: None,
            l0_flush_parallelism: None,
            block_cache: None,
            meta_cache: None,
            disk: Default::default(),
        },
        ..Default::default()
    };
    let options = ShardingOptions::new(2, DEFAULT_IO_CONCURRENCY_LIMIT).unwrap();
    let namespace = Namespace::new("time-split").unwrap();
    let writers =
        ShardedMetrics::open_writers(config.clone(), options, [ShardId::new(0), ShardId::new(1)])
            .await
            .unwrap();
    let now = common::time::now_ms() / 60_000 * 60_000;
    let from = now - 6 * HOUR_MS;
    let mut series = Vec::new();
    for (shard, job, scale) in [(0, "api", 1.0), (1, "api", 2.0), (1, "web", 3.0)] {
        // A counter with a reset, so rate and increase cross fragment edges.
        let samples = (from..=now)
            .step_by(60_000)
            .map(|t| {
                let minutes = ((t - from) / 60_000) as f64;
                Sample::new(t, (minutes % 170.0) * scale + 1.0)
            })
            .collect();
        series.push(series_on_shard(
            &writers,
            "events_total",
            shard,
            &[("job", job)],
            samples,
        ));
    }
    writers
        .write(&assignment(2), &namespace, series, Visibility::Durable)
        .await
        .unwrap();
    writers.close().await.unwrap();

    let open = |shards: Vec<ShardId>| {
        ShardedMetrics::open_readers(
            config.clone(),
            options,
            shards,
            DbReaderOptions {
                skip_wal_replay: false,
                ..DbReaderOptions::default()
            },
            64 * 1024 * 1024,
        )
    };
    let transport = InProcessShards::default();
    let mut groups = std::collections::BTreeMap::new();
    for shard in [ShardId::new(0), ShardId::new(1)] {
        let group = open(vec![shard]).await.unwrap();
        assert!(group.shards().scope_readers_to(shard));
        assert!(group.connect_remote_shards(Arc::new(transport.clone())));
        groups.insert(shard, Arc::new(group));
    }
    assert!(transport.peers.set(groups.clone()).is_ok());
    let coordinator = &groups[&ShardId::new(0)];
    let everything = open(vec![ShardId::new(0), ShardId::new(1)]).await.unwrap();

    let queries = [
        "events_total",
        "rate(events_total[10m])",
        "increase(events_total[2h])",
        "irate(events_total[5m])",
        "avg_over_time(events_total[30m])",
        "sum by (job) (rate(events_total[15m]))",
        "quantile_over_time(0.9, events_total[1h])",
        "delta(events_total[3h])",
        "max_over_time(events_total[4h])",
    ];
    let (start, end) = (now - 5 * HOUR_MS, now);
    for ways in [0usize, 2, 3, 6] {
        transport.ways.store(ways, Ordering::SeqCst);
        transport.fragments.store(0, Ordering::SeqCst);
        for query in queries {
            let expected = range_normalized(
                everything
                    .query_range(
                        &namespace,
                        query,
                        at(start)..=at(end),
                        Duration::from_secs(60),
                    )
                    .await
                    .unwrap(),
            );
            let actual = range_normalized(
                coordinator
                    .query_range(
                        &namespace,
                        query,
                        at(start)..=at(end),
                        Duration::from_secs(60),
                    )
                    .await
                    .unwrap(),
            );
            assert!(!expected.is_empty(), "{query}");
            assert_eq!(actual, expected, "range {query} ways {ways}");
            let expected = normalized(
                everything
                    .query(&namespace, query, Some(at(now)))
                    .await
                    .unwrap(),
            );
            let actual = normalized(
                coordinator
                    .query(&namespace, query, Some(at(now)))
                    .await
                    .unwrap(),
            );
            assert_eq!(actual, expected, "instant {query} ways {ways}");
        }
        let fragments = transport.fragments.load(Ordering::SeqCst);
        assert_eq!(
            fragments > 0,
            ways >= 2,
            "ways {ways}: {fragments} fragments"
        );
    }
    for group in groups.values() {
        group.close().await.unwrap();
    }
    everything.close().await.unwrap();
}

/// A series of `metric` that `namespace` routes to `shard`.
fn series_in_namespace_on_shard(
    namespace: &Namespace,
    metric: &str,
    shard: u32,
    tag: usize,
    samples: Vec<Sample>,
) -> Series {
    let routing = assignment(2);
    (0..10_000)
        .map(|candidate| {
            Series::new(
                metric,
                vec![
                    Label::new("instance", format!("instance-{candidate}")),
                    Label::new("tag", tag.to_string()),
                ],
                samples.clone(),
            )
        })
        .find(|series| route(&routing, namespace, &series.labels, TEST_TIME_MS).get() == shard)
        .unwrap_or_else(|| panic!("no labels route to shard {shard}"))
}

/// Shards round their compensated sums to one `f64`; what that loses must
/// reach the coordinator, or sums that cancel across shards come out wrong
/// (here 0 instead of 2). An `avg` whose sum overflows stays finite, as
/// Prometheus' incremental mean does, whether the shards' sums overflow
/// together or one overflows alone.
#[tokio::test]
async fn pushed_down_sums_keep_what_shard_rounding_loses() {
    use std::sync::atomic::Ordering;
    let directory = tempfile::tempdir().unwrap();
    let config = Config {
        storage: SlateDbStorageConfig {
            path: "residual".to_owned(),
            object_store: ObjectStoreConfig::Local(LocalObjectStoreConfig {
                path: directory.path().to_string_lossy().into_owned(),
            }),
            settings_path: None,
            l0_flush_parallelism: None,
            block_cache: None,
            meta_cache: None,
            disk: Default::default(),
        },
        // Range results would otherwise come from the cache the other
        // mode's run filled, as both modes answer one query text.
        query_cache: crate::config::QueryCacheConfig {
            result_cache_enabled: false,
            ..Default::default()
        },
        ..Default::default()
    };
    let options = ShardingOptions::new(2, DEFAULT_IO_CONCURRENCY_LIMIT).unwrap();
    let namespace = Namespace::new("residual").unwrap();
    let writers =
        ShardedMetrics::open_writers(config.clone(), options, [ShardId::new(0), ShardId::new(1)])
            .await
            .unwrap();
    let now = common::time::now_ms() / 60_000 * 60_000;
    let from = now - 10 * 60_000;
    let constant = |value: f64| {
        (from..=now)
            .step_by(60_000)
            .map(|t| Sample::new(t, value))
            .collect::<Vec<_>>()
    };
    let mut series = Vec::new();
    for (tag, (metric, shard, value)) in [
        // Each shard's sum rounds to ±1e16, losing its 1.
        ("cancel", 0, 1e16),
        ("cancel", 0, 1.0),
        ("cancel", 1, -1e16),
        ("cancel", 1, 1.0),
        // A finite mean whose sum overflows on shard 1 alone.
        ("huge", 0, 1e308),
        ("huge", 1, 1e308),
        ("huge", 1, 1e308),
        // A finite mean whose shard sums overflow only together.
        ("apart", 0, 1e308),
        ("apart", 1, 1e308),
    ]
    .into_iter()
    .enumerate()
    {
        series.push(series_in_namespace_on_shard(
            &namespace,
            metric,
            shard,
            tag,
            constant(value),
        ));
    }
    writers
        .write(&assignment(2), &namespace, series, Visibility::Durable)
        .await
        .unwrap();
    writers.close().await.unwrap();

    let transport = InProcessShards::default();
    let mut groups = std::collections::BTreeMap::new();
    for shard in [ShardId::new(0), ShardId::new(1)] {
        let group = ShardedMetrics::open_readers(
            config.clone(),
            options,
            vec![shard],
            DbReaderOptions {
                skip_wal_replay: false,
                ..DbReaderOptions::default()
            },
            64 * 1024 * 1024,
        )
        .await
        .unwrap();
        assert!(group.shards().scope_readers_to(shard));
        assert!(group.connect_remote_shards(Arc::new(transport.clone())));
        groups.insert(shard, Arc::new(group));
    }
    assert!(transport.peers.set(groups.clone()).is_ok());
    let coordinator = &groups[&ShardId::new(0)];
    coordinator.set_routing_cutovers(Vec::new());

    let values = |result: Vec<RangeSample>| {
        result
            .into_iter()
            .flat_map(|series| series.samples.into_iter().map(|(_, v)| v))
            .collect::<Vec<_>>()
    };
    for (query, expected) in [
        ("sum(cancel)", 2.0),
        ("avg(cancel)", 0.5),
        ("sum(huge)", f64::INFINITY),
        ("avg(huge)", 1e308),
        ("sum(apart)", f64::INFINITY),
        ("avg(apart)", 1e308),
    ] {
        for pushdown in [false, true] {
            coordinator.set_pushdown(pushdown);
            transport.evaluations.store(0, Ordering::SeqCst);
            let range = coordinator
                .query_range(
                    &namespace,
                    query,
                    at(now - 5 * 60_000)..=at(now),
                    Duration::from_secs(60),
                )
                .await
                .unwrap();
            let instant = coordinator
                .query(&namespace, query, Some(at(now)))
                .await
                .unwrap()
                .into_matrix();
            let (range, instant) = (values(range), values(instant));
            assert_eq!(range.len(), 6, "{query} pushdown {pushdown}: {range:?}");
            assert!(
                range.iter().chain(&instant).all(|&v| v == expected),
                "{query} pushdown {pushdown}: range {range:?}, instant {instant:?}"
            );
            assert_eq!(
                transport.evaluations.load(Ordering::SeqCst) > 0,
                pushdown,
                "{query} pushdown {pushdown}"
            );
        }
    }
    for group in groups.values() {
        group.close().await.unwrap();
    }
}
