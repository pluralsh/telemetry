// Copyright 2026 Plural, Inc.
//
// SPDX-License-Identifier: AGPL-3.0-only

use std::time::Duration;

use common::storage::config::{
    BlockCacheConfig, FoyerMemoryCacheConfig, LocalObjectStoreConfig, ObjectStoreConfig,
    SlateDbStorageConfig, StorageConfig,
};

use super::*;
use crate::codec::{StoredRun, decode_run, encode_run, segment_run_prefix, stream_run_prefix};
use crate::config::{CompactionConfig, PageConfig};

fn test_config() -> Config {
    Config {
        storage: StorageConfig::SlateDb(SlateDbStorageConfig {
            path: "logs-test".to_owned(),
            object_store: ObjectStoreConfig::InMemory,
            settings_path: None,
            l0_flush_parallelism: None,
            block_cache: None,
            meta_cache: None,
            disk: Default::default(),
        }),
        segment_duration: Duration::from_secs(10),
        discovery_rollup: Some(Duration::from_secs(20)),
        stream_locality_labels: Vec::new(),
        stream_id_block_size: 0,
        retention: Some(Duration::from_secs(60)),
        full_text_index: true,
        page: PageConfig {
            target_size_bytes: 64,
            max_rows: 2,
            rows_per_block: 1,
        },
        compaction: CompactionConfig {
            enabled: false,
            ..CompactionConfig::default()
        },
        write_buffer: Default::default(),
        // Read-counting tests count storage reads.
        block_cache_capacity_bytes: 0,
        result_cache_capacity_bytes: 0,
        memory: Default::default(),
    }
}

fn labels(service: &str, environment: &str) -> Labels {
    Labels::new(vec![
        Label::new("service", service),
        Label::new("environment", environment),
    ])
    .unwrap()
}

#[tokio::test]
async fn writes_and_reads_pages_through_slatedb() {
    let db = LogDb::open(test_config()).await.unwrap();
    let namespace = Namespace::new("tenant-a").unwrap();
    let report = db
        .write(
            &namespace,
            vec![
                LogBatch::new(
                    labels("api", "prod"),
                    vec![
                        LogEntry::new(1, "one"),
                        LogEntry::new(2, "two"),
                        LogEntry::new(11_000_000_000, "next segment"),
                    ],
                ),
                LogBatch::new(labels("worker", "prod"), vec![LogEntry::new(3, "work")]),
            ],
        )
        .await
        .unwrap();
    assert_eq!(report.rows, 4);
    assert_eq!(report.streams, 3);

    let prod = db
        .read(
            &namespace,
            0,
            12_000_000_000,
            &[Label::new("environment", "prod")],
        )
        .await
        .unwrap();
    assert_eq!(prod.len(), 4);

    let api = db
        .read(
            &namespace,
            0,
            12_000_000_000,
            &[
                Label::new("environment", "prod"),
                Label::new("service", "api"),
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        api.iter()
            .map(|row| row.entry.line.as_str())
            .collect::<Vec<_>>(),
        vec!["one", "two", "next segment"]
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn repeated_writes_merge_label_postings() {
    let db = LogDb::open(test_config()).await.unwrap();
    let namespace = Namespace::default();
    db.write(
        &namespace,
        vec![LogBatch::new(
            labels("api", "prod"),
            vec![LogEntry::new(1, "a")],
        )],
    )
    .await
    .unwrap();
    db.write(
        &namespace,
        vec![LogBatch::new(
            labels("worker", "prod"),
            vec![LogEntry::new(2, "b")],
        )],
    )
    .await
    .unwrap();
    let rows = db
        .read(&namespace, 0, 5, &[Label::new("environment", "prod")])
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    db.close().await.unwrap();
}

#[tokio::test]
async fn discovers_stream_labels_and_series_across_segments() {
    let db = LogDb::open(test_config()).await.unwrap();
    let namespace = Namespace::new("discovery").unwrap();
    db.write(
        &namespace,
        vec![
            LogBatch::new(labels("api", "prod"), vec![LogEntry::new(1, "first")]),
            LogBatch::new(
                labels("worker", "staging"),
                vec![LogEntry::new(11_000_000_000, "second")],
            ),
        ],
    )
    .await
    .unwrap();

    assert_eq!(
        db.label_names(&namespace, 0, 12_000_000_000).await.unwrap(),
        vec!["environment", "service"]
    );
    assert_eq!(
        db.label_values(&namespace, "service", 0, 12_000_000_000)
            .await
            .unwrap(),
        vec!["api", "worker"]
    );
    assert_eq!(
        db.label_values(&namespace, "environment", 0, 9_000_000_000)
            .await
            .unwrap(),
        vec!["prod"]
    );

    let series = db
        .series(
            &namespace,
            &[r#"{service=~"api|worker",environment!="staging"}"#.to_owned()],
            0,
            12_000_000_000,
        )
        .await
        .unwrap();
    assert_eq!(series, vec![labels("api", "prod")]);
    db.close().await.unwrap();
}

#[tokio::test]
async fn discovery_unions_many_segments_and_overlapping_selectors() {
    let db = LogDb::open(test_config()).await.unwrap();
    let namespace = Namespace::new("discovery-many").unwrap();
    let segment = 10_000_000_000_i64;
    let batches = (0..40)
        .map(|index| {
            let environment = if index % 2 == 0 { "prod" } else { "staging" };
            LogBatch::new(
                labels(&format!("svc-{:02}", index % 7), environment),
                vec![LogEntry::new(index * segment + 1, "line")],
            )
        })
        .collect::<Vec<_>>();
    db.write(&namespace, batches).await.unwrap();
    let end = 40 * segment;

    let values = db
        .label_values(&namespace, "service", 0, end)
        .await
        .unwrap();
    assert_eq!(
        values,
        (0..7)
            .map(|index| format!("svc-{index:02}"))
            .collect::<Vec<_>>()
    );
    let series = db
        .series(
            &namespace,
            &[
                r#"{environment="prod"}"#.to_owned(),
                r#"{environment="prod",service="svc-01"}"#.to_owned(),
                r#"{service=~"svc-0[01]"}"#.to_owned(),
            ],
            0,
            end,
        )
        .await
        .unwrap();
    let mut expected = (0..40)
        .filter_map(|index: i64| {
            let service = format!("svc-{:02}", index % 7);
            let environment = if index % 2 == 0 { "prod" } else { "staging" };
            (environment == "prod" || index % 7 <= 1).then(|| labels(&service, environment))
        })
        .collect::<Vec<_>>();
    expected.sort();
    expected.dedup();
    assert_eq!(series, expected);
    db.close().await.unwrap();
}

#[tokio::test]
async fn reader_discovery_sees_late_writes_to_closed_partitions() {
    const SECOND: i64 = 1_000_000_000;
    let directory = tempfile::tempdir().unwrap();
    let mut config = test_config();
    config.retention = None;
    config.storage = local_storage(&directory, "logs-late-discovery");
    let namespace = Namespace::new("late-discovery").unwrap();
    let writer = LogDb::open(config.clone()).await.unwrap();
    writer
        .write_with_durability(
            &namespace,
            vec![
                LogBatch::new(labels("api", "prod"), vec![LogEntry::new(1, "a")]),
                LogBatch::new(
                    labels("cart", "prod"),
                    vec![LogEntry::new(12 * SECOND, "b")],
                ),
            ],
            Durability::Durable,
        )
        .await
        .unwrap();
    let reader = LogDb::open_reader(
        config,
        DbReaderOptions {
            manifest_poll_interval: Duration::from_millis(50),
            ..DbReaderOptions::default()
        },
    )
    .await
    .unwrap();
    let selector = [r#"{environment="prod"}"#.to_owned()];
    // 0..15s reads both 10s segments; 0..20s reads their 20s rollup period.
    let ranges = [(0, 15 * SECOND), (0, 20 * SECOND - 1)];
    for (start, end) in ranges {
        assert_eq!(
            reader.label_names(&namespace, start, end).await.unwrap(),
            vec!["environment", "service"]
        );
        assert_eq!(
            reader
                .label_values(&namespace, "service", start, end)
                .await
                .unwrap(),
            vec!["api", "cart"]
        );
        assert_eq!(
            reader
                .series(&namespace, &selector, start, end)
                .await
                .unwrap(),
            vec![labels("api", "prod"), labels("cart", "prod")]
        );
    }

    // Long after segment 0s..10s closed, a late export adds a stream there.
    let late = Labels::new(vec![
        Label::new("service", "worker"),
        Label::new("environment", "prod"),
        Label::new("region", "eu"),
    ])
    .unwrap();
    let counter = next_stream_id_key(&namespace, seg(0));
    let before = reader
        .partition_version(&namespace, Partition::Segment(seg(0)))
        .await
        .unwrap();
    writer
        .write_with_durability(
            &namespace,
            vec![LogBatch::new(late.clone(), vec![LogEntry::new(2, "c")])],
            Durability::Durable,
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while reader
            .storage
            .get(counter.clone())
            .await
            .unwrap()
            .map(|record| decode_stream_id(&record.value).unwrap())
            == before
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("reader observes the late stream");

    let mut expected = vec![labels("api", "prod"), labels("cart", "prod"), late];
    expected.sort();
    for (start, end) in ranges {
        assert_eq!(
            reader.label_names(&namespace, start, end).await.unwrap(),
            vec!["environment", "region", "service"]
        );
        assert_eq!(
            reader
                .label_values(&namespace, "service", start, end)
                .await
                .unwrap(),
            vec!["api", "cart", "worker"]
        );
        let mut series = reader
            .series(&namespace, &selector, start, end)
            .await
            .unwrap();
        series.sort();
        assert_eq!(series, expected);
    }
    reader.close().await.unwrap();
    writer.close().await.unwrap();
}

#[tokio::test]
async fn cached_closed_segments_observe_late_writes() {
    let db = LogDb::open(test_config()).await.unwrap();
    let namespace = Namespace::new("late").unwrap();
    let other = Namespace::new("late-other").unwrap();
    let selector = [r#"{environment="prod"}"#.to_owned()];
    for ns in [&namespace, &other] {
        db.write(
            ns,
            vec![LogBatch::new(
                labels("api", "prod"),
                vec![LogEntry::new(1, "a")],
            )],
        )
        .await
        .unwrap();
    }
    assert_eq!(
        db.label_values(&namespace, "service", 0, 5).await.unwrap(),
        vec!["api"]
    );
    assert_eq!(
        db.series(&namespace, &selector, 0, 5).await.unwrap(),
        vec![labels("api", "prod")]
    );
    db.label_values(&other, "service", 0, 5).await.unwrap();
    let series_key = (
        namespace.clone(),
        Partition::Segment(seg(0)),
        vec![Label::new("environment", "prod")],
    );
    assert!(db.caches.series.get(&series_key).is_some());
    let other_key = (
        other.clone(),
        Partition::Segment(seg(0)),
        "service".to_owned(),
    );
    assert!(db.caches.label_values.get(&other_key).is_some());

    db.write(
        &namespace,
        vec![LogBatch::new(
            labels("worker", "prod"),
            vec![LogEntry::new(2, "b")],
        )],
    )
    .await
    .unwrap();
    assert_eq!(
        db.label_values(&other, "service", 0, 5).await.unwrap(),
        vec!["api"]
    );
    assert_eq!(
        db.label_names(&namespace, 0, 5).await.unwrap(),
        vec!["environment", "service"]
    );
    assert_eq!(
        db.label_values(&namespace, "service", 0, 5).await.unwrap(),
        vec!["api", "worker"]
    );
    assert_eq!(
        db.series(&namespace, &selector, 0, 5).await.unwrap(),
        vec![labels("api", "prod"), labels("worker", "prod")]
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn streams_in_a_segment_share_one_id_space() {
    let db = LogDb::open(test_config()).await.unwrap();
    let namespace = Namespace::new("segment-ids").unwrap();

    db.write(
        &namespace,
        vec![
            LogBatch::new(labels("api", "prod"), vec![LogEntry::new(1, "first")]),
            LogBatch::new(labels("worker", "prod"), vec![LogEntry::new(2, "second")]),
        ],
    )
    .await
    .unwrap();

    let mut ids = db.stream_ids(&namespace, seg(0), &[]).await.unwrap();
    ids.sort_unstable();
    assert_eq!(ids, vec![0, 1]);
    assert_eq!(db.read(&namespace, 0, 3, &[]).await.unwrap().len(), 2);
    db.close().await.unwrap();
}

#[tokio::test]
async fn limited_log_queries_stop_within_a_segment() {
    use crate::{Direction, QueryOptions, QueryRequest, QueryResult};

    let db = LogDb::open(test_config()).await.unwrap();
    let namespace = Namespace::new("early-stop").unwrap();
    let entries = (1..=10)
        .map(|timestamp| LogEntry::new(timestamp, format!("line-{timestamp}")))
        .collect();
    db.write(
        &namespace,
        vec![LogBatch::new(labels("api", "prod"), entries)],
    )
    .await
    .unwrap();
    let first = |direction| {
        let db = &db;
        let namespace = &namespace;
        async move {
            let result = db
                .query(
                    namespace,
                    &QueryRequest::range(r#"{service="api"}"#, 0, 11, 1),
                    QueryOptions {
                        limit: 1,
                        max_pages: 2,
                        direction,
                        ..QueryOptions::default()
                    },
                )
                .await
                .unwrap();
            let QueryResult::Streams(streams) = result else {
                panic!("expected streams");
            };
            streams[0].entries[0].timestamp_ns
        }
    };

    // Five two-row pages share one segment; one page answers each query.
    assert_eq!(first(Direction::Forward).await, 1);
    assert_eq!(first(Direction::Backward).await, 10);
    db.close().await.unwrap();
}

/// Early-stopping log reads that plan segments ahead and keep read units in
/// flight across them answer as reads segment by segment do.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pipelined_log_reads_match_reads_segment_by_segment() {
    use crate::{Direction, QueryOptions, QueryRequest, QueryResult};

    let mut db = LogDb::open(Config {
        retention: None,
        full_text_index: true,
        ..test_config()
    })
    .await
    .unwrap();
    let namespace = Namespace::new("pipelined").unwrap();
    let second = 1_000_000_000;
    // Eight 10s segments; `api` writes every segment, `worker` every other.
    for segment in 0..8_i64 {
        let entries = |service: &str, every: i64| {
            (0..10)
                .filter(|row| row % every == 0)
                .map(|row| {
                    let timestamp = segment * 10 * second + row * second + 1;
                    let word = if (segment + row) % 3 == 0 {
                        "needle"
                    } else {
                        "hay"
                    };
                    LogEntry::new(timestamp, format!("{service} {word} row={row}"))
                })
                .collect()
        };
        let mut batches = vec![LogBatch::new(labels("api", "prod"), entries("api", 1))];
        if segment % 2 == 0 {
            batches.push(LogBatch::new(
                labels("worker", "prod"),
                entries("worker", 2),
            ));
        }
        db.write(&namespace, batches).await.unwrap();
    }
    let queries = [
        r#"{environment="prod"}"#,
        r#"{service="worker"}"#,
        r#"{environment="prod"} |= "needle""#,
        r#"{environment="prod"} |= "edl""#,
        r#"{environment="prod"} != "needle" | logfmt"#,
    ];
    let QueryResult::Streams(streams) = db
        .query(
            &namespace,
            &QueryRequest::range(queries[0], 3 * second, 75 * second, second),
            QueryOptions {
                limit: 1_000,
                ..QueryOptions::default()
            },
        )
        .await
        .unwrap()
    else {
        panic!("expected streams");
    };
    // Every segment's rows in the window: api's 72, worker's 18.
    let rows = streams
        .iter()
        .map(|stream| stream.entries.len())
        .sum::<usize>();
    assert_eq!(rows, 90);
    let tunings = [(0, 1), (1, 1), (1, 4), (3, 2), (8, 32)].map(|(lookahead, units)| ReadTuning {
        segment_lookahead: lookahead,
        pipeline_units: units,
        ..ReadTuning::default()
    });
    for query in queries {
        for direction in [Direction::Forward, Direction::Backward] {
            for limit in [1, 7, 25, 1_000] {
                let request = QueryRequest::range(query, 3 * second, 75 * second, second);
                let mut results = Vec::new();
                for tuning in tunings {
                    db.tuning = tuning;
                    db.caches.streams.invalidate_all();
                    results.push(format!(
                        "{:?}",
                        db.query(
                            &namespace,
                            &request,
                            QueryOptions {
                                limit,
                                direction,
                                ..QueryOptions::default()
                            },
                        )
                        .await
                        .map_err(|error| error.to_string())
                    ));
                }
                for (tuning, result) in tunings.iter().zip(&results) {
                    assert_eq!(
                        *result, results[0],
                        "{tuning:?} {query} {direction:?} {limit}"
                    );
                }
            }
        }
    }
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn limited_backward_queries_keep_the_newest_rows_of_a_large_page() {
    use crate::{Direction, QueryOptions, QueryRequest, QueryResult};

    // One page larger than a pipeline batch is read as a single ascending
    // chunk, so its newest rows are in its last batches.
    let db = LogDb::open(Config {
        retention: None,
        full_text_index: true,
        page: PageConfig {
            target_size_bytes: 1 << 20,
            max_rows: 10_000,
            rows_per_block: 512,
        },
        ..test_config()
    })
    .await
    .unwrap();
    let namespace = Namespace::new("large-page").unwrap();
    let entries = (1..=5_000)
        .map(|timestamp| LogEntry::new(timestamp, format!("line-{timestamp}")))
        .collect();
    db.write(
        &namespace,
        vec![LogBatch::new(labels("api", "prod"), entries)],
    )
    .await
    .unwrap();
    let QueryResult::Streams(streams) = db
        .query(
            &namespace,
            &QueryRequest::range(r#"{service="api"}"#, 0, 5_001, 1),
            QueryOptions {
                limit: 100,
                direction: Direction::Backward,
                ..QueryOptions::default()
            },
        )
        .await
        .unwrap()
    else {
        panic!("expected streams");
    };
    let timestamps = streams[0]
        .entries
        .iter()
        .map(|entry| entry.timestamp_ns)
        .collect::<Vec<_>>();
    assert_eq!(timestamps, (4_901..=5_000).rev().collect::<Vec<_>>());
    db.close().await.unwrap();
}

#[tokio::test]
async fn regex_and_negative_matchers_prune_streams_before_page_reads() {
    use crate::{QueryOptions, QueryRequest};

    let db = LogDb::open(test_config()).await.unwrap();
    let namespace = Namespace::new("prune").unwrap();
    let worker = (1..=10)
        .map(|timestamp| LogEntry::new(timestamp, "worker"))
        .collect();
    db.write(
        &namespace,
        vec![
            LogBatch::new(labels("api", "prod"), vec![LogEntry::new(1, "api")]),
            LogBatch::new(labels("worker", "prod"), worker),
        ],
    )
    .await
    .unwrap();

    for query in [
        r#"count_over_time({service=~"a.i"}[10s])"#,
        r#"count_over_time({environment="prod", service!="worker"}[10s])"#,
        r#"count_over_time({environment="prod", service!~"work.*"}[10s])"#,
    ] {
        db.query(
            &namespace,
            &QueryRequest::instant(query, 10),
            QueryOptions {
                max_pages: 1,
                ..QueryOptions::default()
            },
        )
        .await
        .unwrap_or_else(|error| panic!("{query}: {error}"));
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn identical_writes_allocate_distinct_pages() {
    let db = LogDb::open(test_config()).await.unwrap();
    let namespace = Namespace::default();
    let batch = || {
        LogBatch::new(
            labels("api", "prod"),
            vec![LogEntry::new(1, "same accepted entry")],
        )
    };

    db.write(&namespace, vec![batch()]).await.unwrap();
    db.write(&namespace, vec![batch()]).await.unwrap();

    let rows = db
        .read(&namespace, 0, 5, &[Label::new("service", "api")])
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].entry, rows[1].entry);
    db.close().await.unwrap();
}

#[tokio::test]
async fn applied_writes_coalesce_before_flush() {
    let db = LogDb::open(test_config()).await.unwrap();
    let namespace = Namespace::new("coalesced").unwrap();
    let labels = labels("api", "prod");

    for (timestamp, line) in [(1, "first"), (2, "second")] {
        let report = db
            .write_with_durability(
                &namespace,
                vec![LogBatch::new(
                    labels.clone(),
                    vec![LogEntry::new(timestamp, line)],
                )],
                Durability::Applied,
            )
            .await
            .unwrap();
        assert_eq!(report.rows, 1);
        assert_eq!(report.streams, 1);
        assert_eq!(report.pages, 0);
    }

    assert!(db.read(&namespace, 0, 3, &[]).await.unwrap().is_empty());
    db.flush().await.unwrap();

    let rows = db.read(&namespace, 0, 3, &[]).await.unwrap();
    assert_eq!(rows.len(), 2);
    let stream_id = db.stream_ids(&namespace, seg(0), &[]).await.unwrap()[0];
    let mut runs = db
        .storage
        .scan_prefix_iter(
            stream_run_prefix(&namespace, seg(0), stream_id),
            BytesRange::unbounded(),
            None,
        )
        .await
        .unwrap();
    let mut run_count = 0;
    while runs.next().await.unwrap().is_some() {
        run_count += 1;
    }
    assert_eq!(run_count, 1);
    db.close().await.unwrap();
}

/// Waits for the tasks releasing written writes' budget to run.
async fn settled_write_budget(db: &LogDb) -> u64 {
    for _ in 0..100 {
        if db.memory.write_available() == db.memory.write_capacity() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    db.memory.write_available()
}

#[tokio::test]
async fn applied_writes_hold_the_write_budget_until_written() {
    let mut config = test_config();
    config.memory.write_bytes = 4_096;
    let db = LogDb::open(config).await.unwrap();
    let namespace = Namespace::new("budgeted").unwrap();
    let batch = |timestamp, bytes| {
        vec![LogBatch::new(
            labels("api", "prod"),
            vec![LogEntry::new(timestamp, "x".repeat(bytes))],
        )]
    };

    // Below a third of the budget, so the buffer is not frozen for it.
    db.write_with_durability(&namespace, batch(1, 1_000), Durability::Applied)
        .await
        .unwrap();
    assert!(db.memory.write_available() <= 4_096 - 1_000);
    // It does not fit beside the unwritten first, so it has the first
    // flushed and waits for the room that frees rather than being turned
    // away.
    db.write_with_durability(&namespace, batch(2, 3_000), Durability::Written)
        .await
        .unwrap();
    assert_eq!(db.read(&namespace, 0, 3, &[]).await.unwrap().len(), 2);
    assert_eq!(settled_write_budget(&db).await, 4_096);

    // Room no flush frees turns ingest away once it has waited.
    let held = db
        .memory
        .write(Writer::Ingest, 4_096, Duration::ZERO)
        .await
        .unwrap();
    assert!(matches!(
        db.write_with_durability(&namespace, batch(3, 1_000), Durability::Applied)
            .await,
        Err(Error::Backpressure)
    ));
    drop(held);
    db.close().await.unwrap();
}

#[tokio::test]
async fn the_write_buffer_freezes_at_a_third_of_the_write_budget() {
    let mut config = test_config();
    config.memory.write_bytes = 4_096;
    // Far past the budget, and an interval the test does not wait for.
    config.write_buffer.flush_size_threshold = 1 << 30;
    config.write_buffer.flush_interval = Duration::from_secs(3_600);
    let db = LogDb::open(config).await.unwrap();
    let namespace = Namespace::new("budgeted").unwrap();

    db.write_with_durability(
        &namespace,
        vec![LogBatch::new(
            labels("api", "prod"),
            vec![LogEntry::new(1, "x".repeat(1_500))],
        )],
        Durability::Applied,
    )
    .await
    .unwrap();
    // Written without a flush being asked for, so its budget is free for
    // the ingest that follows.
    assert_eq!(settled_write_budget(&db).await, 4_096);
    db.close().await.unwrap();
}

#[tokio::test]
async fn databases_opened_with_one_budget_share_it() {
    let mut config = test_config();
    // Only the test's flushes free the budget the shards share.
    config.write_buffer.flush_interval = Duration::from_secs(3_600);
    let memory = MemoryBudget::new(&crate::MemoryConfig {
        decode_bytes: 1 << 20,
        write_bytes: 4_096,
        ..crate::MemoryConfig::default()
    });
    let cache = SharedDbCache::default();
    let blocks = BlockCache::new(0);
    let open = |path: &str| {
        let mut config = config.clone();
        if let StorageConfig::SlateDb(storage) = &mut config.storage {
            storage.path = path.to_owned();
        }
        LogDb::open_with_cache(config, &cache, &blocks, &memory)
    };
    let (first, second) = (
        open("shard-0").await.unwrap(),
        open("shard-1").await.unwrap(),
    );
    let namespace = Namespace::new("shared").unwrap();
    let batch = |bytes| {
        vec![LogBatch::new(
            labels("api", "prod"),
            vec![LogEntry::new(1, "x".repeat(bytes))],
        )]
    };

    // Below a third of the budget, so the first shard holds it unwritten.
    first
        .write_with_durability(&namespace, batch(1_000), Durability::Applied)
        .await
        .unwrap();
    // The second shard's flushes cannot free the first's share.
    assert!(matches!(
        second
            .write_with_durability(&namespace, batch(3_500), Durability::Applied)
            .await,
        Err(Error::Backpressure)
    ));
    first.flush_written().await.unwrap();
    assert_eq!(settled_write_budget(&second).await, 4_096);
    second
        .write_with_durability(&namespace, batch(3_500), Durability::Written)
        .await
        .unwrap();
    first.close().await.unwrap();
    second.close().await.unwrap();
}

/// A decode budget smaller than one read unit serializes reads instead of
/// deadlocking them, across concurrent queries sharing it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_queries_finish_within_a_decode_budget_smaller_than_one_unit() {
    use crate::{Direction, QueryOptions, QueryRequest, QueryResult};

    let mut config = test_config();
    config.memory.decode_bytes = 1;
    let db = LogDb::open(config).await.unwrap();
    let namespace = Namespace::new("decode-budget").unwrap();
    let batches = ["api", "worker", "web"]
        .map(|service| {
            LogBatch::new(
                labels(service, "prod"),
                (0..40)
                    .map(|timestamp| LogEntry::new(timestamp, format!("{service} {timestamp}")))
                    .collect(),
            )
        })
        .to_vec();
    db.write(&namespace, batches).await.unwrap();

    let query = |limit, direction| {
        let (db, namespace) = (&db, &namespace);
        async move {
            let result = db
                .query(
                    namespace,
                    &QueryRequest::range(r#"{environment="prod"}"#, 0, 40, 1),
                    QueryOptions {
                        limit,
                        direction,
                        ..QueryOptions::default()
                    },
                )
                .await
                .unwrap();
            let QueryResult::Streams(streams) = result else {
                panic!("expected streams");
            };
            streams
                .iter()
                .map(|stream| stream.entries.len())
                .sum::<usize>()
        }
    };
    let queries = (0..16).map(|index| {
        let direction = if index % 2 == 0 {
            Direction::Forward
        } else {
            Direction::Backward
        };
        query(if index % 4 < 2 { 1_000 } else { 5 }, direction)
    });
    let counts = tokio::time::timeout(Duration::from_secs(30), futures::future::join_all(queries))
        .await
        .expect("queries sharing the decode budget finish");
    for (index, count) in counts.into_iter().enumerate() {
        assert_eq!(count, if index % 4 < 2 { 120 } else { 5 });
    }
    assert_eq!(db.memory.decode_available(), 1);
    db.close().await.unwrap();
}

/// A broad `|=` that matches nothing reads every segment of every stream
/// through the pipelined early-stop read, under a decode budget a few units
/// fill.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn broad_sparse_line_filter_finishes_within_a_small_decode_budget() {
    use crate::{Direction, QueryOptions, QueryRequest, QueryResult};

    for (index, decode_bytes) in [(false, 1), (false, 4_096), (true, 4_096)] {
        let mut config = test_config();
        config.full_text_index = index;
        config.memory.decode_bytes = decode_bytes;
        config.block_cache_capacity_bytes = 64 << 20;
        let db = LogDb::open(config).await.unwrap();
        let namespace = Namespace::new("sparse-filter").unwrap();
        for segment in 0..6i64 {
            let batches = (0..48)
                .map(|stream| {
                    LogBatch::new(
                        labels(&format!("service-{stream}"), "prod"),
                        (0..12)
                            .map(|row| {
                                LogEntry::new(
                                    segment * 10_000_000_000 + row * 100_000_000 + stream,
                                    format!("stream {stream} row {row} common words"),
                                )
                            })
                            .collect(),
                    )
                })
                .collect();
            db.write(&namespace, batches).await.unwrap();
        }
        db.flush().await.unwrap();
        for direction in [Direction::Backward, Direction::Forward] {
            for filter in ["absent", "row 3 common"] {
                let query = format!(r#"{{environment="prod"}} |= "{filter}""#);
                let result = tokio::time::timeout(
                    Duration::from_secs(30),
                    db.query(
                        &namespace,
                        &QueryRequest::range(&query, 0, 60_000_000_000, 1_000_000_000),
                        QueryOptions {
                            limit: 100,
                            direction,
                            max_pages: usize::MAX,
                            ..QueryOptions::default()
                        },
                    ),
                )
                .await
                .unwrap_or_else(|_| {
                    panic!(
                        "{query} ({direction:?}, index {index}, decode {decode_bytes}) hung; \
                         {} decode bytes free",
                        db.memory.decode_available()
                    )
                })
                .unwrap();
                let QueryResult::Streams(streams) = result else {
                    panic!("expected streams");
                };
                let rows = streams.iter().map(|s| s.entries.len()).sum::<usize>();
                assert_eq!(rows, if filter == "absent" { 0 } else { 100 }, "{query}");
            }
        }
        assert_eq!(db.memory.decode_available(), decode_bytes);
        db.close().await.unwrap();
    }
}

/// A segment written partly without the index is scanned, so `|=` and
/// `| match` return every row whichever writes indexed it.
#[tokio::test]
async fn segments_written_partly_unindexed_are_scanned() {
    use crate::{QueryOptions, QueryRequest, QueryResult};
    let directory = tempfile::tempdir().unwrap();
    let mut config = test_config();
    config.storage = StorageConfig::SlateDb(SlateDbStorageConfig {
        path: "partly-indexed".to_owned(),
        object_store: ObjectStoreConfig::Local(LocalObjectStoreConfig {
            path: directory.path().to_string_lossy().into_owned(),
        }),
        settings_path: None,
        l0_flush_parallelism: None,
        block_cache: None,
        meta_cache: None,
        disk: Default::default(),
    });
    let namespace = Namespace::default();
    let phases = [true, false, true];
    for (phase, index) in phases.into_iter().enumerate() {
        config.full_text_index = index;
        let db = LogDb::open(config.clone()).await.unwrap();
        let entries = (0..4)
            .map(|row| {
                let id = phase * 4 + row;
                LogEntry::new(id as i64 + 1, format!("needle rare{id:02}"))
            })
            .collect();
        db.write(
            &namespace,
            vec![LogBatch::new(labels("api", "prod"), entries)],
        )
        .await
        .unwrap();
        db.flush().await.unwrap();
        if phase == 0 {
            assert!(
                crate::search::field_stats(db.storage.as_ref(), &namespace, seg(0))
                    .await
                    .unwrap()
                    .is_some()
            );
        }
        db.close().await.unwrap();
    }

    config.full_text_index = true;
    let db = LogDb::open(config).await.unwrap();
    assert!(
        crate::search::field_stats(db.storage.as_ref(), &namespace, seg(0))
            .await
            .unwrap()
            .is_none()
    );
    let rows = async |query: String| {
        let QueryResult::Streams(streams) = db
            .query(
                &namespace,
                &QueryRequest::range(&query, 0, 9_000_000_000, 1_000_000_000),
                QueryOptions {
                    limit: 1_000,
                    ..QueryOptions::default()
                },
            )
            .await
            .unwrap()
        else {
            panic!("expected streams");
        };
        streams
            .iter()
            .map(|stream| stream.entries.len())
            .sum::<usize>()
    };
    for id in 0..phases.len() * 4 {
        assert_eq!(
            rows(format!(r#"{{service="api"}} |= "rare{id:02}""#)).await,
            1,
            "rare{id}"
        );
    }
    assert_eq!(
        rows(r#"{service="api"} | match "needle""#.to_owned()).await,
        12
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn written_and_durable_force_the_expected_flushes() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = test_config();
    config.storage = StorageConfig::SlateDb(SlateDbStorageConfig {
        path: "durability-levels".to_owned(),
        object_store: ObjectStoreConfig::Local(LocalObjectStoreConfig {
            path: directory.path().to_string_lossy().into_owned(),
        }),
        settings_path: None,
        l0_flush_parallelism: None,
        block_cache: None,
        meta_cache: None,
        disk: Default::default(),
    });
    let namespace = Namespace::new("durability").unwrap();
    let db = LogDb::open(config.clone()).await.unwrap();

    db.write_with_durability(
        &namespace,
        vec![LogBatch::new(
            labels("api", "prod"),
            vec![LogEntry::new(1, "applied")],
        )],
        Durability::Applied,
    )
    .await
    .unwrap();
    assert!(db.read(&namespace, 0, 3, &[]).await.unwrap().is_empty());

    db.write_with_durability(
        &namespace,
        vec![LogBatch::new(
            labels("api", "prod"),
            vec![LogEntry::new(2, "written")],
        )],
        Durability::Written,
    )
    .await
    .unwrap();
    assert_eq!(db.read(&namespace, 0, 3, &[]).await.unwrap().len(), 2);

    db.write_with_durability(
        &namespace,
        vec![LogBatch::new(
            labels("api", "prod"),
            vec![LogEntry::new(3, "durable")],
        )],
        Durability::Durable,
    )
    .await
    .unwrap();
    db.close().await.unwrap();

    let reopened = LogDb::open(config).await.unwrap();
    assert_eq!(reopened.read(&namespace, 0, 4, &[]).await.unwrap().len(), 3);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn flush_drains_and_close_stops_the_coordinator() {
    let db = LogDb::open(test_config()).await.unwrap();
    let namespace = Namespace::new("flush-close").unwrap();
    db.write_with_durability(
        &namespace,
        vec![LogBatch::new(
            labels("api", "prod"),
            vec![LogEntry::new(1, "pending")],
        )],
        Durability::Applied,
    )
    .await
    .unwrap();

    db.flush().await.unwrap();
    assert_eq!(db.read(&namespace, 0, 2, &[]).await.unwrap().len(), 1);
    db.close().await.unwrap();

    let error = db
        .write(
            &namespace,
            vec![LogBatch::new(
                labels("api", "prod"),
                vec![LogEntry::new(2, "after close")],
            )],
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("shut down"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_encoded_in_parallel_indexes_every_object_and_term() {
    let db = LogDb::open(test_config()).await.unwrap();
    let namespace = Namespace::default();
    // Two rows per object and more terms than one encoding job takes.
    let rows = 1_200i64;
    let entries = (1..=rows)
        .map(|row| LogEntry::new(row, format!("shared unique{row}")))
        .collect();
    db.write(
        &namespace,
        vec![LogBatch::new(labels("search", "prod"), entries)],
    )
    .await
    .unwrap();
    let stats = async |term: &str| {
        crate::search::term_directory(db.storage.as_ref(), &namespace, seg(0), term, None)
            .await
            .unwrap()
            .unwrap()
            .stats()
    };
    assert_eq!(stats("shared").await.documents, rows as u64);
    for row in [1, 2, 599, 600, 601, rows] {
        assert_eq!(stats(&format!("unique{row}")).await.documents, 1);
    }
    let read = db
        .read(&namespace, 0, rows, &[Label::new("service", "search")])
        .await
        .unwrap();
    assert_eq!(
        read.iter()
            .map(|row| row.entry.timestamp_ns)
            .collect::<Vec<_>>(),
        (1..=rows).collect::<Vec<_>>()
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn each_flush_appends_posting_blocks_without_reading_the_index() {
    let db = LogDb::open(test_config()).await.unwrap();
    let namespace = Namespace::default();
    for timestamp in 1..=5 {
        db.write(
            &namespace,
            vec![LogBatch::new(
                labels("search", "prod"),
                vec![LogEntry::new(timestamp, "needle in haystack")],
            )],
        )
        .await
        .unwrap();
    }
    let stats =
        crate::search::term_directory(db.storage.as_ref(), &namespace, seg(0), "needle", None)
            .await
            .unwrap()
            .unwrap()
            .stats();
    assert_eq!(stats.documents, 5);
    assert_eq!(stats.blocks, 5);

    let terms = vec!["needle".to_owned()];
    for top_k in [None, Some(2)] {
        let rows = db
            .read_match_bounded(
                &namespace,
                &db.scan_targets(&namespace, 0, 10, &StreamFilter::exact(Vec::new()))
                    .await
                    .unwrap(),
                (&terms, top_k),
                10,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rows.len(), 5);
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn logical_retention_filters_reads_estimates_and_bm25_before_compaction() {
    let mut config = test_config();
    config.retention = Some(Duration::from_millis(20));
    let db = LogDb::open(config).await.unwrap();
    let namespace = Namespace::default();
    db.write(
        &namespace,
        vec![LogBatch::new(
            labels("search", "prod"),
            vec![LogEntry::new(1, "needle")],
        )],
    )
    .await
    .unwrap();
    assert_eq!(db.read(&namespace, 0, 2, &[]).await.unwrap().len(), 1);

    tokio::time::sleep(Duration::from_millis(40)).await;

    assert!(db.read(&namespace, 0, 2, &[]).await.unwrap().is_empty());
    assert_eq!(
        db.scan_targets(&namespace, 0, 2, &StreamFilter::exact(Vec::new()))
            .await
            .unwrap()
            .estimate(false),
        QueryEstimate::default()
    );
    let terms = vec!["needle".to_owned()];
    assert_eq!(
        db.read_match_bounded(
            &namespace,
            &db.scan_targets(&namespace, 0, 2, &StreamFilter::exact(Vec::new()))
                .await
                .unwrap(),
            (&terms, None),
            10
        )
        .await
        .unwrap(),
        Some(Vec::new())
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn reopened_writers_resume_stream_and_object_ids() {
    let directory = tempfile::tempdir().unwrap();
    let config = Config {
        storage: StorageConfig::SlateDb(SlateDbStorageConfig {
            path: "resume-ids".to_owned(),
            object_store: ObjectStoreConfig::Local(LocalObjectStoreConfig {
                path: directory.path().to_string_lossy().into_owned(),
            }),
            settings_path: None,
            l0_flush_parallelism: None,
            block_cache: None,
            meta_cache: None,
            disk: Default::default(),
        }),
        ..test_config()
    };
    let namespace = Namespace::default();
    let api = Label::new("service", "api");
    let worker = Label::new("service", "worker");
    let db = LogDb::open(config.clone()).await.unwrap();
    db.write(
        &namespace,
        vec![LogBatch::new(
            labels("api", "prod"),
            vec![LogEntry::new(1, "needle first")],
        )],
    )
    .await
    .unwrap();
    let api_id = db
        .stream_ids(&namespace, seg(0), std::slice::from_ref(&api))
        .await
        .unwrap();
    db.close().await.unwrap();

    let reopened = LogDb::open(config).await.unwrap();
    reopened
        .write(
            &namespace,
            vec![
                LogBatch::new(
                    labels("api", "prod"),
                    vec![LogEntry::new(2, "needle again")],
                ),
                LogBatch::new(
                    labels("worker", "prod"),
                    vec![LogEntry::new(3, "needle new")],
                ),
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        reopened
            .stream_ids(&namespace, seg(0), &[api])
            .await
            .unwrap(),
        api_id
    );
    let worker_id = reopened
        .stream_ids(&namespace, seg(0), &[worker])
        .await
        .unwrap();
    assert_eq!(worker_id.len(), 1);
    assert!(!api_id.contains(&worker_id[0]));

    let rows = reopened
        .read(&namespace, 0, 5, &[Label::new("environment", "prod")])
        .await
        .unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row.entry.line.as_str())
            .collect::<Vec<_>>(),
        vec!["needle first", "needle again", "needle new"]
    );
    let terms = vec!["needle".to_owned()];
    let matched = reopened
        .read_match_bounded(
            &namespace,
            &reopened
                .scan_targets(&namespace, 0, 5, &StreamFilter::exact(Vec::new()))
                .await
                .unwrap(),
            (&terms, None),
            10,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(matched.len(), 3);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn persisted_logical_expiry_survives_reopen_without_physical_ttl() {
    let directory = tempfile::tempdir().unwrap();
    let config = Config {
        storage: StorageConfig::SlateDb(SlateDbStorageConfig {
            path: "logical-expiry-reopen".to_owned(),
            object_store: ObjectStoreConfig::Local(LocalObjectStoreConfig {
                path: directory.path().to_string_lossy().into_owned(),
            }),
            settings_path: None,
            l0_flush_parallelism: None,
            block_cache: None,
            meta_cache: None,
            disk: Default::default(),
        }),
        ..test_config()
    };
    let namespace = Namespace::default();
    let db = LogDb::open(config.clone()).await.unwrap();
    db.write(
        &namespace,
        vec![LogBatch::new(
            labels("search", "prod"),
            vec![LogEntry::new(1, "needle")],
        )],
    )
    .await
    .unwrap();

    let stream_id = db.stream_ids(&namespace, seg(0), &[]).await.unwrap()[0];
    let mut run_records = db
        .storage
        .scan_prefix_iter(
            stream_run_prefix(&namespace, seg(0), stream_id),
            BytesRange::unbounded(),
            None,
        )
        .await
        .unwrap();
    let record = run_records.next().await.unwrap().unwrap();
    let mut run = decode_run(&record.value).unwrap();
    run.expires_at_unix_ms = Some(0);
    db.writer
        .as_ref()
        .unwrap()
        .apply(vec![RecordOp::put_with_ttl(
            record.key,
            encode_run(&run).unwrap(),
            Ttl::NoExpiry,
        )])
        .await
        .unwrap();
    db.flush().await.unwrap();
    assert!(db.read(&namespace, 0, 2, &[]).await.unwrap().is_empty());
    db.close().await.unwrap();

    let reopened = LogDb::open(config).await.unwrap();
    assert!(
        reopened
            .read(&namespace, 0, 2, &[])
            .await
            .unwrap()
            .is_empty()
    );
    let terms = vec!["needle".to_owned()];
    assert_eq!(
        reopened
            .read_match_bounded(
                &namespace,
                &reopened
                    .scan_targets(&namespace, 0, 2, &StreamFilter::exact(Vec::new()))
                    .await
                    .unwrap(),
                (&terms, None),
                10
            )
            .await
            .unwrap(),
        Some(Vec::new())
    );
    reopened.close().await.unwrap();
}

const SEGMENT_NS: i64 = 10_000_000_000;

fn compacting_config() -> Config {
    Config {
        page: PageConfig {
            target_size_bytes: 4096,
            max_rows: 64,
            rows_per_block: 4,
        },
        compaction: CompactionConfig {
            enabled: true,
            fan_in: 2,
            min_age: Duration::ZERO,
            finalize_after: Duration::from_secs(3600),
            delete_delay: Duration::ZERO,
            max_merges_per_flush: 256,
            max_object_bytes: 4096,
            max_object_rows: 64,
        },
        ..test_config()
    }
}

fn local_storage(directory: &tempfile::TempDir, path: &str) -> StorageConfig {
    StorageConfig::SlateDb(SlateDbStorageConfig {
        path: path.to_owned(),
        object_store: ObjectStoreConfig::Local(LocalObjectStoreConfig {
            path: directory.path().to_string_lossy().into_owned(),
        }),
        settings_path: None,
        l0_flush_parallelism: None,
        block_cache: None,
        meta_cache: None,
        disk: Default::default(),
    })
}

/// The test segment starting at `start_ns`.
fn seg(start_ns: i64) -> SegmentId {
    SegmentId::new(start_ns, SEGMENT_NS)
}

/// The segment containing now, so it is still open.
fn current_segment() -> SegmentId {
    let now_ns = common::time::now_ns();
    crate::codec::segment_for(now_ns, SEGMENT_NS)
}

async fn count_records(
    db: &LogDb,
    namespace: &Namespace,
    segment: SegmentId,
    record_type: crate::codec::RecordType,
) -> usize {
    let mut records = db
        .storage
        .scan_prefix_iter(
            crate::codec::record_type_prefix(namespace, segment, record_type),
            BytesRange::unbounded(),
            None,
        )
        .await
        .unwrap();
    let mut count = 0;
    while records.next().await.unwrap().is_some() {
        count += 1;
    }
    count
}

/// Writes one line and waits for the compactor to merge after its flush.
async fn write_line(db: &LogDb, namespace: &Namespace, service: &str, timestamp: i64, line: &str) {
    db.write(
        namespace,
        vec![LogBatch::new(
            labels(service, "prod"),
            vec![LogEntry::new(timestamp, line)],
        )],
    )
    .await
    .unwrap();
    db.compacted().await;
}

async fn lines(db: &LogDb, namespace: &Namespace, start: i64, end: i64) -> Vec<String> {
    db.read(namespace, start, end, &[Label::new("service", "api")])
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.entry.line)
        .collect()
}

async fn match_lines(
    db: &LogDb,
    namespace: &Namespace,
    start: i64,
    end: i64,
    max_pages: usize,
) -> Result<Vec<String>> {
    let terms = vec!["needle".to_owned()];
    let targets = db
        .scan_targets(
            namespace,
            start,
            end,
            &StreamFilter::exact(vec![Label::new("service", "api")]),
        )
        .await?;
    let mut rows = db
        .read_match_bounded(namespace, &targets, (&terms, None), max_pages)
        .await?
        .expect("indexed match");
    rows.sort_by_key(|(row, _)| row.entry.timestamp_ns);
    Ok(rows.into_iter().map(|(row, _)| row.entry.line).collect())
}

#[tokio::test]
async fn open_segments_merge_equal_level_pages_and_delete_replaced_payloads() {
    use crate::codec::RecordType;

    let db = LogDb::open(compacting_config()).await.unwrap();
    let namespace = Namespace::new("compaction").unwrap();
    let segment = current_segment().start_ns;
    // Two writes share a timestamp; their order must survive merging.
    let timestamps = [1, 2, 3, 3, 5, 6, 7, 8].map(|offset| segment + offset);
    let expected = (0..timestamps.len())
        .map(|index| format!("needle {index}"))
        .collect::<Vec<_>>();
    for (timestamp, line) in timestamps.iter().zip(&expected) {
        write_line(&db, &namespace, "api", *timestamp, line).await;
    }

    // Eight level-0 objects fold into one level-3 object within the flushes.
    assert_eq!(
        count_records(&db, &namespace, seg(segment), RecordType::Run).await,
        1
    );
    let end = segment + 100;
    assert_eq!(lines(&db, &namespace, segment, end).await, expected);
    assert_eq!(
        match_lines(&db, &namespace, segment, end, 1).await.unwrap(),
        expected
    );
    // Replaced objects stay readable until a later flush deletes them.
    assert!(count_records(&db, &namespace, seg(segment), RecordType::ObjectTombstone).await > 0);

    write_line(&db, &namespace, "worker", segment + 50, "other stream").await;
    assert_eq!(
        count_records(&db, &namespace, seg(segment), RecordType::ObjectTombstone).await,
        0
    );
    // The merged object and the worker's object; replaced blocks are gone,
    // leaving a meta and a lines value per remaining block.
    assert_eq!(
        count_records(&db, &namespace, seg(segment), RecordType::ObjectDirectory).await,
        2
    );
    assert_eq!(
        count_records(&db, &namespace, seg(segment), RecordType::ObjectBlock).await,
        6
    );
    assert_eq!(lines(&db, &namespace, segment, end).await, expected);
    db.close().await.unwrap();
}

#[tokio::test]
async fn flushes_do_not_wait_for_merges() {
    use crate::codec::RecordType;

    let db = LogDb::open(compacting_config()).await.unwrap();
    let namespace = Namespace::new("unblocked").unwrap();
    let segment = current_segment().start_ns;
    // Every merge waits for the whole merge budget, which this holds.
    let held = db.memory.merge(u64::MAX).await.unwrap();
    for offset in 1..=8 {
        tokio::time::timeout(
            Duration::from_secs(10),
            db.write(
                &namespace,
                vec![LogBatch::new(
                    labels("api", "prod"),
                    vec![LogEntry::new(segment + offset, "needle")],
                )],
            ),
        )
        .await
        .expect("a flush waited for a merge")
        .unwrap();
    }
    assert_eq!(
        count_records(&db, &namespace, seg(segment), RecordType::Run).await,
        8
    );

    // Eight level-0 objects fold into one once merges can run.
    drop(held);
    db.compacted().await;
    assert_eq!(
        count_records(&db, &namespace, seg(segment), RecordType::Run).await,
        1
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn settled_segments_merge_below_fan_in() {
    use crate::codec::RecordType;

    let mut config = compacting_config();
    config.compaction.fan_in = 4;
    config.compaction.min_age = Duration::from_secs(3600);
    config.compaction.finalize_after = Duration::ZERO;
    let db = LogDb::open(config).await.unwrap();
    let namespace = Namespace::new("settled").unwrap();
    let expected = (1..=6)
        .map(|index| format!("needle {index}"))
        .collect::<Vec<_>>();
    for (timestamp, line) in (1..).zip(&expected) {
        write_line(&db, &namespace, "api", timestamp, line).await;
    }

    let runs = count_records(&db, &namespace, seg(0), RecordType::Run).await;
    assert!(runs <= 3, "six late writes left {runs} runs");
    assert_eq!(lines(&db, &namespace, 0, 10).await, expected);
    assert_eq!(
        match_lines(&db, &namespace, 0, 10, 3).await.unwrap(),
        expected
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn open_segments_merge_runs_the_page_limits_cut_short() {
    use crate::codec::RecordType;

    let mut config = compacting_config();
    config.compaction.fan_in = 8;
    let db = LogDb::open(config).await.unwrap();
    let namespace = Namespace::new("cut-short").unwrap();
    let segment = current_segment().start_ns;
    // Twenty-row objects are small, but only three fit within `max_rows`.
    let expected = (0..80)
        .map(|index| format!("needle {index}"))
        .collect::<Vec<_>>();
    for (batch, lines) in (0..).zip(expected.chunks(20)) {
        let entries = (0..)
            .zip(lines)
            .map(|(offset, line)| LogEntry::new(segment + batch * 20 + offset, line))
            .collect();
        db.write(
            &namespace,
            vec![LogBatch::new(labels("api", "prod"), entries)],
        )
        .await
        .unwrap();
        db.compacted().await;
    }

    // The first three merge once the fourth cannot join them.
    assert_eq!(
        count_records(&db, &namespace, seg(segment), RecordType::Run).await,
        2
    );
    let end = segment + 100;
    assert_eq!(lines(&db, &namespace, segment, end).await, expected);
    db.close().await.unwrap();
}

#[tokio::test]
async fn a_backlog_of_small_objects_merges_in_one_level() {
    use crate::codec::RecordType;

    let mut config = compacting_config();
    config.compaction.fan_in = 2;
    config.compaction.min_age = Duration::from_millis(200);
    config.compaction.max_object_bytes = 1 << 20;
    config.compaction.max_object_rows = 256;
    let db = LogDb::open(config).await.unwrap();
    let namespace = Namespace::new("backlog").unwrap();
    let segment = current_segment().start_ns;
    let expected = (0..13)
        .map(|index| format!("needle {index}"))
        .collect::<Vec<_>>();
    for (offset, line) in (0..).zip(&expected[..12]) {
        write_line(&db, &namespace, "api", segment + offset, line).await;
    }
    tokio::time::sleep(Duration::from_millis(900)).await;
    write_line(&db, &namespace, "api", segment + 12, &expected[12]).await;

    // Twelve one-row objects that waited out the patience merge once, not
    // in pairs then pairs of pairs; the young thirteenth waits.
    let mut levels = Vec::new();
    let mut runs = db
        .storage
        .scan_prefix_iter(
            crate::codec::record_type_prefix(&namespace, seg(segment), RecordType::Run),
            BytesRange::unbounded(),
            None,
        )
        .await
        .unwrap();
    while let Some(record) = runs.next().await.unwrap() {
        let run = decode_run(&record.value).unwrap();
        levels.push((run.level, run.rows));
    }
    levels.sort_unstable();
    assert_eq!(levels, vec![(0, 1), (1, 12)]);
    assert_eq!(
        lines(&db, &namespace, segment, segment + 100).await,
        expected
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn merges_grow_past_the_page_limits_flushes_cut_at() {
    use crate::codec::RecordType;

    let mut config = compacting_config();
    config.compaction.fan_in = 4;
    config.compaction.max_object_bytes = 1 << 20;
    config.compaction.max_object_rows = 256;
    let db = LogDb::open(config).await.unwrap();
    let namespace = Namespace::new("past-page").unwrap();
    let segment = current_segment().start_ns;
    // Each flush cuts a twenty-row page; four merge into one eighty-row run,
    // past the page's sixty-four row limit.
    let expected = (0..80)
        .map(|index| format!("needle {index}"))
        .collect::<Vec<_>>();
    for (batch, lines) in (0..).zip(expected.chunks(20)) {
        let entries = (0..)
            .zip(lines)
            .map(|(offset, line)| LogEntry::new(segment + batch * 20 + offset, line))
            .collect();
        db.write(
            &namespace,
            vec![LogBatch::new(labels("api", "prod"), entries)],
        )
        .await
        .unwrap();
        db.compacted().await;
    }

    assert_eq!(
        count_records(&db, &namespace, seg(segment), RecordType::Run).await,
        1
    );
    let end = segment + 100;
    assert_eq!(lines(&db, &namespace, segment, end).await, expected);
    assert_eq!(
        match_lines(&db, &namespace, segment, end, 1).await.unwrap(),
        expected
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn reopened_writers_rebuild_the_index_and_pending_deletes() {
    use crate::codec::RecordType;

    let directory = tempfile::tempdir().unwrap();
    let config = Config {
        storage: local_storage(&directory, "compaction-reopen"),
        ..compacting_config()
    };
    let namespace = Namespace::new("reopen").unwrap();
    let segment = current_segment().start_ns;
    let expected = (1..=4)
        .map(|index| format!("needle {index}"))
        .collect::<Vec<_>>();

    let db = LogDb::open(config.clone()).await.unwrap();
    for (offset, line) in (1..).zip(&expected[..2]) {
        write_line(&db, &namespace, "api", segment + offset, line).await;
    }
    assert_eq!(
        count_records(&db, &namespace, seg(segment), RecordType::ObjectTombstone).await,
        2
    );
    db.close().await.unwrap();

    let db = LogDb::open(config).await.unwrap();
    write_line(&db, &namespace, "api", segment + 3, &expected[2]).await;
    // Recovery re-queued the tombstones, and the merged object is tracked.
    assert_eq!(
        count_records(&db, &namespace, seg(segment), RecordType::ObjectTombstone).await,
        0
    );
    write_line(&db, &namespace, "api", segment + 4, &expected[3]).await;
    assert_eq!(
        count_records(&db, &namespace, seg(segment), RecordType::Run).await,
        1
    );
    let end = segment + 100;
    assert_eq!(lines(&db, &namespace, segment, end).await, expected);
    assert_eq!(
        match_lines(&db, &namespace, segment, end, 1).await.unwrap(),
        expected
    );
    db.close().await.unwrap();
}

/// Counts gets and prefix scans whose key or prefix falls under each watched
/// prefix.
struct CountingStorage {
    inner: Arc<dyn StorageRead>,
    watched: Vec<Bytes>,
    gets: Vec<std::sync::atomic::AtomicUsize>,
    scans: Vec<std::sync::atomic::AtomicUsize>,
}

impl CountingStorage {
    fn record(&self, counts: &[std::sync::atomic::AtomicUsize], key: &[u8]) {
        for (prefix, count) in self.watched.iter().zip(counts) {
            if key.starts_with(prefix) {
                count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }

    fn take(&self) -> Vec<(usize, usize)> {
        use std::sync::atomic::Ordering::Relaxed;
        self.gets
            .iter()
            .zip(&self.scans)
            .map(|(gets, scans)| (gets.swap(0, Relaxed), scans.swap(0, Relaxed)))
            .collect()
    }
}

#[async_trait::async_trait]
impl StorageRead for CountingStorage {
    async fn get(
        &self,
        key: Bytes,
    ) -> common::storage::StorageResult<Option<common::storage::Record>> {
        self.record(&self.gets, &key);
        self.inner.get(key).await
    }

    async fn scan_iter(
        &self,
        range: BytesRange,
    ) -> common::storage::StorageResult<Box<dyn common::storage::StorageIterator + Send + 'static>>
    {
        // How `UnfilteredReads` issues gets and prefix scans.
        if let std::ops::Bound::Included(start) = &range.start {
            let one_key = matches!(
                &range.end,
                std::ops::Bound::Excluded(end) if end[..] == [&start[..], &[0]].concat()[..]
            );
            self.record(if one_key { &self.gets } else { &self.scans }, start);
        }
        self.inner.scan_iter(range).await
    }

    async fn scan_prefix_iter(
        &self,
        prefix: Bytes,
        subrange: BytesRange,
        filter_context: Option<slatedb::FilterContext>,
    ) -> common::storage::StorageResult<Box<dyn common::storage::StorageIterator + Send + 'static>>
    {
        self.record(&self.scans, &prefix);
        self.inner
            .scan_prefix_iter(prefix, subrange, filter_context)
            .await
    }
}

fn count_reads(db: &mut LogDb, watched: Vec<Bytes>) -> Arc<CountingStorage> {
    let counting = Arc::new(CountingStorage {
        inner: Arc::clone(&db.storage),
        gets: watched.iter().map(|_| Default::default()).collect(),
        scans: watched.iter().map(|_| Default::default()).collect(),
        watched,
    });
    db.storage = counting.clone();
    counting
}

/// Forty streams in one segment, alternating environments, so `prod`
/// selects every other stream ID.
async fn write_forty_streams(db: &LogDb, namespace: &Namespace) {
    let batches = (0..40)
        .map(|index| {
            let environment = if index % 2 == 0 { "prod" } else { "staging" };
            LogBatch::new(
                labels(&format!("s{index:02}"), environment),
                vec![
                    LogEntry::new(1_000 + index, format!("line {index}")),
                    LogEntry::new(2_000 + index, format!("again {index}")),
                ],
            )
        })
        .collect();
    db.write(namespace, batches).await.unwrap();
}

#[tokio::test]
async fn warming_plans_filters_only_for_readers_that_consult_them() {
    use common::storage::slate::warm::{WarmBudget, WarmLedger, WarmPlan, warm_planned};

    async fn planned(db: &LogDb, namespace: &Namespace) -> (usize, u64) {
        let mut plan = WarmPlan::default();
        let window = common::WarmWindow {
            metadata: None,
            payloads: None,
        };
        db.plan_warm(std::slice::from_ref(namespace), window, &mut plan);
        let cancel = tokio_util::sync::CancellationToken::new();
        cancel.cancel();
        let report = warm_planned(
            "logs",
            plan,
            WarmBudget::UNBOUNDED,
            false,
            1,
            &cancel,
            &WarmLedger::new(true),
        )
        .await;
        (report.planned_ssts, report.planned_bytes)
    }

    let namespace = Namespace::new("tenant").unwrap();
    let mut db = LogDb::open(test_config()).await.unwrap();
    // Enough keys that the SST has filters at all.
    let batches = (0..1_500)
        .map(|index| {
            LogBatch::new(
                labels(&format!("s{index}"), "prod"),
                vec![LogEntry::new(index, format!("line {index}"))],
            )
        })
        .collect();
    db.write(&namespace, batches).await.unwrap();
    db.flush().await.unwrap();
    db.flush_memtable().await.unwrap();
    assert!(db.tuning.unfiltered_reads);
    let (ssts, indexes) = planned(&db, &namespace).await;
    db.tuning.unfiltered_reads = false;
    let (filtered_ssts, metadata) = planned(&db, &namespace).await;
    assert!(ssts > 0);
    assert_eq!(ssts, filtered_ssts);
    assert!(indexes < metadata, "{indexes} >= {metadata}");
}

#[tokio::test]
async fn unfiltered_reads_match_filtered_reads() {
    unfiltered_reads_match_filtered_reads_with(false).await;
}

/// With a metadata cache, the writer's flushes leave their filters cached,
/// so reads of the flushed segment use them.
#[tokio::test]
async fn unfiltered_reads_with_cached_filters_match_filtered_reads() {
    unfiltered_reads_match_filtered_reads_with(true).await;
}

async fn unfiltered_reads_match_filtered_reads_with(meta_cache: bool) {
    async fn collect(
        records: common::storage::StorageResult<
            Box<dyn common::storage::StorageIterator + Send + 'static>,
        >,
    ) -> Vec<(Bytes, Bytes)> {
        let mut records = records.unwrap();
        let mut collected = Vec::new();
        while let Some(record) = records.next().await.unwrap() {
            collected.push((record.key, record.value));
        }
        collected
    }

    let namespace = Namespace::new("tenant").unwrap();
    let mut config = test_config();
    if meta_cache && let StorageConfig::SlateDb(storage) = &mut config.storage {
        storage.meta_cache = Some(BlockCacheConfig::FoyerMemory(FoyerMemoryCacheConfig {
            capacity: 64 << 20,
            shards: Some(1),
        }));
    }
    let db = LogDb::open(config).await.unwrap();
    // Postings and counters merged across two SSTs and the memtable.
    write_forty_streams(&db, &namespace).await;
    db.flush().await.unwrap();
    db.flush_memtable().await.unwrap();
    let more = |offset: i64| {
        (0..6)
            .map(|index| {
                LogBatch::new(
                    labels(&format!("t{index}"), "prod"),
                    vec![LogEntry::new(offset + index, format!("more {index}"))],
                )
            })
            .collect()
    };
    db.write(&namespace, more(3_000)).await.unwrap();
    db.flush().await.unwrap();
    db.flush_memtable().await.unwrap();
    db.write(&namespace, more(25_000)).await.unwrap();

    use common::storage::ReadHints;
    let filtered = Arc::clone(&db.storage);
    let unfiltered = UnfilteredReads::new(Arc::clone(&filtered), true);
    let keys = collect(filtered.scan_iter(BytesRange::unbounded()).await)
        .await
        .into_iter()
        .map(|(key, _)| key)
        .collect::<Vec<_>>();
    assert!(keys.len() > 100, "{} keys", keys.len());
    let cached = keys
        .iter()
        .filter(|key| unfiltered.filters_cached(key))
        .count();
    if meta_cache {
        assert!(cached > 0, "no key's filters are cached");
    } else {
        assert_eq!(cached, 0);
    }
    let absent = |key: &Bytes| {
        let mut longer = key.to_vec();
        longer.push(0);
        [Bytes::from(longer), key.slice(..key.len() - 1)]
    };
    for key in keys.iter().cloned().chain(keys.iter().flat_map(absent)) {
        let expected = filtered.get(key.clone()).await.unwrap();
        for found in [
            unfiltered.get(key.clone()).await.unwrap(),
            unfiltered
                .get_with(key.clone(), ReadHints::default())
                .await
                .unwrap(),
            unfiltered
                .get_with(key.clone(), ReadHints::UNCACHED)
                .await
                .unwrap(),
        ] {
            assert_eq!(
                found.map(|record| (record.key, record.value)),
                expected.clone().map(|record| (record.key, record.value)),
                "{key:?}"
            );
        }
    }
    let prefixes = keys
        .iter()
        .flat_map(|key| [4, 12, 20, key.len()].map(|len| key.slice(..len.min(key.len()))))
        .collect::<BTreeSet<_>>();
    let subranges = [
        BytesRange::unbounded(),
        BytesRange::new(
            std::ops::Bound::Included(Bytes::from_static(&[0, 0, 0, 5])),
            std::ops::Bound::Excluded(Bytes::from_static(&[0, 0, 0, 9])),
        ),
        BytesRange::new(
            std::ops::Bound::Excluded(Bytes::from_static(&[1])),
            std::ops::Bound::Unbounded,
        ),
    ];
    for prefix in prefixes {
        for subrange in &subranges {
            let expected = collect(
                filtered
                    .scan_prefix_iter(prefix.clone(), subrange.clone(), None)
                    .await,
            )
            .await;
            assert_eq!(
                collect(
                    unfiltered
                        .scan_prefix_iter(prefix.clone(), subrange.clone(), None)
                        .await
                )
                .await,
                expected,
                "{prefix:?} {subrange:?}"
            );
            assert_eq!(
                collect(
                    unfiltered
                        .scan_prefix_iter_with(
                            prefix.clone(),
                            subrange.clone(),
                            None,
                            ReadHints::default()
                        )
                        .await
                )
                .await,
                expected,
                "{prefix:?} {subrange:?}"
            );
        }
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn span_scans_skip_wide_gaps_between_dense_groups() {
    let db = LogDb::open(test_config()).await.unwrap();
    let groups: Vec<StreamId> = (0..8).chain(1_000..1_008).chain(5_000..5_008).collect();
    let spans = db
        .span_scans(&groups)
        .unwrap()
        .into_iter()
        .map(|span| (span.start, span.end))
        .collect::<Vec<_>>();
    let bounds = |first: StreamId, last: StreamId| {
        (
            std::ops::Bound::Included(Bytes::copy_from_slice(&first.to_be_bytes())),
            std::ops::Bound::Excluded(Bytes::copy_from_slice(&(last + 1).to_be_bytes())),
        )
    };
    assert_eq!(
        spans,
        vec![bounds(0, 7), bounds(1_000, 1_007), bounds(5_000, 5_007)]
    );
    // Six groups read as four spans, joined across the narrowest gaps.
    let many: Vec<StreamId> = [0, 100, 1_000, 1_050, 3_000, 9_000]
        .into_iter()
        .flat_map(|start| start..start + 8)
        .collect();
    let joined = db
        .span_scans(&many)
        .unwrap()
        .into_iter()
        .map(|span| (span.start, span.end))
        .collect::<Vec<_>>();
    assert_eq!(
        joined,
        vec![
            bounds(0, 107),
            bounds(1_000, 1_057),
            bounds(3_000, 3_007),
            bounds(9_000, 9_007),
        ]
    );
    let scattered: Vec<StreamId> = (0..16).map(|index| index * 100).collect();
    assert!(db.span_scans(&scattered).is_none());
    db.close().await.unwrap();
}

/// [`test_config`] and, apart from it, with each environment's streams
/// given IDs from reserved blocks.
fn id_block_configs() -> [Config; 2] {
    [
        test_config(),
        Config {
            stream_locality_labels: vec!["environment".to_owned()],
            stream_id_block_size: 64,
            ..test_config()
        },
    ]
}

#[tokio::test]
async fn span_scans_and_point_reads_select_the_same_rows() {
    let mut by_config = Vec::new();
    for config in id_block_configs() {
        by_config.push(span_and_point_rows(config).await);
    }
    assert_eq!(by_config[0], by_config[1]);
}

/// Rows each selector reads from forty streams, by span scans and point
/// reads alike.
async fn span_and_point_rows(config: Config) -> Vec<Vec<(i64, String, Arc<Labels>)>> {
    let mut db = LogDb::open(config).await.unwrap();
    let namespace = Namespace::default();
    write_forty_streams(&db, &namespace).await;
    // Streams first seen in a later flush.
    db.flush_memtable().await.unwrap();
    db.write(
        &namespace,
        vec![
            LogBatch::new(labels("s40", "staging"), vec![LogEntry::new(1_040, "l")]),
            LogBatch::new(labels("s41", "prod"), vec![LogEntry::new(1_041, "l")]),
        ],
    )
    .await
    .unwrap();
    let selectors = [
        vec![],
        vec![Label::new("environment", "prod")],
        vec![Label::new("environment", "staging")],
        vec![Label::new("service", "s07")],
        vec![
            Label::new("service", "s08"),
            Label::new("environment", "prod"),
        ],
        vec![
            Label::new("service", "s08"),
            Label::new("environment", "staging"),
        ],
    ];
    let mut selected = Vec::new();
    for matchers in &selectors {
        let mut by_path = Vec::new();
        for min_streams in [usize::MAX, 1] {
            db.span_scan_min_streams = min_streams;
            let rows = db.read(&namespace, 0, 5_000, matchers).await.unwrap();
            by_path.push(
                rows.into_iter()
                    .map(|row| (row.entry.timestamp_ns, row.entry.line, row.labels))
                    .collect::<Vec<_>>(),
            );
        }
        assert!(!by_path[0].is_empty() || matchers.len() == 2);
        assert_eq!(by_path[0], by_path[1], "{matchers:?}");
        selected.push(by_path.swap_remove(0));
    }
    db.close().await.unwrap();
    selected
}

/// A stream added inside its environment's reserved ID block still moves
/// the segment's stream counter, so discovery cached before it sees it.
#[tokio::test]
async fn discovery_sees_streams_added_inside_a_reserved_block() {
    let [_, config] = id_block_configs();
    let db = LogDb::open(config).await.unwrap();
    let namespace = Namespace::default();
    write_forty_streams(&db, &namespace).await;
    db.flush_memtable().await.unwrap();
    let selector = [r#"{environment="prod"}"#.to_owned()];
    // Within one segment, then within its rollup period.
    for end in [9_000_000_000, 19_000_000_000] {
        assert_eq!(
            db.series(&namespace, &selector, 0, end)
                .await
                .unwrap()
                .len(),
            20
        );
        let services = db
            .label_values(&namespace, "service", 0, end)
            .await
            .unwrap();
        assert_eq!(services.len(), 40);
    }
    let version = |partition| db.partition_version(&namespace, partition);
    let before = version(Partition::Segment(seg(0))).await.unwrap();
    let ids = db
        .stream_ids(&namespace, seg(0), &[Label::new("environment", "prod")])
        .await
        .unwrap();
    assert_eq!(ids, (0..20).collect::<Vec<_>>());

    db.write(
        &namespace,
        vec![LogBatch::new(
            labels("s40", "prod"),
            vec![LogEntry::new(1_040, "line 40")],
        )],
    )
    .await
    .unwrap();
    db.flush_memtable().await.unwrap();
    let ids = db
        .stream_ids(&namespace, seg(0), &[Label::new("environment", "prod")])
        .await
        .unwrap();
    assert_eq!(ids, (0..21).collect::<Vec<_>>());
    assert_ne!(version(Partition::Segment(seg(0))).await.unwrap(), before);
    for end in [9_000_000_000, 19_000_000_000] {
        let series = db.series(&namespace, &selector, 0, end).await.unwrap();
        assert_eq!(series.len(), 21, "{end}");
        assert!(series.contains(&labels("s40", "prod")));
        let services = db
            .label_values(&namespace, "service", 0, end)
            .await
            .unwrap();
        assert!(services.contains(&"s40".to_owned()), "{end}");
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn many_selected_streams_cost_two_scans_per_segment() {
    let mut db = LogDb::open(test_config()).await.unwrap();
    let namespace = Namespace::default();
    write_forty_streams(&db, &namespace).await;
    let counting = count_reads(
        &mut db,
        vec![
            forward_prefix(&namespace, seg(0)),
            segment_run_prefix(&namespace, seg(0)),
        ],
    );
    let prod = [Label::new("environment", "prod")];

    let rows = db.read(&namespace, 0, 5_000, &prod).await.unwrap();
    assert_eq!(rows.len(), 40);
    // (forward gets, forward scans), (run gets, run scans)
    assert_eq!(counting.take(), vec![(0, 1), (0, 1)]);
    let rows = db.read(&namespace, 0, 5_000, &[]).await.unwrap();
    assert_eq!(rows.len(), 80);
    assert_eq!(counting.take(), vec![(0, 1), (0, 1)]);
    // Selected streams are cached until the segment gains one.
    let rows = db.read(&namespace, 0, 5_000, &prod).await.unwrap();
    assert_eq!(rows.len(), 40);
    assert_eq!(counting.take(), vec![(0, 0), (0, 1)]);

    db.span_scan_min_streams = usize::MAX;
    db.caches.streams.invalidate_all();
    let rows = db.read(&namespace, 0, 5_000, &prod).await.unwrap();
    assert_eq!(rows.len(), 40);
    assert_eq!(counting.take(), vec![(20, 0), (0, 20)]);

    db.write(
        &namespace,
        vec![LogBatch::new(
            labels("s40", "prod"),
            vec![LogEntry::new(1_040, "line 40")],
        )],
    )
    .await
    .unwrap();
    let rows = db.read(&namespace, 0, 5_000, &prod).await.unwrap();
    assert_eq!(rows.len(), 41);
    db.close().await.unwrap();
}

/// Every [`ReadTuning`] listing alternative.
fn read_tunings() -> Vec<ReadTuning> {
    [false, true]
        .into_iter()
        .flat_map(|postings_validate| {
            [false, true].into_iter().flat_map(move |overlap_runs| {
                [false, true].map(|unfiltered_reads| ReadTuning {
                    postings_validate,
                    overlap_runs,
                    unfiltered_reads,
                    ..ReadTuning::default()
                })
            })
        })
        .collect()
}

/// A watched prefix, with where to say it was reached and wait to resume.
type Pause = (
    Bytes,
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

/// Holds the first read under a watched prefix, once armed, until released.
struct PausingStorage {
    inner: Arc<dyn StorageRead>,
    armed: std::sync::Mutex<Option<Pause>>,
}

impl PausingStorage {
    fn wrap(db: &mut LogDb) -> Arc<Self> {
        let pausing = Arc::new(Self {
            inner: Arc::clone(&db.storage),
            armed: std::sync::Mutex::new(None),
        });
        db.storage = pausing.clone();
        pausing
    }

    /// Pauses the next read under `prefix`: the first receiver fires once
    /// it is reached, and it proceeds once the sender is sent to.
    fn arm(
        &self,
        prefix: Bytes,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (reached, paused) = tokio::sync::oneshot::channel();
        let (resume, resumed) = tokio::sync::oneshot::channel();
        *self.armed.lock().unwrap() = Some((prefix, reached, resumed));
        (paused, resume)
    }

    async fn pause(&self, key: &[u8]) {
        let taken = {
            let mut armed = self.armed.lock().unwrap();
            match &*armed {
                Some((prefix, _, _)) if key.starts_with(prefix) => armed.take(),
                _ => None,
            }
        };
        if let Some((_, reached, resumed)) = taken {
            reached.send(()).unwrap();
            resumed.await.unwrap();
        }
    }

    /// Drops an armed pause no read reached, failing its receiver.
    fn disarm(&self) {
        self.armed.lock().unwrap().take();
    }
}

#[async_trait::async_trait]
impl StorageRead for PausingStorage {
    async fn get(
        &self,
        key: Bytes,
    ) -> common::storage::StorageResult<Option<common::storage::Record>> {
        self.pause(&key).await;
        self.inner.get(key).await
    }

    async fn scan_iter(
        &self,
        range: BytesRange,
    ) -> common::storage::StorageResult<Box<dyn common::storage::StorageIterator + Send + 'static>>
    {
        if let std::ops::Bound::Included(start) = &range.start {
            self.pause(start).await;
        }
        self.inner.scan_iter(range).await
    }

    async fn scan_prefix_iter(
        &self,
        prefix: Bytes,
        subrange: BytesRange,
        filter_context: Option<slatedb::FilterContext>,
    ) -> common::storage::StorageResult<Box<dyn common::storage::StorageIterator + Send + 'static>>
    {
        self.pause(&prefix).await;
        self.inner
            .scan_prefix_iter(prefix, subrange, filter_context)
            .await
    }
}

/// A stream written while a listing reads its segment, before or after
/// the stream counter or the postings it is selected by, is read by the
/// next query: the cached listing is never current for the segment with it,
/// also when the stream takes an ID its environment reserved.
#[tokio::test]
async fn streams_written_during_a_listing_are_read_next() {
    let prod = Label::new("environment", "prod");
    let namespace = Namespace::default();
    let watched = [
        next_stream_id_key(&namespace, seg(0)),
        posting_key(&namespace, seg(0), &prod),
        segment_run_prefix(&namespace, seg(0)),
        forward_prefix(&namespace, seg(0)),
    ];
    for (tuning, config) in read_tunings()
        .into_iter()
        .flat_map(|tuning| id_block_configs().map(|config| (tuning, config)))
    {
        for (index, prefix) in watched.iter().enumerate() {
            for min_streams in [usize::MAX, 1] {
                let mut db = LogDb::open(config.clone()).await.unwrap();
                db.tuning = tuning;
                db.span_scan_min_streams = min_streams;
                write_forty_streams(&db, &namespace).await;
                let pausing = PausingStorage::wrap(&mut db);
                let (paused, resume) = pausing.arm(prefix.clone());
                let (listed, ()) = tokio::join!(
                    async {
                        let listed = db
                            .read(&namespace, 0, 5_000, std::slice::from_ref(&prod))
                            .await;
                        pausing.disarm();
                        listed
                    },
                    async {
                        // Unreached by listings that skip the read.
                        let _ = paused.await;
                        db.write(
                            &namespace,
                            vec![LogBatch::new(
                                labels("s40", "prod"),
                                vec![LogEntry::new(1_040, "line 40")],
                            )],
                        )
                        .await
                        .unwrap();
                        let _ = resume.send(());
                    }
                );
                let listed = listed.unwrap().len();
                assert!(
                    listed == 40 || listed == 41,
                    "{tuning:?} {index} {min_streams}: {listed}"
                );
                for _ in 0..2 {
                    let rows = db
                        .read(&namespace, 0, 5_000, std::slice::from_ref(&prod))
                        .await
                        .unwrap();
                    assert_eq!(rows.len(), 41, "{tuning:?} {index} {min_streams}");
                }
                db.close().await.unwrap();
            }
        }
    }
}

/// Matchers postings can't resolve select streams by their labels before
/// any of their runs are read, whether or not the runs of streams the exact
/// labels alone select are read alongside their labels.
#[tokio::test]
async fn label_matchers_prune_streams_before_their_runs_are_read() {
    use crate::query::{QueryOptions, QueryRequest};

    let namespace = Namespace::default();
    let cases = [
        (r#"{environment="prod"}"#, 20, 40),
        (r#"{environment="prod", service=~"s0[0-4]"}"#, 3, 6),
        (r#"{environment="prod", service!="s00"}"#, 19, 38),
        (r#"{environment="prod", service=""}"#, 0, 0),
    ];
    for tuning in read_tunings() {
        let mut db = LogDb::open(test_config()).await.unwrap();
        db.tuning = tuning;
        db.span_scan_min_streams = usize::MAX;
        write_forty_streams(&db, &namespace).await;
        let counting = count_reads(&mut db, vec![segment_run_prefix(&namespace, seg(0))]);
        for (query, streams, rows) in cases {
            // Listed afresh, then from the cache.
            db.caches.streams.invalidate_all();
            for _ in 0..2 {
                let result = db
                    .query(
                        &namespace,
                        &QueryRequest::range(query, 0, 5_000, 1),
                        QueryOptions::default(),
                    )
                    .await
                    .unwrap();
                let crate::QueryResult::Streams(found) = result else {
                    panic!("{query}: not streams");
                };
                assert_eq!(
                    found
                        .iter()
                        .map(|stream| stream.entries.len())
                        .sum::<usize>(),
                    rows,
                    "{tuning:?} {query}"
                );
                assert_eq!(counting.take(), vec![(0, streams)], "{tuning:?} {query}");
            }
        }
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn streams_flushed_together_are_read_with_one_object_scan() {
    use crate::codec::{RecordType, record_type_prefix};

    let mut config = test_config();
    config.page = PageConfig {
        target_size_bytes: 1 << 20,
        max_rows: 1_024,
        rows_per_block: 1,
    };
    let mut db = LogDb::open(config).await.unwrap();
    let namespace = Namespace::default();
    write_forty_streams(&db, &namespace).await;
    assert_eq!(
        count_records(&db, &namespace, seg(0), RecordType::ObjectDirectory).await,
        1
    );
    let counting = count_reads(
        &mut db,
        vec![record_type_prefix(
            &namespace,
            seg(0),
            RecordType::ObjectBlock,
        )],
    );
    let ascending = |rows: &[LogRow]| {
        rows.windows(2)
            .all(|pair| pair[0].entry.timestamp_ns <= pair[1].entry.timestamp_ns)
    };

    let rows = db.read(&namespace, 0, 5_000, &[]).await.unwrap();
    assert_eq!(rows.len(), 80);
    assert!(ascending(&rows));
    // One scan each of the meta and lines groups.
    assert_eq!(counting.take(), vec![(0, 2)]);
    // Half the streams: runs separated by few unselected blocks share a scan.
    let prod = [Label::new("environment", "prod")];
    let rows = db.read(&namespace, 0, 5_000, &prod).await.unwrap();
    assert_eq!(rows.len(), 40);
    assert!(ascending(&rows));
    let [(gets, scans)] = counting.take()[..] else {
        unreachable!()
    };
    assert_eq!(gets, 0);
    assert!(scans < 10, "20 streams took {scans} scans");
    let one = [Label::new("service", "s07")];
    let rows = db.read(&namespace, 1_500, 5_000, &one).await.unwrap();
    assert_eq!(
        rows.into_iter()
            .map(|row| row.entry.line)
            .collect::<Vec<_>>(),
        ["again 7"]
    );
    assert_eq!(counting.take(), vec![(0, 2)]);
    db.close().await.unwrap();
}

#[tokio::test]
async fn cached_blocks_answer_repeat_reads_and_gain_lines_when_needed() {
    use crate::codec::{RecordType, record_type_prefix};

    let mut config = test_config();
    config.block_cache_capacity_bytes = crate::DEFAULT_BLOCK_CACHE_CAPACITY_BYTES;
    config.page = PageConfig {
        target_size_bytes: 1 << 20,
        max_rows: 1_024,
        rows_per_block: 4,
    };
    let mut db = LogDb::open(config).await.unwrap();
    let namespace = Namespace::default();
    let second = 1_000_000_000;
    db.write(
        &namespace,
        vec![LogBatch::new(
            labels("api", "prod"),
            (1..=3)
                .map(|index| LogEntry::new(index * second, format!("line {index}")))
                .collect(),
        )],
    )
    .await
    .unwrap();
    let counting = count_reads(
        &mut db,
        vec![record_type_prefix(
            &namespace,
            seg(0),
            RecordType::ObjectBlock,
        )],
    );
    // The window splits the block, so it is decoded from its meta value.
    let count = async |db: &LogDb| {
        let request =
            crate::QueryRequest::instant(r#"count_over_time({service="api"}[1s])"#, 2 * second + 1);
        format!(
            "{:?}",
            db.query(&namespace, &request, crate::QueryOptions::default())
                .await
                .unwrap()
        )
    };
    let lines = async |db: &LogDb| {
        db.read(&namespace, 0, 4 * second, &[])
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.entry.line)
            .collect::<Vec<_>>()
    };

    let counted = count(&db).await;
    assert_eq!(counting.take(), vec![(1, 0)]);
    assert_eq!(count(&db).await, counted);
    assert_eq!(counting.take(), vec![(0, 0)]);
    // A block cached without lines is read again with them.
    assert_eq!(lines(&db).await, ["line 1", "line 2", "line 3"]);
    assert_eq!(counting.take(), vec![(2, 0)]);
    assert_eq!(lines(&db).await, ["line 1", "line 2", "line 3"]);
    assert_eq!(count(&db).await, counted);
    assert_eq!(counting.take(), vec![(0, 0)]);
    db.close().await.unwrap();
}

#[tokio::test]
async fn cross_stream_merges_keep_write_order_for_out_of_order_rows() {
    use crate::codec::RecordType;

    let db = LogDb::open(compacting_config()).await.unwrap();
    let namespace = Namespace::new("cross-stream").unwrap();
    let segment = current_segment().start_ns;
    // Rows arrive out of order across flushes, two at one timestamp.
    let offsets = [8, 3, 5, 5];
    for (index, offset) in offsets.iter().enumerate() {
        db.write(
            &namespace,
            vec![
                LogBatch::new(
                    labels("api", "prod"),
                    vec![LogEntry::new(
                        segment + offset,
                        format!("needle api {index}"),
                    )],
                ),
                LogBatch::new(
                    labels("worker", "prod"),
                    vec![LogEntry::new(
                        segment + offset,
                        format!("needle worker {index}"),
                    )],
                ),
            ],
        )
        .await
        .unwrap();
        db.compacted().await;
    }
    // Four two-stream objects fold into one holding a run per stream.
    assert_eq!(
        count_records(&db, &namespace, seg(segment), RecordType::Run).await,
        2
    );
    let expected = [
        "needle api 1",
        "needle api 2",
        "needle api 3",
        "needle api 0",
    ];
    let end = segment + 100;
    assert_eq!(lines(&db, &namespace, segment, end).await, expected);
    assert_eq!(
        match_lines(&db, &namespace, segment, end, 1).await.unwrap(),
        expected
    );
    // Reverse scans hand over ascending chunks, latest chunk first.
    let mut chunks = Vec::new();
    db.read_segments(
        &namespace,
        (segment, end),
        &StreamFilter::exact(vec![Label::new("service", "api")]),
        &PageBudget::new(usize::MAX),
        true,
        |rows| {
            chunks.push(
                rows.into_iter()
                    .map(|row| row.entry.line)
                    .collect::<Vec<_>>(),
            );
            Ok(ControlFlow::Continue(()))
        },
    )
    .await
    .unwrap();
    assert_eq!(
        chunks.into_iter().rev().flatten().collect::<Vec<_>>(),
        expected
    );
    db.close().await.unwrap();
}

/// Read segment by segment, a satisfied read selects at most one segment
/// ahead; pipelined, at most `segment_lookahead + 1`.
#[tokio::test]
async fn a_satisfied_read_selects_a_bounded_number_of_segments_ahead() {
    for lookahead in [0, 1, 2] {
        let mut db = LogDb::open(test_config()).await.unwrap();
        db.tuning.segment_lookahead = lookahead;
        let namespace = Namespace::default();
        let segment_ns = db.segment_ns;
        let segments = (0..6).map(|index| index * segment_ns).collect::<Vec<_>>();
        for &segment in &segments {
            write_line(&db, &namespace, "api", segment + 1, "line").await;
        }
        let counting = count_reads(
            &mut db,
            segments
                .iter()
                .map(|&segment| segment_run_prefix(&namespace, seg(segment)))
                .collect(),
        );
        db.read_segments(
            &namespace,
            (0, segments[5] + segment_ns - 1),
            &StreamFilter::exact(Vec::new()),
            &PageBudget::new(usize::MAX),
            false,
            |_| Ok(ControlFlow::Break(())),
        )
        .await
        .unwrap();
        let scans = counting
            .take()
            .into_iter()
            .map(|(_, scans)| scans)
            .collect::<Vec<_>>();
        let ahead = lookahead + 1;
        assert_eq!(scans[0], 1, "lookahead {lookahead}");
        assert!(
            scans[1..=ahead].iter().all(|&scans| scans <= 1),
            "lookahead {lookahead}: {scans:?}"
        );
        assert!(
            scans[ahead + 1..].iter().all(|&scans| scans == 0),
            "lookahead {lookahead}: {scans:?}"
        );
        db.close().await.unwrap();
    }
}

/// Deterministic xorshift, so failures reproduce from the seed.
struct Rng(u64);

impl Rng {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }

    fn pick<'a>(&mut self, values: &[&'a str]) -> &'a str {
        values[self.below(values.len() as u64) as usize]
    }
}

fn random_batches(rng: &mut Rng, span_ns: i64) -> Vec<LogBatch> {
    (0..1 + rng.below(6))
        .map(|_| {
            let mut pairs = vec![
                Label::new("service", rng.pick(&["api", "cart", "auth", "billing"])),
                Label::new("environment", rng.pick(&["prod", "dev"])),
            ];
            if rng.below(3) == 0 {
                pairs.push(Label::new("zone", rng.pick(&["a", "b", "c"])));
            }
            let entries = (0..1 + rng.below(4))
                .map(|index| {
                    LogEntry::new(rng.below(span_ns as u64) as i64, format!("line {index}"))
                })
                .collect();
            LogBatch::new(Labels::new(pairs).unwrap(), entries)
        })
        .collect()
}

#[tokio::test]
async fn rollups_answer_discovery_exactly_like_segments() {
    let segment_ns = 10 * 1_000_000_000;
    let span_ns = 8 * segment_ns;
    let selectors = [
        r#"{environment="prod"}"#,
        r#"{service="api", environment="dev"}"#,
        r#"{service=~"a.*"}"#,
        r#"{zone="b"}"#,
        r#"{service="cart", zone!="a"}"#,
    ]
    .map(str::to_owned);
    for seed in [1, 7, 42, 1_234, 99_991] {
        let rolled = LogDb::open(test_config()).await.unwrap();
        let plain = LogDb::open(Config {
            discovery_rollup: None,
            ..test_config()
        })
        .await
        .unwrap();
        assert!(rolled.rollup_ns.is_some() && plain.rollup_ns.is_none());
        let namespace = Namespace::default();
        let mut rng = Rng(seed);
        // Reads between writes fill the caches, so later writes into closed
        // segments and periods also exercise invalidation.
        for _ in 0..6 {
            let batches = random_batches(&mut rng, span_ns);
            for db in [&rolled, &plain] {
                db.write(&namespace, batches.clone()).await.unwrap();
            }
            for _ in 0..8 {
                let start = rng.below(span_ns as u64) as i64;
                let end = start + rng.below((span_ns - start) as u64 + 1) as i64;
                let names = plain.label_names(&namespace, start, end).await.unwrap();
                assert_eq!(
                    rolled.label_names(&namespace, start, end).await.unwrap(),
                    names,
                    "seed {seed} [{start}, {end}]"
                );
                for name in names.iter().map(String::as_str).chain(["missing"]) {
                    assert_eq!(
                        rolled
                            .label_values(&namespace, name, start, end)
                            .await
                            .unwrap(),
                        plain
                            .label_values(&namespace, name, start, end)
                            .await
                            .unwrap(),
                        "seed {seed} {name} [{start}, {end}]"
                    );
                }
                for selector in &selectors {
                    let selector = std::slice::from_ref(selector);
                    assert_eq!(
                        rolled
                            .series(&namespace, selector, start, end)
                            .await
                            .unwrap(),
                        plain
                            .series(&namespace, selector, start, end)
                            .await
                            .unwrap(),
                        "seed {seed} {selector:?} [{start}, {end}]"
                    );
                }
            }
        }
        rolled.close().await.unwrap();
        plain.close().await.unwrap();
    }
}

#[tokio::test]
async fn whole_periods_are_read_from_the_rollup() {
    let db = LogDb::open(test_config()).await.unwrap();
    let second = 1_000_000_000;
    let period = |start_ns| SegmentId::new(start_ns, 20 * second);
    // Periods are 20s over 10s segments. Discovery reads whole touched
    // segments, so a range covers a period once it touches all its segments.
    assert_eq!(
        db.discovery_partitions(0, 40 * second - 1).unwrap(),
        vec![
            Partition::Rollup(period(0)),
            Partition::Rollup(period(20 * second))
        ]
    );
    assert_eq!(
        db.discovery_partitions(5 * second, 45 * second).unwrap(),
        vec![
            Partition::Rollup(period(0)),
            Partition::Rollup(period(20 * second)),
            Partition::Segment(seg(40 * second)),
        ]
    );
    assert_eq!(
        db.discovery_partitions(10 * second, 29 * second).unwrap(),
        vec![
            Partition::Segment(seg(10 * second)),
            Partition::Segment(seg(20 * second))
        ]
    );
    assert_eq!(
        db.discovery_partitions(-20 * second, -1).unwrap(),
        vec![Partition::Rollup(period(-20 * second))]
    );

    // A late write into a cached closed period is visible afterwards.
    let namespace = Namespace::default();
    write_line(&db, &namespace, "api", second, "early").await;
    let whole = (0, 20 * second - 1);
    assert_eq!(
        db.label_values(&namespace, "service", whole.0, whole.1)
            .await
            .unwrap(),
        vec!["api"]
    );
    assert!(
        db.caches
            .label_values
            .get(&(
                namespace.clone(),
                Partition::Rollup(period(0)),
                "service".to_owned()
            ))
            .is_some()
    );
    write_line(&db, &namespace, "worker", 15 * second, "late").await;
    assert_eq!(
        db.label_values(&namespace, "service", whole.0, whole.1)
            .await
            .unwrap(),
        vec!["api", "worker"]
    );
    db.close().await.unwrap();
}

#[test]
fn rollups_must_align_with_segments() {
    let config = |rollup| Config {
        discovery_rollup: rollup,
        ..test_config()
    };
    assert!(config(Some(Duration::from_secs(30))).validate().is_ok());
    assert!(config(None).validate().is_ok());
    assert!(config(Some(Duration::from_secs(25))).validate().is_err());
    assert!(config(Some(Duration::ZERO)).validate().is_err());
}

#[test]
fn window_boundaries_split_only_the_spans_they_fall_inside() {
    // Windows (5, 10], (15, 20], (25, 30]: boundaries 5, 15, 25 and 10, 20, 30.
    let read = SampleRead {
        metadata: MetadataNeeds::None,
        boundaries: vec![
            Boundaries {
                first: 10,
                step: 10,
                count: 3,
            },
            Boundaries {
                first: 5,
                step: 10,
                count: 3,
            },
        ],
    };
    assert!(!read.splits(6, 10));
    assert!(read.splits(9, 11));
    assert!(read.splits(5, 6));
    assert!(!read.splits(11, 15));
    assert!(!read.splits(31, 99));
    assert!(!read.splits(-50, 5));
    assert!(read.splits(-50, 6));
    assert!(!read.splits(10, 10));
    let instant = SampleRead {
        metadata: MetadataNeeds::None,
        boundaries: vec![Boundaries {
            first: i64::MAX,
            step: 1,
            count: 1,
        }],
    };
    assert!(!instant.splits(i64::MIN, i64::MAX));
    assert!(!instant.splits(i64::MAX, i64::MAX));
    let near_max = SampleRead {
        metadata: MetadataNeeds::None,
        boundaries: vec![Boundaries {
            first: i64::MAX - 1,
            step: 1,
            count: 1,
        }],
    };
    assert!(near_max.splits(i64::MIN, i64::MAX));
    assert!(!near_max.splits(i64::MIN, i64::MAX - 1));
}

#[test]
fn window_boundaries_split_the_summary_buckets_they_fall_inside() {
    let read = |boundaries: Vec<Boundaries>| SampleRead {
        metadata: MetadataNeeds::None,
        boundaries,
    };
    let at = |first, step, count| Boundaries { first, step, count };
    let split = |read: &SampleRead| read.split_buckets(10).map(|split| split.to_vec());
    // Windows (5, 10], (15, 20], (25, 30] split buckets (0, 10], (10, 20] and (20, 30].
    let windows = read(vec![at(10, 10, 3), at(5, 10, 3)]);
    assert_eq!(split(&windows), Some(vec![0, 1, 2]));
    assert_eq!(
        split(&read(vec![at(10, 10, 3), at(0, 10, 3)])),
        Some(vec![])
    );
    // An instant query at 37 over 30 splits only the buckets of 7 and 37.
    assert_eq!(split(&read(vec![at(7, 30, 2)])), Some(vec![0, 3]));
    assert_eq!(split(&read(vec![at(-3, 10, 1)])), Some(vec![-1]));
    assert_eq!(split(&read(vec![at(5, 10, 65)])), None);
    assert_eq!(
        split(&read(vec![at(5, 10, 64)])).map(|split| split.len()),
        Some(64)
    );
    assert_eq!(split(&read(vec![at(1, 3, 1_000_000)])), None);
    assert_eq!(
        split(&read(vec![at(i64::MAX - 1, i64::MAX, 3)])),
        Some(vec![i64::MAX / 10])
    );
    assert_eq!(windows.split_buckets(0), None);
}

#[test]
fn rows_repeat_only_where_runs_meet_or_may_hold_duplicates() {
    let run = |min, max, duplicate_free| StoredRun {
        level: 0,
        expires_at_unix_ms: None,
        min_timestamp_ns: min,
        max_timestamp_ns: max,
        rows: 1,
        bytes: 1,
        line_bytes: 1,
        duplicate_free,
        error_metadata: false,
        first_block: 0,
        blocks: 1,
    };
    let repeats = |runs: &[StoredRun]| {
        let runs = runs.iter().map(|run| (0, *run)).collect::<Vec<_>>();
        query::repeat_ranges(&runs).to_vec()
    };
    assert!(repeats(&[run(0, 10, true), run(11, 20, true)]).is_empty());
    assert_eq!(repeats(&[run(0, 10, true), run(10, 20, true)]), [(10, 10)]);
    // A run nested in a wider one, and a third meeting only the wider one.
    assert_eq!(
        repeats(&[run(25, 40, true), run(0, 30, true), run(5, 8, true)]),
        [(5, 8), (25, 30)]
    );
    assert_eq!(
        repeats(&[run(0, 10, true), run(20, 30, false), run(29, 35, true)]),
        [(20, 30)]
    );
    assert_eq!(repeats(&[run(0, 10, false)]), [(0, 10)]);
}

/// Writes of two streams over three segments, with lines of equal length,
/// repeated timestamps and structured metadata on some rows; a repeated
/// write duplicates rows across objects. With `errors`, a rare row carries
/// `__error__` metadata, which fails the metric queries that see it.
fn lineless_batches(rng: &mut Rng, previous: &[LogBatch], errors: bool) -> Vec<LogBatch> {
    if !previous.is_empty() && rng.below(4) == 0 {
        return previous.to_vec();
    }
    let services: Vec<_> = ["api", "cart"]
        .into_iter()
        .filter(|_| rng.below(3) > 0)
        .collect();
    services
        .into_iter()
        .map(|service| {
            let entries = (0..1 + rng.below(9))
                .map(|_| {
                    let timestamp = rng.below(120) as i64 * 250_000_000;
                    let line = rng.pick(&["GET /a", "GET /b", "POST /checkout", ""]);
                    match rng.below(if errors { 60 } else { 3 }) {
                        59 => LogEntry::with_structured_metadata(
                            timestamp,
                            line,
                            crate::Fields::new(vec![crate::Field::new("__error__", "bad")])
                                .unwrap(),
                        ),
                        0..20 if errors => LogEntry::new(timestamp, line),
                        0 | 20..40 => LogEntry::with_structured_metadata(
                            timestamp,
                            line,
                            crate::Fields::new(vec![crate::Field::new(
                                "pod",
                                rng.pick(&["x", "y"]),
                            )])
                            .unwrap(),
                        ),
                        _ => LogEntry::new(timestamp, line),
                    }
                })
                .collect();
            LogBatch::new(labels(service, "prod"), entries)
        })
        .collect()
}

/// Lineless metric reads count from run records, block headers and meta
/// values; a no-op line filter forces the full-row read, which must agree.
#[tokio::test]
async fn lineless_metric_reads_match_full_row_reads() {
    use crate::query::{QueryOptions, QueryRequest};

    const MS: i64 = 1_000_000;
    let ops = ["count_over_time", "rate", "bytes_over_time", "bytes_rate"];
    let wrappers = [
        "{}",
        "sum({})",
        "sum by (service) ({})",
        "sum by (pod) ({})",
        "sum without (pod) ({})",
        "sum({}) + sum by (service) ({})",
    ];
    let selectors = [r#"{environment="prod"}"#, r#"{service="api"}"#];
    for seed in 1..=30u64 {
        let db = LogDb::open(Config {
            retention: None,
            full_text_index: true,
            page: PageConfig {
                target_size_bytes: 4096,
                max_rows: 12,
                rows_per_block: 3,
            },
            ..test_config()
        })
        .await
        .unwrap();
        let namespace = Namespace::default();
        let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let mut previous = Vec::new();
        for _ in 0..1 + rng.below(6) {
            let batches = lineless_batches(&mut rng, &previous, seed % 5 == 0);
            db.write(&namespace, batches.clone()).await.unwrap();
            previous = batches;
        }
        for _ in 0..40 {
            let op = ops[rng.below(ops.len() as u64) as usize];
            let selector = selectors[rng.below(2) as usize];
            let range = [1_000, 2_500, 5_000, 7_000][rng.below(4) as usize];
            let offset = [0, 1_000, 750][rng.below(3) as usize];
            let window = |filter: &str| {
                let offset = if offset == 0 {
                    String::new()
                } else {
                    format!(" offset {offset}ms")
                };
                format!("{op}({selector}{filter} [{range}ms]{offset})")
            };
            let wrapper = wrappers[rng.below(wrappers.len() as u64) as usize];
            let (fast, slow) = (
                wrapper.replace("{}", &window("")),
                wrapper.replace("{}", &window(r#" |= """#)),
            );
            let start = rng.below(140) as i64 * 250 * MS;
            let (fast, slow) = if rng.below(4) == 0 {
                (
                    QueryRequest::instant(fast, start),
                    QueryRequest::instant(slow, start),
                )
            } else {
                let end = start + rng.below(80) as i64 * 250 * MS;
                let step = [250, 1_000, 3_000, 5_000][rng.below(4) as usize] * MS;
                (
                    QueryRequest::range(fast, start, end, step),
                    QueryRequest::range(slow, start, end, step),
                )
            };
            let result = async |request| {
                db.query(&namespace, request, QueryOptions::default())
                    .await
                    .map_err(|error| error.to_string())
            };
            assert_eq!(
                result(&fast).await,
                result(&slow).await,
                "seed {seed}: {fast:?}"
            );
            // Counts are summed per window as rows are read; summing an
            // unwrapped 1 keeps every row until evaluation.
            if op == "count_over_time" {
                let mut rows = slow.clone();
                rows.query = slow.query.replace(
                    &format!("{op}({selector}"),
                    &format!(r#"sum_over_time({selector} | label_format one="1" | unwrap one"#),
                );
                assert_eq!(
                    result(&slow).await,
                    result(&rows).await,
                    "seed {seed}: {rows:?}"
                );
            }
        }
        db.close().await.unwrap();
    }
}

/// Lineless metric reads whose windows fall on whole summary buckets count
/// summarized streams from segment summaries; they must agree with the
/// full-row read before and after a late write makes the summaries stale,
/// and after the next pass rebuilds them.
#[tokio::test]
async fn summarized_metric_reads_match_full_row_reads() {
    use crate::query::{QueryOptions, QueryRequest};

    const MS: i64 = 1_000_000;
    let ops = ["count_over_time", "rate", "bytes_over_time", "bytes_rate"];
    let wrappers = [
        "{}",
        "sum({})",
        "sum by (service) ({})",
        "sum by (pod) ({})",
        "sum({}) + sum by (service) ({})",
    ];
    let selectors = [r#"{environment="prod"}"#, r#"{service="api"}"#];
    let now_unix_ms = unix_time_ms().unwrap();
    let mut unaligned_pages = (0, 0);
    for seed in 1..=20u64 {
        let errors = seed % 5 == 0;
        let mut db = LogDb::open(Config {
            retention: None,
            full_text_index: true,
            page: PageConfig {
                target_size_bytes: 4096,
                max_rows: 12,
                rows_per_block: 3,
            },
            ..test_config()
        })
        .await
        .unwrap();
        db.summary_bucket = Duration::from_secs(1);
        let namespace = Namespace::default();
        let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let mut previous = Vec::new();
        for _ in 0..1 + rng.below(6) {
            let batches = lineless_batches(&mut rng, &previous, errors);
            db.write(&namespace, batches.clone()).await.unwrap();
            previous = batches;
        }
        db.flush().await.unwrap();
        db.flush_memtable().await.unwrap();
        assert!(
            db.summarize_at(now_unix_ms).await.unwrap() > 0,
            "seed {seed}"
        );
        assert_eq!(
            db.summarize_at(now_unix_ms).await.unwrap(),
            0,
            "seed {seed}"
        );
        if !errors {
            let read = SampleRead {
                metadata: MetadataNeeds::None,
                boundaries: vec![Boundaries {
                    first: 0,
                    step: 1_000 * MS,
                    count: 31,
                }],
            };
            let targets = db
                .scan_targets(
                    &namespace,
                    0,
                    30_000 * MS,
                    &StreamFilter::exact(Vec::new()).with_summaries(Some(&read)),
                )
                .await
                .unwrap();
            assert_eq!(targets.estimate(true).pages, 0, "seed {seed}");
            let periods = targets
                .segment_ids()
                .filter(|segment| segment.width_ns == 20_000 * MS)
                .count();
            assert_eq!(periods, 2, "seed {seed}");

            // An instant read whose window starts and ends mid-bucket still
            // counts the buckets between from segment summaries.
            let unaligned = SampleRead {
                metadata: MetadataNeeds::None,
                boundaries: vec![Boundaries {
                    first: 250 * MS,
                    step: 29_500 * MS,
                    count: 2,
                }],
            };
            let pages = async |filter: &StreamFilter| {
                db.scan_targets(&namespace, 250 * MS, 29_750 * MS, filter)
                    .await
                    .unwrap()
                    .estimate(true)
                    .pages
            };
            let full = pages(&StreamFilter::exact(Vec::new())).await;
            let summarized =
                pages(&StreamFilter::exact(Vec::new()).with_summaries(Some(&unaligned))).await;
            assert!(summarized <= full, "seed {seed}: {summarized} > {full}");
            unaligned_pages.0 += summarized;
            unaligned_pages.1 += full;
        }

        for round in 0..3 {
            if round == 1 {
                let batches = lineless_batches(&mut rng, &previous, errors);
                db.write(&namespace, batches).await.unwrap();
                db.flush().await.unwrap();
            }
            if round == 2 {
                db.flush_memtable().await.unwrap();
                db.summarize_at(now_unix_ms).await.unwrap();
            }
            for _ in 0..30 {
                let aligned = rng.below(4) > 0;
                let unit = if aligned { 1_000 } else { 250 };
                let op = ops[rng.below(ops.len() as u64) as usize];
                let selector = selectors[rng.below(2) as usize];
                let range = [1, 2, 5, 7][rng.below(4) as usize] * unit;
                let offset = [0, 1, 3][rng.below(3) as usize] * unit;
                let window = |filter: &str| {
                    let offset = if offset == 0 {
                        String::new()
                    } else {
                        format!(" offset {offset}ms")
                    };
                    format!("{op}({selector}{filter} [{range}ms]{offset})")
                };
                let wrapper = wrappers[rng.below(wrappers.len() as u64) as usize];
                let (fast, slow) = (
                    wrapper.replace("{}", &window("")),
                    wrapper.replace("{}", &window(r#" |= """#)),
                );
                let start = rng.below(35) as i64 * unit * MS;
                let (fast, slow) = if rng.below(4) == 0 {
                    (
                        QueryRequest::instant(fast, start),
                        QueryRequest::instant(slow, start),
                    )
                } else {
                    let end = start + rng.below(30) as i64 * unit * MS;
                    let step = [1, 2, 5][rng.below(3) as usize] * unit * MS;
                    (
                        QueryRequest::range(fast, start, end, step),
                        QueryRequest::range(slow, start, end, step),
                    )
                };
                let result = async |request| {
                    db.query(&namespace, request, QueryOptions::default())
                        .await
                        .map_err(|error| error.to_string())
                };
                assert_eq!(
                    result(&fast).await,
                    result(&slow).await,
                    "seed {seed} round {round}: {fast:?}"
                );
            }
        }
        db.close().await.unwrap();
    }
    assert!(
        unaligned_pages.0 < unaligned_pages.1,
        "unaligned reads read {} of {} pages",
        unaligned_pages.0,
        unaligned_pages.1
    );
}

/// A segment that fails to summarize does not keep older ones, which a pass
/// reaches after it, from being summarized.
#[tokio::test]
async fn summary_passes_skip_segments_that_fail() {
    const SECOND: i64 = 1_000_000_000;
    let db = LogDb::open(Config {
        retention: None,
        full_text_index: true,
        ..test_config()
    })
    .await
    .unwrap();
    let namespace = Namespace::default();
    let entries = [SECOND, 11 * SECOND]
        .into_iter()
        .map(|timestamp_ns| LogEntry::new(timestamp_ns, "row"))
        .collect();
    db.write(
        &namespace,
        vec![LogBatch::new(labels("api", "prod"), entries)],
    )
    .await
    .unwrap();
    db.flush().await.unwrap();
    let (older, newer) = (
        SegmentId::new(0, 10 * SECOND),
        SegmentId::new(10 * SECOND, 10 * SECOND),
    );
    db.writer()
        .unwrap()
        .apply(vec![RecordOp::put_with_ttl(
            crate::codec::summary_key(&namespace, newer),
            Bytes::from_static(b"corrupt"),
            Ttl::NoExpiry,
        )])
        .await
        .unwrap();
    db.flush_memtable().await.unwrap();

    assert_eq!(db.summarize_at(unix_time_ms().unwrap()).await.unwrap(), 1);
    let stored = db
        .storage
        .get(crate::codec::summary_key(&namespace, older))
        .await
        .unwrap();
    assert!(stored.is_some());
}

/// Reads whose windows split a few summary buckets count the rest from
/// segment summaries and read rows only in those: blocks and runs counted
/// whole must not carry rows across a split bucket's edge.
#[tokio::test]
async fn reads_splitting_summary_buckets_count_the_rest_from_summaries() {
    use crate::query::{QueryOptions, QueryRequest};

    const MS: i64 = 1_000_000;
    let mut db = LogDb::open(Config {
        retention: None,
        full_text_index: true,
        page: PageConfig {
            target_size_bytes: 1 << 20,
            max_rows: 48,
            rows_per_block: 12,
        },
        ..test_config()
    })
    .await
    .unwrap();
    db.summary_bucket = Duration::from_secs(1);
    let namespace = Namespace::default();
    let entries = (0..120)
        .map(|row| LogEntry::new(row * 250 * MS + 100 * MS, format!("row {row}")))
        .collect();
    db.write(
        &namespace,
        vec![LogBatch::new(labels("api", "prod"), entries)],
    )
    .await
    .unwrap();
    db.flush().await.unwrap();
    db.flush_memtable().await.unwrap();
    assert!(db.summarize_at(unix_time_ms().unwrap()).await.unwrap() > 0);

    let result = async |request: &QueryRequest| {
        db.query(&namespace, request, QueryOptions::default())
            .await
            .unwrap()
    };
    // Blocks hold 12 rows 250ms apart from 100ms on, so block `b` spans
    // `[3b + 0.1, 3b + 2.85]` seconds: windows starting just before one's
    // first row, or ending just after its last, split only its first or
    // last bucket.
    let windows = [
        (7_250, 5_000),
        (29_900, 27_300),
        (13_400, 3_000),
        (20_600, 9_700),
        (7_250, 4_200),
        (20_600, 11_550),
        (14_900, 10_000),
        (23_900, 5_000),
    ];
    for (at, range) in windows {
        let query = |filter: &str| {
            format!(r#"sum by (service) (count_over_time({{service="api"}}{filter} [{range}ms]))"#)
        };
        let instant = |filter| QueryRequest::instant(query(filter), at * MS);
        assert_eq!(
            result(&instant("")).await,
            result(&instant(r#" |= """#)).await,
            "at {at}ms over {range}ms"
        );
        let ranged =
            |filter| QueryRequest::range(query(filter), at * MS, (at + 4_500) * MS, 1_500 * MS);
        assert_eq!(
            result(&ranged("")).await,
            result(&ranged(r#" |= """#)).await,
            "from {at}ms over {range}ms"
        );
    }

    let read = SampleRead {
        metadata: MetadataNeeds::None,
        boundaries: vec![Boundaries {
            first: 2_600 * MS,
            step: 27_300 * MS,
            count: 2,
        }],
    };
    let pages = async |filter: &StreamFilter| {
        db.scan_targets(&namespace, 2_600 * MS, 29_900 * MS, filter)
            .await
            .unwrap()
            .estimate(true)
            .pages
    };
    let full = pages(&StreamFilter::exact(Vec::new())).await;
    let summarized = pages(&StreamFilter::exact(Vec::new()).with_summaries(Some(&read))).await;
    assert!(summarized < full, "{summarized} of {full} pages");
    db.close().await.unwrap();
}

/// Level counts and level filters are counted from summaries, which split
/// buckets by `detected_level`, and match reading every row.
#[tokio::test]
async fn level_reads_count_from_summaries() {
    use crate::level::DETECTED_LEVEL;
    use crate::query::{QueryOptions, QueryRequest};

    const MS: i64 = 1_000_000;
    let mut db = LogDb::open(Config {
        retention: None,
        full_text_index: true,
        page: PageConfig {
            target_size_bytes: 1 << 20,
            max_rows: 48,
            rows_per_block: 12,
        },
        ..test_config()
    })
    .await
    .unwrap();
    db.summary_bucket = Duration::from_secs(1);
    let namespace = Namespace::default();
    let levels = ["info", "error", "warn", "info", ""];
    let entries = (0..120)
        .map(|row| {
            let timestamp = row * 250 * MS + 100 * MS;
            match levels[row as usize % levels.len()] {
                "" => LogEntry::new(timestamp, format!("row {row}")),
                level => LogEntry::with_structured_metadata(
                    timestamp,
                    format!("row {row}"),
                    crate::Fields::new(vec![crate::Field::new(DETECTED_LEVEL, level)]).unwrap(),
                ),
            }
        })
        .collect();
    db.write(
        &namespace,
        vec![LogBatch::new(labels("api", "prod"), entries)],
    )
    .await
    .unwrap();
    db.flush().await.unwrap();
    db.flush_memtable().await.unwrap();
    assert!(db.summarize_at(unix_time_ms().unwrap()).await.unwrap() > 0);

    let result = async |query: String, ranged: bool| {
        let request = if ranged {
            QueryRequest::range(query, 10_000 * MS, 30_000 * MS, 2_000 * MS)
        } else {
            QueryRequest::instant(query, 30_000 * MS)
        };
        db.query(&namespace, &request, QueryOptions::default())
            .await
            .unwrap()
    };
    let queries = [
        r#"sum by (detected_level) (count_over_time({service="api"}LINE [10s]))"#,
        r#"sum(count_over_time({service="api"}LINE | detected_level="error" [10s]))"#,
        r#"sum by (detected_level) (rate({service="api"}LINE | detected_level=~"error|warn" [10s]))"#,
        r#"sum(bytes_over_time({service="api"}LINE | detected_level!="info" [10s]))"#,
    ];
    for query in queries {
        let counted = query.replace("LINE", "");
        let scanned = query.replace("LINE", r#" |= """#);
        let plan_request = QueryRequest::instant(counted.clone(), 30_000 * MS);
        let parsed = crate::logql::parse(&counted).unwrap();
        let plan =
            crate::query::ScanPlan::new(&plan_request, &parsed, &QueryOptions::default()).unwrap();
        assert!(plan.is_lineless(), "{counted}");
        let empty = r#"sum(count_over_time({service="none"} [10s]))"#.to_owned();
        assert_ne!(
            format!("{:?}", result(counted.clone(), false).await),
            format!("{:?}", result(empty, false).await),
            "{counted}"
        );
        for ranged in [false, true] {
            assert_eq!(
                result(counted.clone(), ranged).await,
                result(scanned.clone(), ranged).await,
                "{counted} ranged {ranged}"
            );
        }
    }

    let read = SampleRead {
        metadata: MetadataNeeds::Names(vec![DETECTED_LEVEL.to_owned()]),
        boundaries: vec![Boundaries {
            first: 10_000 * MS,
            step: 10_000 * MS,
            count: 3,
        }],
    };
    let pages = async |filter: &StreamFilter| {
        db.scan_targets(&namespace, 0, 30_000 * MS, filter)
            .await
            .unwrap()
            .estimate(true)
            .pages
    };
    let full = pages(&StreamFilter::exact(Vec::new())).await;
    let summarized = pages(&StreamFilter::exact(Vec::new()).with_summaries(Some(&read))).await;
    assert_eq!(summarized, 0, "{summarized} of {full} pages");
    db.close().await.unwrap();
}

#[test]
fn grouped_lineless_reads_select_the_metadata_their_labels_come_from() {
    use crate::object::FieldSelection;

    let names = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();
    let only = |names: &[&str]| {
        FieldSelection::Only(names.iter().map(|name| (*name).to_owned()).collect())
    };
    let api = labels("api", "prod");
    let fields = |grouping: &[&str]| MetadataNeeds::Names(names(grouping)).fields(&api);
    assert_eq!(MetadataNeeds::None.fields(&api), FieldSelection::None);
    assert_eq!(MetadataNeeds::All.fields(&api), FieldSelection::All);
    // Stream labels shadow metadata of their name, which becomes `_extracted`.
    assert_eq!(fields(&["service", "environment"]), FieldSelection::None);
    assert_eq!(fields(&["service", "pod"]), only(&["pod"]));
    assert_eq!(
        fields(&["service_extracted"]),
        only(&["service", "service_extracted"])
    );
    assert_eq!(
        fields(&["service_extracted_extracted"]),
        only(&[
            "service",
            "service_extracted",
            "service_extracted_extracted"
        ])
    );
    assert_eq!(fields(&["pod_extracted"]), only(&["pod", "pod_extracted"]));
    assert_eq!(fields(&["_extracted"]), only(&["_extracted"]));
}

/// Writes of three streams, one with a `pod` label, whose structured
/// metadata clashes with stream labels, chains `_extracted` names, and
/// includes rows repeating another's timestamp and line that differ only in
/// a `trace` field; a repeated write duplicates rows across objects. With
/// `errors`, a rare row carries `__error__` metadata.
fn projection_batches(rng: &mut Rng, previous: &[LogBatch], errors: bool) -> Vec<LogBatch> {
    if !previous.is_empty() && rng.below(4) == 0 {
        return previous.to_vec();
    }
    let streams = [
        labels("api", "prod"),
        labels("cart", "prod"),
        Labels::new(vec![
            Label::new("service", "api"),
            Label::new("environment", "prod"),
            Label::new("pod", "z"),
        ])
        .unwrap(),
    ];
    let optional: [(&str, &[&str]); 4] = [
        ("pod", &["x", "y"]),
        ("service", &["web", "db"]),
        ("service_extracted", &["s"]),
        ("zone", &["a", "b"]),
    ];
    let streams: Vec<_> = streams.into_iter().filter(|_| rng.below(3) > 0).collect();
    streams
        .into_iter()
        .map(|labels| {
            let mut entries = Vec::new();
            for _ in 0..1 + rng.below(9) {
                let timestamp = rng.below(120) as i64 * 250_000_000;
                let line = rng.pick(&["GET /a", "GET /b", "POST /checkout", ""]);
                let mut fields = Vec::new();
                for (name, values) in optional {
                    if rng.below(3) == 0 {
                        fields.push(crate::Field::new(name, rng.pick(values)));
                    }
                }
                if errors && rng.below(40) == 0 {
                    fields.push(crate::Field::new("__error__", "bad"));
                    fields.push(crate::Field::new("__error_details__", "oops"));
                }
                let entry = |trace: Option<&str>| {
                    let mut fields = fields.clone();
                    fields.extend(trace.map(|trace| crate::Field::new("trace", trace)));
                    LogEntry::with_structured_metadata(
                        timestamp,
                        line,
                        crate::Fields::new(fields).unwrap(),
                    )
                };
                match rng.below(5) {
                    0 => entries.extend([entry(Some("1")), entry(Some("2"))]),
                    1 => entries.extend([entry(Some("1")), entry(Some("1"))]),
                    2 => entries.push(entry(Some("1"))),
                    _ => entries.push(entry(None)),
                }
            }
            LogBatch::new(labels, entries)
        })
        .collect()
}

/// Lineless reads that decode only the metadata their grouping labels can
/// come from agree with the same read forced to decode all of it, by an
/// ungrouped `or` operand that selects nothing, and with the full-row read a
/// no-op line filter forces.
#[tokio::test]
async fn projected_metadata_reads_match_full_metadata_reads() {
    use crate::query::{QueryOptions, QueryRequest};

    const MS: i64 = 1_000_000;
    let ops = ["count_over_time", "rate", "bytes_over_time", "bytes_rate"];
    let wrappers = [
        "sum by (service) ({})",
        "sum by (environment) ({})",
        "sum by (pod) ({})",
        "sum by (zone, service) ({})",
        "sum by (service_extracted) ({})",
        "sum by (service_extracted_extracted) ({})",
        "sum by (pod_extracted) ({})",
        "sum by (trace) ({})",
        "sum by (__error__) ({})",
        "sum without (pod) ({})",
        "max by (service) ({})",
        "topk(1, sum by (pod) ({}))",
        "sum by (service, pod) ({}) / on (service) group_left sum by (service) ({})",
        r#"label_replace(sum by (zone) ({}), "z", "$1", "zone", "(.*)")"#,
        "sum by (pod) ({}) + on () group_left sum({})",
    ];
    let selectors = [r#"{environment="prod"}"#, r#"{service="api"}"#];
    for seed in 1..=30u64 {
        let db = LogDb::open(Config {
            retention: None,
            full_text_index: true,
            page: PageConfig {
                target_size_bytes: 4096,
                max_rows: 12,
                rows_per_block: 3,
            },
            ..test_config()
        })
        .await
        .unwrap();
        let namespace = Namespace::default();
        let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let mut previous = Vec::new();
        for _ in 0..1 + rng.below(6) {
            let batches = projection_batches(&mut rng, &previous, seed % 5 == 0);
            db.write(&namespace, batches.clone()).await.unwrap();
            previous = batches;
        }
        for _ in 0..40 {
            let op = ops[rng.below(ops.len() as u64) as usize];
            let selector = selectors[rng.below(2) as usize];
            let range = [1_000, 2_500, 5_000, 7_000][rng.below(4) as usize];
            let window = |filter: &str| format!("{op}({selector}{filter} [{range}ms])");
            let wrapper = wrappers[rng.below(wrappers.len() as u64) as usize];
            let projected = wrapper.replace("{}", &window(""));
            let queries = [
                format!(r#"{projected} or count_over_time({{service="none"}}[{range}ms])"#),
                wrapper.replace("{}", &window(r#" |= """#)),
                projected,
            ];
            let start = rng.below(140) as i64 * 250 * MS;
            let requests = if rng.below(4) == 0 {
                queries.map(|query| QueryRequest::instant(query, start))
            } else {
                let end = start + rng.below(80) as i64 * 250 * MS;
                let step = [250, 1_000, 3_000, 5_000][rng.below(4) as usize] * MS;
                queries.map(|query| QueryRequest::range(query, start, end, step))
            };
            // Rendered, so that NaN samples of `0 / 0` compare equal.
            let result = async |request| {
                format!(
                    "{:?}",
                    db.query(&namespace, request, QueryOptions::default())
                        .await
                        .map_err(|error| error.to_string())
                )
            };
            let projected = result(&requests[2]).await;
            for other in &requests[..2] {
                assert_eq!(
                    projected,
                    result(other).await,
                    "seed {seed}: {:?} vs {other:?}",
                    requests[2]
                );
            }
        }
        db.close().await.unwrap();
    }
}

/// Writes over thirty hours from `day` of streams labelled by cluster, app
/// and a unique pod, most with a namespace, some with a `level` that
/// metadata of that name clashes with, and with `errors`, one with an
/// `__error__` label. Rows fall on five-minute marks, so streams' rows
/// often share a timestamp, carry clashing and `_extracted` metadata, and
/// with `errors`, `__error__` metadata of a few kinds; some rows repeat
/// within a write, and a write may repeat the previous one.
fn label_projection_batches(
    rng: &mut Rng,
    day: i64,
    previous: &[LogBatch],
    errors: bool,
) -> Vec<LogBatch> {
    if !previous.is_empty() && rng.below(4) == 0 {
        return previous.to_vec();
    }
    (0..2 + rng.below(12))
        .map(|_| {
            let mut pairs = vec![
                Label::new("cluster", rng.pick(&["c0", "c1"])),
                Label::new("app", rng.pick(&["a0", "a1", "a2", "a3"])),
                Label::new("pod", format!("p{}", rng.below(40))),
            ];
            if rng.below(4) > 0 {
                pairs.push(Label::new("namespace", rng.pick(&["n0", "n1", "n2"])));
            }
            if rng.below(3) == 0 {
                pairs.push(Label::new("level", rng.pick(&["info", "warn"])));
            }
            if errors && rng.below(12) == 0 {
                pairs.push(Label::new("__error__", "StreamErr"));
            }
            let entries = (0..1 + rng.below(8))
                .flat_map(|_| {
                    let errored = errors && rng.below(6) == 0;
                    // Errored rows of different streams often share one,
                    // which their streams' order then reports.
                    let mark = if errored {
                        rng.below(6) * 60
                    } else {
                        rng.below(360)
                    };
                    let timestamp = day + mark as i64 * 300 * 1_000_000_000;
                    let line = rng.pick(&["GET /a", "POST /b", ""]);
                    let mut fields = Vec::new();
                    for (name, values) in [
                        ("level", &["debug", "error"][..]),
                        ("level_extracted", &["x"][..]),
                        ("namespace", &["m0", "m1"][..]),
                        ("trace", &["t0", "t1", "t2"][..]),
                    ] {
                        if rng.below(3) == 0 {
                            fields.push(crate::Field::new(name, rng.pick(values)));
                        }
                    }
                    if errored {
                        fields.push(crate::Field::new(
                            "__error__",
                            rng.pick(&["JSONParserErr", "LogfmtParserErr"]),
                        ));
                        fields.push(crate::Field::new(
                            "__error_details__",
                            rng.pick(&["d0", "d1", "d2"]),
                        ));
                        if rng.below(4) == 0 {
                            fields.push(crate::Field::new("__preserve_error__", "true"));
                        }
                    }
                    let entry = LogEntry::with_structured_metadata(
                        timestamp,
                        line,
                        crate::Fields::new(fields).unwrap(),
                    );
                    let copies = if rng.below(5) == 0 { 2 } else { 1 };
                    std::iter::repeat_n(entry, copies)
                })
                .collect();
            LogBatch::new(Labels::new(pairs).unwrap(), entries)
        })
        .collect()
}

/// Lineless grouped queries whose streams carry only the labels they
/// depend on, built from postings, agree with the same queries reading
/// every stream's forward labels, over hourly segments and, with a rollup,
/// a sealed day segment taking later writes, and with cached selections of
/// either kind in between.
#[tokio::test]
async fn projected_stream_labels_match_full_stream_labels() {
    use crate::query::{QueryOptions, QueryRequest};
    use common::storage::rollup::RollupConfig;

    const HOUR: i64 = 3_600 * 1_000_000_000;
    const DAY: i64 = 19_723 * 24 * HOUR;
    let ops = ["count_over_time", "rate", "bytes_over_time", "bytes_rate"];
    let wrappers = [
        "sum by (namespace) ({})",
        "sum by (app, namespace) ({})",
        "sum by (cluster) ({})",
        "sum by (pod) ({})",
        "sum by (level) ({})",
        "sum by (level_extracted) ({})",
        "sum by (level_extracted_extracted) ({})",
        "sum by (namespace_extracted, app) ({})",
        "sum by (trace) ({})",
        "sum by (__error__) ({})",
        "sum ({})",
        "sum without (pod) ({})",
        "sum without (level) ({})",
        "max by (app) ({})",
        "{}",
        "topk(2, sum by (namespace) ({}))",
        "max(sum by (app) ({}))",
        "sum by (app) ({}) > 1",
        "sum by (namespace) ({}) / on (namespace) sum by (namespace) ({2})",
        "sum by (app) ({}) + on () group_left sum({2})",
        r#"label_replace(sum by (app) ({}), "x", "$1", "app", "(.*)")"#,
    ];
    let selectors = [
        r#"{cluster="c0"}"#,
        r#"{cluster="c1", namespace=~"n[01]"}"#,
        r#"{cluster="c0", app!="a1"}"#,
        r#"{cluster="c0", namespace=""}"#,
        r#"{cluster="c1", pod=~"p1.*", level!~"warn"}"#,
        r#"{app="a2", namespace!="n2"}"#,
        r#"{cluster=~"c.*"}"#,
    ];
    let (mut projected, mut full) = (0, 0);
    for seed in 1..=16u64 {
        let rolled = seed % 2 == 0;
        let mut db = LogDb::open(Config {
            segment_duration: Duration::from_secs(3_600),
            discovery_rollup: rolled.then_some(Duration::from_secs(24 * 3_600)),
            retention: None,
            full_text_index: true,
            page: PageConfig {
                target_size_bytes: 4096,
                max_rows: 12,
                rows_per_block: 3,
            },
            ..test_config()
        })
        .await
        .unwrap();
        let namespace = Namespace::default();
        let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let errors = seed % 3 == 0;
        let mut previous = Vec::new();
        for round in 0..2 + rng.below(5) {
            let batches = label_projection_batches(&mut rng, DAY, &previous, errors);
            db.write(&namespace, batches.clone()).await.unwrap();
            previous = batches;
            if rolled && round == 1 {
                db.flush_memtable().await.unwrap();
                db.rollup_at(&RollupConfig::default(), DAY + 26 * HOUR)
                    .await
                    .unwrap();
                assert!(!db.rollups(&namespace).sealed().is_empty(), "seed {seed}");
            }
        }
        for _ in 0..40 {
            let op = ops[rng.below(ops.len() as u64) as usize];
            let mut selector = || selectors[rng.below(selectors.len() as u64) as usize];
            let (first, second) = (selector(), selector());
            let range = ["10m", "1h", "3h"][rng.below(3) as usize];
            let wrapper = wrappers[rng.below(wrappers.len() as u64) as usize];
            let query = wrapper
                .replace("{}", &format!("{op}({first} [{range}])"))
                .replace("{2}", &format!("{op}({second} [{range}])"));
            let start = DAY + rng.below(31 * 12) as i64 * 300 * 1_000_000_000;
            let request = if rng.below(4) == 0 {
                QueryRequest::instant(query, start)
            } else {
                let end = start + rng.below(12 * 12) as i64 * 300 * 1_000_000_000;
                let step = [300, 1_800, 3_600, 7_200][rng.below(4) as usize] * 1_000_000_000;
                QueryRequest::range(query, start, end, step)
            };
            // Rendered, so that NaN samples of `0 / 0` compare equal.
            let mut results = Vec::new();
            for tuning in read_tunings() {
                // Listings validated by postings carry no stream counter.
                if !tuning.postings_validate && db.tuning.postings_validate {
                    for (key, _) in db.caches.streams.iter() {
                        match key.3 {
                            Some(_) => projected += 1,
                            None => full += 1,
                        }
                    }
                    db.caches.streams.invalidate_all();
                }
                db.tuning = tuning;
                for project in [true, false, true] {
                    db.project_labels = project;
                    results.push(format!(
                        "{:?}",
                        db.query(&namespace, &request, QueryOptions::default())
                            .await
                            .map_err(|error| error.to_string())
                    ));
                }
            }
            for (index, result) in results.iter().enumerate() {
                assert_eq!(
                    *result,
                    results[0],
                    "seed {seed} {:?} project {}: {request:?}",
                    read_tunings()[index / 3],
                    index % 3 != 1
                );
            }
        }
        for (key, _) in db.caches.streams.iter() {
            match key.3 {
                Some(_) => projected += 1,
                None => full += 1,
            }
        }
        db.close().await.unwrap();
    }
    assert!(
        projected > 100 && full > 100,
        "{projected} projected, {full} full"
    );
}

/// Runs counted from their records leave gaps between the runs decoded
/// around them, which the query's page estimate covered in one read unit.
#[tokio::test]
async fn lineless_reads_stay_within_the_page_estimate() {
    use crate::query::{QueryOptions, QueryRequest};

    // One object of three streams' runs in one-row blocks. The window
    // (5s, 30s] splits two of them; the third lies inside it and is counted,
    // leaving a 12-block gap when its run falls between the other two.
    for counted in 0..3 {
        let db = LogDb::open(Config {
            segment_duration: Duration::from_secs(60),
            discovery_rollup: None,
            retention: None,
            full_text_index: true,
            page: PageConfig {
                target_size_bytes: 1 << 20,
                max_rows: 1_000,
                rows_per_block: 1,
            },
            ..test_config()
        })
        .await
        .unwrap();
        let namespace = Namespace::default();
        let batches = (0..3)
            .map(|stream| {
                let seconds = if stream == counted { 6..18 } else { 0..36 };
                let entries = seconds
                    .map(|second| LogEntry::new(second * 1_000_000_000, "GET /a"))
                    .collect();
                LogBatch::new(labels(&format!("s{stream}"), "prod"), entries)
            })
            .collect();
        db.write(&namespace, batches).await.unwrap();
        let result = async |query: &str, max_pages| {
            db.query(
                &namespace,
                &QueryRequest::instant(query, 30_000_000_000),
                QueryOptions {
                    max_pages,
                    ..QueryOptions::default()
                },
            )
            .await
            .map_err(|error| error.to_string())
        };
        let full = r#"sum(count_over_time({environment="prod"} |= "" [25s]))"#;
        let mut max_pages = 1;
        let expected = loop {
            match result(full, max_pages).await {
                Err(error) if error.contains("max_pages") => max_pages += 1,
                other => break other,
            }
        };
        assert!(expected.is_ok(), "{expected:?}");
        assert_eq!(
            result(
                r#"sum(count_over_time({environment="prod"} [25s]))"#,
                max_pages
            )
            .await,
            expected,
            "stream {counted} counted, {max_pages} pages"
        );
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn page_limit_counts_objects_instead_of_sparse_read_ranges() {
    use crate::query::{QueryOptions, QueryRequest};

    let db = LogDb::open(Config {
        segment_duration: Duration::from_secs(60),
        discovery_rollup: None,
        retention: None,
        full_text_index: true,
        page: PageConfig {
            target_size_bytes: 1 << 20,
            max_rows: 1_000,
            rows_per_block: 1,
        },
        ..test_config()
    })
    .await
    .unwrap();
    let namespace = Namespace::default();

    // Streams whose ID order is selected, unselected, selected: the zone
    // label, absent from the first, orders them before the environment does.
    // The middle twelve-block run forces two sparse read ranges in one object.
    let zoned = |service: &str, environment: &str| {
        Labels::new(vec![
            Label::new("service", service),
            Label::new("environment", environment),
            Label::new("zone", "z"),
        ])
        .unwrap()
    };
    let selected = vec![
        labels("s0", "prod"),
        zoned("s1", "dev"),
        zoned("s2", "prod"),
    ];
    let batches = selected
        .into_iter()
        .map(|labels| {
            LogBatch::new(
                labels,
                (1..=12)
                    .map(|second| LogEntry::new(second * 1_000_000_000, "line"))
                    .collect(),
            )
        })
        .collect();
    db.write(&namespace, batches).await.unwrap();

    let targets = db
        .scan_targets(
            &namespace,
            0,
            20_000_000_000,
            &StreamFilter::exact(vec![Label::new("environment", "prod")]),
        )
        .await
        .unwrap();
    let estimate = targets.estimate(false);
    assert_eq!(estimate.pages, 1);
    assert_eq!(estimate.read_units, 2);
    assert_eq!(targets.estimate(true).read_units, 1);

    let result = db
        .query(
            &namespace,
            &QueryRequest::instant(
                r#"sum(count_over_time({environment="prod"}[20s]))"#,
                20_000_000_000,
            ),
            QueryOptions {
                max_pages: 1,
                ..QueryOptions::default()
            },
        )
        .await;
    assert!(result.is_ok(), "{result:?}");
    db.close().await.unwrap();
}

/// A line of words from a small vocabulary plus a rare request ID, so some
/// interior terms are rare enough to prefilter.
fn prefilter_line(rng: &mut Rng) -> String {
    format!(
        "{} {} {} req{} {}",
        rng.pick(&["GET", "POST", "get"]),
        rng.pick(&["/api/users", "/api/cart", "/Api/users"]),
        rng.pick(&["200", "500", "timeout"]),
        rng.below(300),
        rng.pick(&["user@example.com", "https://x.io/a?b=1", "done", "-"]),
    )
}

/// `|=` filters whose interior terms narrow reads through postings return
/// what the same filter returns unnarrowed, as a two-branch filter is.
#[tokio::test]
async fn prefiltered_line_filters_match_unfiltered_reads() {
    use crate::codec::RecordType;
    use crate::query::{Direction, QueryOptions, QueryRequest};

    let mut narrowed_reads = 0;
    let mut plain_reads = 0;
    for seed in 1..=10u64 {
        let mut db = LogDb::open(compacting_config()).await.unwrap();
        let namespace = Namespace::default();
        let segment = current_segment().start_ns;
        let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let mut written = Vec::new();
        for _ in 0..12 {
            let batches = ["api", "cart", "web"]
                .into_iter()
                .map(|service| {
                    let entries = (0..1 + rng.below(12))
                        .map(|_| {
                            let line = prefilter_line(&mut rng);
                            written.push(line.clone());
                            LogEntry::new(segment + rng.below(20_000) as i64 * 1_000_000, line)
                        })
                        .collect();
                    LogBatch::new(labels(service, "prod"), entries)
                })
                .collect();
            db.write(&namespace, batches).await.unwrap();
            db.compacted().await;
        }
        let counting = count_reads(
            &mut db,
            vec![crate::codec::record_type_prefix(
                &namespace,
                seg(segment),
                RecordType::ObjectBlock,
            )],
        );
        let end = segment + 20_000_000_000;
        for _ in 0..30 {
            let line = &written[rng.below(written.len() as u64) as usize];
            let needle = if rng.below(5) == 0 {
                "GET /api/users req999 x".to_owned()
            } else {
                let start = rng.below(line.len() as u64 / 2) as usize;
                line[start..line.len() - rng.below(line.len() as u64 / 3) as usize].to_owned()
            };
            let needle = needle.replace('"', "");
            let selector = r#"{environment="prod"}"#;
            let shape = rng.below(4);
            let query = |filter: String| match shape {
                0 => format!("{selector} {filter}"),
                1 => format!("count_over_time({selector} {filter} [5s])"),
                2 => format!("sum by (service) (bytes_over_time({selector} {filter} [3s]))"),
                _ => format!("{selector} {filter} | logfmt | __error__=\"\""),
            };
            let narrowed = query(format!("|= \"{needle}\""));
            let plain = query(format!("|= \"{needle}\" or \"{needle}\""));
            let options = QueryOptions {
                limit: [3, 1_000][rng.below(2) as usize],
                direction: [Direction::Forward, Direction::Backward][rng.below(2) as usize],
                ..QueryOptions::default()
            };
            let run = async |query: String| {
                let request = QueryRequest::range(query, segment, end, 1_000_000_000);
                let result = db.query(&namespace, &request, options.clone()).await;
                (
                    result.map_err(|error| error.to_string()),
                    counting.take()[0],
                )
            };
            let (narrowed_result, (gets, scans)) = run(narrowed.clone()).await;
            narrowed_reads += gets + scans;
            let (plain_result, (gets, scans)) = run(plain).await;
            plain_reads += gets + scans;
            assert_eq!(narrowed_result, plain_result, "seed {seed}: {narrowed}");
        }
        db.close().await.unwrap();
    }
    assert!(
        narrowed_reads < plain_reads,
        "{narrowed_reads} block reads with postings, {plain_reads} without"
    );
}

#[tokio::test]
async fn leading_line_filters_drop_rows_before_copying_and_match_regex_reads() {
    use crate::{Direction, QueryOptions, QueryRequest, QueryResult};

    let db = LogDb::open(test_config()).await.unwrap();
    let namespace = Namespace::new("line-keep").unwrap();
    let batches = ["api", "worker"]
        .map(|service| {
            LogBatch::new(
                labels(service, "prod"),
                (0..40)
                    .map(|timestamp| {
                        let word = if timestamp % 7 == 0 {
                            "Needle here"
                        } else {
                            "plain"
                        };
                        LogEntry::new(timestamp, format!("{service} {word} {timestamp}"))
                    })
                    .collect(),
            )
        })
        .to_vec();
    db.write(&namespace, batches).await.unwrap();

    let run = |query: &'static str, direction| {
        let (db, namespace) = (&db, &namespace);
        async move {
            let result = db
                .query(
                    namespace,
                    &QueryRequest::range(query, 0, 40, 1),
                    QueryOptions {
                        limit: 1_000,
                        direction,
                        ..QueryOptions::default()
                    },
                )
                .await
                .unwrap();
            let QueryResult::Streams(streams) = result else {
                panic!("expected streams");
            };
            let mut lines = streams
                .into_iter()
                .flat_map(|stream| stream.entries.into_iter().map(|entry| entry.line))
                .collect::<Vec<_>>();
            lines.sort();
            lines
        }
    };
    for direction in [Direction::Forward, Direction::Backward] {
        let plain = run(r#"{environment="prod"} |= "Needle here""#, direction).await;
        assert_eq!(plain.len(), 12);
        for query in [
            r#"{environment="prod"} |~ "(?i)needle here""#,
            r#"{environment="prod"} |~ "Needle here""#,
            r#"{environment="prod"} |~ "(?i)NEEDLE" |= "here""#,
        ] {
            assert_eq!(run(query, direction).await, plain, "{query}");
        }
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn retaining_fewer_bytes_returns_the_rest_of_the_overdraft() {
    use crate::memory::{MemoryBudget, MemoryConfig};
    use std::sync::atomic::Ordering;

    let memory = MemoryBudget::new(&MemoryConfig {
        decode_bytes: 1,
        ..MemoryConfig::default()
    });
    let budget = PageBudget::new(10);
    let first = budget.decode(&memory, 1 << 20).await.unwrap();
    let second = budget.decode(&memory, 1 << 20).await.unwrap();
    assert_eq!(budget.overdraft.load(Ordering::Acquire), 1 << 20);
    let kept = second.retain(4096).unwrap();
    assert_eq!(budget.overdraft.load(Ordering::Acquire), 4096);
    drop(kept);
    assert_eq!(budget.overdraft.load(Ordering::Acquire), 0);
    drop(first);
}

#[tokio::test(start_paused = true)]
async fn a_read_that_waits_out_the_decode_budget_overdraws_instead_of_failing() {
    use crate::memory::{MemoryBudget, MemoryConfig};

    // A 100 MiB process budget of which another read holds 70, so the
    // allowance is its 64 MiB floor and the hard limit twice that.
    let memory = MemoryBudget::new(&MemoryConfig {
        decode_bytes: 100 << 20,
        ..MemoryConfig::default()
    });
    let other = PageBudget::new(10);
    let hog = other.decode(&memory, 70 << 20).await.unwrap();
    let budget = PageBudget::new(10);
    // The first unit takes the free 30 MiB, the next two overdraw within the
    // allowance.
    let first = budget.decode(&memory, 30 << 20).await.unwrap();
    let second = budget.decode(&memory, 30 << 20).await.unwrap();
    let third = budget.decode(&memory, 30 << 20).await.unwrap();
    // The next two pass the allowance and wait out the budget, then overdraw
    // within the hard limit rather than fail.
    let fourth = budget.decode(&memory, 30 << 20).await.unwrap();
    let fifth = budget.decode(&memory, 30 << 20).await.unwrap();
    // Another would pass the hard limit, so it fails as read backpressure.
    assert!(matches!(
        budget.decode(&memory, 30 << 20).await,
        Err(Error::ReadBackpressure)
    ));
    drop((first, second, third, fourth, fifth, hog));
}

mod block_index {
    use super::*;
    use crate::codec::SegmentSummary;
    use crate::codec::{
        BlockBound, BlockIndex, block_index_key, block_index_prefix, decode_block_bounds,
        decode_block_index_key, decode_directory_key, decode_object, directory_key,
        directory_prefix, encode_block_bounds,
    };
    use crate::db::query::SAMPLE_UNIT_BYTES;
    use crate::model::{Field, Fields};
    use crate::object::{ReadNeeds, read_blocks};
    use crate::{Direction, QueryOptions, QueryRequest};
    use common::storage::ReadHints;

    const SERVICES: [&str; 4] = ["api", "worker", "db", "cache"];

    fn indexing_config() -> Config {
        let mut config = compacting_config();
        config.retention = None;
        // Four rows to a block and thousands to an object, so merged runs
        // reach hundreds of blocks, several chunks of a read.
        config.page = PageConfig {
            target_size_bytes: 1 << 20,
            max_rows: 4096,
            rows_per_block: 4,
        };
        config.compaction.max_object_bytes = 1 << 20;
        config.compaction.max_object_rows = 4096;
        // As on a reader: block indexes are cached.
        config.block_cache_capacity_bytes = 64 << 20;
        config
    }

    /// Writes `rounds` flushes of rows of every service, at pseudo-random
    /// timestamps in a few of them shared by streams, out of order across
    /// flushes, and lets compaction merge them.
    async fn populate(db: &LogDb, namespace: &Namespace, rounds: u64, seed: u64) {
        populate_with(db, namespace, rounds, seed, false, 40, false).await;
    }

    /// [`populate`] with `rows` rows to a batch. When `ordered` each batch is
    /// sorted by time, as the rows of a log are; when `advancing` each round
    /// is a later slice of the segment than the last, as consecutive flushes
    /// of one writer are, and otherwise rounds overlap, as those of many
    /// writers do.
    async fn populate_with(
        db: &LogDb,
        namespace: &Namespace,
        rounds: u64,
        seed: u64,
        ordered: bool,
        rows: u64,
        advancing: bool,
    ) {
        let mut state = seed | 1;
        let mut next = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        for round in 0..rounds {
            let batches = SERVICES
                .iter()
                .map(|service| {
                    let mut entries = (0..rows)
                        .map(|row| {
                            // A coarse grid makes timestamps collide, within
                            // and across streams.
                            let timestamp = if advancing {
                                // Each round is its own slice of the segment,
                                // as consecutive flushes of a log are.
                                let slot = 10_000_000_000 / rounds as i64;
                                1 + round as i64 * slot + (next(4_000) as i64) * (slot / 4_000)
                            } else {
                                1 + (next(4_000) * 2_000_000) as i64
                            };
                            // Most rows have a level, some none, and a few one
                            // no code stands for; some have other metadata.
                            let mut fields = Vec::new();
                            match next(100) {
                                0..=24 => {}
                                25..=59 => fields.push(Field::new("detected_level", "info")),
                                60..=74 => fields.push(Field::new("detected_level", "warn")),
                                75..=96 => fields.push(Field::new("detected_level", "error")),
                                97 => fields.push(Field::new("detected_level", "weird")),
                                _ => fields.push(Field::new("detected_level", "debug")),
                            }
                            if next(10) == 0 {
                                fields.push(Field::new("trace_id", format!("t{}", next(50))));
                            }
                            LogEntry::with_structured_metadata(
                                timestamp,
                                format!("{service} {round} {row} {timestamp}"),
                                Fields::new(fields).unwrap(),
                            )
                        })
                        .collect::<Vec<_>>();
                    if ordered {
                        entries.sort_by_key(|entry| entry.timestamp_ns);
                    }
                    LogBatch::new(labels(service, "prod"), entries)
                })
                .collect();
            db.write(namespace, batches).await.unwrap();
            db.compacted().await;
        }
    }

    async fn index_records(db: &LogDb, namespace: &Namespace) -> Vec<(ObjectRef, BlockIndex)> {
        let mut found = Vec::new();
        for segment in db
            .visible_segment_ids(namespace, (0, 10_000_000_000), false)
            .unwrap()
        {
            let mut records = db
                .storage
                .scan_prefix_iter(
                    block_index_prefix(namespace, segment),
                    BytesRange::unbounded(),
                    None,
                )
                .await
                .unwrap();
            while let Some(record) = records.next().await.unwrap() {
                found.push((
                    decode_block_index_key(&record.key).unwrap(),
                    decode_block_bounds(&record.value).unwrap(),
                ));
            }
        }
        found
    }

    /// Deletes every block index, leaving the store as one written before
    /// they existed.
    async fn forget_indexes(db: &LogDb, namespace: &Namespace) {
        let writer = db.writer.clone().unwrap();
        let mut ops = Vec::new();
        for segment in db
            .visible_segment_ids(namespace, (0, 10_000_000_000), false)
            .unwrap()
        {
            let mut records = db
                .storage
                .scan_prefix_iter(
                    block_index_prefix(namespace, segment),
                    BytesRange::unbounded(),
                    None,
                )
                .await
                .unwrap();
            while let Some(record) = records.next().await.unwrap() {
                ops.push(RecordOp::Delete(record.key.clone()));
            }
        }
        writer.apply(ops).await.unwrap();
        db.block_indexed.lock().unwrap().clear();
        // The cache holds what the store no longer does.
        db.blocks.clear_indexes();
    }

    /// Every result of the queries below, as text, in a fixed order.
    async fn answers(db: &LogDb, namespace: &Namespace) -> Vec<String> {
        let mut answers = Vec::new();
        for query in [
            r#"{environment="prod"}"#,
            r#"{service="api"}"#,
            r#"{service=~"db|cache"}"#,
        ] {
            for (start, end) in [
                (0, 10_000_000_000),
                (1_000_000_000, 4_000_000_000),
                (7_900_000_000, 8_100_000_000),
                (9_990_000_000, 10_000_000_000),
            ] {
                for limit in [1, 7, 100, 1_000] {
                    for direction in [Direction::Backward, Direction::Forward] {
                        let result = db
                            .query(
                                namespace,
                                &QueryRequest {
                                    query: query.to_owned(),
                                    start_ns: start,
                                    end_ns: end,
                                    step_ns: None,
                                },
                                QueryOptions {
                                    limit,
                                    direction,
                                    ..QueryOptions::default()
                                },
                            )
                            .await
                            .unwrap();
                        answers.push(format!(
                            "{query} {start}..{end} limit {limit} {direction:?}: {result:?}"
                        ));
                    }
                }
            }
        }
        // Searches, whose candidate rows come from the full-text index, and
        // metric queries, which read lines or only their counts.
        for query in [
            r#"{service="api"} |= "api 3""#,
            r#"{environment="prod"} |~ "db [0-9] 1""#,
            r#"{environment="prod"} != "worker""#,
            r#"{service=~"api|db"} |= "cache" or "worker 2""#,
        ] {
            for (start, end) in [(0, 10_000_000_000), (2_000_000_000, 3_500_000_000)] {
                for limit in [3, 1_000] {
                    for direction in [Direction::Backward, Direction::Forward] {
                        let result = db
                            .query(
                                namespace,
                                &QueryRequest {
                                    query: query.to_owned(),
                                    start_ns: start,
                                    end_ns: end,
                                    step_ns: None,
                                },
                                QueryOptions {
                                    limit,
                                    direction,
                                    ..QueryOptions::default()
                                },
                            )
                            .await
                            .unwrap();
                        answers.push(format!(
                            "{query} {start}..{end} limit {limit} {direction:?}: {result:?}"
                        ));
                    }
                }
            }
        }
        for query in [
            r#"count_over_time({service="api"} |= "api" [1s])"#,
            r#"sum by (service) (count_over_time({environment="prod"}[500ms]))"#,
            r#"bytes_over_time({service=~"db|cache"}[2s])"#,
            r#"sum(rate({environment="prod"} |= "cache 2" [1s]))"#,
            r#"sum by (service, detected_level) (count_over_time({environment="prod"}[1s]))"#,
        ] {
            for (start, end, step) in [
                (0, 10_000_000_000, 1_000_000_000),
                (1_000_000_000, 4_000_000_000, 500_000_000),
            ] {
                let result = db
                    .query(
                        namespace,
                        &QueryRequest::range(query, start, end, step),
                        QueryOptions::default(),
                    )
                    .await
                    .unwrap();
                answers.push(format!("{query} {start}..{end}/{step}: {result:?}"));
            }
        }
        answers
    }

    /// Every object of the namespace's segments has an index that lists each
    /// of its runs and says of each block exactly what the block says of
    /// itself, recomputed from the stored block without the index. Returns
    /// the blocks checked.
    async fn verify_indexes(db: &LogDb, namespace: &Namespace) -> usize {
        let mut checked = 0;
        for segment in db
            .visible_segment_ids(namespace, (0, 10_000_000_000), false)
            .unwrap()
        {
            let mut records = db
                .storage
                .scan_prefix_iter(
                    directory_prefix(namespace, segment),
                    BytesRange::unbounded(),
                    None,
                )
                .await
                .unwrap();
            let mut objects = Vec::new();
            while let Some(record) = records.next().await.unwrap() {
                objects.push((
                    decode_directory_key(&record.key).unwrap(),
                    decode_object(&record.value).unwrap(),
                ));
            }
            for (object, stored) in objects {
                let record = db
                    .storage
                    .get(block_index_key(namespace, segment, object))
                    .await
                    .unwrap()
                    .unwrap_or_else(|| panic!("{object:?} has no index"));
                let index = decode_block_bounds(&record.value).unwrap();
                assert_eq!(index.runs.len(), stored.runs.len(), "{object:?}");
                let blocks = read_blocks(
                    db.storage.as_ref(),
                    namespace,
                    segment,
                    object,
                    0..stored.blocks(),
                    ReadNeeds { lines: false },
                    ReadHints::default(),
                )
                .await
                .unwrap();
                let mut blocks = blocks.into_iter();
                for run in &stored.runs {
                    let bounds = index.run(run.stream_id).expect("a run of the object");
                    assert_eq!(bounds.len(), run.blocks as usize);
                    for bound in bounds {
                        // Stored blocks carry no recorded bound, so this reads
                        // the block's meta.
                        let block = blocks.next().unwrap();
                        assert!(block.stats.is_none());
                        assert_eq!(*bound, block.bound().unwrap(), "{object:?}");
                        checked += 1;
                    }
                    assert_eq!(
                        bounds.iter().map(|b| u64::from(b.rows)).sum::<u64>(),
                        u64::from(run.rows)
                    );
                    assert_eq!(
                        bounds.iter().map(|b| b.min_timestamp_ns).min().unwrap(),
                        run.min_timestamp_ns
                    );
                    assert_eq!(
                        bounds.iter().map(|b| b.max_timestamp_ns).max().unwrap(),
                        run.max_timestamp_ns
                    );
                }
            }
        }
        checked
    }

    #[tokio::test]
    async fn every_object_has_an_index_equal_to_what_its_blocks_say() {
        let db = LogDb::open(indexing_config()).await.unwrap();
        let namespace = Namespace::new("indexed").unwrap();
        populate(&db, &namespace, 12, 7).await;
        assert!(index_records(&db, &namespace).await.len() > 1);
        assert!(verify_indexes(&db, &namespace).await > 100);
        db.close().await.unwrap();
    }

    /// Merges carry what is recorded of the blocks they copy, and compute it
    /// for the blocks they re-encode, over several levels and for many
    /// shapes of write: the index of every merged object is what its blocks
    /// say.
    #[tokio::test]
    async fn merged_objects_have_indexes_equal_to_what_their_blocks_say() {
        for (seed, rounds, rows_per_block) in [(1, 30, 4), (2, 20, 3), (9, 25, 8), (4, 6, 1)] {
            let mut config = indexing_config();
            config.page.rows_per_block = rows_per_block;
            let db = LogDb::open(config).await.unwrap();
            let namespace = Namespace::new("merged").unwrap();
            populate(&db, &namespace, rounds, seed).await;
            let checked = verify_indexes(&db, &namespace).await;
            assert!(checked > 0, "seed {seed}");
            // Some objects are merged outputs, of a level above 0.
            assert!(
                index_records(&db, &namespace)
                    .await
                    .iter()
                    .any(|(object, _)| object.level > 0),
                "seed {seed} did not merge"
            );
            db.close().await.unwrap();
        }
    }

    /// Objects written before block indexes merge with ones written since:
    /// the output's index is computed for the legacy blocks it copies, and
    /// results are those of a store that never lacked indexes.
    #[tokio::test]
    async fn legacy_objects_merge_into_correctly_indexed_ones() {
        let namespace = Namespace::new("mixed").unwrap();
        let reference = LogDb::open(indexing_config()).await.unwrap();
        let db = LogDb::open(indexing_config()).await.unwrap();
        for (round, seed) in [(0u64, 5u64), (1, 6), (2, 7)] {
            for db in [&reference, &db] {
                populate(db, &namespace, 6, seed + round).await;
            }
            // Everything so far is as it was written before block indexes.
            forget_indexes(&db, &namespace).await;
        }
        // Now with indexes for what is written next, merging with the rest.
        for db in [&reference, &db] {
            populate(db, &namespace, 10, 99).await;
        }
        verify_indexes_of_objects_that_have_one(&db, &namespace).await;
        assert_eq!(
            answers(&db, &namespace).await,
            answers(&reference, &namespace).await
        );
        // Backfill completes the picture, and still changes no answer.
        db.flush().await.unwrap();
        db.flush_memtable().await.unwrap();
        while db.index_blocks().await.unwrap() > 0 {}
        assert!(verify_indexes(&db, &namespace).await > 0);
        assert_eq!(
            answers(&db, &namespace).await,
            answers(&reference, &namespace).await
        );
        db.close().await.unwrap();
        reference.close().await.unwrap();
    }

    /// [`verify_indexes`] of the objects that have an index, which a store
    /// with legacy objects does not all have.
    async fn verify_indexes_of_objects_that_have_one(db: &LogDb, namespace: &Namespace) {
        let mut verified = 0;
        for (object, index) in index_records(db, namespace).await {
            for segment in db
                .visible_segment_ids(namespace, (0, 10_000_000_000), false)
                .unwrap()
            {
                let Some(directory) = db
                    .storage
                    .get(directory_key(namespace, segment, object))
                    .await
                    .unwrap()
                else {
                    continue;
                };
                let stored = decode_object(&directory.value).unwrap();
                let mut blocks = read_blocks(
                    db.storage.as_ref(),
                    namespace,
                    segment,
                    object,
                    0..stored.blocks(),
                    ReadNeeds { lines: false },
                    ReadHints::default(),
                )
                .await
                .unwrap()
                .into_iter();
                for run in &stored.runs {
                    let bounds = index.run(run.stream_id).expect("a run of the object");
                    assert_eq!(bounds.len(), run.blocks as usize);
                    for bound in bounds {
                        assert_eq!(*bound, blocks.next().unwrap().bound().unwrap());
                        verified += 1;
                    }
                }
            }
        }
        assert!(verified > 0);
    }

    /// The hard requirement: a store written before block indexes, one with
    /// them, and one backfilled answer every query identically.
    #[tokio::test]
    async fn results_do_not_depend_on_whether_blocks_are_indexed() {
        for seed in [3, 11, 29] {
            let db = LogDb::open(indexing_config()).await.unwrap();
            let namespace = Namespace::new("equivalent").unwrap();
            populate(&db, &namespace, 12, seed).await;

            let with_indexes = answers(&db, &namespace).await;
            let before = index_records(&db, &namespace).await;
            assert!(!before.is_empty());

            forget_indexes(&db, &namespace).await;
            assert!(index_records(&db, &namespace).await.is_empty());
            let legacy = answers(&db, &namespace).await;
            assert_eq!(with_indexes.len(), legacy.len());
            for (indexed, legacy) in with_indexes.iter().zip(&legacy) {
                assert_eq!(indexed, legacy, "seed {seed}");
            }

            // Backfilling recreates exactly the indexes the writes made,
            // and is done once it has. Segments are listed from storage.
            db.flush().await.unwrap();
            db.flush_memtable().await.unwrap();
            let mut backfilled = 0;
            loop {
                let count = db.index_blocks().await.unwrap();
                if count == 0 {
                    break;
                }
                backfilled += count;
            }
            assert_eq!(backfilled, before.len());
            let mut after = index_records(&db, &namespace).await;
            let mut before = before;
            before.sort_by_key(|(object, _)| *object);
            after.sort_by_key(|(object, _)| *object);
            assert_eq!(after, before);
            let filled = answers(&db, &namespace).await;
            assert_eq!(filled, with_indexes, "seed {seed}");
            db.close().await.unwrap();
        }
    }

    /// Every block index record's key with its index.
    async fn index_entries(db: &LogDb, namespace: &Namespace) -> Vec<(Bytes, BlockIndex)> {
        let mut found = Vec::new();
        for segment in db
            .visible_segment_ids(namespace, (0, 10_000_000_000), false)
            .unwrap()
        {
            let mut records = db
                .storage
                .scan_prefix_iter(
                    block_index_prefix(namespace, segment),
                    BytesRange::unbounded(),
                    None,
                )
                .await
                .unwrap();
            while let Some(record) = records.next().await.unwrap() {
                found.push((
                    record.key.clone(),
                    decode_block_bounds(&record.value).unwrap(),
                ));
            }
        }
        found
    }

    /// Replaces every one of `entries` with `replace` of its index, and drops
    /// the decoded indexes cached from before, so later reads decode the
    /// replacements.
    async fn replace_indexes(
        db: &LogDb,
        entries: &[(Bytes, BlockIndex)],
        replace: impl Fn(&BlockIndex) -> Bytes,
    ) {
        assert!(!entries.is_empty());
        let ops = entries
            .iter()
            .map(|(key, index)| RecordOp::put_with_ttl(key.clone(), replace(index), Ttl::NoExpiry))
            .collect();
        db.writer.clone().unwrap().apply(ops).await.unwrap();
        db.blocks.clear_indexes();
    }

    /// An index that does not describe its run, or cannot be read, is not
    /// trusted, whatever wrote it.
    #[tokio::test]
    async fn an_index_that_does_not_fit_its_run_is_ignored() {
        let db = LogDb::open(indexing_config()).await.unwrap();
        let namespace = Namespace::new("untrusted").unwrap();
        populate(&db, &namespace, 12, 5).await;
        let expected = answers(&db, &namespace).await;
        let entries = index_entries(&db, &namespace).await;
        assert!(!entries.is_empty());

        // Right counts, wrong times and rows.
        replace_indexes(&db, &entries, |index| {
            let lying = BlockIndex {
                runs: index
                    .runs
                    .iter()
                    .map(|(stream, blocks)| {
                        let block = BlockBound {
                            min_timestamp_ns: 5,
                            max_timestamp_ns: 5,
                            rows: 1,
                            line_bytes: 1,
                            ..BlockBound::default()
                        };
                        (*stream, vec![block; blocks.len()])
                    })
                    .collect(),
            };
            encode_block_bounds(&lying).unwrap()
        })
        .await;
        assert_eq!(answers(&db, &namespace).await, expected, "wrong bounds");
        // One block too few.
        replace_indexes(&db, &entries, |index| {
            let mut short = index.clone();
            for (_, blocks) in &mut short.runs {
                blocks.pop();
            }
            encode_block_bounds(&short).unwrap()
        })
        .await;
        assert_eq!(answers(&db, &namespace).await, expected, "short");
        // The blocks' times shifted outside their run's.
        replace_indexes(&db, &entries, |index| {
            let mut shifted = index.clone();
            for (_, blocks) in &mut shifted.runs {
                for block in blocks {
                    block.min_timestamp_ns =
                        block.min_timestamp_ns.saturating_add(1_000_000_000_000);
                    block.max_timestamp_ns =
                        block.max_timestamp_ns.saturating_add(1_000_000_000_000);
                }
            }
            encode_block_bounds(&shifted).unwrap()
        })
        .await;
        assert_eq!(answers(&db, &namespace).await, expected, "shifted");
        // Unreadable, from a format this version does not know to nothing.
        replace_indexes(&db, &entries, |_| Bytes::from_static(&[200, 1, 2, 3])).await;
        assert_eq!(answers(&db, &namespace).await, expected, "unknown format");
        replace_indexes(&db, &entries, |_| Bytes::new()).await;
        assert_eq!(answers(&db, &namespace).await, expected, "empty");
        db.close().await.unwrap();
    }

    /// Bytes of decoding a read of the newest rows is charged.
    async fn bytes_charged(db: &LogDb, namespace: &Namespace) -> u64 {
        let budget = PageBudget::new(usize::MAX);
        let mut rows = 0usize;
        db.read_segments(
            namespace,
            (0, 10_000_000_000),
            &StreamFilter::exact(Vec::new()),
            &budget,
            true,
            |chunk| {
                rows += chunk.len();
                Ok(if rows >= 5 {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                })
            },
        )
        .await
        .unwrap();
        budget.admitted.load(Ordering::Relaxed)
    }

    /// Bytes of decoding a full read of `filter` over `window` is charged, and
    /// what it returns.
    async fn full_read_charge(
        db: &LogDb,
        namespace: &Namespace,
        window: (i64, i64),
        filter: &StreamFilter,
    ) -> (u64, Vec<String>) {
        let budget = PageBudget::new(usize::MAX);
        let targets = db
            .scan_targets(namespace, window.0, window.1, filter)
            .await
            .unwrap();
        let mut lines = Vec::new();
        db.read_bounded_with(namespace, targets, &budget, |rows| {
            lines.extend(rows.into_iter().map(|row| row.entry.line));
            Ok(())
        })
        .await
        .unwrap();
        lines.sort();
        (budget.admitted.load(Ordering::Relaxed), lines)
    }

    /// A read that is not limit-bound reads only the blocks of a run that
    /// overlap its window, and for a search only those holding a candidate
    /// row, and returns what reading the runs whole does.
    #[tokio::test]
    async fn full_reads_skip_blocks_outside_their_window_and_without_candidates() {
        let db = LogDb::open(indexing_config()).await.unwrap();
        let namespace = Namespace::new("pruned").unwrap();
        populate_with(&db, &namespace, 6, 23, true, 100, true).await;
        // One row of a rare term, which later writes merge into long runs.
        db.write(
            &namespace,
            vec![LogBatch::new(
                labels("api", "prod"),
                vec![LogEntry::new(5_000_000_001, "uniqueneedle in the middle")],
            )],
        )
        .await
        .unwrap();
        db.compacted().await;
        populate_with(&db, &namespace, 6, 24, true, 100, true).await;
        let everything = StreamFilter::exact(Vec::new());
        let search =
            StreamFilter::exact(Vec::new()).with_line_terms(Some(vec!["uniqueneedle".to_owned()]));
        let narrow = (4_990_000_000, 5_010_000_000);
        let whole = (0, 10_000_000_000);

        let (window_indexed, window_rows) =
            full_read_charge(&db, &namespace, narrow, &everything).await;
        let (search_indexed, search_rows) = full_read_charge(&db, &namespace, whole, &search).await;
        forget_indexes(&db, &namespace).await;
        let (window_legacy, window_legacy_rows) =
            full_read_charge(&db, &namespace, narrow, &everything).await;
        let (search_legacy, search_legacy_rows) =
            full_read_charge(&db, &namespace, whole, &search).await;

        assert_eq!(window_rows, window_legacy_rows);
        assert_eq!(search_rows, search_legacy_rows);
        assert!(search_rows.iter().any(|line| line.contains("uniqueneedle")));
        assert!(
            window_indexed * 3 < window_legacy,
            "narrow window: {window_indexed} bytes charged with indexes, {window_legacy} without"
        );
        assert!(
            search_indexed * 3 < search_legacy,
            "search: {search_indexed} bytes charged with indexes, {search_legacy} without"
        );
        db.close().await.unwrap();
    }

    /// Bytes of decoding the units of a metric query are charged, and its
    /// answer.
    async fn metric_charge(db: &LogDb, namespace: &Namespace, query: &str) -> (u64, String) {
        let charged = Arc::new(AtomicU64::new(0));
        let result = SAMPLE_UNIT_BYTES
            .scope(
                Arc::clone(&charged),
                db.query(
                    namespace,
                    &QueryRequest::range(query, 0, 10_000_000_000, 1_000_000_000),
                    QueryOptions::default(),
                ),
            )
            .await
            .unwrap();
        (charged.load(Ordering::Relaxed), format!("{result:?}"))
    }

    /// What the segment's counts by stream, bucket and level are.
    async fn segment_counts(db: &LogDb, namespace: &Namespace) -> String {
        let summary = SegmentSummary {
            generation: 0,
            expires_at_unix_ms: None,
            bucket_ns: 1_000_000_000,
            levels: true,
        };
        let counts = db.count_segment(namespace, seg(0), &summary).await.unwrap();
        format!("{:?}", counts.streams)
    }

    /// Counts that read no lines, with or without a level grouping, read only
    /// the blocks an evaluation window splits and answer as reading every
    /// block does; so do the counts a summary is made of, by level.
    #[tokio::test]
    async fn metric_counts_read_only_the_blocks_a_window_splits() {
        let db = LogDb::open(indexing_config()).await.unwrap();
        let namespace = Namespace::new("counted").unwrap();
        populate_with(&db, &namespace, 8, 31, true, 300, true).await;
        db.flush().await.unwrap();
        db.flush_memtable().await.unwrap();
        let indexed_counts = segment_counts(&db, &namespace).await;
        for query in [
            r#"sum by (service) (count_over_time({environment="prod"}[1s]))"#,
            r#"sum by (detected_level) (count_over_time({environment="prod"}[1s]))"#,
            r#"sum by (service, detected_level) (bytes_over_time({environment="prod"}[2s]))"#,
        ] {
            let (indexed_bytes, indexed) = metric_charge(&db, &namespace, query).await;
            forget_indexes(&db, &namespace).await;
            let (legacy_bytes, legacy) = metric_charge(&db, &namespace, query).await;
            assert_eq!(indexed, legacy, "{query}");
            assert!(
                indexed_bytes * 2 <= legacy_bytes,
                "{query}: {indexed_bytes} bytes charged with indexes, {legacy_bytes} without"
            );
            assert_eq!(
                segment_counts(&db, &namespace).await,
                indexed_counts,
                "{query}"
            );
            // Back to indexed, for the next query.
            db.flush().await.unwrap();
            db.flush_memtable().await.unwrap();
            while db.index_blocks().await.unwrap() > 0 {}
        }
        db.close().await.unwrap();
    }

    /// The fewest pages, as `max_pages`, a query is allowed and still runs,
    /// and its answer then.
    async fn fewest_pages(
        db: &LogDb,
        namespace: &Namespace,
        request: &QueryRequest,
        limit: usize,
    ) -> (usize, String) {
        for max_pages in 1..=200 {
            let result = db
                .query(
                    namespace,
                    request,
                    QueryOptions {
                        max_pages,
                        limit,
                        direction: Direction::Backward,
                        ..QueryOptions::default()
                    },
                )
                .await;
            match result {
                Ok(result) => return (max_pages, format!("{result:?}")),
                Err(Error::Query(message)) if message.contains("max_pages") => {}
                Err(error) => panic!("{error}"),
            }
        }
        panic!("{} needs more than 200 pages", request.query);
    }

    /// The page limit counts the objects a query reads, so an index, which
    /// cuts what is read of an object into smaller reads, needs no more
    /// pages than reading without one does, however a query is shaped.
    #[tokio::test]
    async fn an_index_never_needs_more_pages_than_reading_without_one() {
        // Rows in order, as a log's are, and out of order across flushes, as
        // those of many writers are, so that merged runs interleave in time.
        for (ordered, advancing) in [(true, true), (false, false), (true, false)] {
            an_index_never_needs_more_pages(ordered, advancing).await;
        }
    }

    async fn an_index_never_needs_more_pages(ordered: bool, advancing: bool) {
        let db = LogDb::open(indexing_config()).await.unwrap();
        let namespace = Namespace::new("paged").unwrap();
        populate_with(&db, &namespace, 8, 41, ordered, 300, advancing).await;
        db.flush().await.unwrap();
        db.flush_memtable().await.unwrap();
        let range = |query: &str, start, end, step| QueryRequest::range(query, start, end, step);
        let requests = [
            range(
                r#"count_over_time({service=~".+"}[10s])"#,
                0,
                10_000_000_000,
                1_000_000_000,
            ),
            range(
                r#"sum by (service) (count_over_time({environment="prod"}[1s]))"#,
                0,
                10_000_000_000,
                1_000_000_000,
            ),
            range(
                r#"sum by (detected_level) (rate({environment="prod"}[2s]))"#,
                0,
                10_000_000_000,
                1_000_000_000,
            ),
            range(
                r#"sum by (service, detected_level) (bytes_over_time({environment="prod"}[1s]))"#,
                1_500_000_000,
                7_300_000_000,
                500_000_000,
            ),
            range(
                r#"sum(count_over_time({environment="prod"} |= "api" [1s]))"#,
                0,
                10_000_000_000,
                1_000_000_000,
            ),
            // A window inside the segment, which leaves blocks of a run out.
            range(
                r#"sum by (service) (count_over_time({environment="prod"} | label_format fixed="x" [500ms]))"#,
                4_000_000_000,
                5_000_000_000,
                250_000_000,
            ),
            range(
                r#"sum (count_over_time({environment="prod"} |~ "(api|db) [0-9]+ 1" [500ms]))"#,
                4_300_000_000,
                4_700_000_000,
                100_000_000,
            ),
            // Stages that need the lines, so every block is read, not counted.
            range(
                r#"sum by (service) (count_over_time({environment="prod"} | label_format fixed="x" [1s]))"#,
                0,
                10_000_000_000,
                1_000_000_000,
            ),
            range(
                r#"sum by (detected_level) (count_over_time({service=~"api|db"} |~ "(api|db) [0-9]+" | label_format fixed="x" [2s]))"#,
                500_000_000,
                9_500_000_000,
                1_000_000_000,
            ),
            QueryRequest {
                query: r#"{environment="prod"}"#.to_owned(),
                start_ns: 0,
                end_ns: 10_000_000_000,
                step_ns: None,
            },
            QueryRequest {
                query: r#"{environment="prod"} |= "worker 3""#.to_owned(),
                start_ns: 2_000_000_000,
                end_ns: 9_000_000_000,
                step_ns: None,
            },
        ];
        for request in &requests {
            for limit in [5, 1_000] {
                let (indexed_pages, indexed) = fewest_pages(&db, &namespace, request, limit).await;
                forget_indexes(&db, &namespace).await;
                let (legacy_pages, legacy) = fewest_pages(&db, &namespace, request, limit).await;
                assert_eq!(indexed, legacy, "{}", request.query);
                assert!(
                    indexed_pages <= legacy_pages,
                    "{} limit {limit} (ordered {ordered}, advancing {advancing}): {indexed_pages} pages with indexes, {legacy_pages} without",
                    request.query
                );
                db.flush().await.unwrap();
                db.flush_memtable().await.unwrap();
                while db.index_blocks().await.unwrap() > 0 {}
            }
        }
        db.close().await.unwrap();
    }

    /// A limit-bound list of the namespace, which plans with block indexes.
    async fn list(db: &LogDb, namespace: &Namespace) -> String {
        let result = db
            .query(
                namespace,
                &QueryRequest {
                    query: r#"{environment="prod"}"#.to_owned(),
                    start_ns: 0,
                    end_ns: 10_000_000_000,
                    step_ns: None,
                },
                QueryOptions {
                    limit: 25,
                    direction: Direction::Backward,
                    ..QueryOptions::default()
                },
            )
            .await
            .unwrap();
        format!("{result:?}")
    }

    /// An index is fetched once: reads of an object read before plan from
    /// the cache, and answer as they did.
    #[tokio::test]
    async fn a_cached_index_is_not_fetched_again() {
        let mut db = LogDb::open(indexing_config()).await.unwrap();
        let namespace = Namespace::new("cached").unwrap();
        populate_with(&db, &namespace, 12, 53, true, 200, true).await;
        db.flush().await.unwrap();
        db.flush_memtable().await.unwrap();
        let counting = count_reads(&mut db, vec![block_index_prefix(&namespace, seg(0))]);
        let first = list(&db, &namespace).await;
        let fetched = counting
            .take()
            .into_iter()
            .map(|(gets, _)| gets)
            .sum::<usize>();
        assert!(fetched > 0, "the first read fetched no index");
        assert!(db.blocks.index_weight() > 0);
        let second = list(&db, &namespace).await;
        assert_eq!(second, first);
        assert_eq!(
            counting
                .take()
                .into_iter()
                .map(|(gets, _)| gets)
                .sum::<usize>(),
            0,
            "the second read fetched indexes again"
        );
        // Without the cache, as on a writer, every read fetches.
        db.blocks.clear_indexes();
        assert_eq!(list(&db, &namespace).await, first);
        assert!(
            counting
                .take()
                .into_iter()
                .map(|(gets, _)| gets)
                .sum::<usize>()
                > 0
        );
        db.close().await.unwrap();
    }

    /// The indexes the cache holds weigh no more than their share of the
    /// block cache's bytes however many are read, and what they hold is
    /// charged what it costs.
    #[tokio::test]
    async fn cached_indexes_stay_within_their_share_of_the_cache() {
        let mut config = indexing_config();
        // An eighth of this is 16 KiB, and an index worth keeping at most
        // a sixteenth of that.
        config.block_cache_capacity_bytes = 128 << 10;
        let db = LogDb::open(config).await.unwrap();
        let namespace = Namespace::new("bounded").unwrap();
        populate_with(&db, &namespace, 12, 59, true, 200, true).await;
        db.flush().await.unwrap();
        db.flush_memtable().await.unwrap();
        let first = list(&db, &namespace).await;
        for _ in 0..3 {
            assert_eq!(list(&db, &namespace).await, first);
            assert!(
                db.blocks.index_weight() <= (128 << 10) / 8,
                "{} bytes of indexes cached",
                db.blocks.index_weight()
            );
        }
        // Nothing is kept for a cache of no bytes.
        let mut off = indexing_config();
        off.block_cache_capacity_bytes = 0;
        let uncached = LogDb::open(off).await.unwrap();
        let other = Namespace::new("uncached").unwrap();
        populate_with(&uncached, &other, 12, 59, true, 200, true).await;
        list(&uncached, &other).await;
        assert_eq!(uncached.blocks.index_weight(), 0);
        db.close().await.unwrap();
        uncached.close().await.unwrap();
    }

    /// Planning with an index holds the decode budget for what it decodes,
    /// gives it all back, and when there is no room does without the index and
    /// reads as it would have, rather than wait on reads that may wait on it.
    #[tokio::test]
    async fn planning_with_an_index_is_charged_to_the_decode_budget() {
        let db = LogDb::open(indexing_config()).await.unwrap();
        let namespace = Namespace::new("accounted").unwrap();
        populate_with(&db, &namespace, 12, 61, true, 200, true).await;
        db.flush().await.unwrap();
        db.flush_memtable().await.unwrap();
        let capacity = db.memory.decode_available();
        let indexed = list(&db, &namespace).await;
        assert_eq!(db.memory.decode_available(), capacity, "budget leaked");
        for query in [
            r#"sum by (detected_level) (count_over_time({environment="prod"}[1s]))"#,
            r#"count_over_time({service="api"} |= "api 3" [1s])"#,
        ] {
            db.query(
                &namespace,
                &QueryRequest::range(query, 0, 10_000_000_000, 1_000_000_000),
                QueryOptions::default(),
            )
            .await
            .unwrap();
            assert_eq!(db.memory.decode_available(), capacity, "{query}");
        }
        // With the whole decode budget held elsewhere, planning cannot be
        // charged: the lookup gives up after its wait, having fetched and
        // cached nothing, and has the index once the budget is free.
        db.blocks.clear_indexes();
        let (segment, object) = {
            let segment = seg(0);
            let mut records = db
                .storage
                .scan_prefix_iter(
                    block_index_prefix(&namespace, segment),
                    BytesRange::unbounded(),
                    None,
                )
                .await
                .unwrap();
            let record = records.next().await.unwrap().expect("an indexed object");
            (segment, decode_block_index_key(&record.key).unwrap())
        };
        let held = db.memory.decode(capacity).await.unwrap();
        let started = std::time::Instant::now();
        let none = db
            .block_index(&namespace, segment, object, &[0, 1, 2, 3], 1_000)
            .await
            .unwrap();
        assert!(none.is_none(), "an index was planned with no room");
        assert!(started.elapsed() >= Duration::from_millis(200));
        assert!(started.elapsed() < Duration::from_secs(10));
        assert_eq!(
            db.blocks.index_weight(),
            0,
            "an index was fetched without room"
        );
        drop(held);
        let found = db
            .block_index(&namespace, segment, object, &[0, 1, 2, 3], 1_000)
            .await
            .unwrap();
        let (index, permit) = found.expect("the index, with room");
        assert!(!index.runs.is_empty());
        // What it holds is its decoded size, and is given back.
        assert_eq!(
            db.memory.decode_available(),
            capacity - 1_000 * std::mem::size_of::<BlockBound>() as u64
        );
        drop(permit);
        assert_eq!(db.memory.decode_available(), capacity);
        // And reads after all that read what they did before it.
        assert_eq!(list(&db, &namespace).await, indexed);
        assert_eq!(db.memory.decode_available(), capacity, "budget leaked");
        db.close().await.unwrap();
    }

    /// What the index is for: a limit-bound read of long runs reads a small
    /// part of them, and fewer units than reading them whole.
    #[tokio::test]
    async fn a_limit_bound_read_with_indexes_is_charged_less() {
        let mut db = LogDb::open(indexing_config()).await.unwrap();
        // Prefetch no more than one unit ahead, so that the units counted
        // are those the read needed.
        db.tuning.pipeline_units = 1;
        db.tuning.segment_lookahead = 1;
        let namespace = Namespace::new("frugal").unwrap();
        populate(&db, &namespace, 12, 17).await;
        let indexed = bytes_charged(&db, &namespace).await;
        forget_indexes(&db, &namespace).await;
        let whole = bytes_charged(&db, &namespace).await;
        assert!(
            indexed < whole,
            "{indexed} bytes charged with indexes, {whole} without"
        );
        db.close().await.unwrap();
    }

    /// The backfill holds the decode budget for a batch of block headers
    /// before it fetches them, so with no room it reads no block at all and
    /// waits; once there is room it indexes, and gives all of it back.
    #[tokio::test]
    async fn the_backfill_reserves_the_decode_budget_before_it_reads() {
        let mut db = LogDb::open(indexing_config()).await.unwrap();
        let namespace = Namespace::new("reserved").unwrap();
        populate(&db, &namespace, 12, 17).await;
        db.flush().await.unwrap();
        db.flush_memtable().await.unwrap();
        forget_indexes(&db, &namespace).await;
        fn class(key: &[u8]) -> &'static str {
            match crate::codec::key_record_type(key) {
                Some(6) => "block",
                _ => "other",
            }
        }
        let counting = Arc::new(common::storage::counting::CountingStorage::new(
            db.storage.clone(),
            class,
        ));
        db.storage = counting.clone();
        let blocks_read =
            |reads: std::collections::BTreeMap<_, common::storage::counting::ReadStats>| {
                reads
                    .iter()
                    .filter(|((_, class), _)| *class == "block")
                    .map(|(_, stats)| stats.records)
                    .sum::<u64>()
            };

        let capacity = db.memory.decode_available();
        let held = db.memory.decode(capacity).await.unwrap();
        counting.take();
        let waited = tokio::time::timeout(Duration::from_millis(300), db.index_blocks_pass()).await;
        assert!(waited.is_err(), "indexed with no decode budget free");
        assert_eq!(
            blocks_read(counting.take()),
            0,
            "blocks read before budget was held"
        );

        drop(held);
        let pass = db.index_blocks_pass().await.unwrap();
        assert!(pass.indexed > 0);
        assert!(pass.pending > 0, "a pass with work to do reports a backlog");
        assert!(blocks_read(counting.take()) > 0);
        assert_eq!(db.memory.decode_available(), capacity, "budget leaked");
        while db.index_blocks().await.unwrap() > 0 {}
        let drained = db.index_blocks_pass().await.unwrap();
        assert_eq!((drained.indexed, drained.pending), (0, 0), "backlog left");
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn single_block_runs_are_indexed_too() {
        let mut config = indexing_config();
        config.page.rows_per_block = 1_000;
        let db = LogDb::open(config).await.unwrap();
        let namespace = Namespace::new("short").unwrap();
        populate(&db, &namespace, 3, 2).await;
        assert!(verify_indexes(&db, &namespace).await > 0);
        db.flush().await.unwrap();
        db.flush_memtable().await.unwrap();
        // Written with their indexes, so there is nothing to backfill.
        assert_eq!(db.index_blocks().await.unwrap(), 0);
        db.close().await.unwrap();
    }
}
