# Logs configuration

Run `plural-logs-server --config <path>`. The following is a complete representative
configuration; copy it and adjust the values for the deployment. See
[sharding](../common/sharding.md) and
[authentication](../common/authentication.md) for operational details.

```yaml
# Server role: standalone, writer, or reader.
# Standalone serves reads and writes and requires backend: standalone.
mode: standalone

listeners:
  http: 0.0.0.0:3100 # Public Loki-compatible HTTP API.
  grpc: 0.0.0.0:9091 # Internal writer-to-writer gRPC API.

storage:
  # Storage types are SlateDb and InMemory (case-sensitive).
  type: SlateDb
  path: logs # Object-key prefix; namespace/shard suffixes are added.
  settings_path: /etc/logs/SlateDb.toml # Optional SlateDB settings file.

  # Object-store types: Local, Aws, Azure, Gcp, or InMemory.
  object_store:
    type: Local
    path: /var/lib/logs
  # AWS example (credentials come from the standard AWS provider chain):
  # object_store:
  #   type: Aws
  #   region: us-east-1
  #   bucket: logs
  #   endpoint: http://minio:9000 # Optional S3-compatible endpoint.
  #   allow_http: true
  #   virtual_hosted_style: false
  # Azure example:
  # object_store:
  #   type: Azure
  #   account: telemetry
  #   container: logs
  #   endpoint: http://azurite:10000/telemetry # Optional.
  #   allow_http: true
  # GCP example:
  # object_store:
  #   type: Gcp
  #   bucket: logs
  #   base_url: http://gcs-emulator:4443 # Optional.
  # In-memory object-store example (development and tests only):
  # object_store:
  #   type: InMemory

  # Optional SST data-block cache. FoyerHybrid adds a disposable disk tier.
  block_cache:
    type: FoyerHybrid
    memory_capacity: 536870912 # Bytes; 512 MiB.
    disk_capacity: 10737418240 # Bytes; 10 GiB.
    disk_path: /var/cache/logs
    write_policy: WriteOnInsertion # Or WriteOnEviction.
    flushers: 4
    buffer_pool_size: 16777216 # Optional; default is memory_capacity / 32.
    submit_queue_size_threshold: 1073741824 # Bytes; default 1 GiB.
  # In-memory cache alternative:
  # block_cache:
  #   type: FoyerMemory
  #   capacity: 536870912
  #   shards: 8 # Optional; Foyer derives this from CPUs when omitted.

  # Optional cache for indexes, filters, and statistics.
  meta_cache:
    type: FoyerMemory
    capacity: 134217728 # Bytes; 128 MiB.
    shards: 8 # Optional.

  # The disk readers cache blocks on; SST blocks are sized to throughput / iops
  # (a power of two, 4-64 KiB) so scans stream the disk rather than exhaust its
  # IOPS. Defaults to an AWS EBS gp3 volume's baseline, giving 64 KiB blocks.
  # Writers and readers of one database should describe the same disk.
  disk:
    throughput_bytes_per_second: 131072000 # 125 MiB/s.
    iops: 3000

# Entire storage alternative for ephemeral development and tests:
# storage:
#   type: InMemory

segment_duration_seconds: 3600 # Time partition width; keep stable for a dataset.
retention_seconds: 1209600 # Logical retention; 14 days, the default. `null` keeps data forever.
# Labels new streams are grouped by first when they get stream IDs, so a
# selector on them reads a narrow ID range; then the other labels, fewest
# values first. The default is Console's cluster and namespace labels, as
# Alloy's Loki pushes and OTLP resources name them. `[]` disables it; changing
# it only affects streams created afterwards.
stream_locality_labels: [cluster, k8s_cluster_name, namespace, k8s_namespace_name]
# IDs reserved at once for the new streams of a segment sharing their first
# `stream_locality_labels` label (e.g. one cluster), so streams first seen
# late in the segment still land next to their cluster's; `0` disables it.
# The config parser rejects unknown fields, so binaries older than this
# option refuse a config that sets it: leave it unset (256) during a rolling
# upgrade or rollback. Either setting can resume data the other wrote.
# stream_id_block_size: 256
# Builds a BM25 index of log lines at write time (CRD:
# `spec.config.fullTextIndex`). It narrows `|=` filters on rare tokens and
# ranks `| match` from postings, but costs writers about a dozen storage
# records per entry on typical Kubernetes lines, cutting entries per core.
# Off, every query scans like Loki and returns the same rows. Segments
# written while it was off are scanned even after it is turned on. Binaries
# older than this option reject a config that sets it, so leave it unset
# during a rolling upgrade or rollback.
# full_text_index: false

# Each write-buffer flush packs every written stream of a segment into
# multi-stream objects; these limits cut larger flushes into several objects.
page:
  target_size_bytes: 1048576 # Preferred object size; 1 MiB.
  max_rows: 16384 # Maximum rows in an object.
  rows_per_block: 256 # Rows per independently decoded single-stream block.

# Writer-side merging of each segment's small objects after write-buffer flushes.
compaction:
  enabled: true
  # Adjacent same-level objects merged into one; at least 2. Fewer merge when
  # the next would push the result past the merge limits below.
  fan_in: 8
  # Largest object a merge produces, independent of the page limits flushes
  # cut at. Merges run one at a time, holding their inputs and output in
  # memory, so the writer needs a few times this much headroom.
  max_object_bytes: 33554432 # 32 MiB.
  max_object_rows: 262144
  min_age_seconds: 30 # Age of a flushed object before its first merge.
  # After a segment ends, merge its remaining small objects regardless of fan_in.
  finalize_after_seconds: 300
  # Replaced objects stay readable this long for in-flight queries and
  # read replicas; keep it above the longest query and replica lag.
  delete_delay_seconds: 600
  max_merges_per_flush: 256

# Rollup of closed 4-hour windows, then UTC days, of segments into wider segments; see
# [Segment rollup](../common/segment-rollup.md). Reader-mode servers never roll up.
rollup:
  enabled: true
  max_segment_bytes: 4294967296 # Largest rollup segment by covered bytes; 4 GiB.
  delay_seconds: 600 # How long after a window or day ends before it is rolled up.
  window_seconds: 14400 # Width of the windows rolled up as the day goes; 4 hours.
  merge_wait_seconds: 1800 # Longest a rollup waits for its merge before it is sealed anyway.
  interval_seconds: 300 # How often closed windows and days are looked for.
  copy_buffer_bytes: 67108864 # Copied bytes queued before waiting for storage; the operator sizes it from the memory limit.
  concurrency: 1 # Rollups run at once; the operator renders one per 3 cores and 4 GiB of limit, up to 4.

# How often writers summarize settled segments into per-minute row counts, split
# by detected_level, which metric queries that read no lines, or filter only on
# labels such as `| detected_level="error"`, count from; 0 disables it. The same
# interval paces the pass that indexes the blocks of objects written before block
# indexes (see the storage format), so that limit-bound reads of older segments
# stop early.
summary_interval_seconds: 300

# Give every pushed entry a detected_level structured metadata field (trace,
# debug, info, warn, error, critical, fatal or unknown) unless it has one, as
# Loki does: read from a level, lvl or severity label, field, JSON key or logfmt
# pair, a klog header, or else the first level word in the line.
discover_log_levels: true

# Bytes of object blocks kept in memory across queries, with their bodies
# decompressed once a query needs them; one budget shared by every storage
# shard of the process; 256 MiB, the default, which the operator replaces
# with a size from the memory limit. 0 disables it.
reader_cache_capacity: 268435456

# Bytes of range metric query results kept across queries. A repeated query
# reuses the steps whose segments every shard reports unchanged and evaluates
# only the rest, typically the newest few; 128 MiB, the default, which the
# operator replaces with a size from the memory limit. 0 disables it. Results whose rows have since expired by retention are served until
# their entry has been idle for 30 minutes.
result_cache_capacity: 134217728

write:
  # applied: memory only; written: mutable SlateDB state; durable: object store.
  durability: applied
  # Durable object-store flush and read-replica visibility interval; 0 disables it.
  flush_interval_seconds: 10
  # Per-storage-shard coordinator bounds. Memory can include the live delta,
  # up to two frozen deltas, and queued request payloads.
  buffer_queue_capacity: 10000
  buffer_flush_interval_milliseconds: 30000
  # 8 MiB. A buffer is frozen at a third of the write budget below at most,
  # whatever this threshold is, so ingest has room while one flush is encoded
  # and the one before it is written.
  buffer_size_threshold_bytes: 8388608
  remote_concurrency: 16 # Concurrent shard-forwarding batches.
  remote_retries: 2 # Retries after a stale-ownership response.

memory:
  # Process-wide bound on the bytes queries decode at once; defaults to
  # request.max_in_flight_query_bytes.
  decode_bytes: 214748364
  # Process-wide bound on applied writes not yet in storage, 24 MiB by
  # default. Each flush holds a third of it at most and costs about 23 times
  # its bytes while it builds its storage writes, and a reader replaying the
  # writer's WAL holds about one flush, so this bounds both. Ingest beyond it
  # waits up to a second for room, then is answered with HTTP 429 and
  # Retry-After (gRPC UNAVAILABLE); requests
  # larger than a quarter of it are written a quarter at a time. Rollup
  # copies hold an allowance of their own beside it, half its size, so they
  # never take room from ingest. The operator renders 16 MiB per CPU core of
  # a writer, at least 24 MiB.
  write_bytes: 25165824

sharding:
  # Storage-shard count fixed when the dataset is created.
  shards: 1
  # Fixed per-pod storage I/O budget; independent of storage-shard count.
  io_concurrency_limit: 128
  backend: standalone

  # Static backend alternative. Ranges are half-open and must exactly cover
  # [0, shards); owner_id must match an owners entry.
  # backend: static
  # owner_id: logs-0
  # owners:
  #   - id: logs-0
  #     ordinal: 0
  #     endpoint: logs-0:9091
  #     start_shard: 0
  #     end_shard: 4
  #   - id: logs-1
  #     ordinal: 1
  #     endpoint: logs-1:9091
  #     start_shard: 4
  #     end_shard: 8

  # Kubernetes backend alternative:
  # backend: kubernetes
  # database: logs    # Leases are labeled telemetry.plural.sh/logs=<database>
  # namespace: default
  # stateful_set: logs
  # headless_service: logs-headless
  # owner_port: 9091
  # shard_map: logs-shard-map
  # coordinator_lease: logs-shard-coordinator
  # shard_lease_prefix: logs-shard
  # lease_duration_seconds: 15
  # renew_interval_seconds: 5 # Must be shorter than the lease duration.

  # Reader groups (reader mode only). The reader serves one storage shard and
  # reads every other shard from that shard's group over internal gRPC.
  # read_groups:
  #   shard: 0             # Defaults to the READER_SHARD environment variable.
  #   endpoint: logs-reader-{shard}-headless.default.svc:9091
  #   hedge_after_ms: 250  # Second replica after this delay; 0 disables hedging.
  #   request_timeout_seconds: 120
  #   resolve_interval_seconds: 5 # Re-resolve each group's replica addresses.

request:
  max_request_bytes: 33554432 # Maximum request body as received; 32 MiB.
  max_decoded_request_bytes: 134217728 # Maximum write body after gzip or snappy decoding; 128 MiB. At least max_request_bytes.
  max_query_entries: 5000 # Maximum log entries returned.
  max_query_pages: 10000 # Maximum read units (object block ranges) per query.
  max_structured_metadata_fields: 128 # Per-entry metadata field limit.
  query_concurrency: 16 # Concurrent query work.
  max_in_flight_query_bytes: 134217728 # Query memory budget; 128 MiB, or a size from the memory limit under the operator.
  max_in_flight_body_bytes: 536870912 # Bytes all in-flight request bodies hold at once, HTTP and gRPC: as received, decoded, and parsed (twice the decoded size). Over it, requests get 429 with Retry-After (gRPC UNAVAILABLE); one that alone needs more gets 413. 512 MiB; the operator renders 512 MiB for writers and 64 MiB for readers, less when a small limit caps the reservation.

# Mapping for Elasticsearch _bulk documents; see the Logs APIs page.
# Per-request _msg_field, _time_field, and _stream_fields parameters override it.
elasticsearch:
  message_fields: [message, log, msg] # First present field becomes the log line.
  time_field: "@timestamp" # RFC3339 or epoch millis; missing uses receive time.
  stream_fields: [] # Document fields promoted to stream labels, e.g. kubernetes.namespace_name.

auth:
  unauthenticated: false # Require credentials for namespace APIs.
  internal: { source: env, name: LOGS_INTERNAL_TOKEN } # Writer-to-writer token.
  # Other secret forms:
  # internal: { source: file, path: /var/run/secrets/logs/internal-token }
  # internal: { source: literal, value: development-only }

  # Optional external Bearer JWT verification:
  jwt:
    jwks: { source: url, url: https://issuer.example/.well-known/jwks.json }
    # File alternative:
    # jwks: { source: file, path: /var/run/secrets/logs/jwks.json }
    issuer: https://issuer.example/
    audience: logs
    refresh_interval_seconds: 300
    request_timeout_seconds: 5

  # Basic credentials accepted for every namespace.
  global:
    read:
      - type: basic
        username: global-reader
        password: { source: env, name: LOGS_GLOBAL_READ_PASSWORD }
    write: []

# At least one unique namespace is required. Only listed namespaces are served.
namespaces:
  - name: default
    auth:
      read:
        - type: basic
          username: loki-reader
          password: { source: file, path: /var/run/secrets/logs/read-password }
      write:
        - type: basic
          username: log-writer
          password: { source: env, name: LOGS_WRITE_PASSWORD }
```

The checked-in [`logs.example.yaml`](../../config/logs.example.yaml) is a
runnable local variant of this configuration.
