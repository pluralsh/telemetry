# Logs storage format

Logs stores logs in SlateDB, partitioned by namespace and fixed-duration time
segment. Each segment remains a SlateDB routing/compaction boundary. Inside a
segment, records sort by record type.

```text
Record prefix
┌───────────┬─────────┬─────────────────┬─────────────────┬───────────────┬─────────────┐
│ subsystem │ version │    namespace    │  segment start  │ segment width │ record type │
│ 0x03      │ 0x06    │ TerminatedBytes │ sortable i64 BE │ u64 BE        │ u8          │
└───────────┴─────────┴─────────────────┴─────────────────┴───────────────┴─────────────┘
```

`TerminatedBytes` escapes embedded delimiters and ends with `0x00`. Keys carry
no routing information: shard selection hashes the canonical `ShardedLogs`
routing key against the routing epoch in effect at each entry's timestamp. The
Segment start and width are nanoseconds. Because each key records its
segment's width, segments of different widths can share a database: rollup
records live in their own segment as wide as the rollup period. The SlateDB
segment extractor is named `logs-log/v6`. Version 6 is a hard format switch:
databases written by earlier versions are not read and there is no
migration; reset and reingest them. Closed segments are merged and expired
ones dropped as described in
[storage compaction](../common/storage-compaction.md), and closed days are
rolled up into wider segments as described in
[segment rollup](../common/segment-rollup.md). In the layouts below, `record prefix`
means the complete prefix above through the record-type byte.

Each namespace/time-segment partition also contains the shared discovery
catalog under the reserved record type `0xff` and catalog format version `1`.
Logs records every stream-label
name and string value there with the same TTL and in the same atomic storage
apply as label postings and objects. Metadata reads scan one compact catalog
prefix per requested time segment and union results across physical shards. Existing prerelease
data must be reset and reingested; there is no legacy discovery fallback or
backfill.

| ID | Record | Purpose |
| --- | --- | --- |
| `0x01` | Next stream ID | Allocates IDs within a segment |
| `0x02` | Stream dictionary | Label fingerprint to stream ID |
| `0x03` | Forward labels | Stream ID to canonical labels |
| `0x04` | Label postings | Label term to stream-ID bitmap |
| `0x05` | Run | One stream's blocks in one object: pruning and retention |
| `0x06` | Object block | Compressed rows of one stream, as a meta and a lines value |
| `0x07` | Next object ID | Allocates object IDs within a segment |
| `0x08`–`0x0b` | Search records | Full-text term index (`full_text_index`) |
| `0x0c` | Object tombstone | Replaced object awaiting deletion |
| `0x0d` | Rollup | Discovery records of a whole rollup period |
| `0x0e` | Object directory | Every run of one object, with its leaves |
| `0x0f` | Summary | Per-stream row counts of a settled segment |
| `0x10` | Search unindexed | Marks a segment holding rows written without the index |
| `0x11` | Block index | Per-block time bounds, counts and level counts of an object's runs |

## Stream and label records

```text
NextStreamId (0x01)
KEY   record prefix
VALUE stream_id: u32 BE

StreamDictionary (0x02)
KEY   record prefix │ label fingerprint: 16 bytes
VALUE stream_id: u32 BE

ForwardLabels (0x03)
KEY   record prefix │ stream_id: u32 BE
VALUE 0x01 │ count: var_u32 │ (name len: var_u32 │ name │ value len: var_u32 │ value) × count

LabelPostings (0x04)
KEY   record prefix │ label name: TerminatedBytes │ label value: raw UTF-8
VALUE RoaringBitmap<stream_id: u32>
```

IDs are local to one time segment of one storage shard. The dictionary
deduplicates complete stream label sets; forward labels reconstruct results;
postings intersect exact label matchers with one lookup per matcher.

Writes never read these records. The flusher is a shard's only writer, so it
keeps each segment's dictionary and counters in memory and allocates IDs
there; it reads them once, the first time the process writes to a segment
(after a restart, or after 15 idle minutes evicted them), by scanning the
dictionary and taking the next ID as the larger of the counter and the
highest scanned ID plus one. Every write rewrites the dictionary, forward
labels and counters of the streams it touches, refreshing their TTLs. Label
postings are SlateDB merge operands holding only the IDs the write added;
the logs merge operator unions them, so readers must open the database with
it. Rollup periods are handled the same way.

A write allocates the IDs of the streams it adds to a segment in locality
order: by the value of each `stream_locality_labels` name in turn (by
default `cluster`, `k8s_cluster_name`, `namespace`, `k8s_namespace_name`),
then of each remaining label name, the name with the fewest distinct values
among those streams first; a stream without the label sorts before one with
it. Streams sharing coarse labels, such as a cluster or namespace, so get
neighbouring IDs, and a selector on such a label covers a narrow span of
run records. A segment rollup registers every stream of the segments it
copies in one write, so in one such order, before copying any row, so a
rollup segment's IDs follow that order however the streams were spread over
its sources. The order only affects how many records a read scans: readers
treat stream IDs as opaque, and existing IDs are never renumbered.

Locality order only spans one write, and a segment's low-volume streams
first appear in later flushes. So the writer also reserves blocks of IDs
(`stream_id_block_size`, 256 by default) for each **leading locality
label**: the first `stream_locality_labels` name a stream carries, with its
value, such as `cluster="mgmt"`. The first stream of a key in a segment or
rollup period reserves a block at the counter, sized by the key's streams in
the preceding partition (plus a quarter) when the writer still holds it.
Later streams of the key take the block's next ID, and an exhausted key
reserves another block of the size it has reserved so far. Streams without
such a label, keys past the 4,096th, and blocks that would pass half the ID
space take the next unreserved ID instead. Unused reserved IDs have no
records, so a scan over a span skips them.

Reservations are not stored. The counter is always written past every
reserved block, in the same write as the records of the IDs it covers, so a
writer that resumes a segment (including one without blocks, which takes the
counter as its next ID) never hands out an ID that a block may already have
handed out; the rest of the lost blocks stay unused. The counter is also the
discovery caches' version of a partition, so a write that only takes
reserved IDs still advances it by one ID.

## Objects, runs and blocks

Log rows are stored in **objects**. An object holds the rows written together
by one write-buffer flush (or produced by one merge) for many streams of one
segment. Inside an object the rows are grouped by stream, ordered by stream
ID, and cut into **blocks** of at most `page.rows_per_block` rows of a single
stream. A stream's consecutive blocks within one object form its **run**.

```text
object 17, level 0                        blocks, two keys each (group 0 meta, group 1 lines)
┌──────────────────────────────────────────┐
│ run: stream 3   blocks 0..2              │  ObjectBlock(17, 0, meta, 0)  stream 3
│                                          │  ObjectBlock(17, 0, meta, 1)  stream 3
│ run: stream 4   block  2                 │  ObjectBlock(17, 0, meta, 2)  stream 4
│ run: stream 9   blocks 3..6              │  ObjectBlock(17, 0, meta, 3)  stream 9 …
│                                          │  ObjectBlock(17, 0, lines, 0) stream 3 …
└──────────────────────────────────────────┘
Run(stream 3, object 17)  Run(stream 4, object 17)  Run(stream 9, object 17)
ObjectDirectory(17, 0)
```

A flush cuts a new object once it reaches `page.target_size_bytes` or
`page.max_rows`, so one large stream may span several objects; small streams
share one. Compared with one object per stream per flush, this writes far
fewer, larger records, and a query selecting many streams reads them with
one range scan per object instead of one read per stream.

Object IDs are allocated per segment from `NextObjectId` in write order, by
the flusher's in-memory counter, which advances only once a write succeeds. An
object is named by `(id, level)`: flushes write level 0, and a merge writes
its result at one level above its highest input, under its first input's ID.

```text
Run (0x05)
KEY   record prefix │ stream_id: u32 BE │ object_id: u64 BE
VALUE ┌─────────┬───────┬────────────────────┬────────┬───────────────┬─────────┬─────────┐
      │ version │ flags │ expiry ms          │ min ts │ max − min ts  │ rows    │ bytes   │
      │ u8 = 1  │ u8    │ var_u64 if flags&1 │ i64 BE │ var_u64       │ var_u32 │ var_u32 │
      └─────────┴───────┴────────────────────┴────────┴───────────────┴─────────┴─────────┘
      ┌────────────┬───────────┬───────┬─────────────┬─────────┐
      │ line bytes │ run flags │ level │ first block │ blocks  │
      │ var_u64    │ u8        │ u8    │ var_u32     │ var_u32 │
      └────────────┴───────────┴───────┴─────────────┴─────────┘

ObjectBlock (0x06)
KEY   record prefix │ object_id: u64 BE │ level: u8 │ group: u8 │ block: u32 BE

group 0, meta:
VALUE ┌─────────┬────────┬────────┬──────────┬────────────┬────────────────────┬────────────┐
      │ format  │ min ts │ max ts │ rows     │ line bytes │ uncompressed bytes │ body       │
      │ u8 = 3  │ i64 BE │ i64 BE │ u32 BE   │ u32 BE     │ u32 BE             │ zstd frame │
      └─────────┴────────┴────────┴──────────┴────────────┴────────────────────┴────────────┘
      decompressed body, every integer a var_u64:
      ts − min ts × rows │ line len × rows
      │ name count │ (name len │ name) × name count
      │ (field count │ (name index │ value len) × field count) × rows
      │ values, concatenated

group 1, lines:
VALUE ┌─────────┬────────────┬──────────────────────────────────┐
      │ format  │ line bytes │ body                             │
      │ u8 = 4  │ u32 BE     │ zstd frame of lines concatenated │
      └─────────┴────────────┴──────────────────────────────────┘

NextObjectId (0x07)
KEY   record prefix
VALUE next object ID: u64 BE

ObjectTombstone (0x0c)
KEY   record prefix │ object_id: u64 BE │ level: u8
VALUE delete-after Unix ms: u64 BE │ block count: u32 BE

ObjectDirectory (0x0e)
KEY   record prefix │ object_id: u64 BE │ level: u8
VALUE ┌─────────┬───────┬────────────────────┬───────────────┬─────────┬───────────┐
      │ version │ flags │ expiry ms          │ written at ms │ span    │ run count │
      │ u8 = 1  │ u8    │ var_u64 if flags&1 │ var_u64       │ var_u64 │ var_u32   │
      └─────────┴───────┴────────────────────┴───────────────┴─────────┴───────────┘
      run × count, ordered by stream ID:
      ┌──────────┬────────┬──────────────┬─────────┬─────────┬────────────┬───────────┬─────────┬────────────┐
      │ stream Δ │ min ts │ max − min ts │ rows    │ bytes   │ line bytes │ run flags │ blocks  │ leaf count │
      │ var_u32  │ i64 BE │ var_u64      │ var_u32 │ var_u32 │ var_u64    │ u8        │ var_u32 │ var_u32    │
      └──────────┴────────┴──────────────┴─────────┴─────────┴────────────┴───────────┴─────────┴────────────┘
      leaf × leaf count: object_id: var_u64 │ rows: var_u32
```

Run records are what queries read: label postings select stream IDs, and one
scan per stream (or one scan over a dense span of stream IDs) lists each
stream's runs with the time range, expiry, row count, line bytes and block
range needed to prune and plan reads. `bytes` is the stored size of both
groups of the run's blocks; `line bytes` is the total length of its lines.
`run flags` bit 0 marks a run with no two rows sharing a timestamp, line and
structured metadata (the rows queries deduplicate): set by flushes that
checked their rows, and by merges whose inputs were all set and had disjoint
time ranges. Bit 1 marks a run with a row carrying `__error__` structured
metadata. Readers reject other bits. Runs are keyed by stream before object,
so a stream's runs are contiguous, and carry no timestamp in the key. Run
records are a few dozen bytes.

Each block stands alone: its meta header holds the block's time range, row
count and line bytes, so readers skip blocks outside the query range without
decompressing them. Rows inside a block are in stored order, which is
timestamp order except in blocks re-blocked by a merge. A block stores its
rows as columns: timestamps first, so a reader of a sorted block
binary-searches the rows in range and materializes only those, then line
lengths, a per-block dictionary of structured metadata names, each row's
fields and the value bytes. The lines are a separate value in group 1, so a
query that needs no line content (a count, a rate, bytes over time) reads
group 0 alone, and a query that keeps no row of a block never decompresses
its lines. Every meta value of an object sorts before every lines value, so
either group of a block range is one contiguous scan. Merges copy both values
of full blocks unchanged and re-encode the rest; a tombstoned object's
deletion removes both groups.

Since `(id, level)` never names two objects of a segment, a block never
changes once written. Readers keep blocks in a cross-query cache bounded by
`reader_cache_capacity`, each with its bodies decompressed on first use, so a
repeated read does no storage reads and decompresses nothing. A block cached
without lines is read again when a query needs them.

Range metric queries are also cached as results, bounded by
`result_cache_capacity`: a query's per-step series are kept with, for each
base segment its steps read, every shard's next object ID of the segment
reads resolve it to (the segment, or the sealed rollup covering it, whose
width over `segment_duration_seconds` is in the top byte). Every write
allocates an object ID and merges keep their inputs' IDs, so a repeat of the
query on the same step grid reuses the leading steps whose segments still
report those values and evaluates only the rest; a coordinating reader asks
other reader groups for their shards' values over the `SegmentGenerations`
RPC. Queries whose steps depend on more than their own window (negative
offsets, `approx_topk`) are not cached.

The object directory lists every run of the object in stream order; a run's
first block is the sum of the block counts before it. The directory is read by
compaction and by full-text queries over merged objects, never by plain
scans. `span` counts the consecutive level-0 IDs the object covers, starting
at its own ID: 1 for a flushed object, and the sum of its inputs' spans for a
merged one. Run, directory and forward-label values begin with format byte
`1`, block meta values with `3` and block lines values with `4`; readers
reject values with any other leading byte.

### Read planning

A segment's selected runs are grouped by object. Within an object, runs whose
block ranges are separated by at most 8 unselected blocks are coalesced into
one **read unit**; a unit of a single block is a point `get` per group read,
any other unit is one range scan per group over `[first block, end block)` of
the object's group prefix. Reads that need lines fetch both groups
concurrently.
Units are fetched concurrently in order of their nearest timestamp (earliest
for forward scans, latest for backward scans), and rows are released to the
query engine once no unfetched unit can precede them, so a satisfied limit
stops reading mid-segment. The query page budget (`max_query_pages`) is
charged per read unit, and query estimates count read units.

### Block index

A run records only the time range of all its blocks, so on dense data every
run of a stream spans a whole read window. A limit-bound read could not tell
which blocks it needed next, so it fetched and budgeted every run of the
window before the newest rows could be released; a narrow window inside a
long run, or a search matching a few rows of one, still fetched all of it; and
a count of a window read the meta of every block only to see the row count in
its header. Each object therefore has a block index record, under record type
`0x11`, keyed like its directory (`record prefix || level || object ID`) and
written in the same atomic apply as its blocks, so every flush and every
merge output carries one. It says of every block of every run what can be
said without reading it.

```text
BlockIndex value
  format byte 1
  run count (varint)
  run, by increasing stream ID:
    stream ID delta (varint)
    block count (varint)
    block, in block order:
      min timestamp (zigzag varint, delta from the previous block's min)
      max timestamp - min timestamp (varint)
      rows (varint)
      line bytes, the decompressed length of its lines (varint)
      flags (byte): 1 rows are in timestamp order, 2 some row has `__error__`
        metadata, 4 no row has structured metadata but `detected_level`,
        8 levels are counted
      if levels are counted: the number of levels present (varint), then for
        each, by level code: the code (byte, 0 for rows without a level, else
        its position in `detected_level`'s values plus one), its rows and its
        line bytes (varints)
```

A block's levels are counted when every row's level has a code; they then sum
to the block's rows and line bytes, which a reader checks. The values are
computed once, from the rows, as the block is encoded. A merge copies a full
block unchanged and carries its entry from its input's index when that
agrees with the block's header, and computes it from the block's meta value
otherwise; a re-blocked block is encoded afresh.

Reads use it when it fits the run it describes: the same block count, the
run's row total, and block times within the run's range. Otherwise, as for an
object without an index or whose index cannot be decoded, the run is read
whole as before; an index never changes a result, only how much is read.

- **Limit-bound log reads** need the newest (or oldest) rows first, so the
  index is used to find a cutoff: the time from which the blocks that lie
  wholly in the window already hold the read's `limit` rows. Blocks that
  reach it are read as few large units, grouped as below, as the read will
  want them all; the rest are cut into units of at most 4 consecutive
  blocks, bounded by the blocks' own timestamps, which are read in order and
  only as far as a limit not met by the first needs. All units are ordered by
  their bounds, so a satisfied limit stops reading. The cutoff changes only
  the size of the units, never what a read may read: a read whose filters
  drop rows goes on to the smaller units as it would have to anyway.
- **Other log reads** read only the blocks of a run that overlap the window,
  grouped so that those separated by at most 8 unwanted blocks share a read.
- **Searches** whose candidate rows the full-text index gives read only the
  blocks of a run that hold one; a row's block is found from the blocks' row
  counts, and a read unit keeps the position in its run of its first row so
  that decoding finds its candidates.
- **Lineless metric reads** count a block of an isolated run that no
  evaluation window splits from its entry, reading nothing: from its row and
  line byte totals when no structured metadata is needed, and by level when
  only `detected_level` is, if the block's levels are counted. The blocks a
  window splits, and those whose levels are not counted, are read as before,
  and only those: the read units of the rest are cut to exactly them.

Memory is accounted in two places. The stored indexes a read has fetched
are cached, within the block cache's bytes and not beside them: an eighth of
the cache is for indexes, each kept as stored (so it weighs what it is, in
bytes plus its entry), as a copy of exactly its bytes, and not at all when it
is larger than a sixteenth of that eighth; the rest is for blocks. The
operator's memory plan therefore holds as it is. `telemetry_cache_used_bytes`
reports them as `cache="logs_block_indexes"`, and
`logs_block_index_cache_total` counts `hit` and `miss`. An object without an
index is never cached as lacking one, since one may be written for it. And
what a read decodes of an index, the runs it wants, is held in the process's
decode budget while the read plans with it and given back after: a read that
cannot have the room within 250 ms goes without the index and reads its runs
whole (`logs_block_index_lookups_total{result="unaffordable"}`), rather than
wait on reads that may be waiting on it.

The query page limit (`max_query_pages`) counts the objects a read touches,
not the read units it makes of them: a page is charged the first time a read
admits a unit of an object, however many units the index cut it into, so an
index never needs more pages than reading the objects whole.

Objects written before block indexes have none. Compatibility is a
requirement, so nothing about them changes: reads of them are unchanged, and
a writer backfills their indexes: every `summary_interval_seconds` it runs
passes of up to 64 objects back to back, newest segment first, until one
finds nothing left, so a backlog drains in one go rather than a pass an
interval. It reads the block meta of each such object once and writes its
index, four objects at a time, yielding to ingest between them. An object's
headers are read in batches of at most 64 blocks, eight batches at once.
Each batch holds the decode budget for an estimate of its headers before it
fetches them (twice their share of their runs' encoded bytes, as a read of
headers is charged), cut to exactly what they decode to once fetched, and is
summarized off the async workers, so the backfill never holds more than the
budget allows.
`logs_block_indexes_backfilled_total` counts objects indexed,
`logs_block_index_passes_total` passes by `outcome`, and
`logs_block_index_pending_segments` the segments of every shard that may
still hold objects to index, zero once the backlog is worked off. Until an object is indexed,
reads of its long runs read them whole, and charge the decode budget for
all of it, so a list over old data deep in a rolled-up day holds far more
of the budget than it will once indexed. `logs_block_index_lookups_total` counts, by
`result` (`used`, `counted`, `missing`, `mismatch`, `unreadable`), the runs
that reads planned with an index or without. The record type is new and the
key and extractor versions are unchanged: an older server never scans the type
and ignores it, and the objects it writes have no index until a newer writer
indexes them. An older server's merges do not delete the index of an object
they replace, which only lingers until the retention TTL.

### Lineless metric reads

A metric query whose every log expression is a stage-free selector under
`count_over_time`, `rate`, `bytes_over_time` or `bytes_rate` reads no lines.
Its windows `(t − range − offset, t − offset]` give a set of boundaries; a
span of rows `[min, max]` no boundary `b` splits (`min ≤ b < max`) lands in
the same windows as its first row, so it is counted as one weighted sample of
its row count and line bytes. A run is isolated when it is duplicate-free and
its time range meets no other run of its stream in the segment, so none of
its rows is a duplicate. Per segment, an isolated run no boundary splits is
counted from its run record alone, with no block read; the remaining runs are
read from group 0 only, where an isolated run's unsplit blocks count from
their header and the rest decode their meta columns. Rows of non-isolated
runs are compared by timestamp, line length and structured metadata; only if
two collide are the stream's lines read and its rows deduplicated exactly.
Structured metadata is decoded when the grouping can see it (anything but
`by ()`) and for every run of a stream with a run flagged for `__error__`
metadata, which fails the query like the full read does.

Rows with equal timestamps are ordered by stream fingerprint, then object ID,
then position in the run, so results are deterministic and preserve write
order within a stream.

### Segment summaries

```text
SegmentSummary (0x0f, 0x00)
KEY   record prefix │ 0x00
VALUE ┌─────────┬───────┬────────────────────┬────────────┬────────────────┐
      │ version │ flags │ expiry ms          │ generation │ bucket width   │
      │ u8 = 1  │ u8    │ var_u64 if flags&1 │ var_u64    │ var_u64, ns    │
      └─────────┴───────┴────────────────────┴────────────┴────────────────┘

StreamSummary (0x0f, 0x01)
KEY   record prefix │ 0x01 │ stream_id: u32 BE
VALUE version: u8 = 1 │ flags: u8 │ count: var_u32
      │ (bucket Δ: var_u64 │ rows: var_u64 │ line bytes: var_u64) × count
```

A writer summarizes every segment reads use (base segments, and sealed
rollups in place of those they cover) once `compaction.finalize_after` has
passed after its end, every five minutes, newest first and at most 32
segments a pass. A summary counts each stream's rows and line bytes per
one-minute bucket, bucket `b` holding timestamps in `(b × 60 s, (b + 1) ×
60 s]` as evaluation windows hold rows. It is counted by the lineless read
above with a window boundary at every bucket end, so its rows are
deduplicated exactly as a query's. Bucket numbers are delta-encoded, the
first from the bucket of the segment's start. A stream with a row that may
fail a query (`__error__` metadata or an error label) is written with flag
bit 0 and no buckets: it is not summarized. A stream with no live rows has
no record.

The segment record is written after every stream record of the summary. Its
`generation` is the segment's next object ID when counting began; every
write advances that ID and merges keep it, so the summary counts what reads
see while the two are equal. `expiry` is the earliest expiry of the runs
counted. A segment written after its summary is summarized again on the
next pass; one whose earliest run has expired is not, as retention removes
it soon after.

A lineless read uses a segment's summary when it is current and every
window boundary is a whole multiple of the bucket width, so each window
holds all of a bucket or none of it. Then each selected stream whose grouping
needs none of its structured metadata and that has no error label is
counted from its summary record, one sample per bucket at the bucket's last
instant within the query range, and none of its runs are listed or read.
Summary records are read like run records, by one scan over a dense span of
stream IDs or a point read per stream. The other streams, and streams not
summarized, are read as above.

Each settled rollup period also gets a summary that sums those of its
segments, under the period's rollup prefix and keyed by period stream ID:

```text
PeriodSummary (Rollup 0x05, 0x00)
KEY   rollup prefix │ 0x05 │ 0x00
VALUE version: u8 = 1 │ flags: u8 │ expiry ms: var_u64 if flags&1
      │ bucket width: var_u64, ns │ count: var_u32
      │ (segment start: i64 BE │ segment width: var_u64 │ generation: var_u64) × count

PeriodStreamSummary (Rollup 0x05, 0x01)
KEY   rollup prefix │ 0x05 │ 0x01 │ period stream_id: u32 BE
VALUE as StreamSummary, bucket Δ first from the bucket of the period's start
```

On the same pass, once every segment of a period reads use is summarized
at its current generation, the writer maps each segment stream to its
period stream ID by fingerprint, through the segment and period
dictionaries, and adds up their buckets; a stream that one segment did not
summarize is not summarized for the period. The period record lists every
segment read that holds data, with the generation its summary had, and the
earliest expiry of those summaries. It is current while the segments reads
use for the period, and their next object IDs, are exactly those listed.

A lineless read across at least two segments of a settled period first
tries its summary, alongside the segments of other periods. In one wave it
reads the period record, every segment's next object ID, and the period's
streams holding the exact matchers (postings and forward labels, as
discovery reads them). When the record is current and aligned, and every
selected stream is counted from it, the period is read as one target of
counts only. Otherwise its segments are read as above.

### Compaction

Each flush writes one or more level-0 objects per segment it touches, so a
segment receiving a trickle of writes accumulates many small objects. An
object is small while it is under half of both `compaction.max_object_bytes`
and `compaction.max_object_rows`. The writer merges a run of adjacent
same-level small objects, each at least `compaction.min_age` old, into one
object one level higher once the run fills three quarters of either limit, so
the result is no longer small even after re-blocking shrinks it and each row
is rewritten once rather than once per `fan_in`-fold level. A busy segment
reaches that within seconds: at about 50,000 entries/s this writes about a
third fewer bytes to SlateDB than merging every `fan_in` objects. A slower
segment merges a run of at least `compaction.fan_in` objects once its oldest
has waited four times `min_age`, or once 128 have queued. A run cut short
because the next object would push it past the limits merges as soon as it
has two objects: its inputs are each under half the limits, so the result is
no longer small, and waiting for inputs that cannot fit would leave them
unmerged until the segment settles. Once
`compaction.finalize_after_seconds` has passed after a segment's end it merges
whatever small objects remain (with a balance rule so each row is rewritten a
logarithmic number of times). Two objects are adjacent when the first's ID
plus its span is the second's ID. Merging only adjacent objects keeps every
stream's rows in write order across merges. The result must stay within the
compaction size and row limits. These are separate from the page limits a
flush cuts at: a stream contributes one run per object, so merges capped at
flush-sized objects would leave a frequently flushed segment with many objects
and a few rows per run, and a query's run listing, not its block decoding,
would dominate.

A merge concatenates each stream's blocks in input order and lays the
streams out in stream order. A block already holding `page.rows_per_block`
rows is copied unchanged as long as no partial block's rows precede it in the
stream; partial blocks are decoded and their rows re-blocked, so low-volume
streams end up in full blocks without re-encoding the rows of busy streams.
Merge decoding and encoding run off the async runtime. Rows of a merged run
are in write order, not necessarily timestamp order, when writes arrived out
of order; readers stable-sort a run whose rows are out of order after
decoding.

The merge is one atomic write. It puts the new blocks, run records and
directory, deletes the run records of every input except the first (whose run
keys the merged object reuses and overwrites), and writes a tombstone for
every input. Queries that listed the old runs can still read the old blocks
and directories until the tombstone's deadline
(`compaction.delete_delay_seconds`). After the deadline the writer deletes
them together with the tombstone. A writer that takes over a segment rebuilds
its compaction state by reading tombstones (re-queueing their deletions and
treating their objects as gone) and then the remaining object directories.

### Leaves and full-text addresses

Every merged run lists its **leaves**: the level-0 objects whose rows it
concatenates, in order, with each leaf's row count. A level-0 run has no
stored leaves; it is its own single leaf. Full-text postings address a row as
`(stream ID, leaf object ID, row in leaf)` and are never rewritten by merges.
A full-text query maps each selected run's leaves to `(run object, first row
of the leaf in the run)` by reading the directories of the merged objects
among them, then adds the posting's row to that offset.

## Full-text search records

```text
SearchFieldStats (0x08)
KEY   record prefix
VALUE 0x01 │ documents: var_u64 │ total tokens: var_u64

SearchTermStats (0x09), read-only: no longer written
KEY   record prefix │ term: TerminatedBytes
VALUE 0x01 │ document frequency: var_u64 │ posting blocks: var_u32

SearchTermDirectory (0x0a), one fragment per flush and 256 entries
KEY   record prefix │ term: TerminatedBytes │ first block ID: u64 BE
VALUE 0x01 │ count: var_u32 │ entry × count
      entry: block ID Δ: var_u64 │ postings │ max frequency │ min length   (var_u32)
   or 0x02 │ postings │ max frequency │ min length (var_u32) │ posting block body
      the single block of a term with at most 128 postings in the flush

SearchPostingBlock (0x0b)
KEY   record prefix │ term: TerminatedBytes │ block ID: u64 BE
VALUE 0x01 │ count: var_u32 │ posting × count, sorted by address
      posting: stream Δ: var_u32
               stream Δ ≠ 0 → leaf object ID: var_u64 │ row ID: var_u32
               stream Δ = 0 → leaf Δ: var_u64 │ (leaf Δ = 0 ? row Δ : row ID): var_u32
               frequency: var_u32 │ length: var_u32

SearchUnindexed (0x10)
KEY   record prefix
VALUE 0x01
```

`var_u32`/`var_u64` are the length-prefixed varints from `common::serde::varint`.
Posting addresses are delta-encoded against their predecessor, so a typical
posting costs about five bytes. The leading byte is the value format version;
readers reject versions they do not know.

Directory and posting values are bounded, so a common term never becomes one
unbounded SlateDB value. Writes never read the index: each flush writes new
blocks of at most 128 postings per term, named `first object ID of the flush
<< 24 | block index`, so IDs never collide and increase across flushes, plus
directory fragments keyed by their first block ID. A term with at most 128
postings in a flush, which is most terms, is written as one `0x02` fragment
holding its postings, so it costs one record instead of a block, a fragment
and a statistics merge. A term's document frequency and block count are the
sums over its fragments. Field statistics are merge operands that the logs
merge operator sums; it still sums term statistics written by older
versions. The cost is that every flush starts new blocks, so small
frequent flushes leave partially filled blocks. Queries load directories first, fetch posting blocks
concurrently, visit the rarest term first, and fetch only blocks whose impact
bound can still enter a single-term top-k result. Field statistics,
directories, posting blocks, and write deltas are all segment-local.

The index is written only when `full_text_index` is on. A flush with it off
writes `SearchUnindexed` for each segment it touches, and readers treat a
segment with that marker as having no field statistics, so a segment written
partly with the index off is scanned whole rather than narrowed by postings
that miss some of its rows.

Postings also narrow plain `|=` filters. Each single-branch `|=` that runs
before the line is rewritten (`line_format`, `decolorize`, `unpack`)
contributes the terms of every needle chunk bounded by ASCII whitespace on
both sides; the first and last chunks may be parts of longer words. Analyzed
with its bounding whitespace, a chunk yields the same terms as inside any
line holding the needle, since neither link detection nor word boundaries
reach across ASCII whitespace. Per segment, a term with no postings rules
the segment out; otherwise the rarest term's postings, mapped through the
runs' leaves, select the candidate rows of each run, and runs without one are
not read. The filter itself still decides every candidate. A segment without
field statistics, or whose rarest term is in more than a fifth of its rows or
has more posting blocks than the selected runs have blocks, is read whole.
Postings are written in the batch of the rows they index, so a read only
misses rows of a merged object that are already past their own retention.

Retention uses both SlateDB TTL and logical expiry in run records and object
directories, so expired runs disappear from reads before compaction physically
removes them. A merged object expires with the latest of its inputs.
`segment_duration_seconds`, the `page` limits (object size and rows), and rows
per block determine write batching versus read amplification.
