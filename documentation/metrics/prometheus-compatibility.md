# Prometheus compatibility

Metrics implements the Prometheus remote-write protocol, the HTTP query API,
and the PromQL query language, so most dashboards and Grafana data sources
work unchanged. Compatibility is checked against the upstream Prometheus
`promqltest` corpus; the differences are listed under each feature below.
Unsupported constructs return an error rather than a wrong answer.

## Ingestion

Supported: Remote Write 1.0 and 2.0, OTLP metrics over HTTP at `/v1/metrics`,
float samples, staleness markers, native histograms (integer, float, and
custom buckets), metric metadata (Remote Write 2.0 and OTLP), and
out-of-order samples.

Not supported:

- Exemplars are dropped.
- Remote Write 1.0 metadata and Remote Write 2.0 created timestamps are
  ignored.
- Remote read (`/api/v1/read`).

## HTTP query API

Supported: `/api/v1/query`, `/api/v1/query_range`, `/api/v1/series`,
`/api/v1/labels`, `/api/v1/label/{name}/values`, `/api/v1/metadata`, and
`/federate`, with Prometheus' response format, error types, and parameter
formats. See [Supported APIs](apis.md).

Not supported:

- The `timeout`, `limit`, `lookback_delta`, and `stats` parameters are
  ignored; the lookback delta is fixed at 5 minutes.
- Annotations (`warnings` / `infos`) are never returned.
- `/federate` returns text format only, without `# HELP` / `# TYPE` lines.
- `/api/v1/query_exemplars`, `/api/v1/format_query`, `/api/v1/parse_query`,
  `/api/v1/status/*`, `/api/v1/targets`, `/api/v1/rules`, `/api/v1/alerts`,
  and the admin APIs. Metrics has no scraper, rule evaluator, or alerting;
  see [Alerting with Alertmanager](alertmanager.md) for running an external
  ruler against it.

## Selectors and subqueries

Supported: `=`, `!=`, `=~`, `!~`, `__name__` matchers, `offset`, `@`,
`@ start()` / `@ end()`, and nested subqueries.

Not supported:

- A bare range vector or subquery as the whole instant query, such as
  `foo[5m]`. Wrap it in a function such as `last_over_time`.

## Aggregations

Supported: `sum`, `avg`, `min`, `max`, `count`, `group`, `stddev`, `stdvar`,
`topk`, `bottomk`, `quantile`, and `count_values`, with `by` and `without`.

Not supported:

- `count_values` inside another expression; it works only at the top level.
- A non-literal parameter for `quantile`.
- `limitk` and `limit_ratio` (experimental upstream).
- Keeping `__name__` through aggregation (upstream's delayed name removal).

Differences:

- `avg` of values near `±1e308`, or mixing `+Inf` with finite values, can
  return `NaN` or a wrong value.
- `quantile` orders `NaN` differently.

## Binary operators

Supported: `+ - * / % ^ atan2`, comparisons with and without `bool`, and
`and`, `or`, `unless`, with `on`, `ignoring`, `group_left`, and `group_right`.

Differences:

- `or` drops right-hand series whose labels match nothing on the left.
- `and`, `or`, and `unless` with `on` or `ignoring` return only the matching
  labels instead of the left-hand series' full label set.
- A scalar on the left of a comparison, such as `1000 < sum(x)`, returns the
  scalar instead of the vector value.
- Many-to-one matching without `group_left` / `group_right`, and results with
  duplicate label sets, succeed instead of failing.
- Comparisons and set operators with a native histogram on the left return no
  samples.

## Functions

Supported: every stable Prometheus range function (`rate`, `increase`,
`*_over_time`, and so on) and instant function (math, trigonometry, `clamp*`,
`timestamp`, `absent`, `sort*`, `label_replace`, `label_join`, and the
calendar functions).

Not supported:

- Non-literal numeric parameters for `quantile_over_time`, `predict_linear`,
  `round`, and `clamp*`.
- Experimental upstream functions: `first_over_time`, `mad_over_time`, the
  `ts_of_*_over_time` functions, `sort_by_label`, `sort_by_label_desc`,
  `double_exponential_smoothing`, and `info`.

Differences:

- `label_replace` accepts an invalid UTF-8 target label, and fails when the
  result has duplicate label sets where Prometheus succeeds.
- `exp` uses the platform's correctly rounded `exp`. Go's `math.Exp` is not
  correctly rounded, so Prometheus' result can differ by one ulp (about 10% of
  inputs in `[-30, 30]`). That only shows when the exact value is visible, for
  example in a `count_values` label.

## Histograms

Supported: `histogram_quantile` and `histogram_fraction` over classic and
native histograms, `histogram_count`, `histogram_sum`, `histogram_avg`,
`histogram_stddev`, `histogram_stdvar`, and native-histogram arithmetic in
`rate`, `increase`, `sum`, and `avg`.

Not supported:

- Non-literal numeric parameters for `histogram_quantile` and
  `histogram_fraction`.

## Pushdown to shards

With `pushdown.enabled` on a reader group, the largest subtrees that can be
computed from partial results are evaluated on each shard, and the
coordinator evaluates the rest over what they return. Only these are pushed
down, and only when everything below the aggregation works on one series at a
time (selectors; `rate`, `irate`, `increase`, `delta`, `*_over_time`, the
math functions, `label_replace`, `label_join`; arithmetic and comparisons with
a scalar literal):

| Aggregation | Each shard returns | Coordinator combines |
|---|---|---|
| `min`, `max`, `group` | the same aggregation | the same again |
| `sum` | `sum` and its rounding residual, groups it drops | `sum`, less groups any shard dropped |
| `count` | `count` | `sum` |
| `avg` | `sum` and its rounding residual, `count`, groups it drops | `sum / sum`, less groups any shard dropped |
| `topk`, `bottomk` (literal `k`) | its local top `k` | the top `k` of those |

`sum` and `avg` drop a group that mixes floats and native histograms, so a
shard reports the groups it dropped (`count unless sum`) and the coordinator
drops them too. `avg by (__name__)` is not pushed down, since the division
would drop the metric name, and nothing is pushed down whose query text the
parser does not print back faithfully (string escapes, quoted label names).

A shard's compensated sum loses its compensation when rounded to one float,
so each shard also returns what that rounding lost, and the coordinator adds
it into the same compensated sum; otherwise values that cancel across shards
(`1e308` on one, `-1e308` on another) would take the small values with them.

Prometheus keeps `avg` finite when its sum overflows by switching to an
incremental mean. Where the shards' sums overflow only once combined, the
coordinator divides each shard's sum and count by the total count before
dividing them, which gives the same mean. A shard whose own sum overflowed
may have switched to the incremental mean, which its partial no longer
shows, so such a query is evaluated over raw samples instead
(`metrics_pushdown_total{result="overflow"}`).

Everything else takes the unchanged path: `stddev`, `stdvar` (combining them
from sums of squares loses all precision when a group's mean is large next to
its spread), `quantile`, `count_values`,
`absent`, `limitk`, subqueries, `@`, `timestamp`, and binary operations
between vectors. Their operands are pushed down separately where possible,
so in `sum(rate(a[1m])) / sum(rate(b[1m]))` both sums are pushed and only
the division runs on the coordinator. A query whose data window contains a
routing-epoch cutover is not pushed down at all, because a series moved by a
scale-up has samples on two shards.

Results can differ from the unpushed path in three ways: `avg` divides the
combined sum once instead of adding the sum's and the compensation's
quotients, which can change the last bit (compare with a relative
tolerance, as Mimir does); `topk`/`bottomk` break ties between equal values
by the order partials arrive in; and near the top of the float range
(magnitudes around `1e308`), whether a `sum` overflows mid-way depends on
the order series are added in, which partials do not keep, so a pushed sum
can be finite where Prometheus returns `±Inf`, or the reverse.

Enable pushdown only once every reader runs a version that serves the
`Evaluate` RPC; an older replica answers it `UNIMPLEMENTED` and fails the
query.
