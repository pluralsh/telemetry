# Alerting with Alertmanager

Metrics stores and queries data. It does not evaluate rules or send alerts:
there is no ruler, no `/api/v1/rules` or `/api/v1/alerts`, and no Alertmanager
client. To get Prometheus-style alerting, run an external rule evaluator that
queries Metrics over the HTTP API, writes its results back over remote write,
and sends alerts to Alertmanager.

This page uses [vmalert](https://docs.victoriametrics.com/victoriametrics/vmalert/),
deployed by the [VictoriaMetrics operator](https://docs.victoriametrics.com/operator/).
vmalert needs only the query and remote write APIs that Metrics already
serves, and the operator gives you rules as Kubernetes resources: `VMRule`
objects, and `PrometheusRule` objects converted to `VMRule` automatically.
Prometheus itself cannot be used, because it only evaluates rules against its
own local TSDB.

```text
   PrometheusRule ──(operator converts)──► VMRule ──(ruleSelector)──┐
                                                                    ▼
   ┌────────────────────┐  /api/v1/query   ┌──────────────────────┐
   │  VMAlert           │ ───────────────► │ Metrics reader       │
   │  (one per Metrics  │                  │ /read/ns/{ns}        │
   │     namespace)     │  /api/v1/write   ├──────────────────────┤
   │                    │ ───────────────► │ Metrics writer       │
   └────────┬───────────┘  recording rules,│ /write/ns/{ns}       │
            │              ALERTS series   └──────────────────────┘
            │ /api/v2/alerts
            ▼
   ┌───────────────────────────────┐   ┌───────────────────────────────┐
   │ VMAlertmanager or Alertmanager│   │ Grafana (optional, see below) │
   └───────────────────────────────┘   └───────────────────────────────┘
```

The examples use the `operator.victoriametrics.com/v1beta1` API as of operator
v0.76. Field reference:
[VMAlert](https://docs.victoriametrics.com/operator/resources/vmalert/),
[VMRule](https://docs.victoriametrics.com/operator/resources/vmrule/), and the
[API reference](https://docs.victoriametrics.com/operator/api/).

## Pointing VMAlert at Metrics

Every Metrics route is scoped to a namespace, so each `VMAlert` serves exactly
one Metrics namespace. vmalert appends `/api/v1/query` and `/api/v1/write` to
the URLs it is given, so pass only the namespace prefix:

| `VMAlert` field | Value | Used for |
| --- | --- | --- |
| `spec.datasource.url` | `http://<reader>/read/ns/<ns>` | Rule evaluation (`/api/v1/query`) |
| `spec.remoteRead.url` | `http://<reader>/read/ns/<ns>` | Restoring alert state on startup |
| `spec.remoteWrite.url` | `http://<writer>/write/ns/<ns>` | Recording rule results, `ALERTS`, `ALERTS_FOR_STATE` |
| `spec.notifiers` | Alertmanager URL or `VMAlertmanager` selector | Sending alerts |
| `spec.externalLabels` | `namespace: <ns>` | Telling tenants apart in Alertmanager routes |
| `spec.ruleSelector` | Label selector | Which `VMRule` objects this instance evaluates |
| `spec.extraArgs["rule.evalDelay"]` | `30s` (vmalert's default) | Evaluating slightly in the past; see [data visibility](#data-visibility) |

`<reader>` and `<writer>` are the HTTP listeners (`listeners.http`, port 8080 by
default). With the Plural telemetry operator these are the `<name>-reader` and
`<name>-writer` Services for a split deployment, or the `<name>` Service in
standalone mode. In sharded mode, send remote writes to any writer; the write is
forwarded to the shard that owns the series. If `path_prefix` is configured,
put it in front of `/read` and `/write`.

### Authentication

`datasource`, `remoteRead`, and `remoteWrite` each take their own credentials,
read from Secrets. Use a credential with the `read` permission for the first
two and one with the `write` permission for remote write (see
[Authentication](../common/authentication.md)):

- Basic: `basicAuth.username` and `basicAuth.password`, each a Secret key
  reference.
- JWT: `bearerTokenSecret`, a Secret key reference. The token's `namespace`
  claim must match the namespace in the URL.

## Example

Metrics is deployed as `metrics` in the `monitoring` namespace and has a
namespace `payments`. Rules for `payments` are any `VMRule` (or
`PrometheusRule`) labelled `telemetry.plural.sh/namespace: payments`.

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: vmalert-payments-auth
  namespace: monitoring
stringData:
  username: vmalert
  password: <password with write permission on payments>
---
apiVersion: operator.victoriametrics.com/v1beta1
kind: VMAlert
metadata:
  name: payments
  namespace: monitoring
spec:
  replicaCount: 1
  evaluationInterval: 1m
  selectAllByDefault: false
  ruleSelector:
    matchLabels:
      telemetry.plural.sh/namespace: payments
  ruleNamespaceSelector: {} # VMRules from every Kubernetes namespace
  externalLabels:
    namespace: payments
  extraArgs:
    rule.evalDelay: 30s
  datasource:
    url: http://metrics-reader.monitoring.svc:8080/read/ns/payments
    basicAuth:
      username: { name: vmalert-payments-auth, key: username }
      password: { name: vmalert-payments-auth, key: password }
  remoteRead:
    url: http://metrics-reader.monitoring.svc:8080/read/ns/payments
    basicAuth:
      username: { name: vmalert-payments-auth, key: username }
      password: { name: vmalert-payments-auth, key: password }
  remoteWrite:
    url: http://metrics-writer.monitoring.svc:8080/write/ns/payments
    basicAuth:
      username: { name: vmalert-payments-auth, key: username }
      password: { name: vmalert-payments-auth, key: password }
  notifiers:
    - url: http://alertmanager-operated.monitoring.svc:9093
---
apiVersion: operator.victoriametrics.com/v1beta1
kind: VMRule
metadata:
  name: payments-http
  namespace: payments-app
  labels:
    telemetry.plural.sh/namespace: payments
spec:
  groups:
    - name: payments-http
      interval: 1m
      rules:
        - record: job:http_requests:rate5m
          expr: sum by (job) (rate(http_requests_total[5m]))
        - alert: HighErrorRate
          expr: |
            sum by (job) (rate(http_requests_total{code=~"5.."}[5m]))
              / sum by (job) (rate(http_requests_total[5m])) > 0.05
          for: 10m
          labels:
            severity: page
          annotations:
            summary: "{{ $labels.job }} is returning 5xx for {{ $value | humanizePercentage }} of requests"
```

The label `telemetry.plural.sh/namespace` is only a convention for this
example; any label works as long as each `VMAlert` selects the rules for its
own Metrics namespace. Leave `selectAllByDefault` false: with several
`VMAlert` objects, selecting everything would evaluate every namespace's rules
against every other namespace.

### Alertmanager

`spec.notifiers` takes a list. Each entry is either a fixed `url`, as above, for
an existing Alertmanager (for example one deployed by kube-prometheus-stack), or
a `selector` that discovers `VMAlertmanager` objects managed by the same
operator and adds every replica:

```yaml
  notifiers:
    - selector:
        namespaceSelector:
          matchNames: [monitoring]
        labelSelector:
          matchLabels:
            app: alertmanager
```

To send to several Alertmanager replicas by URL, list each one. Alertmanager
deduplicates alerts across replicas.

### Rules from `PrometheusRule` resources

With its default settings, the VictoriaMetrics operator watches
`PrometheusRule` objects and creates a `VMRule` with the same name, namespace,
labels, and groups. Existing rules therefore work if you add the label your
`VMAlert` selects on to the `PrometheusRule`; the label is copied to the
generated `VMRule`. Edit the `PrometheusRule`, not the generated `VMRule`,
since the operator overwrites the latter. Deleting a `PrometheusRule` leaves
its `VMRule` behind unless the operator runs with
`VM_ENABLEDPROMETHEUSCONVERTEROWNERREFERENCES=true`, which makes the
`PrometheusRule` the owner of its `VMRule`.

The converter needs the `PrometheusRule` CRD to be installed. It is on by
default; it is turned off with the operator flag
`-controller.disableReconcileFor=PrometheusRule`. The operator converts
`ServiceMonitor`, `PodMonitor`, and other prometheus-operator objects the same
way. That is harmless when no `VMAgent` selects the results, but you can turn
those off with the same flag if you only want the rules.

## Behavior to know about

### Data visibility

A sample accepted by a writer becomes visible to readers after the writer's
next periodic flush (`write.flush_interval_seconds`, 10 seconds by default)
and the reader's next manifest poll. A rule evaluated at the current time can
therefore miss the last few seconds of data, and the alert flaps. vmalert's
default `rule.evalDelay` of 30 seconds evaluates each rule 30 seconds in the
past. Keep it above the flush interval plus a margin, and raise it if you raise
`flush_interval_seconds`. A single rule group can override it with
`eval_delay` in the `VMRule`. Standalone deployments read their own writes, so
the delay matters less there, but it does no harm.

### Alert state after a restart

For rules with `for:`, vmalert writes an `ALERTS_FOR_STATE` series on every
evaluation. On startup it queries that series to restore when each alert became
active, so a restart does not reset its `for:` timer. vmalert asks for the
lookback in `spec.remoteRead.lookback` (one hour by default) by passing
`lookback_delta`. Metrics ignores that parameter and always looks back 5
minutes. Alert state is restored only if vmalert was down for less than about
5 minutes minus `rule.evalDelay`. After a longer outage, pending and firing
alerts start their `for:` timer again from the first evaluation.

### Recording rules

vmalert writes recording rule results as ordinary samples into the same
Metrics namespace, so they can be queried and used by other rules like any
other series. The `ALERTS` and `ALERTS_FOR_STATE` series land there as well.

vmalert first tries the zstd-compressed VictoriaMetrics remote write protocol.
Metrics answers `415`, and vmalert resends the batch as standard snappy
Prometheus remote write and keeps using that. Expect one "Downgrading protocol"
log line per vmalert start. Nothing is lost.

### High availability

`replicaCount: 2` is safe for notifications: Alertmanager deduplicates
identical alerts. Both replicas also write recording rule results, at slightly
different timestamps, so the recorded series get twice as many samples. If
that matters, keep `replicaCount: 1`; the operator restarts a failed pod, and
alert state survives as described above.

### Query support

Rules use the same PromQL engine as `/api/v1/query`, with the gaps listed in
[Prometheus compatibility](prometheus-compatibility.md). The one most likely
to show up in rules: an instant query whose whole expression is a range
vector, such as `foo[5m]`, is rejected. Wrap it in a function, for example
`last_over_time(foo[5m])`.

## Grafana

Grafana can query Metrics as a Prometheus data source and send its own
Grafana-managed alerts to Alertmanager without any of the setup above. That is
the simplest option if Grafana should own the rules.

To show vmalert's rules and alerts in Grafana's alerting UI as data
source-managed rules, Grafana requests `GET /api/v1/rules` (and
`/api/v1/alerts`) from the data source URL. Metrics does not serve these, but
vmalert does, in the Prometheus format, on its HTTP port. The operator exposes
it as the Service `vmalert-<name>` on port 8080. Put a reverse proxy in front of
the reader that sends those two paths to the namespace's vmalert and everything
else to Metrics. For example, with nginx:

```nginx
# Grafana data source URL: http://metrics-grafana-proxy/read/ns/payments
server {
  listen 80;

  location = /read/ns/payments/api/v1/rules {
    proxy_pass http://vmalert-payments.monitoring.svc:8080/api/v1/rules;
  }
  location = /read/ns/payments/api/v1/alerts {
    proxy_pass http://vmalert-payments.monitoring.svc:8080/api/v1/alerts;
  }
  location / {
    proxy_pass http://metrics-reader.monitoring.svc:8080;
  }
}
```

Add one pair of `location` blocks per namespace. vmalert's HTTP API has no
authentication of its own, so restrict who can reach both the proxy and
vmalert. Enable **Manage alerts via Alerting UI** on the data source. The rules
appear read-only. Edit them through `VMRule` or `PrometheusRule` objects,
because neither vmalert nor Metrics implements the Mimir/Cortex ruler API
Grafana uses to write rules.
