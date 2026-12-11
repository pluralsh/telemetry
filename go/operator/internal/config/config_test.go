package config

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	telemetryv1alpha1 "github.com/pluralsh/telemetry/go/operator/api/v1alpha1"
	"github.com/pluralsh/telemetry/go/operator/internal/resources"
	"sigs.k8s.io/yaml"
)

const (
	testMetricsName         = "example"
	testMetricsNamespace    = "test"
	testBucket              = "metrics"
	testTenantNamespace     = "tenant-a"
	testFlushIntervalConfig = "flush_interval_seconds: 10"
	testCopyBufferPath      = "rollup.copy_buffer_bytes"
	testCacheWarmerConfig   = "cache_warmer:"
	testWarmTimeoutConfig   = "timeout_seconds: 30"
	testWarmConcurrency     = "concurrency: 2"
	testWarmPayloadsConfig  = "include_payloads: false"
	testContinuousWarmer    = "continuous:"
	testContinuousInterval  = "interval_seconds: 10"
	testMetricsProduct      = "metrics"
	testLogsProduct         = "logs"
	testTracesProduct       = "traces"
	testVectorProduct       = "vector"
	testPseudoFSName        = "files"
	testMemory2Gi           = "2Gi"
	testMemory4Gi           = "4Gi"
	testMemory8Gi           = "8Gi"
	testMemory16Gi          = "16Gi"
	testMemory64Gi          = "64Gi"
)

func TestRenderDefaultsCredentialsAndHash(t *testing.T) {
	metrics := &telemetryv1alpha1.Metrics{
		ObjectMeta: metav1.ObjectMeta{Name: testMetricsName, Namespace: testMetricsNamespace},
		Spec: telemetryv1alpha1.MetricsSpec{
			Config:  telemetryv1alpha1.MetricsConfigSpec{Namespaces: []string{"default", "default"}},
			Ingress: telemetryv1alpha1.IngressSpec{PathPrefix: "/metrics"},
		},
	}
	input := Input{
		Metrics: metrics,
		Global:  Access{Read: []Credential{{Username: "reader", Password: []byte("s3cret")}}},
		Namespaces: []NamespaceAccess{{
			Name: testTenantNamespace, KeyPrefix: "tenant-auth",
			Access: Access{Write: []Credential{{Username: "writer", Password: []byte("tenant-secret"), DataKey: "namespace-tenant-auth-password"}}},
		}},
		InternalTokenPath: "/var/run/secrets/metrics/internal-token",
		InternalToken:     []byte("token"),
	}
	result, err := Render(input)
	if err != nil {
		t.Fatal(err)
	}
	rendered := string(result.Data[MetricsKey])
	for _, expected := range []string{
		"mode: standalone", "http: 0.0.0.0:8080", "grpc: 0.0.0.0:9090",
		"reader_cache_capacity: 785173698", "forward_index_cache_capacity_bytes: 261724566", testFlushIntervalConfig,
		"memory_capacity: 959656742", "capacity: 261724566", "matcher_cache_capacity_bytes: 130862283",
		"result_cache:\n  capacity_bytes: 261724566",
		"query:\n  max_concurrent: 32\n  max_concurrent_shard_reads: 16\n  max_memory_bytes: 697932176\n  memory_budget_bytes: 1395864352\n  queue_timeout_seconds: 30",
		"rollup:\n  copy_buffer_bytes: 174483044", "write_budget_bytes: 201326592",
		testCacheWarmerConfig, testWarmTimeoutConfig, testWarmConcurrency, testWarmPayloadsConfig,
		testContinuousWarmer, testContinuousInterval,
		"shards: 1", "io_concurrency_limit: 128",
		"type: Local", "path: /var/lib/metrics/data",
		"path_prefix: /metrics",
		"path: /etc/metrics/secrets/global-read-0-password",
		"path: /etc/metrics/secrets/namespace-tenant-auth-password",
		"path: /var/run/secrets/metrics/internal-token",
		"unauthenticated: false",
	} {
		if !strings.Contains(rendered, expected) {
			t.Errorf("rendered config missing %q:\n%s", expected, rendered)
		}
	}
	if got := string(result.Data["global-read-0-password"]); got != "s3cret" {
		t.Fatalf("resolved password = %q", got)
	}
	if strings.Count(rendered, "name: default") != 1 {
		t.Fatalf("default namespace was not deduplicated:\n%s", rendered)
	}
	if result.Hash == "" {
		t.Fatal("hash was not generated")
	}
	input.InternalToken = []byte("different-token")
	changed, err := Render(input)
	if err != nil {
		t.Fatal(err)
	}
	if changed.Hash == result.Hash {
		t.Fatal("internal token did not participate in rollout hash")
	}
}

func TestRenderExplicitUnauthenticatedAccess(t *testing.T) {
	for _, product := range []struct {
		name  string
		input Input
		key   string
	}{
		{
			name: testMetricsProduct,
			input: Input{Metrics: &telemetryv1alpha1.Metrics{
				Spec: telemetryv1alpha1.MetricsSpec{Config: telemetryv1alpha1.MetricsConfigSpec{
					Auth: telemetryv1alpha1.AuthSpec{Unauthenticated: true},
				}},
			}},
			key: MetricsKey,
		},
		{
			name: testLogsProduct,
			input: Input{Logs: &telemetryv1alpha1.Logs{
				Spec: telemetryv1alpha1.LogsSpec{Config: telemetryv1alpha1.LogsConfigSpec{
					Auth: telemetryv1alpha1.AuthSpec{Unauthenticated: true},
				}},
			}},
			key: LogsKey,
		},
		{
			name: testTracesProduct,
			input: Input{Traces: &telemetryv1alpha1.Traces{
				Spec: telemetryv1alpha1.TracesSpec{Config: telemetryv1alpha1.TracesConfigSpec{
					Auth: telemetryv1alpha1.AuthSpec{Unauthenticated: true},
				}},
			}},
			key: TracesKey,
		},
	} {
		t.Run(product.name, func(t *testing.T) {
			result, err := Render(product.input)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(result.Data[product.key]), "unauthenticated: true") {
				t.Fatalf("rendered config did not enable anonymous access:\n%s", result.Data[product.key])
			}
		})
	}
}

func TestRenderUsageReportingEndpoints(t *testing.T) {
	namespaces := []NamespaceAccess{
		{Name: testTenantNamespace, KeyPrefix: "tenant-write", UsageReportingEndpoint: "z-console:50051"},
		{Name: testTenantNamespace, KeyPrefix: "tenant-read", UsageReportingEndpoint: "console:50051"},
		{Name: "unmetered", KeyPrefix: "unmetered"},
	}
	for _, product := range []struct {
		name  string
		input Input
		key   string
	}{
		{name: testMetricsProduct, input: Input{Metrics: &telemetryv1alpha1.Metrics{}, Namespaces: namespaces}, key: MetricsKey},
		{name: testLogsProduct, input: Input{Logs: &telemetryv1alpha1.Logs{}, Namespaces: namespaces}, key: LogsKey},
		{name: testTracesProduct, input: Input{Traces: &telemetryv1alpha1.Traces{}, Namespaces: namespaces}, key: TracesKey},
	} {
		t.Run(product.name, func(t *testing.T) {
			result, err := Render(product.input)
			if err != nil {
				t.Fatal(err)
			}
			rendered := string(result.Data[product.key])
			if strings.Count(rendered, "usage_reporting_endpoint:") != 1 || !strings.Contains(rendered, "usage_reporting_endpoint: console:50051") {
				t.Fatalf("expected only the smallest tenant endpoint to render:\n%s", rendered)
			}
		})
	}
}

func TestRenderTracesShardedConfig(t *testing.T) {
	traces := &telemetryv1alpha1.Traces{
		ObjectMeta: metav1.ObjectMeta{Name: testTracesProduct, Namespace: "observability"},
		Spec: telemetryv1alpha1.TracesSpec{
			Mode:    telemetryv1alpha1.TracesModeSharded,
			Ingress: telemetryv1alpha1.IngressSpec{PathPrefix: "/traces"},
		},
	}
	result, err := Render(Input{
		Traces: traces, InternalToken: []byte("token"),
		Namespaces: []NamespaceAccess{{
			Name: testTenantNamespace,
			Access: Access{Read: []Credential{{
				Username: "tempo", Password: []byte("tenant-secret"), DataKey: "namespace-traces-auth-password",
			}}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	writer := string(result.Data[TracesKey])
	reader := string(result.Data[ReaderKey])
	for _, expected := range []string{
		"mode: writer",
		"otlp_grpc: 0.0.0.0:4317",
		"jaeger_grpc: 0.0.0.0:14250",
		"path_prefix: /traces",
		"backend: kubernetes",
		"database: traces",
		"stateful_set: traces-writer",
		"headless_service: traces-writer-headless",
		testFlushIntervalConfig,
		"max_candidates: 10000",
		testCacheWarmerConfig,
		testWarmTimeoutConfig,
		testWarmConcurrency,
		testWarmPayloadsConfig,
		testContinuousWarmer,
		testContinuousInterval,
		"name: tenant-a",
		"path: /etc/traces/secrets/namespace-traces-auth-password",
	} {
		if !strings.Contains(writer, expected) {
			t.Errorf("Traces writer config missing %q:\n%s", expected, writer)
		}
	}
	if !strings.Contains(reader, "mode: reader") {
		t.Fatalf("Traces reader config missing reader mode:\n%s", reader)
	}
	if strings.Contains(writer, "block_cache:") {
		t.Fatalf("Traces writer unexpectedly contains the default data cache:\n%s", writer)
	}
	if !strings.Contains(reader, "block_cache:") {
		t.Fatalf("Traces reader is missing the default data cache:\n%s", reader)
	}
	if got := string(result.Data["namespace-traces-auth-password"]); got != "tenant-secret" {
		t.Fatalf("resolved Traces namespace password = %q", got)
	}
}

func TestRenderShardedRoles(t *testing.T) {
	ioConcurrencyLimit := int32(96)
	forwardIndexCapacity := int64(42)
	metrics := &telemetryv1alpha1.Metrics{
		ObjectMeta: metav1.ObjectMeta{Name: testMetricsName, Namespace: testMetricsNamespace},
		Spec: telemetryv1alpha1.MetricsSpec{
			Mode: telemetryv1alpha1.MetricsModeSharded,
			Config: telemetryv1alpha1.MetricsConfigSpec{
				ForwardIndexCacheCapacityBytes: &forwardIndexCapacity,
				Sharding: telemetryv1alpha1.ShardingSpec{
					IOConcurrencyLimit: &ioConcurrencyLimit,
				},
			},
		},
	}
	result, err := Render(Input{Metrics: metrics, InternalToken: []byte("token")})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(result.Data[MetricsKey]), "mode: writer") ||
		!strings.Contains(string(result.Data[MetricsKey]), "backend: kubernetes") ||
		!strings.Contains(string(result.Data[MetricsKey]), "shard_map: example-writer-shard-map") ||
		!strings.Contains(string(result.Data[MetricsKey]), "io_concurrency_limit: 96") ||
		!strings.Contains(string(result.Data[MetricsKey]), "forward_index_cache_capacity_bytes: 42") ||
		strings.Contains(string(result.Data[MetricsKey]), "shards:") ||
		!strings.Contains(string(result.Data[ReaderKey]), "mode: reader") {
		t.Fatalf("unexpected sharded configs:\n%s\n%s", result.Data[MetricsKey], result.Data[ReaderKey])
	}
	if strings.Contains(string(result.Data[MetricsKey]), "block_cache:") {
		t.Fatalf("Metrics writer unexpectedly contains the default data cache:\n%s", result.Data[MetricsKey])
	}
	if !strings.Contains(string(result.Data[ReaderKey]), "block_cache:") {
		t.Fatalf("Metrics reader is missing the default data cache:\n%s", result.Data[ReaderKey])
	}
}

func TestRenderInfersIOConcurrencyFromComponentMemoryRequests(t *testing.T) {
	metrics := &telemetryv1alpha1.Metrics{
		ObjectMeta: metav1.ObjectMeta{Name: testMetricsName, Namespace: testMetricsNamespace},
		Spec: telemetryv1alpha1.MetricsSpec{
			Mode: telemetryv1alpha1.MetricsModeSharded,
			Writer: telemetryv1alpha1.WorkloadSpec{Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(testMemory2Gi)},
			}},
			Reader: telemetryv1alpha1.WorkloadSpec{Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(testMemory4Gi)},
			}},
		},
	}

	result, err := Render(Input{Metrics: metrics, InternalToken: []byte("token")})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(result.Data[MetricsKey]), "io_concurrency_limit: 192") {
		t.Fatalf("writer config did not infer I/O concurrency from its memory request:\n%s", result.Data[MetricsKey])
	}
	// A writer serves no queries, so its forward-index cache is the floor.
	if !strings.Contains(string(result.Data[MetricsKey]), "forward_index_cache_capacity_bytes: 33554432") {
		t.Fatalf("writer config did not floor its forward-index cache:\n%s", result.Data[MetricsKey])
	}
	if !strings.Contains(string(result.Data[ReaderKey]), "io_concurrency_limit: 384") {
		t.Fatalf("reader config did not infer I/O concurrency from its memory request:\n%s", result.Data[ReaderKey])
	}
	if !strings.Contains(string(result.Data[ReaderKey]), "forward_index_cache_capacity_bytes: 171127602") {
		t.Fatalf("reader config did not infer forward-index capacity from its memory limit:\n%s", result.Data[ReaderKey])
	}
}

func TestRenderLogsStandaloneAndShardedServerConfig(t *testing.T) {
	logs := &telemetryv1alpha1.Logs{
		ObjectMeta: metav1.ObjectMeta{Name: testLogsProduct, Namespace: testMetricsNamespace},
		Spec: telemetryv1alpha1.LogsSpec{
			Ingress: telemetryv1alpha1.IngressSpec{PathPrefix: "/logs"},
			Config:  telemetryv1alpha1.LogsConfigSpec{Namespaces: []string{testTenantNamespace}},
		},
	}
	result, err := Render(Input{Logs: logs, InternalToken: []byte("token")})
	if err != nil {
		t.Fatal(err)
	}
	rendered := string(result.Data[LogsKey])
	for _, expected := range []string{
		"mode: standalone", "http: 0.0.0.0:3100", "grpc: 0.0.0.0:9091",
		"type: SlateDb", "path: logs", "path: /var/lib/logs/data", "disk_path: /var/cache/logs",
		"segment_duration_seconds: 3600", testFlushIntervalConfig,
		testCacheWarmerConfig, "enabled: true", testWarmTimeoutConfig, testWarmConcurrency, testWarmPayloadsConfig,
		testContinuousWarmer, testContinuousInterval,
		"target_size_bytes: 1048576", "max_request_bytes: 33554432", "max_decoded_request_bytes: 134217728",
		"elasticsearch:\n  message_fields:\n  - message\n  - log\n  - msg\n  stream_fields: []\n  time_field: '@timestamp'",
		"path: /var/run/secrets/logs/internal-token", "name: tenant-a", "path_prefix: /logs",
	} {
		if !strings.Contains(rendered, expected) {
			t.Errorf("rendered Logs config missing %q:\n%s", expected, rendered)
		}
	}
	for _, invalid := range []string{"visibility_interval_seconds:"} {
		if strings.Contains(rendered, invalid) {
			t.Errorf("rendered Logs config contains unsupported field %q:\n%s", invalid, rendered)
		}
	}

	logs.Spec.Mode = telemetryv1alpha1.LogsModeSharded
	sharded, err := Render(Input{Logs: logs, InternalToken: []byte("token")})
	if err != nil {
		t.Fatal(err)
	}
	writer, reader := string(sharded.Data[LogsKey]), string(sharded.Data[ReaderKey])
	for _, expected := range []string{"mode: writer", "backend: kubernetes", "owner_port: 9091", "stateful_set: logs-writer"} {
		if !strings.Contains(writer, expected) {
			t.Errorf("writer config missing %q:\n%s", expected, writer)
		}
	}
	if !strings.Contains(reader, "mode: reader") || !strings.Contains(reader, "backend: kubernetes") {
		t.Fatalf("unexpected Logs reader config:\n%s", reader)
	}
	if strings.Contains(writer, "block_cache:") {
		t.Fatalf("Logs writer unexpectedly contains the default data cache:\n%s", writer)
	}
	if !strings.Contains(reader, "block_cache:") {
		t.Fatalf("Logs reader is missing the default data cache:\n%s", reader)
	}
}

func TestWriterStoragePreservesExplicitDataCache(t *testing.T) {
	diskCapacity := resources.CacheDiskCapacity(telemetryv1alpha1.WorkloadSpec{})
	defaultWriter := renderStorageConfigForMode(telemetryv1alpha1.StorageSpec{}, resources.MetricsDescriptor, modeWriter, diskCapacity, memoryPlan{limit: 2 << 30})
	if defaultWriter.BlockCache != nil {
		t.Fatal("writer storage contains the default data cache")
	}
	if defaultWriter.MetaCache == nil {
		t.Fatal("writer storage is missing the default metadata cache")
	}

	spec := telemetryv1alpha1.StorageSpec{
		BlockCache: &telemetryv1alpha1.CacheSpec{Type: telemetryv1alpha1.CacheFoyerHybrid},
	}
	writer := renderStorageConfigForMode(spec, resources.MetricsDescriptor, modeWriter, diskCapacity, memoryPlan{limit: 2 << 30})
	if writer.BlockCache == nil {
		t.Fatal("writer discarded an explicitly configured data cache")
	}
	standalone := renderStorageConfigForMode(telemetryv1alpha1.StorageSpec{}, resources.MetricsDescriptor, modeStandalone, diskCapacity, memoryPlan{limit: 2 << 30})
	if standalone.BlockCache == nil {
		t.Fatal("standalone storage is missing the default data cache")
	}
}

func TestRollupCopyBufferScalesWithMemory(t *testing.T) {
	for limit, want := range map[int64]int64{
		256 << 20: 32 << 20,
		2 << 30:   (2<<30 - 768<<20) / 100 * 4,
		16 << 30:  (16<<30 - 4<<30) / 100 * 4,
	} {
		if got := renderRollupConfig(memoryPlan{limit: limit}).CopyBufferBytes; got != want {
			t.Fatalf("limit %d rendered copy buffer %d, want %d", limit, got, want)
		}
	}
}

func TestRollupConcurrencyScalesWithCoresAndMemory(t *testing.T) {
	for _, tc := range []struct {
		cores int64
		limit string
		want  int64
	}{
		{2, testMemory8Gi, 0}, {6, testMemory8Gi, 2}, {6, "6Gi", 0}, {12, testMemory16Gi, 4}, {12, "12Gi", 3}, {32, testMemory64Gi, 4},
	} {
		limit := resource.MustParse(tc.limit)
		if got := renderRollupConfig(memoryPlan{cores: tc.cores, limit: limit.Value()}).Concurrency; got != tc.want {
			t.Fatalf("%d cores, %s rendered rollup concurrency %d, want %d", tc.cores, tc.limit, got, tc.want)
		}
	}
}

func TestStorageRendersDiskPerformanceInBytes(t *testing.T) {
	diskCapacity := resources.CacheDiskCapacity(telemetryv1alpha1.WorkloadSpec{})
	if storage := renderStorageConfig(telemetryv1alpha1.StorageSpec{}, resources.LogsDescriptor, diskCapacity, memoryPlan{limit: 2 << 30}); storage.Disk != nil {
		t.Fatalf("unset disk rendered %+v, want the storage default", storage.Disk)
	}

	spec := telemetryv1alpha1.StorageSpec{Disk: &telemetryv1alpha1.DiskSpec{ThroughputMiBps: lo.ToPtr(int64(1000)), IOPS: lo.ToPtr(int64(16000))}}
	for _, mode := range []string{modeWriter, modeReader} {
		disk := renderStorageConfigForMode(spec, resources.LogsDescriptor, mode, diskCapacity, memoryPlan{limit: 2 << 30}).Disk
		if disk == nil || *disk.ThroughputBytesPerSecond != 1000<<20 || *disk.IOPS != 16000 {
			t.Fatalf("%s rendered disk %+v", mode, disk)
		}
	}
}

func TestRenderDerivesFoyerCapacityFromReaderPVC(t *testing.T) {
	size := resource.MustParse("100Gi")
	metrics := &telemetryv1alpha1.Metrics{Spec: telemetryv1alpha1.MetricsSpec{
		Mode: telemetryv1alpha1.MetricsModeSharded,
		Reader: telemetryv1alpha1.WorkloadSpec{CacheVolume: &telemetryv1alpha1.VolumeSpec{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimSpec{
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: size},
				},
			},
		}},
	}}
	result, err := Render(Input{Metrics: metrics})
	if err != nil {
		t.Fatal(err)
	}
	if rendered := string(result.Data[ReaderKey]); !strings.Contains(rendered, "disk_capacity: 96636764160") {
		t.Fatalf("reader config did not use 90%% of its cache PVC:\n%s", rendered)
	}
}

func TestRenderRejectsFoyerCapacityLargerThanVolume(t *testing.T) {
	size := resource.MustParse("20Gi")
	diskCapacity := int64(21 * 1024 * 1024 * 1024)
	metrics := &telemetryv1alpha1.Metrics{Spec: telemetryv1alpha1.MetricsSpec{
		Config: telemetryv1alpha1.MetricsConfigSpec{Storage: telemetryv1alpha1.StorageSpec{
			BlockCache: &telemetryv1alpha1.CacheSpec{
				Type:         telemetryv1alpha1.CacheFoyerHybrid,
				DiskCapacity: &diskCapacity,
			},
		}},
		Writer: telemetryv1alpha1.WorkloadSpec{CacheVolume: &telemetryv1alpha1.VolumeSpec{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimSpec{
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: size},
				},
			},
		}},
	}}
	_, err := Render(Input{Metrics: metrics})
	if err == nil || !strings.Contains(err.Error(), "exceeds cache volume capacity") {
		t.Fatalf("Render() error = %v, want cache volume capacity error", err)
	}
}

func renderedCacheWarmer(t *testing.T, rendered []byte) map[string]any {
	t.Helper()
	var config struct {
		CacheWarmer map[string]any `json:"cache_warmer"`
	}
	if err := yaml.Unmarshal(rendered, &config); err != nil {
		t.Fatal(err)
	}
	return config.CacheWarmer
}

func TestRenderCacheWarmerDefaultsPerProduct(t *testing.T) {
	for _, product := range []struct {
		input   Input
		key     string
		enabled bool
	}{
		{Input{Metrics: &telemetryv1alpha1.Metrics{}}, MetricsKey, true},
		{Input{Traces: &telemetryv1alpha1.Traces{}}, TracesKey, true},
		{Input{Logs: &telemetryv1alpha1.Logs{}}, LogsKey, true},
	} {
		result, err := Render(product.input)
		if err != nil {
			t.Fatal(err)
		}
		warmer := renderedCacheWarmer(t, result.Data[product.key])
		if warmer["enabled"] != product.enabled {
			t.Errorf("%s cache_warmer.enabled = %v, want %v", product.key, warmer["enabled"], product.enabled)
		}
		for _, absent := range []string{"block_readiness", "metadata_budget_percent", "payload_budget_percent"} {
			if _, ok := warmer[absent]; ok {
				t.Errorf("%s cache_warmer renders %s without a spec value", product.key, absent)
			}
		}
	}

	partial := &telemetryv1alpha1.CacheWarmerSpec{Concurrency: lo.ToPtr(int32(4))}
	result, err := Render(Input{Metrics: &telemetryv1alpha1.Metrics{
		Spec: telemetryv1alpha1.MetricsSpec{Config: telemetryv1alpha1.MetricsConfigSpec{CacheWarmer: partial}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if warmer := renderedCacheWarmer(t, result.Data[MetricsKey]); warmer["enabled"] != true {
		t.Errorf("a partial Metrics cacheWarmer disabled warming: %v", warmer)
	}
}

func TestRenderCacheWarmerOverrides(t *testing.T) {
	enabled, includePayloads := true, true
	warmRangeSeconds := int64(3600)
	timeoutSeconds := int64(15)
	concurrency := int32(4)
	continuousInterval, continuousRange := int64(20), int64(5400)
	continuousPayloads := false
	blockReadiness, budgetPercent := true, int32(50)
	payloadBudgetPercent := int32(40)
	payloadRange, continuousPayloadRange := int64(1800), int64(900)
	cacheWarmer := &telemetryv1alpha1.CacheWarmerSpec{
		Enabled:                 &enabled,
		WarmRangeSeconds:        &warmRangeSeconds,
		PayloadWarmRangeSeconds: &payloadRange,
		TimeoutSeconds:          &timeoutSeconds,
		Concurrency:             &concurrency,
		IncludePayloads:         &includePayloads,
		BlockReadiness:          &blockReadiness,
		MetadataBudgetPercent:   &budgetPercent,
		PayloadBudgetPercent:    &payloadBudgetPercent,
		Continuous: &telemetryv1alpha1.ContinuousCacheWarmerSpec{
			Enabled:                 &enabled,
			IntervalSeconds:         &continuousInterval,
			WarmRangeSeconds:        &continuousRange,
			PayloadWarmRangeSeconds: &continuousPayloadRange,
			IncludePayloads:         &continuousPayloads,
		},
	}
	products := []struct {
		name  string
		input Input
		key   string
	}{
		{
			name: testMetricsProduct,
			input: Input{Metrics: &telemetryv1alpha1.Metrics{
				Spec: telemetryv1alpha1.MetricsSpec{
					Config: telemetryv1alpha1.MetricsConfigSpec{CacheWarmer: cacheWarmer},
				},
			}},
			key: MetricsKey,
		},
		{
			name: testLogsProduct,
			input: Input{Logs: &telemetryv1alpha1.Logs{
				Spec: telemetryv1alpha1.LogsSpec{
					Config: telemetryv1alpha1.LogsConfigSpec{CacheWarmer: cacheWarmer},
				},
			}},
			key: LogsKey,
		},
		{
			name: testTracesProduct,
			input: Input{Traces: &telemetryv1alpha1.Traces{
				Spec: telemetryv1alpha1.TracesSpec{
					Config: telemetryv1alpha1.TracesConfigSpec{CacheWarmer: cacheWarmer},
				},
			}},
			key: TracesKey,
		},
	}
	for _, product := range products {
		t.Run(product.name, func(t *testing.T) {
			result, err := Render(product.input)
			if err != nil {
				t.Fatal(err)
			}
			rendered := string(result.Data[product.key])
			for _, expected := range []string{
				testCacheWarmerConfig,
				"enabled: true",
				"warm_range_seconds: 3600",
				"timeout_seconds: 15",
				"concurrency: 4",
				"include_payloads: true",
				"continuous:",
				"interval_seconds: 20",
				"warm_range_seconds: 5400",
				"include_payloads: false",
				"block_readiness: true",
				"metadata_budget_percent: 50",
				"payload_budget_percent: 40",
				"payload_warm_range_seconds: 1800",
				"payload_warm_range_seconds: 900",
			} {
				if !strings.Contains(rendered, expected) {
					t.Errorf("rendered config missing %q:\n%s", expected, rendered)
				}
			}
		})
	}
}

func TestRenderWarmRangesOnlyWhenChosen(t *testing.T) {
	render := func(cacheWarmer *telemetryv1alpha1.CacheWarmerSpec) string {
		result, err := Render(Input{Logs: &telemetryv1alpha1.Logs{
			Spec: telemetryv1alpha1.LogsSpec{
				Config: telemetryv1alpha1.LogsConfigSpec{CacheWarmer: cacheWarmer},
			},
		}})
		if err != nil {
			t.Fatal(err)
		}
		return string(result.Data[LogsKey])
	}
	legacy, chosen := int64(7200), int64(600)
	for name, cacheWarmer := range map[string]*telemetryv1alpha1.CacheWarmerSpec{
		"absent": nil,
		"unset":  {Continuous: &telemetryv1alpha1.ContinuousCacheWarmerSpec{}},
		"legacy default": {
			WarmRangeSeconds: &legacy,
			Continuous:       &telemetryv1alpha1.ContinuousCacheWarmerSpec{WarmRangeSeconds: &legacy},
		},
	} {
		rendered := render(cacheWarmer)
		for _, key := range []string{"warm_range_seconds", "payload_warm_range_seconds"} {
			if strings.Contains(rendered, key) {
				t.Errorf("%s: rendered %q, which servers predating it reject or which fixes the range:\n%s", name, key, rendered)
			}
		}
	}
	rendered := render(&telemetryv1alpha1.CacheWarmerSpec{
		WarmRangeSeconds: &chosen,
		Continuous:       &telemetryv1alpha1.ContinuousCacheWarmerSpec{WarmRangeSeconds: &chosen},
	})
	if strings.Count(rendered, "warm_range_seconds: 600") != 2 || strings.Contains(rendered, "payload_warm_range_seconds") {
		t.Errorf("an explicit range must render as is, without a payload range:\n%s", rendered)
	}
}

func TestRenderPseudoFSConfig(t *testing.T) {
	chunkSize, maxFileSize := int64(2097152), int64(2147483648)
	maxAppendGenerations, maxUnaryFileSize := int64(32), int64(4194304)
	pseudofs := &telemetryv1alpha1.PseudoFS{
		ObjectMeta: metav1.ObjectMeta{Name: testPseudoFSName, Namespace: testMetricsNamespace},
		Spec: telemetryv1alpha1.PseudoFSSpec{
			Config: telemetryv1alpha1.PseudoFSConfigSpec{
				ChunkSizeBytes: &chunkSize, MaxFileSizeBytes: &maxFileSize,
				MaxAppendGenerations: &maxAppendGenerations, MaxUnaryFileSizeBytes: &maxUnaryFileSize,
				InlineThresholdBytes: lo.ToPtr(int64(4096)),
				Blobs: telemetryv1alpha1.PseudoFSBlobsSpec{
					CacheCapacityBytes: lo.ToPtr(int64(1073741824)),
					UploadConcurrency:  lo.ToPtr(int32(2)), GCGraceSeconds: lo.ToPtr(int64(60)),
				},
				Search: telemetryv1alpha1.PseudoFSSearchSpec{
					GrepConcurrency: lo.ToPtr(int32(16)), MaxScannedEntries: lo.ToPtr(int64(5000)),
				},
			},
		},
	}
	result, err := Render(Input{PseudoFS: pseudofs})
	if err != nil {
		t.Fatal(err)
	}
	rendered := string(result.Data[PseudoFSKey])
	for _, expected := range []string{
		"listener: 0.0.0.0:9093",
		"filesystem:",
		"storage:",
		"type: SlateDb",
		"path: pseudofs",
		"path: /var/lib/pseudofs/data",
		"disk_path: /var/cache/pseudofs",
		"write_policy: WriteOnEviction",
		"chunk_size_bytes: 2097152",
		"max_file_size_bytes: 2147483648",
		"max_append_generations: 32",
		"max_unary_file_size_bytes: 4194304",
		"max_decoding_message_bytes: 16777216",
		"max_encoding_message_bytes: 16777216",
		"local_path: /var/lib/pseudofs/blobs",
		"cache_capacity_bytes: 1073741824",
		"upload_concurrency: 2",
		"gc_grace_seconds: 60",
		"inline_threshold_bytes: 4096",
		"grep_concurrency: 16",
		"max_scanned_entries: 5000",
		"default_tree_depth: 32",
		"max_tree_depth: 256",
		"default_tree_results: 1000",
		"max_tree_results: 10000",
		"default_glob_results: 1000",
		"max_grep_file_size_bytes: 67108864",
		"max_grep_seconds: 30",
	} {
		if !strings.Contains(rendered, expected) {
			t.Errorf("rendered PseudoFS config missing %q:\n%s", expected, rendered)
		}
	}
	for _, invalid := range []string{"mode:", "auth:", "namespaces:", "http:", "metastore_wal_path:"} {
		if strings.Contains(rendered, invalid) {
			t.Errorf("rendered PseudoFS config contains unsupported field %q:\n%s", invalid, rendered)
		}
	}
	if result.Hash == "" {
		t.Fatal("hash was not generated")
	}
}

func TestRenderPseudoFSTreeSearchVersions(t *testing.T) {
	const lastPreTreeVersion = "0.3.40"
	tests := []struct {
		name     string
		version  string
		imageTag string
		wantTree bool
	}{
		{name: "version 0.3.39", version: "0.3.39"},
		{name: "version 0.3.40", version: lastPreTreeVersion},
		{name: "old image tag", imageTag: "v" + lastPreTreeVersion},
		{name: "prerelease before Tree support", version: "v0.3.41-rc.1"},
		{name: "first supported version", version: "0.3.41", wantTree: true},
		{name: "non-semver image tag", imageTag: "pr-79", wantTree: true},
		{name: "version takes precedence over image tag", version: lastPreTreeVersion, imageTag: "latest"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pseudofs := &telemetryv1alpha1.PseudoFS{Spec: telemetryv1alpha1.PseudoFSSpec{
				Version: tt.version,
				Image:   telemetryv1alpha1.ImageSpec{Tag: tt.imageTag},
			}}
			result, err := Render(Input{PseudoFS: pseudofs})
			if err != nil {
				t.Fatal(err)
			}
			rendered := string(result.Data[PseudoFSKey])
			for _, key := range []string{"default_tree_depth:", "max_tree_depth:", "default_tree_results:", "max_tree_results:"} {
				if strings.Contains(rendered, key) != tt.wantTree {
					t.Errorf("presence of %q in rendered PseudoFS config, want %t:\n%s", key, tt.wantTree, rendered)
				}
			}
			for _, expected := range []string{"default_glob_results: 1000", "max_glob_results: 10000", "default_grep_matches: 100", "max_grep_matches: 1000"} {
				if !strings.Contains(rendered, expected) {
					t.Errorf("rendered PseudoFS config missing %q:\n%s", expected, rendered)
				}
			}
		})
	}
}

func TestRenderPseudoFSRejectsTreeSettingsOnOldImage(t *testing.T) {
	const lastPreTreeVersion = "0.3.40"
	pseudofs := &telemetryv1alpha1.PseudoFS{Spec: telemetryv1alpha1.PseudoFSSpec{
		Version: lastPreTreeVersion,
		Config: telemetryv1alpha1.PseudoFSConfigSpec{Search: telemetryv1alpha1.PseudoFSSearchSpec{
			DefaultTreeDepth: lo.ToPtr(int64(32)),
		}},
	}}
	_, err := Render(Input{PseudoFS: pseudofs})
	if err == nil || !strings.Contains(err.Error(), "v0.3.41") || !strings.Contains(err.Error(), "unset the Tree search fields") {
		t.Fatalf("expected an error with upgrade and unset instructions, got %v", err)
	}
}

func TestRenderPseudoFSRejectsOversizedSearchLimits(t *testing.T) {
	oversized := lo.ToPtr(int64(math.MaxUint32) + 1)
	tests := map[string]telemetryv1alpha1.PseudoFSSearchSpec{
		"defaultTreeDepth":    {DefaultTreeDepth: oversized},
		"maxTreeDepth":        {MaxTreeDepth: oversized},
		"defaultTreeResults":  {DefaultTreeResults: oversized},
		"maxTreeResults":      {MaxTreeResults: oversized},
		"defaultGlobResults":  {DefaultGlobResults: oversized},
		"maxGlobResults":      {MaxGlobResults: oversized},
		"defaultGrepMatches":  {DefaultGrepMatches: oversized},
		"maxGrepMatches":      {MaxGrepMatches: oversized},
		"maxGrepContextLines": {MaxGrepContextLines: oversized},
	}
	for field, search := range tests {
		t.Run(field, func(t *testing.T) {
			pseudofs := &telemetryv1alpha1.PseudoFS{Spec: telemetryv1alpha1.PseudoFSSpec{
				Config: telemetryv1alpha1.PseudoFSConfigSpec{Search: search},
			}}
			_, err := Render(Input{PseudoFS: pseudofs})
			if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("search %s %d must be between 0 and %d", field, *oversized, math.MaxUint32)) {
				t.Fatalf("expected an out-of-range error for %s, got %v", field, err)
			}
		})
	}
}

func TestRenderPseudoFSTreeSearchAcceptsMaxUint32(t *testing.T) {
	maxLimit := lo.ToPtr(int64(math.MaxUint32))
	pseudofs := &telemetryv1alpha1.PseudoFS{Spec: telemetryv1alpha1.PseudoFSSpec{
		Version: "0.3.41",
		Config: telemetryv1alpha1.PseudoFSConfigSpec{Search: telemetryv1alpha1.PseudoFSSearchSpec{
			DefaultTreeDepth:   maxLimit,
			MaxTreeDepth:       maxLimit,
			DefaultTreeResults: maxLimit,
			MaxTreeResults:     maxLimit,
		}},
	}}
	result, err := Render(Input{PseudoFS: pseudofs})
	if err != nil {
		t.Fatal(err)
	}
	rendered := string(result.Data[PseudoFSKey])
	for _, key := range []string{"default_tree_depth", "max_tree_depth", "default_tree_results", "max_tree_results"} {
		expected := fmt.Sprintf("%s: %d\n", key, *maxLimit)
		if !strings.Contains(rendered, expected) {
			t.Errorf("rendered PseudoFS config missing %q:\n%s", expected, rendered)
		}
	}
}

func TestRenderPseudoFSRemoteStoreUsesLocalWAL(t *testing.T) {
	pseudofs := &telemetryv1alpha1.PseudoFS{
		ObjectMeta: metav1.ObjectMeta{Name: testPseudoFSName, Namespace: testMetricsNamespace},
		Spec: telemetryv1alpha1.PseudoFSSpec{
			Config: telemetryv1alpha1.PseudoFSConfigSpec{
				Storage: telemetryv1alpha1.StorageSpec{ObjectStore: telemetryv1alpha1.ObjectStoreSpec{
					Type: telemetryv1alpha1.ObjectStoreAWS,
					AWS:  &telemetryv1alpha1.AWSObjectStoreSpec{Region: "us-east-1", Bucket: testBucket},
				}},
			},
		},
	}
	result, err := Render(Input{PseudoFS: pseudofs})
	if err != nil {
		t.Fatal(err)
	}
	rendered := string(result.Data[PseudoFSKey])
	for _, expected := range []string{
		"type: Aws",
		"metastore_wal_path: /var/lib/pseudofs/wal",
		"local_path: /var/lib/pseudofs/blobs",
	} {
		if !strings.Contains(rendered, expected) {
			t.Errorf("rendered PseudoFS config missing %q:\n%s", expected, rendered)
		}
	}
}

func TestRenderPseudoFSRejectsUnsatisfiableLimits(t *testing.T) {
	dataSize := resource.MustParse(testMemory2Gi)
	tests := map[string]telemetryv1alpha1.PseudoFSSpec{
		"blob cache exceeds data volume": {
			Config: telemetryv1alpha1.PseudoFSConfigSpec{Blobs: telemetryv1alpha1.PseudoFSBlobsSpec{
				CacheCapacityBytes: lo.ToPtr(int64(2 * 1024 * 1024 * 1024)),
			}},
			Workload: telemetryv1alpha1.WorkloadSpec{
				DataVolume: &telemetryv1alpha1.VolumeSpec{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: &dataSize}},
			},
		},
		"search default exceeds implicit max": {
			Config: telemetryv1alpha1.PseudoFSConfigSpec{Search: telemetryv1alpha1.PseudoFSSearchSpec{
				DefaultGlobResults: lo.ToPtr(int64(20000)),
			}},
		},
		"search tree default exceeds implicit max": {
			Config: telemetryv1alpha1.PseudoFSConfigSpec{Search: telemetryv1alpha1.PseudoFSSearchSpec{
				DefaultTreeResults: lo.ToPtr(int64(20000)),
			}},
		},
	}
	for name, spec := range tests {
		t.Run(name, func(t *testing.T) {
			pseudofs := &telemetryv1alpha1.PseudoFS{
				ObjectMeta: metav1.ObjectMeta{Name: testPseudoFSName, Namespace: testMetricsNamespace},
				Spec:       spec,
			}
			if _, err := Render(Input{PseudoFS: pseudofs}); err == nil {
				t.Fatal("expected render to fail")
			}
		})
	}
}

func TestRenderCloudObjectStoresWithoutCredentials(t *testing.T) {
	tests := []struct {
		name        string
		objectStore telemetryv1alpha1.ObjectStoreSpec
		expected    []string
	}{
		{
			name: "aws",
			objectStore: telemetryv1alpha1.ObjectStoreSpec{
				Type: telemetryv1alpha1.ObjectStoreAWS,
				AWS: &telemetryv1alpha1.AWSObjectStoreSpec{
					Region: "us-east-1", Bucket: testBucket, Endpoint: "http://minio:9000",
					AllowHTTP: true, VirtualHostedStyle: true,
				},
			},
			expected: []string{"type: Aws", "region: us-east-1", "bucket: metrics", "endpoint: http://minio:9000", "allow_http: true", "virtual_hosted_style: true"},
		},
		{
			name: "azure",
			objectStore: telemetryv1alpha1.ObjectStoreSpec{
				Type: telemetryv1alpha1.ObjectStoreAzure,
				Azure: &telemetryv1alpha1.AzureObjectStoreSpec{
					Account: "telemetry", Container: testBucket, Endpoint: "http://azurite:10000/telemetry", AllowHTTP: true,
				},
			},
			expected: []string{"type: Azure", "account: telemetry", "container: metrics", "endpoint: http://azurite:10000/telemetry", "allow_http: true"},
		},
		{
			name: "gcp",
			objectStore: telemetryv1alpha1.ObjectStoreSpec{
				Type: telemetryv1alpha1.ObjectStoreGCP,
				GCP:  &telemetryv1alpha1.GCPObjectStoreSpec{Bucket: testBucket, BaseURL: "http://gcs:4443"},
			},
			expected: []string{"type: Gcp", "bucket: metrics", "base_url: http://gcs:4443"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			metrics := &telemetryv1alpha1.Metrics{
				ObjectMeta: metav1.ObjectMeta{Name: testMetricsName, Namespace: testMetricsNamespace},
				Spec: telemetryv1alpha1.MetricsSpec{Config: telemetryv1alpha1.MetricsConfigSpec{
					Storage: telemetryv1alpha1.StorageSpec{ObjectStore: test.objectStore},
				}},
			}
			result, err := Render(Input{Metrics: metrics, InternalToken: []byte("token")})
			if err != nil {
				t.Fatal(err)
			}
			rendered := string(result.Data[MetricsKey])
			for _, expected := range test.expected {
				if !strings.Contains(rendered, expected) {
					t.Errorf("rendered config missing %q:\n%s", expected, rendered)
				}
			}
			if strings.Contains(rendered, "secretRef") {
				t.Fatalf("rendered config exposed a secret reference:\n%s", rendered)
			}
		})
	}
}

func TestRenderSizesMetricsMemoryFromTheLimit(t *testing.T) {
	metrics := &telemetryv1alpha1.Metrics{
		ObjectMeta: metav1.ObjectMeta{Name: testMetricsName, Namespace: testMetricsNamespace},
		Spec: telemetryv1alpha1.MetricsSpec{
			Mode: telemetryv1alpha1.MetricsModeSharded,
			Reader: telemetryv1alpha1.WorkloadSpec{Resources: corev1.ResourceRequirements{
				Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("10Gi")},
			}},
			Config: telemetryv1alpha1.MetricsConfigSpec{
				ReaderCacheCapacity: lo.ToPtr(int64(1 << 30)),
				Query:               &telemetryv1alpha1.MetricsQuerySpec{MaxConcurrent: lo.ToPtr(int32(4))},
			},
		},
	}
	result, err := Render(Input{Metrics: metrics, InternalToken: []byte("token")})
	if err != nil {
		t.Fatal(err)
	}
	reader := string(result.Data[ReaderKey])
	for _, expected := range []string{
		"memory_capacity: 1690472278", "reader_cache_capacity: 1073741824",
		"max_concurrent: 4", "max_memory_bytes: 1073741824", "memory_budget_bytes: 2458868768",
	} {
		if !strings.Contains(reader, expected) {
			t.Errorf("reader config missing %q:\n%s", expected, reader)
		}
	}
}

func TestRenderGivesCompactionASubcompactionPerCore(t *testing.T) {
	workload := func(cpu, memory string) telemetryv1alpha1.WorkloadSpec {
		return telemetryv1alpha1.WorkloadSpec{Resources: corev1.ResourceRequirements{
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse(cpu),
				corev1.ResourceMemory: resource.MustParse(memory),
			},
		}}
	}
	for _, tc := range []struct {
		name, cpu, memory, expected string
	}{
		// (16Gi - 4Gi headroom - about 4.8Gi reserved, with 12 cores' write
		// budget and 6 L0 uploads) shares about 7.2Gi: a quarter of it,
		// 1,844Mi, is below 12 × 208Mi, so it bounds the share.
		{"cores above the share", "12", testMemory16Gi, "compaction_bytes: 1933574144"},
		// 64Gi shares about 43Gi: 20% is 8,848Mi, more than 12 cores take.
		{"share above the cores", "12", testMemory64Gi, "compaction_bytes: 9277800440"},
		// 4Gi shares 1.5Gi: 24 cores are capped at a quarter of it.
		{"a quarter of a small limit", "24", testMemory4Gi, "compaction_bytes: 402653184"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := Render(Input{Logs: &telemetryv1alpha1.Logs{
				ObjectMeta: metav1.ObjectMeta{Name: testLogsProduct, Namespace: testMetricsNamespace},
				Spec: telemetryv1alpha1.LogsSpec{
					Mode:   telemetryv1alpha1.ProductModeSharded,
					Writer: workload(tc.cpu, tc.memory),
					Reader: workload("1", testMemory2Gi),
				},
			}, InternalToken: []byte("token")})
			if err != nil {
				t.Fatal(err)
			}
			if rendered := string(result.Data[LogsKey]); !strings.Contains(rendered, tc.expected) {
				t.Errorf("logs.yaml missing %q:\n%s", tc.expected, rendered)
			}
		})
	}
}

func TestRenderSizesLogsMemoryAroundItsReservations(t *testing.T) {
	limit := func(quantity string) telemetryv1alpha1.WorkloadSpec {
		return telemetryv1alpha1.WorkloadSpec{Resources: corev1.ResourceRequirements{
			Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(quantity)},
		}}
	}
	result, err := Render(Input{Logs: &telemetryv1alpha1.Logs{
		ObjectMeta: metav1.ObjectMeta{Name: testLogsProduct, Namespace: testMetricsNamespace},
		Spec: telemetryv1alpha1.LogsSpec{
			Mode:   telemetryv1alpha1.ProductModeSharded,
			Writer: limit("6Gi"),
			Reader: limit(testMemory2Gi),
		},
	}, InternalToken: []byte("token")})
	if err != nil {
		t.Fatal(err)
	}
	// Writer: its read caches and query budget at their floors, 512Mi of
	// its reservation for request bodies, and compaction's 640Mi floor
	// above its doubled 20% of (6Gi - 1.5Gi headroom - 1.75Gi reserved).
	// Reader: (2Gi - 768Mi headroom - 640Mi reserved, the cap on its 1184Mi) / 100 per percent,
	// with 640/1184 of its 64Mi for request bodies, and compaction's floor at a
	// quarter of the 640Mi shared.
	for key, expected := range map[string][]string{
		LogsKey: {
			"reader_cache_capacity: 67108864", "result_cache_capacity: 16777216",
			"max_in_flight_query_bytes: 67108864", "max_in_flight_body_bytes: 536870912",
			"buffer_size_threshold_bytes: 8388608", "compaction_bytes: 671088640",
		},
		ReaderKey: {
			"memory_capacity: 147639492", "reader_cache_capacity: 161061264",
			"result_cache_capacity: 40265316", "max_in_flight_query_bytes: 107374176",
			"max_in_flight_body_bytes: 36700160", "compaction_bytes: 167772160",
		},
	} {
		rendered := string(result.Data[key])
		for _, value := range expected {
			if !strings.Contains(rendered, value) {
				t.Errorf("%s missing %q:\n%s", key, value, rendered)
			}
		}
	}
}

func TestRenderLogsFullTextIndexOnlyWhenEnabled(t *testing.T) {
	render := func(enabled *bool) string {
		result, err := Render(Input{Logs: &telemetryv1alpha1.Logs{
			ObjectMeta: metav1.ObjectMeta{Name: testLogsProduct, Namespace: testMetricsNamespace},
			Spec: telemetryv1alpha1.LogsSpec{
				Mode:   telemetryv1alpha1.ProductModeSharded,
				Config: telemetryv1alpha1.LogsConfigSpec{FullTextIndex: enabled},
			},
		}, InternalToken: []byte("token")})
		if err != nil {
			t.Fatal(err)
		}
		return string(result.Data[LogsKey]) + string(result.Data[ReaderKey])
	}
	if rendered := render(nil); strings.Contains(rendered, "full_text_index") {
		t.Errorf("default render enables the index:\n%s", rendered)
	}
	if rendered := render(lo.ToPtr(false)); strings.Contains(rendered, "full_text_index") {
		t.Errorf("disabled render mentions the index:\n%s", rendered)
	}
	if rendered := render(lo.ToPtr(true)); strings.Count(rendered, "full_text_index: true") != 2 {
		t.Errorf("enabled render must set the index on writer and reader:\n%s", rendered)
	}
}

func TestRenderVectorDeclaresNamespaceSchemasOutsideTheHash(t *testing.T) {
	const docsNamespace = "docs"
	render := func(schemas map[string]map[string]telemetryv1alpha1.AttributeSchema) (Result, renderVectorConfig) {
		result, err := Render(Input{
			Vector:        &telemetryv1alpha1.Vector{ObjectMeta: metav1.ObjectMeta{Name: testVectorProduct, Namespace: testMetricsNamespace}},
			Namespaces:    []NamespaceAccess{{Name: docsNamespace}},
			Schemas:       schemas,
			InternalToken: []byte("token"),
		})
		if err != nil {
			t.Fatal(err)
		}
		var rendered renderVectorConfig
		if err := yaml.Unmarshal(result.Data[VectorKey], &rendered); err != nil {
			t.Fatal(err)
		}
		return result, rendered
	}

	// given
	unschematized, _ := render(nil)

	// when
	result, rendered := render(map[string]map[string]telemetryv1alpha1.AttributeSchema{
		docsNamespace: {"body": {Type: "string", FullTextSearch: true}},
		"articles":    {"year": {Type: "int"}},
	})

	// then
	names := lo.Map(rendered.Namespaces, func(namespace renderNamespace, _ int) string { return namespace.Name })
	if want := []string{"articles", defaultNamespace, docsNamespace}; !slices.Equal(names, want) {
		t.Fatalf("namespaces %v, want %v", names, want)
	}
	if schema := rendered.Namespaces[2].Schema; !schema["body"].FullTextSearch {
		t.Errorf("docs schema %v lacks full-text search on body", schema)
	}
	if schema := rendered.Namespaces[1].Schema; schema != nil {
		t.Errorf("default namespace has a schema: %v", schema)
	}
	if !strings.Contains(string(result.Data[VectorKey]), "full_text_search: true") {
		t.Errorf("schema not rendered in the server's field names:\n%s", result.Data[VectorKey])
	}
	if result.Hash != unschematized.Hash {
		t.Error("declaring schemas changed the config hash, which rolls the pods")
	}
}

func testEmbedding() *telemetryv1alpha1.VectorEmbeddingSpec {
	return &telemetryv1alpha1.VectorEmbeddingSpec{Provider: "openai", Model: "text-embedding-3-small"}
}

func TestRenderSizesVectorMemoryAroundItsReservations(t *testing.T) {
	limit := func(quantity string) telemetryv1alpha1.WorkloadSpec {
		return telemetryv1alpha1.WorkloadSpec{Resources: corev1.ResourceRequirements{
			Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(quantity)},
		}}
	}
	render := func(embedding *telemetryv1alpha1.VectorEmbeddingSpec) Result {
		result, err := Render(Input{Vector: &telemetryv1alpha1.Vector{
			ObjectMeta: metav1.ObjectMeta{Name: testVectorProduct, Namespace: testMetricsNamespace},
			Spec: telemetryv1alpha1.VectorSpec{
				Mode:   telemetryv1alpha1.ProductModeSharded,
				Writer: limit(testMemory4Gi),
				Reader: limit(testMemory2Gi),
				Config: telemetryv1alpha1.VectorConfigSpec{Embedding: embedding},
			},
		}, InternalToken: []byte("token")})
		if err != nil {
			t.Fatal(err)
		}
		return result
	}

	// given an embedding model without a cache size
	result := render(testEmbedding())

	// then the writer gets (4Gi - 1Gi headroom - 512Mi reserved) / 100 per
	// percent, and the reader (2Gi - 768Mi headroom - 448Mi reserved) / 100,
	// with fixed write and compaction budgets as it does neither.
	for key, expected := range map[string][]string{
		VectorKey: {
			"query_bytes: 644245080", "write_bytes: 322122540", "compaction_bytes: 322122540",
			"capacity: 107374180",
		},
		ReaderKey: {
			"query_bytes: 348966080", "write_bytes: 16777216", "compaction_bytes: 67108864",
			"capacity: 34896608",
		},
	} {
		rendered := string(result.Data[key])
		for _, value := range expected {
			if !strings.Contains(rendered, value) {
				t.Errorf("%s missing %q:\n%s", key, value, rendered)
			}
		}
	}

	// when the cache size is set, then every component keeps it
	cacheSize := resource.MustParse("1Mi")
	embedding := testEmbedding()
	embedding.CacheSize = &cacheSize
	result = render(embedding)
	for _, key := range []string{VectorKey, ReaderKey} {
		if rendered := string(result.Data[key]); !strings.Contains(rendered, "capacity: 1048576") {
			t.Errorf("%s missing the set cache size:\n%s", key, rendered)
		}
	}

	// when input and passage sizes are set, then they render in the server's field names
	embedding = testEmbedding()
	embedding.MaxInputChars = lo.ToPtr(int64(4000))
	embedding.Split = &telemetryv1alpha1.VectorEmbeddingSplitSpec{MaxChars: lo.ToPtr(int64(2000)), OverlapChars: lo.ToPtr(int64(200))}
	rendered := string(render(embedding).Data[VectorKey])
	for _, value := range []string{"max_input_chars: 4000", "max_chars: 2000", "overlap_chars: 200"} {
		if !strings.Contains(rendered, value) {
			t.Errorf("missing %q:\n%s", value, rendered)
		}
	}
}

func TestRenderedMemoryBoundsReservationsAndHeadroomFitTheLimit(t *testing.T) {
	storage := []string{"storage.block_cache.memory_capacity", "storage.meta_cache.capacity"}
	products := []struct {
		name   string
		bounds []string
		// reserved is what a rendered config holds back for its own fixed
		// bounds, including any of the reservedBounds within it.
		reserved       func(key string) int64
		reservedBounds []string
		// writeBudget is the resident bytes per byte of a writer's write
		// budget, at writeBudgetPath (write_budget_bytes by default), which
		// its reservation holds.
		writeBudget     int64
		writeBudgetPath string
		input           func(mode telemetryv1alpha1.ProductMode, workload telemetryv1alpha1.WorkloadSpec) Input
	}{
		{
			name: testMetricsProduct,
			bounds: []string{
				"reader_cache_capacity", "forward_index_cache_capacity_bytes", "matcher_cache_capacity_bytes",
				"result_cache.capacity_bytes", "query.memory_budget_bytes", testCopyBufferPath,
			},
			reserved: func(key string) int64 {
				return lo.Ternary(key == ReaderKey, 0, metricsWriterReserved)
			},
			writeBudget: metricsResidentPerWriteByte,
			input: func(mode telemetryv1alpha1.ProductMode, workload telemetryv1alpha1.WorkloadSpec) Input {
				return Input{Metrics: &telemetryv1alpha1.Metrics{
					ObjectMeta: metav1.ObjectMeta{Name: testMetricsName, Namespace: testMetricsNamespace},
					Spec:       telemetryv1alpha1.MetricsSpec{Mode: mode, Writer: workload, Reader: workload},
				}}
			},
		},
		{
			name:   testLogsProduct,
			bounds: []string{"reader_cache_capacity", "result_cache_capacity", "request.max_in_flight_query_bytes", testCopyBufferPath},
			reserved: func(key string) int64 {
				// One core: the default 250m request rounds up.
				return lo.Ternary(key == ReaderKey, logsReaderReserved, logsWriterFixed+logsWriterWrites(1)+logsWriterBodies)
			},
			reservedBounds:  []string{"request.max_in_flight_body_bytes"},
			writeBudget:     logsResidentPerWriteByte,
			writeBudgetPath: "memory.write_bytes",
			input: func(mode telemetryv1alpha1.ProductMode, workload telemetryv1alpha1.WorkloadSpec) Input {
				return Input{Logs: &telemetryv1alpha1.Logs{
					ObjectMeta: metav1.ObjectMeta{Name: testLogsProduct, Namespace: testMetricsNamespace},
					Spec:       telemetryv1alpha1.LogsSpec{Mode: mode, Writer: workload, Reader: workload},
				}}
			},
		},
		{
			name:   testVectorProduct,
			bounds: []string{"memory.query_bytes", "memory.write_bytes", "memory.compaction_bytes", "embedding.cache.capacity"},
			reserved: func(key string) int64 {
				return lo.Ternary(key == ReaderKey, vectorReaderReserved, vectorWriterReserved)
			},
			input: func(mode telemetryv1alpha1.ProductMode, workload telemetryv1alpha1.WorkloadSpec) Input {
				return Input{Vector: &telemetryv1alpha1.Vector{
					ObjectMeta: metav1.ObjectMeta{Name: testVectorProduct, Namespace: testMetricsNamespace},
					Spec: telemetryv1alpha1.VectorSpec{
						Mode: mode, Writer: workload, Reader: workload,
						Config: telemetryv1alpha1.VectorConfigSpec{Embedding: testEmbedding()},
					},
				}}
			},
		},
		{
			name: testTracesProduct,
			bounds: []string{
				"read_cache.metadata_bytes", "read_cache.postings_bytes", "read_cache.pages_bytes", "read_cache.locators_bytes",
				testCopyBufferPath,
			},
			reserved: func(key string) int64 {
				return lo.Ternary(key == ReaderKey, 0, tracesWriterReserved)
			},
			writeBudget: tracesResidentPerWriteByte,
			input: func(mode telemetryv1alpha1.ProductMode, workload telemetryv1alpha1.WorkloadSpec) Input {
				return Input{Traces: &telemetryv1alpha1.Traces{
					ObjectMeta: metav1.ObjectMeta{Name: testTracesProduct, Namespace: testMetricsNamespace},
					Spec:       telemetryv1alpha1.TracesSpec{Mode: mode, Writer: workload, Reader: workload},
				}}
			},
		},
	}
	for _, product := range products {
		for _, mode := range []telemetryv1alpha1.ProductMode{telemetryv1alpha1.ProductModeStandalone, telemetryv1alpha1.ProductModeSharded} {
			for _, limit := range []string{testMemory2Gi, testMemory4Gi, testMemory8Gi} {
				t.Run(fmt.Sprintf("%s/%s/%s", product.name, mode, limit), func(t *testing.T) {
					quantity := resource.MustParse(limit)
					workload := telemetryv1alpha1.WorkloadSpec{Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{corev1.ResourceMemory: quantity},
					}}
					input := product.input(mode, workload)
					input.InternalToken = []byte("token")
					result, err := Render(input)
					if err != nil {
						t.Fatal(err)
					}
					for key, data := range result.Data {
						if !strings.HasSuffix(key, ".yaml") {
							continue
						}
						var rendered map[string]any
						if err := yaml.Unmarshal(data, &rendered); err != nil {
							t.Fatal(err)
						}
						plan := memoryPlan{limit: quantity.Value()}
						if product.reserved != nil {
							plan.reserved = product.reserved(key)
						}
						total := plan.headroom() + plan.reservation()
						for _, path := range append(product.bounds, storage...) {
							value, found := lookupPath(rendered, path)
							if !found && !strings.HasPrefix(path, "storage.") {
								t.Fatalf("%s is missing %s:\n%s", key, path, data)
							}
							total += int64(value)
						}
						var reservedTotal int64
						for _, path := range product.reservedBounds {
							value, found := lookupPath(rendered, path)
							if !found || value <= 0 {
								t.Fatalf("%s is missing %s:\n%s", key, path, data)
							}
							reservedTotal += int64(value)
						}
						if product.writeBudget != 0 && key != ReaderKey {
							path := lo.CoalesceOrEmpty(product.writeBudgetPath, "write_budget_bytes")
							value, found := lookupPath(rendered, path)
							if !found || value <= 0 {
								t.Fatalf("%s is missing %s:\n%s", key, path, data)
							}
							reservedTotal += int64(value) * product.writeBudget
						}
						if reservedTotal > plan.reservation() {
							t.Fatalf("%s reserved bounds total %d, over the %d reservation:\n%s", key, reservedTotal, plan.reservation(), data)
						}
						if total > plan.limit {
							t.Fatalf("%s bounds, reservation and headroom total %d, over the %d limit:\n%s", key, total, plan.limit, data)
						}
					}
				})
			}
		}
	}
}

func TestWritersUploadOneL0SSTPerCoreThatTheirMemoryFits(t *testing.T) {
	for _, tc := range []struct {
		cores, uploads int64
		memory         string
	}{
		{2, 2, testMemory8Gi}, {4, 4, "12Gi"}, {6, 6, testMemory16Gi}, {16, 6, testMemory64Gi},
		// what uploads past two hold must fit an eighth of the limit
		{6, 2, "1Gi"}, {6, 3, testMemory2Gi}, {6, 4, testMemory4Gi},
	} {
		memory := resource.MustParse(tc.memory)
		if got := writerL0Uploads(tc.cores, memory.Value()); got != tc.uploads {
			t.Errorf("%d cores / %s: %d uploads, want %d", tc.cores, tc.memory, got, tc.uploads)
		}
	}

	workload := func(cpu, memory string) telemetryv1alpha1.WorkloadSpec {
		return telemetryv1alpha1.WorkloadSpec{Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(memory),
		}}}
	}
	rendered := func(input Input, key string) map[string]any {
		input.InternalToken = []byte("token")
		result, err := Render(input)
		if err != nil {
			t.Fatal(err)
		}
		var config map[string]any
		if err := yaml.Unmarshal(result.Data[key], &config); err != nil {
			t.Fatal(err)
		}
		return config
	}
	logs := func(writer telemetryv1alpha1.WorkloadSpec) Input {
		return Input{Logs: &telemetryv1alpha1.Logs{
			ObjectMeta: metav1.ObjectMeta{Name: testLogsProduct, Namespace: testMetricsNamespace},
			Spec: telemetryv1alpha1.LogsSpec{
				Mode: telemetryv1alpha1.ProductModeSharded, Writer: writer, Reader: workload("1", testMemory4Gi),
			},
		}}
	}
	traces := func(writer telemetryv1alpha1.WorkloadSpec) Input {
		return Input{Traces: &telemetryv1alpha1.Traces{
			ObjectMeta: metav1.ObjectMeta{Name: testTracesProduct, Namespace: testMetricsNamespace},
			Spec:       telemetryv1alpha1.TracesSpec{Writer: writer},
		}}
	}
	const path = "storage.l0_flush_parallelism"

	// when a writer has the default's cores, then nothing is rendered and its
	// servers keep their own defaults
	for _, config := range []map[string]any{rendered(logs(workload("2", testMemory8Gi)), LogsKey), rendered(traces(workload("2", testMemory8Gi)), TracesKey)} {
		if value, found := lookupPath(config, path); found {
			t.Errorf("2-core writer renders %s: %v", path, value)
		}
	}
	// when it has more, then it uploads one per core, and its reader reserves
	// for replaying the larger unflushed WAL without rendering the setting
	for _, config := range []map[string]any{rendered(logs(workload("6", testMemory16Gi)), LogsKey), rendered(traces(workload("6", testMemory16Gi)), TracesKey)} {
		if value, _ := lookupPath(config, path); value != 6 {
			t.Errorf("6-core writer %s = %v, want 6", path, value)
		}
	}
	reader := rendered(logs(workload("6", testMemory16Gi)), ReaderKey)
	if value, found := lookupPath(reader, path); found {
		t.Errorf("reader renders %s: %v", path, value)
	}
	readerCache := func(writer telemetryv1alpha1.WorkloadSpec) float64 {
		value, _ := lookupPath(rendered(logs(writer), ReaderKey), "reader_cache_capacity")
		return value
	}
	if small, large := readerCache(workload("2", testMemory8Gi)), readerCache(workload("6", testMemory16Gi)); large >= small {
		t.Errorf("reader cache %v beside a 6-upload writer, want under the %v beside a 2-upload one", large, small)
	}
}

func lookupPath(rendered map[string]any, path string) (float64, bool) {
	var value any = rendered
	for _, part := range strings.Split(path, ".") {
		fields, ok := value.(map[string]any)
		if !ok {
			return 0, false
		}
		if value, ok = fields[part]; !ok {
			return 0, false
		}
	}
	number, ok := value.(float64)
	return number, ok
}
