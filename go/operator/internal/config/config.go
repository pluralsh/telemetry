package config

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"

	"github.com/samber/lo"
	"golang.org/x/mod/semver"
	"sigs.k8s.io/yaml"

	telemetryv1alpha1 "github.com/pluralsh/telemetry/go/operator/api/v1alpha1"
	"github.com/pluralsh/telemetry/go/operator/internal/resources"
)

const (
	MetricsKey  = "metrics.yaml"
	LogsKey     = "logs.yaml"
	TracesKey   = "traces.yaml"
	PseudoFSKey = "pseudofs.yaml"
	ReaderKey   = "reader.yaml"

	sourceFile       = "file"
	sourceURL        = "url"
	defaultNamespace = "default"
	modeStandalone   = "standalone"
	modeWriter       = "writer"
	modeReader       = "reader"

	defaultFlushIntervalSeconds int64 = 10
	pseudoFSTreeMinVersion            = "v0.3.41"
)

type Credential struct {
	Username string
	Password []byte
	DataKey  string
}

type Access struct {
	Read  []Credential
	Write []Credential
}

type NamespaceAccess struct {
	Name                   string
	KeyPrefix              string
	Access                 Access
	UsageReportingEndpoint string
}

type JWT struct {
	JWKS                   []byte
	URL                    string
	Issuer                 string
	Audience               string
	RefreshIntervalSeconds *int64
	RequestTimeoutSeconds  *int64
}

type Input struct {
	Metrics           *telemetryv1alpha1.Metrics
	Logs              *telemetryv1alpha1.Logs
	Traces            *telemetryv1alpha1.Traces
	PseudoFS          *telemetryv1alpha1.PseudoFS
	Vector            *telemetryv1alpha1.Vector
	Global            Access
	Namespaces        []NamespaceAccess
	JWT               *JWT
	InternalTokenPath string
	InternalToken     []byte
	SecretsPath       string
	// EmbeddingAPIKey is the resolved Vector embedding provider key.
	EmbeddingAPIKey []byte
	// Schemas are the attribute schemas of Vector namespaces, by namespace.
	Schemas map[string]map[string]telemetryv1alpha1.AttributeSchema
}

type Result struct {
	Data map[string][]byte
	Hash string
}

func Render(input Input) (Result, error) {
	if input.Vector != nil {
		return renderVector(input)
	}
	if input.PseudoFS != nil {
		return renderPseudoFS(input.PseudoFS)
	}
	if input.Traces != nil {
		return renderTraces(input)
	}
	if input.Logs != nil {
		return renderLogs(input)
	}
	if input.Metrics == nil {
		return Result{}, fmt.Errorf("metrics, logs, traces, or pseudofs is required")
	}
	descriptor := resources.MetricsDescriptor
	secretsPath := lo.CoalesceOrEmpty(input.SecretsPath, descriptor.SecretsPath)
	internalTokenPath := lo.CoalesceOrEmpty(input.InternalTokenPath, descriptor.InternalTokenPath)
	data := map[string][]byte{}
	global := renderResolvedAccess(data, "global", input.Global, secretsPath)
	namespaces := renderNamespaces(data, input.Namespaces, input.Metrics.Spec.Config.Namespaces, secretsPath)

	var jwt *renderJWT
	if input.JWT != nil {
		jwt = &renderJWT{
			Issuer:                 input.JWT.Issuer,
			Audience:               input.JWT.Audience,
			RefreshIntervalSeconds: int64Value(input.JWT.RefreshIntervalSeconds, 300),
			RequestTimeoutSeconds:  int64Value(input.JWT.RequestTimeoutSeconds, 5),
		}
		switch {
		case len(input.JWT.JWKS) > 0:
			data["jwks.json"] = append([]byte(nil), input.JWT.JWKS...)
			jwt.JWKS = renderJWKS{Source: sourceFile, Path: secretsPath + "/jwks.json"}
		case input.JWT.URL != "":
			jwt.JWKS = renderJWKS{Source: sourceURL, URL: input.JWT.URL}
		default:
			return Result{}, fmt.Errorf("auth.jwt.jwks requires url or resolved secret data")
		}
	}

	retention, err := renderRetention(input.Metrics.Spec.Config.Retention, nil)
	if err != nil {
		return Result{}, err
	}
	if err := validateCacheVolume(input.Metrics.Spec.Config.Storage, input.Metrics.Spec.Writer, "writer"); err != nil {
		return Result{}, err
	}
	if mode(input.Metrics) == telemetryv1alpha1.MetricsModeSharded {
		if err := validateCacheVolume(input.Metrics.Spec.Config.Storage, input.Metrics.Spec.Reader, modeReader); err != nil {
			return Result{}, err
		}
		if resources.ReadGroupsEnabled(input.Metrics) {
			if err := resources.ValidateReaderGroupNames(input.Metrics.Name); err != nil {
				return Result{}, err
			}
		}
	}
	makeConfig := func(mode string) ([]byte, error) {
		workload := input.Metrics.Spec.Writer
		if mode == modeReader {
			workload = input.Metrics.Spec.Reader
		}
		plan := memoryPlan{
			limit:  resources.MemoryLimit(workload, descriptor, resources.Component(mode)),
			writer: mode == modeWriter,
			cores:  resources.CPUCores(workload, descriptor, resources.Component(mode)),
		}
		if mode != modeReader {
			plan.reserved, plan.writes, plan.writeFactor = metricsWriterReserved, metricsWriterWrites, metricsResidentPerWriteByte
		} else {
			plan.reserved = readerWarming
		}
		return yaml.Marshal(renderConfig{
			Mode:                           mode,
			Listeners:                      renderListeners{HTTP: fmt.Sprintf("0.0.0.0:%d", httpPort(input.Metrics)), GRPC: fmt.Sprintf("0.0.0.0:%d", grpcPort(input.Metrics))},
			PathPrefix:                     input.Metrics.Spec.Ingress.PathPrefix,
			Storage:                        renderStorageConfigForMode(input.Metrics.Spec.Config.Storage, descriptor, mode, resources.CacheDiskCapacity(workload), plan),
			RetentionSeconds:               retention,
			ReaderCacheCapacity:            int64Value(input.Metrics.Spec.Config.ReaderCacheCapacity, plan.readerCache()),
			ForwardIndexCacheCapacityBytes: int64Value(input.Metrics.Spec.Config.ForwardIndexCacheCapacityBytes, plan.forwardIndexCache()),
			MatcherCacheCapacityBytes:      plan.matcherCache(),
			ResultCache:                    renderResultCache{CapacityBytes: plan.resultCache()},
			Query:                          renderMetricsQuery(input.Metrics.Spec.Config.Query, plan),
			Pushdown:                       renderMetricsPushdown(input.Metrics.Spec.Config.Pushdown),
			CacheWarmer:                    renderCacheWarmerConfig(input.Metrics.Spec.Config.CacheWarmer, true),
			Write:                          renderWriteConfig(input.Metrics.Spec.Config.Write),
			Request: renderMetricsRequest{
				MaxRequestBytes:        int64Value(input.Metrics.Spec.Config.Request.MaxRequestBytes, defaultMaxRequestBytes),
				MaxDecodedRequestBytes: int64Value(input.Metrics.Spec.Config.Request.MaxDecodedRequestBytes, defaultMaxDecodedRequestBytes),
			},
			Rollup:                renderRollupConfig(plan),
			CompactionMemoryBytes: plan.compactionBudget(metricsCompactionPercent),
			WriteBudgetBytes:      plan.writeBudget(),
			Sharding:              renderShardingConfig(input.Metrics.Name, input.Metrics.Namespace, input.Metrics.Spec.Config.Sharding, workload, grpcPort(input.Metrics), mode),
			Auth:                  renderAuth{Unauthenticated: input.Metrics.Spec.Config.Auth.Unauthenticated, JWT: jwt, Global: global, Internal: &renderFileSecret{Source: sourceFile, Path: internalTokenPath}},
			Namespaces:            namespaces,
		})
	}
	writerMode := modeStandalone
	if mode(input.Metrics) == telemetryv1alpha1.MetricsModeSharded {
		writerMode = modeWriter
	}
	data[MetricsKey], err = makeConfig(writerMode)
	if err != nil {
		return Result{}, fmt.Errorf("render metrics config: %w", err)
	}
	if writerMode == modeWriter {
		data[ReaderKey], err = makeConfig(modeReader)
		if err != nil {
			return Result{}, fmt.Errorf("render reader config: %w", err)
		}
	}
	sum := sha256.New()
	keys := lo.Keys(data)
	slices.Sort(keys)
	for _, key := range keys {
		_, _ = sum.Write([]byte(key))
		_, _ = sum.Write(data[key])
	}
	_, _ = sum.Write(input.InternalToken)
	return Result{Data: data, Hash: hex.EncodeToString(sum.Sum(nil))}, nil
}

func renderPseudoFS(pseudofs *telemetryv1alpha1.PseudoFS) (Result, error) {
	spec := pseudofs.Spec.Config
	if err := validateCacheVolume(spec.Storage, pseudofs.Spec.Workload, "workload"); err != nil {
		return Result{}, err
	}
	blobCapacity := int64Value(spec.Blobs.CacheCapacityBytes, 4294967296)
	if volume, bounded := resources.DataVolumeCapacity(pseudofs.Spec.Workload); bounded && blobCapacity > volume-volume/10 {
		return Result{}, fmt.Errorf("blobs cacheCapacityBytes %d must leave ten percent of the %d byte data volume free", blobCapacity, volume)
	}
	version := lo.CoalesceOrEmpty(pseudofs.Spec.Version, pseudofs.Spec.Image.Tag)
	search, err := renderPseudoFSSearchConfig(spec.Search, version)
	if err != nil {
		return Result{}, err
	}
	descriptor := resources.PseudoFSDescriptor
	storage := renderStorageConfig(spec.Storage, descriptor, resources.CacheDiskCapacity(pseudofs.Spec.Workload), memoryPlan{limit: resources.MemoryLimit(pseudofs.Spec.Workload, descriptor, resources.ComponentStandalone)})
	// PseudoFS metadata usually fits in memory; writing every inserted block
	// to disk costs direct I/O on the request path for no hit-rate gain.
	if cache := storage.BlockCache; cache != nil && cache.Type == string(telemetryv1alpha1.CacheFoyerHybrid) {
		cache.WritePolicy = lo.CoalesceOrEmpty(cache.WritePolicy, "WriteOnEviction")
	}
	walPath := ""
	switch telemetryv1alpha1.ObjectStoreType(storage.ObjectStore.Type) {
	case telemetryv1alpha1.ObjectStoreLocal, telemetryv1alpha1.ObjectStoreInMemory:
	default:
		walPath = descriptor.DataPath + "/wal"
	}
	rendered, err := yaml.Marshal(renderPseudoFSConfig{
		Listener: fmt.Sprintf("0.0.0.0:%d", resources.GRPCPort(pseudofs)),
		Filesystem: renderPseudoFSFilesystem{
			Storage:          storage,
			MetastoreWALPath: walPath,
			Blobs: renderPseudoFSBlobs{
				LocalPath:          descriptor.DataPath + "/blobs",
				CacheCapacityBytes: blobCapacity,
				UploadConcurrency:  int32Value(spec.Blobs.UploadConcurrency, 4),
				GCGraceSeconds:     int64Value(spec.Blobs.GCGraceSeconds, 300),
			},
			InlineThresholdBytes: int64Value(spec.InlineThresholdBytes, 16384),
			ChunkSizeBytes:       int64Value(spec.ChunkSizeBytes, 1048576),
			MaxFileSizeBytes:     int64Value(spec.MaxFileSizeBytes, 1073741824),
			MaxAppendGenerations: int64Value(spec.MaxAppendGenerations, 64),
		},
		MaxUnaryFileSizeBytes:   int64Value(spec.MaxUnaryFileSizeBytes, 8388608),
		MaxDecodingMessageBytes: int64Value(spec.MaxDecodingMessageBytes, 16777216),
		MaxEncodingMessageBytes: int64Value(spec.MaxEncodingMessageBytes, 16777216),
		Search:                  search,
	})
	if err != nil {
		return Result{}, fmt.Errorf("render PseudoFS config: %w", err)
	}
	sum := sha256.Sum256(rendered)
	return Result{Data: map[string][]byte{PseudoFSKey: rendered}, Hash: hex.EncodeToString(sum[:])}, nil
}

func renderPseudoFSSearchConfig(spec telemetryv1alpha1.PseudoFSSearchSpec, version string) (renderPseudoFSSearch, error) {
	search := renderPseudoFSSearch{
		DefaultGlobResults:       int64Value(spec.DefaultGlobResults, 1000),
		MaxGlobResults:           int64Value(spec.MaxGlobResults, 10000),
		DefaultGrepMatches:       int64Value(spec.DefaultGrepMatches, 100),
		MaxGrepMatches:           int64Value(spec.MaxGrepMatches, 1000),
		MaxGrepContextLines:      int64Value(spec.MaxGrepContextLines, 100),
		DefaultGrepFileSizeBytes: int64Value(spec.DefaultGrepFileSizeBytes, 16777216),
		MaxGrepFileSizeBytes:     int64Value(spec.MaxGrepFileSizeBytes, 67108864),
		GrepConcurrency:          int32Value(spec.GrepConcurrency, 8),
		MaxScannedEntries:        int64Value(spec.MaxScannedEntries, 1000000),
		MaxGrepSeconds:           int32Value(spec.MaxGrepSeconds, 30),
	}
	// Unpinned images and non-semver tags are treated as Tree-capable.
	normalizedVersion := "v" + strings.TrimPrefix(version, "v")
	if semver.IsValid(normalizedVersion) && semver.Compare(normalizedVersion, pseudoFSTreeMinVersion) < 0 {
		if spec.DefaultTreeDepth != nil || spec.MaxTreeDepth != nil || spec.DefaultTreeResults != nil || spec.MaxTreeResults != nil {
			return renderPseudoFSSearch{}, fmt.Errorf("tree search settings require PseudoFS %s or newer; upgrade from %q or unset the Tree search fields", pseudoFSTreeMinVersion, version)
		}
	} else {
		search.DefaultTreeDepth = lo.ToPtr(int64Value(spec.DefaultTreeDepth, 32))
		search.MaxTreeDepth = lo.ToPtr(int64Value(spec.MaxTreeDepth, 256))
		search.DefaultTreeResults = lo.ToPtr(int64Value(spec.DefaultTreeResults, 1000))
		search.MaxTreeResults = lo.ToPtr(int64Value(spec.MaxTreeResults, 10000))
	}
	// These search limits are u32 in the server config.
	for _, limit := range []struct {
		name  string
		value int64
	}{
		{"defaultTreeDepth", lo.FromPtr(search.DefaultTreeDepth)},
		{"maxTreeDepth", lo.FromPtr(search.MaxTreeDepth)},
		{"defaultTreeResults", lo.FromPtr(search.DefaultTreeResults)},
		{"maxTreeResults", lo.FromPtr(search.MaxTreeResults)},
		{"defaultGlobResults", search.DefaultGlobResults},
		{"maxGlobResults", search.MaxGlobResults},
		{"defaultGrepMatches", search.DefaultGrepMatches},
		{"maxGrepMatches", search.MaxGrepMatches},
		{"maxGrepContextLines", search.MaxGrepContextLines},
		{"grepConcurrency", int64(search.GrepConcurrency)},
		{"maxGrepSeconds", int64(search.MaxGrepSeconds)},
	} {
		if limit.value < 0 || limit.value > math.MaxUint32 {
			return renderPseudoFSSearch{}, fmt.Errorf("search %s %d must be between 0 and %d", limit.name, limit.value, math.MaxUint32)
		}
	}
	for _, limit := range []struct {
		name         string
		defaultValue int64
		maxValue     int64
	}{
		{"TreeDepth", lo.FromPtr(search.DefaultTreeDepth), lo.FromPtr(search.MaxTreeDepth)},
		{"TreeResults", lo.FromPtr(search.DefaultTreeResults), lo.FromPtr(search.MaxTreeResults)},
		{"GlobResults", search.DefaultGlobResults, search.MaxGlobResults},
		{"GrepMatches", search.DefaultGrepMatches, search.MaxGrepMatches},
		{"GrepFileSizeBytes", search.DefaultGrepFileSizeBytes, search.MaxGrepFileSizeBytes},
	} {
		if limit.defaultValue > limit.maxValue {
			return renderPseudoFSSearch{}, fmt.Errorf("search default%s %d exceeds max%s %d", limit.name, limit.defaultValue, limit.name, limit.maxValue)
		}
	}
	return search, nil
}

func renderLogs(input Input) (Result, error) {
	logs := input.Logs
	descriptor := resources.LogsDescriptor
	secretsPath := lo.CoalesceOrEmpty(input.SecretsPath, descriptor.SecretsPath)
	internalTokenPath := lo.CoalesceOrEmpty(input.InternalTokenPath, descriptor.InternalTokenPath)
	data := map[string][]byte{}
	global := renderResolvedAccess(data, "global", input.Global, secretsPath)
	namespaces := renderNamespaces(data, input.Namespaces, logs.Spec.Config.Namespaces, secretsPath)
	var jwt *renderJWT
	if input.JWT != nil {
		jwt = &renderJWT{
			Issuer: input.JWT.Issuer, Audience: input.JWT.Audience,
			RefreshIntervalSeconds: int64Value(input.JWT.RefreshIntervalSeconds, 300),
			RequestTimeoutSeconds:  int64Value(input.JWT.RequestTimeoutSeconds, 5),
		}
		switch {
		case len(input.JWT.JWKS) > 0:
			data["jwks.json"] = append([]byte(nil), input.JWT.JWKS...)
			jwt.JWKS = renderJWKS{Source: sourceFile, Path: secretsPath + "/jwks.json"}
		case input.JWT.URL != "":
			jwt.JWKS = renderJWKS{Source: sourceURL, URL: input.JWT.URL}
		default:
			return Result{}, fmt.Errorf("auth.jwt.jwks requires url or resolved secret data")
		}
	}
	retention, err := renderRetention(logs.Spec.Config.Retention, logs.Spec.Config.RetentionSeconds)
	if err != nil {
		return Result{}, err
	}
	if err := validateCacheVolume(logs.Spec.Config.Storage, logs.Spec.Writer, "writer"); err != nil {
		return Result{}, err
	}
	if resources.Mode(logs) == telemetryv1alpha1.ProductModeSharded {
		if err := validateCacheVolume(logs.Spec.Config.Storage, logs.Spec.Reader, modeReader); err != nil {
			return Result{}, err
		}
		if resources.ReadGroupsEnabled(logs) {
			if err := resources.ValidateReaderGroupNames(logs.Name); err != nil {
				return Result{}, err
			}
		}
	}
	makeConfig := func(component string) ([]byte, error) {
		spec := logs.Spec.Config
		workload := logs.Spec.Writer
		if component == modeReader {
			workload = logs.Spec.Reader
		}
		writerComponent := resources.Component(lo.Ternary(component == modeReader, modeWriter, component))
		uploads := writerL0Uploads(
			resources.CPUCores(logs.Spec.Writer, descriptor, writerComponent),
			resources.MemoryLimit(logs.Spec.Writer, descriptor, writerComponent),
		)
		plan := memoryPlan{
			limit:    resources.MemoryLimit(workload, descriptor, resources.Component(component)),
			reserved: logsReaderReserved + extraL0Uploads(uploads)*readerBytesPerL0Upload,
			bodies:   lo.Ternary(component == modeReader, logsReaderBodies, logsWriterBodies),
			writer:   component == modeWriter,
			cores:    resources.CPUCores(workload, descriptor, resources.Component(component)),
		}
		if component != modeReader {
			plan.writes, plan.writeFactor = logsWriterWrites(plan.cores), logsResidentPerWriteByte
			plan.reserved = logsWriterFixed + plan.writes + logsWriterBodies + extraL0Uploads(uploads)*writerBytesPerL0Upload
			plan.l0Uploads = uploads
		}
		return yaml.Marshal(renderLogsConfig{
			Mode:       component,
			PathPrefix: logs.Spec.Ingress.PathPrefix,
			Listeners: renderListeners{
				HTTP: fmt.Sprintf("0.0.0.0:%d", resources.HTTPPort(logs)),
				GRPC: fmt.Sprintf("0.0.0.0:%d", resources.GRPCPort(logs)),
			},
			Storage:                renderStorageConfigForMode(spec.Storage, descriptor, component, resources.CacheDiskCapacity(workload), plan),
			SegmentDurationSeconds: int64Value(spec.SegmentDurationSeconds, 3600),
			RetentionSeconds:       retention,
			Rollup:                 renderRollupConfig(plan),
			ReaderCacheCapacity:    plan.logsObjectBlockCache(),
			ResultCacheCapacity:    plan.logsResultCache(),
			FullTextIndex:          boolValue(spec.FullTextIndex, false),
			Memory: renderLogsMemory{
				WriteBytes:      plan.writeBudget(),
				CompactionBytes: plan.compactionBudget(logsCompactionPercent),
			},
			Page: renderLogsPage{
				TargetSizeBytes: int64Value(spec.Page.TargetSizeBytes, 1048576),
				MaxRows:         int64Value(spec.Page.MaxRows, 8192),
				RowsPerBlock:    int64Value(spec.Page.RowsPerBlock, 256),
			},
			Write: renderWrite{
				Durability:                      lo.CoalesceOrEmpty(string(spec.Write.Durability), string(telemetryv1alpha1.DurabilityApplied)),
				FlushIntervalSeconds:            int64Value(spec.Write.FlushIntervalSeconds, defaultFlushIntervalSeconds),
				BufferQueueCapacity:             int32Value(spec.Write.BufferQueueCapacity, 10000),
				BufferFlushIntervalMilliseconds: int64Value(spec.Write.BufferFlushIntervalMilliseconds, 30000),
				BufferSizeThresholdBytes:        int64Value(spec.Write.BufferSizeThresholdBytes, logsBufferSizeThresholdBytes),
				RemoteConcurrency:               int32Value(spec.Write.RemoteConcurrency, 16),
				RemoteRetries:                   int32Value(spec.Write.RemoteRetries, 2),
			},
			Sharding: renderShardingConfig(logs.Name, logs.Namespace, spec.Sharding, workload, resources.GRPCPort(logs), component),
			Request: renderLogsRequest{
				MaxRequestBytes:             int64Value(spec.Request.MaxRequestBytes, defaultMaxRequestBytes),
				MaxDecodedRequestBytes:      int64Value(spec.Request.MaxDecodedRequestBytes, defaultMaxDecodedRequestBytes),
				MaxQueryEntries:             int64Value(spec.Request.MaxQueryEntries, 5000),
				MaxQueryPages:               int64Value(spec.Request.MaxQueryPages, 10000),
				MaxStructuredMetadataFields: int64Value(spec.Request.MaxStructuredMetadataFields, 128),
				QueryConcurrency:            int32Value(spec.Request.QueryConcurrency, 16),
				MaxInFlightQueryBytes:       int64Value(spec.Request.MaxInFlightQueryBytes, plan.logsInFlightQuery()),
				MaxInFlightBodyBytes:        plan.bodyBudget(),
			},
			Elasticsearch: renderElasticsearch{
				MessageFields: lo.Ternary(spec.Elasticsearch.MessageFields == nil, []string{"message", "log", "msg"}, spec.Elasticsearch.MessageFields),
				TimeField:     lo.CoalesceOrEmpty(spec.Elasticsearch.TimeField, "@timestamp"),
				StreamFields:  lo.Ternary(spec.Elasticsearch.StreamFields == nil, []string{}, spec.Elasticsearch.StreamFields),
			},
			CacheWarmer: renderCacheWarmerConfig(spec.CacheWarmer, true),
			Auth:        renderAuth{Unauthenticated: logs.Spec.Config.Auth.Unauthenticated, JWT: jwt, Global: global, Internal: &renderFileSecret{Source: sourceFile, Path: internalTokenPath}},
			Namespaces:  namespaces,
		})
	}
	writerMode := modeStandalone
	if resources.Mode(logs) == telemetryv1alpha1.ProductModeSharded {
		writerMode = modeWriter
	}
	data[LogsKey], err = makeConfig(writerMode)
	if err != nil {
		return Result{}, fmt.Errorf("render Logs config: %w", err)
	}
	if writerMode == modeWriter {
		data[ReaderKey], err = makeConfig(modeReader)
		if err != nil {
			return Result{}, fmt.Errorf("render Logs reader config: %w", err)
		}
	}
	sum := sha256.New()
	keys := lo.Keys(data)
	slices.Sort(keys)
	for _, key := range keys {
		_, _ = sum.Write([]byte(key))
		_, _ = sum.Write(data[key])
	}
	_, _ = sum.Write(input.InternalToken)
	return Result{Data: data, Hash: hex.EncodeToString(sum.Sum(nil))}, nil
}

func renderTraces(input Input) (Result, error) {
	traces := input.Traces
	descriptor := resources.TracesDescriptor
	secretsPath := lo.CoalesceOrEmpty(input.SecretsPath, descriptor.SecretsPath)
	internalTokenPath := lo.CoalesceOrEmpty(input.InternalTokenPath, descriptor.InternalTokenPath)
	data := map[string][]byte{}
	global := renderResolvedAccess(data, "global", input.Global, secretsPath)
	namespaces := renderNamespaces(data, input.Namespaces, traces.Spec.Config.Namespaces, secretsPath)
	var jwt *renderJWT
	if input.JWT != nil {
		jwt = &renderJWT{Issuer: input.JWT.Issuer, Audience: input.JWT.Audience, RefreshIntervalSeconds: int64Value(input.JWT.RefreshIntervalSeconds, 300), RequestTimeoutSeconds: int64Value(input.JWT.RequestTimeoutSeconds, 5)}
		switch {
		case len(input.JWT.JWKS) > 0:
			data["jwks.json"] = append([]byte(nil), input.JWT.JWKS...)
			jwt.JWKS = renderJWKS{Source: sourceFile, Path: secretsPath + "/jwks.json"}
		case input.JWT.URL != "":
			jwt.JWKS = renderJWKS{Source: sourceURL, URL: input.JWT.URL}
		default:
			return Result{}, fmt.Errorf("auth.jwt.jwks requires url or resolved secret data")
		}
	}
	retention, err := renderRetention(traces.Spec.Config.Retention, traces.Spec.Config.RetentionSeconds)
	if err != nil {
		return Result{}, err
	}
	if err := validateCacheVolume(traces.Spec.Config.Storage, traces.Spec.Writer, "writer"); err != nil {
		return Result{}, err
	}
	if resources.Mode(traces) == telemetryv1alpha1.ProductModeSharded {
		if err := validateCacheVolume(traces.Spec.Config.Storage, traces.Spec.Reader, modeReader); err != nil {
			return Result{}, err
		}
		if resources.ReadGroupsEnabled(traces) {
			if err := resources.ValidateReaderGroupNames(traces.Name); err != nil {
				return Result{}, err
			}
		}
	}
	makeConfig := func(component string) ([]byte, error) {
		spec := traces.Spec.Config
		workload := traces.Spec.Writer
		if component == modeReader {
			workload = traces.Spec.Reader
		}
		plan := memoryPlan{
			limit:  resources.MemoryLimit(workload, descriptor, resources.Component(component)),
			writer: component == modeWriter,
			cores:  resources.CPUCores(workload, descriptor, resources.Component(component)),
		}
		if component != modeReader {
			plan.reserved, plan.writes, plan.writeFactor = tracesWriterReserved, tracesWriterWrites, tracesResidentPerWriteByte
			plan.l0Uploads = writerL0Uploads(plan.cores, plan.limit)
			plan.reserved += extraL0Uploads(plan.l0Uploads) * writerBytesPerL0Upload
		} else {
			plan.reserved = readerWarming
		}
		return yaml.Marshal(renderTracesConfig{
			Mode:       component,
			PathPrefix: traces.Spec.Ingress.PathPrefix,
			Listeners: renderListeners{
				HTTP:     fmt.Sprintf("0.0.0.0:%d", resources.HTTPPort(traces)),
				GRPC:     fmt.Sprintf("0.0.0.0:%d", resources.GRPCPort(traces)),
				OTLPGRPC: "0.0.0.0:4317", JaegerGRPC: "0.0.0.0:14250",
			},
			Storage:                renderStorageConfigForMode(spec.Storage, descriptor, component, resources.CacheDiskCapacity(workload), plan),
			SegmentDurationSeconds: int64Value(spec.SegmentDurationSeconds, 3600),
			RetentionSeconds:       retention,
			Rollup:                 renderRollupConfig(plan),
			ReadCache:              plan.tracesReadCache(),
			CompactionMemoryBytes:  plan.compactionBudget(tracesCompactionPercent),
			WriteBudgetBytes:       plan.writeBudget(),
			Page:                   renderTracesPage{TargetSizeBytes: int64Value(spec.Page.TargetSizeBytes, 1048576), MaxSizeBytes: int64Value(spec.Page.MaxSizeBytes, 4194304), MaxTraces: int64Value(spec.Page.MaxTraces, 1024)},
			Write: renderWrite{
				Durability:                      lo.CoalesceOrEmpty(string(spec.Write.Durability), string(telemetryv1alpha1.DurabilityApplied)),
				FlushIntervalSeconds:            int64Value(spec.Write.FlushIntervalSeconds, defaultFlushIntervalSeconds),
				BufferQueueCapacity:             int32Value(spec.Write.BufferQueueCapacity, 10000),
				BufferFlushIntervalMilliseconds: int64Value(spec.Write.BufferFlushIntervalMilliseconds, 30000),
				BufferSizeThresholdBytes:        int64Value(spec.Write.BufferSizeThresholdBytes, 67108864),
				RemoteConcurrency:               int32Value(spec.Write.RemoteConcurrency, 16),
				RemoteRetries:                   int32Value(spec.Write.RemoteRetries, 2),
			},
			Sharding:    renderShardingConfig(traces.Name, traces.Namespace, spec.Sharding, workload, resources.GRPCPort(traces), component),
			Request:     renderTracesRequest{MaxRequestBytes: int64Value(spec.Request.MaxRequestBytes, defaultMaxRequestBytes), MaxDecodedRequestBytes: int64Value(spec.Request.MaxDecodedRequestBytes, defaultMaxDecodedRequestBytes), RequestConcurrency: int32Value(spec.Request.RequestConcurrency, 64), QueryConcurrency: int32Value(spec.Request.QueryConcurrency, 8), MaxCandidates: int64Value(spec.Request.MaxCandidates, 10000), MaxSpansPerTrace: int64Value(spec.Request.MaxSpansPerTrace, 100000), MaxQueryLimit: int64Value(spec.Request.MaxQueryLimit, 1000)},
			CacheWarmer: renderCacheWarmerConfig(spec.CacheWarmer, true),
			Auth:        renderAuth{Unauthenticated: spec.Auth.Unauthenticated, JWT: jwt, Global: global, Internal: &renderFileSecret{Source: sourceFile, Path: internalTokenPath}},
			Namespaces:  namespaces,
		})
	}
	writerMode := modeStandalone
	if resources.Mode(traces) == telemetryv1alpha1.ProductModeSharded {
		writerMode = modeWriter
	}
	data[TracesKey], err = makeConfig(writerMode)
	if err != nil {
		return Result{}, fmt.Errorf("render Traces config: %w", err)
	}
	if writerMode == modeWriter {
		data[ReaderKey], err = makeConfig(modeReader)
		if err != nil {
			return Result{}, fmt.Errorf("render Traces reader config: %w", err)
		}
	}
	sum := sha256.New()
	keys := lo.Keys(data)
	slices.Sort(keys)
	for _, key := range keys {
		_, _ = sum.Write([]byte(key))
		_, _ = sum.Write(data[key])
	}
	_, _ = sum.Write(input.InternalToken)
	return Result{Data: data, Hash: hex.EncodeToString(sum.Sum(nil))}, nil
}

func renderResolvedAccess(data map[string][]byte, prefix string, access Access, secretsPath string) renderAccess {
	result := emptyAccess()
	for permission, credentials := range map[string][]Credential{"read": access.Read, "write": access.Write} {
		for i, credential := range credentials {
			key := credential.DataKey
			if key == "" {
				key = fmt.Sprintf("%s-%s-%d-password", prefix, permission, i)
			}
			key = uniqueDataKey(data, key)
			data[key] = append([]byte(nil), credential.Password...)
			rendered := renderCredential{Type: "basic", Username: credential.Username, Password: renderFileSecret{Source: sourceFile, Path: secretsPath + "/" + key}}
			if permission == "read" {
				result.Read = append(result.Read, rendered)
			} else {
				result.Write = append(result.Write, rendered)
			}
		}
	}
	return result
}

func emptyAccess() renderAccess {
	return renderAccess{Read: []renderCredential{}, Write: []renderCredential{}}
}

func validateCacheVolume(storage telemetryv1alpha1.StorageSpec, workload telemetryv1alpha1.WorkloadSpec, component string) error {
	cache := storage.BlockCache
	if cache == nil || cache.Type != telemetryv1alpha1.CacheFoyerHybrid || cache.DiskCapacity == nil {
		return nil
	}
	volumeCapacity, bounded := resources.CacheVolumeCapacity(workload)
	if bounded && *cache.DiskCapacity > volumeCapacity {
		return fmt.Errorf("%s block cache diskCapacity %d exceeds cache volume capacity %d", component, *cache.DiskCapacity, volumeCapacity)
	}
	return nil
}

func renderStorageConfig(spec telemetryv1alpha1.StorageSpec, descriptor resources.Descriptor, diskCapacity int64, plan memoryPlan) renderStorage {
	objectType := lo.CoalesceOrEmpty(string(spec.ObjectStore.Type), string(telemetryv1alpha1.ObjectStoreLocal))
	objectPath := spec.ObjectStore.Path
	if objectType == string(telemetryv1alpha1.ObjectStoreLocal) {
		objectPath = lo.CoalesceOrEmpty(objectPath, descriptor.DataPath+"/data")
	}
	result := renderStorage{
		Type:         "SlateDb",
		Path:         lo.CoalesceOrEmpty(spec.Path, descriptor.Name),
		SettingsPath: spec.SettingsPath,
		ObjectStore:  renderObjectStoreConfig(spec.ObjectStore, objectType, objectPath),
	}
	if spec.BlockCache == nil {
		result.BlockCache = &renderCache{Type: string(telemetryv1alpha1.CacheFoyerHybrid), MemoryCapacity: lo.ToPtr(plan.blockCache()), DiskCapacity: lo.ToPtr(diskCapacity), DiskPath: descriptor.CachePath}
	} else {
		result.BlockCache = renderCacheConfig(spec.BlockCache, descriptor.CachePath, diskCapacity, plan.blockCache())
	}
	if spec.MetaCache == nil {
		result.MetaCache = &renderCache{Type: string(telemetryv1alpha1.CacheFoyerMemory), Capacity: lo.ToPtr(plan.metaCache())}
	} else {
		result.MetaCache = renderCacheConfig(spec.MetaCache, descriptor.CachePath, diskCapacity, plan.metaCache())
	}
	if spec.Disk != nil {
		result.Disk = &renderDisk{IOPS: spec.Disk.IOPS}
		if spec.Disk.ThroughputMiBps != nil {
			result.Disk.ThroughputBytesPerSecond = lo.ToPtr(*spec.Disk.ThroughputMiBps << 20)
		}
	}
	return result
}

func renderStorageConfigForMode(spec telemetryv1alpha1.StorageSpec, descriptor resources.Descriptor, mode string, diskCapacity int64, plan memoryPlan) renderStorage {
	result := renderStorageConfig(spec, descriptor, diskCapacity, plan)
	if mode == modeWriter && spec.BlockCache == nil {
		result.BlockCache = nil
	}
	if mode != modeReader && plan.l0Uploads > defaultWriterL0Uploads {
		result.L0FlushParallelism = plan.l0Uploads
	}
	return result
}

// renderCacheWarmerConfig renders spec over the product's defaults:
// enabledByDefault is whether readers warm metadata at startup when spec
// leaves it unset.
func renderCacheWarmerConfig(spec *telemetryv1alpha1.CacheWarmerSpec, enabledByDefault bool) renderCacheWarmer {
	if spec == nil {
		return renderCacheWarmer{
			Enabled:         enabledByDefault,
			TimeoutSeconds:  30,
			Concurrency:     2,
			IncludePayloads: false,
			Continuous:      renderContinuousCacheWarmerConfig(nil),
		}
	}
	return renderCacheWarmer{
		Enabled:                 boolValue(spec.Enabled, enabledByDefault),
		WarmRangeSeconds:        warmRangeSeconds(spec.WarmRangeSeconds),
		PayloadWarmRangeSeconds: spec.PayloadWarmRangeSeconds,
		TimeoutSeconds:          int64Value(spec.TimeoutSeconds, 30),
		Concurrency:             int32Value(spec.Concurrency, 2),
		IncludePayloads:         boolValue(spec.IncludePayloads, false),
		BlockReadiness:          spec.BlockReadiness,
		MetadataBudgetPercent:   spec.MetadataBudgetPercent,
		PayloadBudgetPercent:    spec.PayloadBudgetPercent,
		Continuous:              renderContinuousCacheWarmerConfig(spec.Continuous),
	}
}

func renderContinuousCacheWarmerConfig(spec *telemetryv1alpha1.ContinuousCacheWarmerSpec) renderContinuousCacheWarmer {
	if spec == nil {
		return renderContinuousCacheWarmer{Enabled: true, IntervalSeconds: defaultFlushIntervalSeconds, IncludePayloads: true}
	}
	return renderContinuousCacheWarmer{
		Enabled:                 boolValue(spec.Enabled, true),
		IntervalSeconds:         int64Value(spec.IntervalSeconds, defaultFlushIntervalSeconds),
		WarmRangeSeconds:        warmRangeSeconds(spec.WarmRangeSeconds),
		PayloadWarmRangeSeconds: spec.PayloadWarmRangeSeconds,
		IncludePayloads:         boolValue(spec.IncludePayloads, true),
	}
}

// legacyWarmRangeSeconds is the warm range earlier CRDs defaulted, which the
// API server stored in resources created under them.
const legacyWarmRangeSeconds = 7200

// warmRangeSeconds renders a warm range only when it was chosen: unset, and
// the legacy default, leave the key out so servers warm metadata over all
// live data, and servers predating that keep their own 7200 default.
func warmRangeSeconds(seconds *int64) *int64 {
	if seconds == nil || *seconds == legacyWarmRangeSeconds {
		return nil
	}
	return seconds
}

func renderObjectStoreConfig(spec telemetryv1alpha1.ObjectStoreSpec, objectType, objectPath string) renderObjectStore {
	result := renderObjectStore{Type: objectType, Path: objectPath}
	switch {
	case spec.AWS != nil:
		result.Region = spec.AWS.Region
		result.Bucket = spec.AWS.Bucket
		result.Endpoint = spec.AWS.Endpoint
		result.AllowHTTP = spec.AWS.AllowHTTP
		result.VirtualHostedStyle = spec.AWS.VirtualHostedStyle
	case spec.Azure != nil:
		result.Account = spec.Azure.Account
		result.Container = spec.Azure.Container
		result.Endpoint = spec.Azure.Endpoint
		result.AllowHTTP = spec.Azure.AllowHTTP
	case spec.GCP != nil:
		result.Bucket = spec.GCP.Bucket
		result.BaseURL = spec.GCP.BaseURL
	}
	return result
}

func renderCacheConfig(spec *telemetryv1alpha1.CacheSpec, defaultCachePath string, diskCapacity, memoryCapacity int64) *renderCache {
	result := &renderCache{Type: string(spec.Type), MemoryCapacity: spec.MemoryCapacity, DiskCapacity: spec.DiskCapacity, DiskPath: spec.DiskPath, Capacity: spec.Capacity, Shards: spec.Shards, WritePolicy: spec.WritePolicy, Flushers: spec.Flushers, BufferPoolSize: spec.BufferPoolSize, SubmitQueueSizeThreshold: spec.SubmitQueueSizeThreshold}
	if spec.Type == telemetryv1alpha1.CacheFoyerHybrid {
		result.MemoryCapacity = lo.CoalesceOrEmpty(result.MemoryCapacity, lo.ToPtr(memoryCapacity))
		result.DiskCapacity = lo.CoalesceOrEmpty(result.DiskCapacity, lo.ToPtr(diskCapacity))
		result.DiskPath = lo.CoalesceOrEmpty(result.DiskPath, defaultCachePath)
	}
	if spec.Type == telemetryv1alpha1.CacheFoyerMemory {
		result.Capacity = lo.CoalesceOrEmpty(result.Capacity, lo.ToPtr(memoryCapacity))
	}
	return result
}

func renderWriteConfig(spec telemetryv1alpha1.WriteSpec) renderWrite {
	return renderWrite{
		Durability:                      lo.CoalesceOrEmpty(string(spec.Durability), string(telemetryv1alpha1.DurabilityApplied)),
		FlushIntervalSeconds:            int64Value(spec.FlushIntervalSeconds, defaultFlushIntervalSeconds),
		BufferQueueCapacity:             int32Value(spec.BufferQueueCapacity, 10000),
		BufferFlushIntervalMilliseconds: int64Value(spec.BufferFlushIntervalMilliseconds, 30000),
		BufferSizeThresholdBytes:        int64Value(spec.BufferSizeThresholdBytes, 67108864),
		RemoteConcurrency:               int32Value(spec.RemoteConcurrency, 16),
		RemoteRetries:                   int32Value(spec.RemoteRetries, 2),
	}
}

func renderMetricsPushdown(spec *telemetryv1alpha1.MetricsPushdownSpec) *renderPushdown {
	if spec == nil || !lo.FromPtr(spec.Enabled) {
		return nil
	}
	return &renderPushdown{Enabled: true}
}

func renderSplitConfig(spec *telemetryv1alpha1.ReadGroupSplitSpec) *renderSplit {
	if spec == nil || !lo.FromPtr(spec.Enabled) {
		return nil
	}
	split := &renderSplit{
		Enabled:          true,
		MaxFragments:     int32Value(spec.MaxFragments, 4),
		MaxLocalInflight: int32Value(spec.MaxLocalInflight, 32),
	}
	if spec.MinFragmentCost != nil {
		cost := *spec.MinFragmentCost
		split.MinFragmentCost = &renderMinFragmentCost{Metrics: cost, Logs: cost, Traces: cost}
	}
	return split
}

func renderShardingConfig(name, namespace string, spec telemetryv1alpha1.ShardingSpec, workload telemetryv1alpha1.WorkloadSpec, grpcPort int32, component string) renderSharding {
	ioConcurrencyLimit := inferredIOConcurrencyLimit(spec.IOConcurrencyLimit, workload)
	if component == modeStandalone {
		shards := int32(1)
		return renderSharding{
			Shards: &shards, IOConcurrencyLimit: ioConcurrencyLimit,
			Backend: modeStandalone,
		}
	}
	writer := resourceName(name, modeWriter)
	var readGroups *renderReadGroups
	if component == modeReader && (workload.ReadGroups == nil || lo.FromPtrOr(workload.ReadGroups.Enabled, true)) {
		readGroups = &renderReadGroups{
			Endpoint:              resources.ReadGroupsEndpoint(name, namespace, grpcPort),
			HedgeAfterMs:          int64(250),
			RequestTimeoutSeconds: int64(120),
		}
		if spec := workload.ReadGroups; spec != nil {
			readGroups.HedgeAfterMs = int64Value(spec.HedgeAfterMilliseconds, readGroups.HedgeAfterMs)
			readGroups.RequestTimeoutSeconds = int64Value(spec.RequestTimeoutSeconds, readGroups.RequestTimeoutSeconds)
			readGroups.Split = renderSplitConfig(spec.Split)
		}
	}
	return renderSharding{
		ReadGroups:         readGroups,
		IOConcurrencyLimit: ioConcurrencyLimit,
		Backend:            "kubernetes", Database: resourceName(name, ""), Namespace: namespace,
		StatefulSet: writer, HeadlessService: resourceName(writer, "headless"),
		OwnerPort: grpcPort, ShardMap: resourceName(name, "writer-shard-map"),
		CoordinatorLease: resourceName(name, "writer-shard-coordinator"), ShardLeasePrefix: resourceName(name, "writer-shard"),
		LeaseDurationSeconds: int64Value(spec.LeaseDurationSeconds, 15),
		RenewIntervalSeconds: int64Value(spec.RenewIntervalSeconds, 5),
	}
}

func inferredIOConcurrencyLimit(configured *int32, workload telemetryv1alpha1.WorkloadSpec) int32 {
	if configured != nil {
		return *configured
	}
	const (
		defaultLimit    = int64(128)
		maxInt32        = int64(1<<31 - 1)
		permitsPerGiB   = int64(96)
		mebibytesPerGiB = int64(1024)
	)
	memoryMiB := workload.Resources.Requests.Memory().Value() / (1024 * 1024)
	inferred := memoryMiB * permitsPerGiB / mebibytesPerGiB
	if inferred < defaultLimit {
		return int32(defaultLimit)
	}
	if inferred > maxInt32 {
		return int32(maxInt32)
	}
	return int32(inferred)
}

// memoryPlan splits a container's memory limit between its caches and
// query budgets. It first holds back headroom for what nothing bounds: the
// runtime, memtables and write buffers, request and response buffers, query
// state outside the budgets, and allocator slack. Small pods need a larger
// fraction of that, so it is a quarter of the limit but at least 768 MiB,
// and at most half. It then holds back what a product reserves for memory
// its own fixed bounds cap. Each cache and budget gets a share of the rest,
// and every product's shares sum to at most all of it, so the rendered
// bounds, the reservation and the headroom fit the limit; the floors matter
// only for limits too small to run well.
//
// A writer serves no queries, so its read caches and query budgets get only
// their floors, and compaction and the rollup copy get twice their shares.
// What its shares leave unassigned is allocator overhead: the allocator
// holds about a third more than the live heap of a writer under ingest.
type memoryPlan struct {
	limit    int64
	reserved int64
	writer   bool
	// bodies is the part of reserved that bounds request bodies.
	bodies int64
	// writes is the part of reserved its write budget holds resident, at
	// writeFactor resident bytes per byte of the budget.
	writes      int64
	writeFactor int64
	// cores is the container's whole CPU cores, which compaction can use
	// at once.
	cores int64
	// l0Uploads is a writer's SlateDB l0_flush_parallelism, rendered when
	// it differs from the servers' default; see writerL0Uploads.
	l0Uploads int64
}

// A writer flushes each memtable to L0 on one task, so the servers' two
// uploads left a 6-core logs writer on S3 flushing about 35 MB/s on two
// cores, turning the rest of its ingest away once 192 MiB sat unflushed.
// A writer uploads one L0 SST per core instead, up to maxWriterL0Uploads.
// Every upload past the default holds another 64 MiB memtable unflushed, at
// about 2.5 resident bytes per byte, and 90 MiB of buffered parts; readers
// replay the larger unflushed WAL too.
const (
	defaultWriterL0Uploads = 2
	maxWriterL0Uploads     = 6
	writerBytesPerL0Upload = 64*mebibyte*5/2 + 90*mebibyte
	readerBytesPerL0Upload = 64 * mebibyte * 5 / 2
)

// writerL0Uploads is the L0 uploads a writer of cores and a memory limit
// runs: one per core, while what the uploads past the default hold fits an
// eighth of the limit.
func writerL0Uploads(cores, limit int64) int64 {
	uploads := min(max(cores, defaultWriterL0Uploads), maxWriterL0Uploads)
	for uploads > defaultWriterL0Uploads && extraL0Uploads(uploads)*writerBytesPerL0Upload > limit/8 {
		uploads--
	}
	return uploads
}

func extraL0Uploads(uploads int64) int64 { return max(uploads-defaultWriterL0Uploads, 0) }

const mebibyte = int64(1024 * 1024)

// Logs memory outside its caches and budgets that the server's fixed
// defaults bound: a writer's write path (logsWriterWrites), its SlateDB
// memtables and L0 uploads (writerMemtables) and compactor, and a reader's
// replay of the writer's WAL not yet in L0, bounded by the same 192 MiB and
// one flush. Each is the peak measured under rollups and
// ingest bursts, rounded up. Each also holds its request body budget: a
// writer's admits one largest write (32 MiB received, 128 MiB decoded, and
// twice that parsed and re-encoded) beside smaller ones, and a reader's
// query forms and shard queries.
// Traces and metrics writer memory outside caches and budgets that their
// write budgets and fixed defaults bound: the write path at the measured
// resident bytes per budget byte (traces' 48 MiB at 6, decoded spans and
// their encoded flushes; metrics' 192 MiB at 4, new series' indexes and
// their encoded flushes), half again for the rollup copies' allowance
// beside it, SlateDB memtables and L0 uploads (192 MiB
// unflushed at about 2.5 bytes per byte, and a second upload's 90 MiB of
// buffered parts), and 256 MiB for request bodies being decoded, which only
// request size and concurrency limits bound.
const (
	writerMemtables             = 576 * mebibyte
	writerBodies                = 256 * mebibyte
	tracesResidentPerWriteByte  = 6 * 3 / 2
	tracesWriterWrites          = 48 * mebibyte * tracesResidentPerWriteByte
	tracesWriterReserved        = tracesWriterWrites + writerMemtables + writerBodies
	metricsResidentPerWriteByte = 4 * 3 / 2
	metricsWriterWrites         = 192 * mebibyte * metricsResidentPerWriteByte
	metricsWriterReserved       = metricsWriterWrites + writerMemtables + writerBodies
)

// readerWarming is what cache warming and the foyer disk tier hold outside
// the cache budgets of every product's reader: a warm's in-flight blocks, at
// most 256 MiB, the disk tier's 64 MiB submit queue and its buffer pool.
const readerWarming = 256*mebibyte + 64*mebibyte + 32*mebibyte

const (
	logsWriterBodies   = 512 * mebibyte
	logsReaderBodies   = 64 * mebibyte
	logsWriterFixed    = 1096 * mebibyte
	logsReaderReserved = 736*mebibyte + logsReaderBodies + readerWarming
	// logsWriteBytesPerCore is the logs write budget per core, at least
	// logsMinWriteBytes. The budget holds what ingest has applied until its
	// flush is written, so it must grow with the ingest rate a writer's
	// cores sustain: at 24 MiB, a 2-core writer near its capacity turned
	// ingest away whenever a commit slowed.
	logsWriteBytesPerCore = 16 * mebibyte
	logsMinWriteBytes     = 24 * mebibyte
	// logsResidentPerWriteByte is what the write path holds per byte of
	// the budget: flushes of a third of it at about 23 bytes per byte while
	// they build storage writes, about 8, and half again for the rollup
	// copies' allowance beside it.
	logsResidentPerWriteByte = 12
)

// logsWriterWrites is what a logs writer's write path holds resident.
func logsWriterWrites(cores int64) int64 {
	return max(logsMinWriteBytes, cores*logsWriteBytesPerCore) * logsResidentPerWriteByte
}

func (plan memoryPlan) headroom() int64 {
	return min(max(plan.limit/4, 768*mebibyte), plan.limit/2)
}

// reservation is what the product reserves, but at most half of what the
// headroom leaves, so limits too small for it still fit their shares.
func (plan memoryPlan) reservation() int64 {
	return min(plan.reserved, (plan.limit-plan.headroom())/2)
}

// bodyBudget is the request body budget, shrunk with the reservation when
// the limit caps it.
func (plan memoryPlan) bodyBudget() int64 {
	if plan.reserved == 0 {
		return plan.bodies
	}
	return plan.scaled(plan.bodies)
}

// writeBudget is the write budget whose resident memory is plan.writes,
// shrunk with the reservation when the limit caps it; zero leaves the
// server's default.
func (plan memoryPlan) writeBudget() int64 {
	if plan.writes == 0 || plan.writeFactor == 0 {
		return 0
	}
	return plan.scaled(plan.writes) / plan.writeFactor
}

// scaled is part of the reservation shrunk as the reservation is.
func (plan memoryPlan) scaled(part int64) int64 {
	return plan.reservation() / mebibyte * part / plan.reserved * mebibyte
}

// shareable is what the shares divide: the limit less headroom and the
// reservation.
func (plan memoryPlan) shareable() int64 {
	return plan.limit - plan.headroom() - plan.reservation()
}

func (plan memoryPlan) share(percent, floor int64) int64 {
	return max(plan.shareable()/100*percent, floor)
}

// readShare is a share only queries use, which a writer holds at its floor.
func (plan memoryPlan) readShare(percent, floor int64) int64 {
	if plan.writer {
		return floor
	}
	return plan.share(percent, floor)
}

// writeShare is a share a writer's own work uses, which it doubles.
func (plan memoryPlan) writeShare(percent, floor int64) int64 {
	return plan.share(lo.Ternary(plan.writer, 2*percent, percent), floor)
}

func (plan memoryPlan) blockCache() int64 { return plan.share(22, 64*mebibyte) }
func (plan memoryPlan) metaCache() int64  { return plan.share(6, 32*mebibyte) }

// rollupCopyBuffer bounds the copied bytes a rollup queues for the writer.
func (plan memoryPlan) rollupCopyBuffer() int64 { return plan.writeShare(4, 32*mebibyte) }

// readerCache is twice the series cache, which takes half of it.
func (plan memoryPlan) readerCache() int64       { return plan.readShare(18, 64*mebibyte) }
func (plan memoryPlan) forwardIndexCache() int64 { return plan.readShare(6, 32*mebibyte) }
func (plan memoryPlan) matcherCache() int64      { return plan.readShare(3, 16*mebibyte) }
func (plan memoryPlan) resultCache() int64       { return plan.readShare(6, 16*mebibyte) }
func (plan memoryPlan) queryBudget() int64       { return plan.readShare(32, 128*mebibyte) }

// logsObjectBlockCache holds object blocks with their bodies decompressed,
// which warm queries read without the SST block cache.
func (plan memoryPlan) logsObjectBlockCache() int64 { return plan.readShare(24, 64*mebibyte) }
func (plan memoryPlan) logsResultCache() int64      { return plan.readShare(6, 16*mebibyte) }
func (plan memoryPlan) logsInFlightQuery() int64    { return plan.readShare(16, 64*mebibyte) }

func (plan memoryPlan) tracesReadCache() renderTracesReadCache {
	return renderTracesReadCache{
		MetadataBytes: plan.readShare(2, 8*mebibyte),
		PostingsBytes: plan.readShare(4, 16*mebibyte),
		PagesBytes:    plan.readShare(8, 32*mebibyte),
		LocatorsBytes: plan.readShare(2, 8*mebibyte),
	}
}

// compactionBudget bounds what SlateDB's compactions of every shard hold at
// once. One subcompaction of eight sources holds about 154 MiB, so the
// floor of 160 MiB still runs one; metrics, whose other shares leave 3%,
// gets the least. Every product gets 208 MiB per core, of which merges may
// hold half and relief the other half: about one subcompaction of an L0
// compaction (five sources' prefetch and one 64 MiB SST of output) per
// core each. Logs and traces get at least the servers' default of 640 MiB,
// either way at most a quarter of the shareable memory.
func (plan memoryPlan) compactionBudget(percent int64) int64 {
	wanted := plan.cores * compactionBytesPerCore
	if percent >= logsCompactionPercent {
		wanted = max(wanted, 640*mebibyte)
	}
	return plan.writeShare(percent, max(160*mebibyte, min(wanted, plan.shareable()/4)))
}

// compactionBytesPerCore is twice one L0 subcompaction, about 104 MiB.
const compactionBytesPerCore = 208 * mebibyte

const (
	logsCompactionPercent    = 10
	tracesCompactionPercent  = 10
	metricsCompactionPercent = 3
)

func renderRollupConfig(plan memoryPlan) renderRollup {
	return renderRollup{CopyBufferBytes: plan.rollupCopyBuffer(), Concurrency: plan.rollupConcurrency()}
}

// Each rollup copies on about a core while the others wait for their
// merges, and holds what it reads (a copy buffer of traces or series, or a
// day's stream labels) beside the budgets it shares with the rest, so a
// writer runs one per three cores and per 4 GiB of its limit, up to
// maxRollupConcurrency, and renders only more than the servers' one.
const (
	coresPerRollup       = 3
	bytesPerRollup       = 4 << 30
	maxRollupConcurrency = 4
)

func (plan memoryPlan) rollupConcurrency() int64 {
	concurrency := min(plan.cores/coresPerRollup, plan.limit/bytesPerRollup, maxRollupConcurrency)
	return lo.Ternary(concurrency > 1, concurrency, 0)
}

func renderMetricsQuery(spec *telemetryv1alpha1.MetricsQuerySpec, plan memoryPlan) renderQuery {
	const maxQueryMemory = int64(1 << 30)
	if spec == nil {
		spec = &telemetryv1alpha1.MetricsQuerySpec{}
	}
	budget := int64Value(spec.MemoryBudgetBytes, plan.queryBudget())
	return renderQuery{
		MaxConcurrent:           int32Value(spec.MaxConcurrent, 32),
		QueueTimeoutSeconds:     int64Value(spec.QueueTimeoutSeconds, 30),
		MaxMemoryBytes:          int64Value(spec.MaxMemoryBytes, min(budget/2, maxQueryMemory)),
		MemoryBudgetBytes:       budget,
		MaxConcurrentShardReads: int32Value(spec.MaxConcurrentShardReads, 16),
	}
}

func mode(metrics *telemetryv1alpha1.Metrics) telemetryv1alpha1.MetricsMode {
	return lo.Ternary(metrics.Spec.Mode == "", telemetryv1alpha1.MetricsModeStandalone, metrics.Spec.Mode)
}

func httpPort(metrics *telemetryv1alpha1.Metrics) int32 {
	return lo.Ternary(metrics.Spec.Service.HTTPPort == 0, int32(8080), metrics.Spec.Service.HTTPPort)
}

func grpcPort(metrics *telemetryv1alpha1.Metrics) int32 {
	return lo.Ternary(metrics.Spec.Service.GRPCPort == 0, int32(9090), metrics.Spec.Service.GRPCPort)
}

func resourceName(base, suffix string) string {
	base, suffix = strings.Trim(strings.ToLower(base), "-"), strings.Trim(strings.ToLower(suffix), "-")
	if suffix == "" {
		if len(base) <= 63 {
			return base
		}
		return strings.TrimRight(base[:63], "-")
	}
	maxBase := 63 - len(suffix) - 1
	if len(base) > maxBase {
		base = strings.TrimRight(base[:maxBase], "-")
	}
	return base + "-" + suffix
}

func uniqueDataKey(data map[string][]byte, base string) string {
	key := resourceName(base, "")
	for i := 2; ; i++ {
		if _, found := data[key]; !found {
			return key
		}
		key = resourceName(base, fmt.Sprintf("%d", i))
	}
}

const (
	defaultMaxRequestBytes        = 33554432
	defaultMaxDecodedRequestBytes = 134217728
	// Half the Logs server's 16 MiB write budget, the most it freezes a
	// buffer at so ingest has room while a flush is written.
	logsBufferSizeThresholdBytes = 8388608
)

func int64Value(value *int64, fallback int64) int64 { return lo.FromPtrOr(value, fallback) }
func int32Value(value *int32, fallback int32) int32 { return lo.FromPtrOr(value, fallback) }
func boolValue(value *bool, fallback bool) bool     { return lo.FromPtrOr(value, fallback) }

type renderConfig struct {
	Mode                           string               `json:"mode"`
	Listeners                      renderListeners      `json:"listeners"`
	PathPrefix                     string               `json:"path_prefix,omitempty"`
	Storage                        renderStorage        `json:"storage"`
	RetentionSeconds               *int64               `json:"retention_seconds,omitempty"`
	ReaderCacheCapacity            int64                `json:"reader_cache_capacity"`
	ForwardIndexCacheCapacityBytes int64                `json:"forward_index_cache_capacity_bytes"`
	MatcherCacheCapacityBytes      int64                `json:"matcher_cache_capacity_bytes"`
	ResultCache                    renderResultCache    `json:"result_cache"`
	Query                          renderQuery          `json:"query"`
	Pushdown                       *renderPushdown      `json:"pushdown,omitempty"`
	CacheWarmer                    renderCacheWarmer    `json:"cache_warmer"`
	Write                          renderWrite          `json:"write"`
	Request                        renderMetricsRequest `json:"request"`
	Rollup                         renderRollup         `json:"rollup"`
	CompactionMemoryBytes          int64                `json:"compaction_memory_bytes"`
	WriteBudgetBytes               int64                `json:"write_budget_bytes,omitempty"`
	Sharding                       renderSharding       `json:"sharding"`
	Auth                           renderAuth           `json:"auth"`
	Namespaces                     []renderNamespace    `json:"namespaces"`
}
type renderResultCache struct {
	CapacityBytes int64 `json:"capacity_bytes"`
}
type renderQuery struct {
	MaxConcurrent           int32 `json:"max_concurrent"`
	QueueTimeoutSeconds     int64 `json:"queue_timeout_seconds"`
	MaxMemoryBytes          int64 `json:"max_memory_bytes"`
	MemoryBudgetBytes       int64 `json:"memory_budget_bytes"`
	MaxConcurrentShardReads int32 `json:"max_concurrent_shard_reads"`
}
type renderMetricsRequest struct {
	MaxRequestBytes        int64 `json:"max_request_bytes"`
	MaxDecodedRequestBytes int64 `json:"max_decoded_request_bytes"`
}
type renderLogsConfig struct {
	Mode                   string              `json:"mode"`
	Listeners              renderListeners     `json:"listeners"`
	PathPrefix             string              `json:"path_prefix,omitempty"`
	Storage                renderStorage       `json:"storage"`
	SegmentDurationSeconds int64               `json:"segment_duration_seconds"`
	RetentionSeconds       *int64              `json:"retention_seconds,omitempty"`
	Page                   renderLogsPage      `json:"page"`
	Write                  renderWrite         `json:"write"`
	Sharding               renderSharding      `json:"sharding"`
	Request                renderLogsRequest   `json:"request"`
	Elasticsearch          renderElasticsearch `json:"elasticsearch"`
	Rollup                 renderRollup        `json:"rollup"`
	ReaderCacheCapacity    int64               `json:"reader_cache_capacity"`
	FullTextIndex          bool                `json:"full_text_index,omitempty"`
	ResultCacheCapacity    int64               `json:"result_cache_capacity"`
	Memory                 renderLogsMemory    `json:"memory"`
	CacheWarmer            renderCacheWarmer   `json:"cache_warmer"`
	Auth                   renderAuth          `json:"auth"`
	Namespaces             []renderNamespace   `json:"namespaces"`
}
type renderLogsMemory struct {
	WriteBytes      int64 `json:"write_bytes,omitempty"`
	CompactionBytes int64 `json:"compaction_bytes"`
}
type renderTracesReadCache struct {
	MetadataBytes int64 `json:"metadata_bytes"`
	PostingsBytes int64 `json:"postings_bytes"`
	PagesBytes    int64 `json:"pages_bytes"`
	LocatorsBytes int64 `json:"locators_bytes"`
}
type renderRollup struct {
	CopyBufferBytes int64 `json:"copy_buffer_bytes"`
	Concurrency     int64 `json:"concurrency,omitempty"`
}
type renderElasticsearch struct {
	MessageFields []string `json:"message_fields"`
	TimeField     string   `json:"time_field"`
	StreamFields  []string `json:"stream_fields"`
}
type renderTracesConfig struct {
	Mode                   string                `json:"mode"`
	Listeners              renderListeners       `json:"listeners"`
	PathPrefix             string                `json:"path_prefix,omitempty"`
	Storage                renderStorage         `json:"storage"`
	SegmentDurationSeconds int64                 `json:"segment_duration_seconds"`
	RetentionSeconds       *int64                `json:"retention_seconds,omitempty"`
	Page                   renderTracesPage      `json:"page"`
	Write                  renderWrite           `json:"write"`
	Sharding               renderSharding        `json:"sharding"`
	Request                renderTracesRequest   `json:"request"`
	Rollup                 renderRollup          `json:"rollup"`
	ReadCache              renderTracesReadCache `json:"read_cache"`
	CompactionMemoryBytes  int64                 `json:"compaction_memory_bytes"`
	WriteBudgetBytes       int64                 `json:"write_budget_bytes,omitempty"`
	CacheWarmer            renderCacheWarmer     `json:"cache_warmer"`
	Auth                   renderAuth            `json:"auth"`
	Namespaces             []renderNamespace     `json:"namespaces"`
}
type renderPseudoFSConfig struct {
	Listener                string                   `json:"listener"`
	Filesystem              renderPseudoFSFilesystem `json:"filesystem"`
	MaxUnaryFileSizeBytes   int64                    `json:"max_unary_file_size_bytes"`
	MaxDecodingMessageBytes int64                    `json:"max_decoding_message_bytes"`
	MaxEncodingMessageBytes int64                    `json:"max_encoding_message_bytes"`
	Search                  renderPseudoFSSearch     `json:"search"`
}
type renderPseudoFSFilesystem struct {
	Storage              renderStorage       `json:"storage"`
	MetastoreWALPath     string              `json:"metastore_wal_path,omitempty"`
	Blobs                renderPseudoFSBlobs `json:"blobs"`
	InlineThresholdBytes int64               `json:"inline_threshold_bytes"`
	ChunkSizeBytes       int64               `json:"chunk_size_bytes"`
	MaxFileSizeBytes     int64               `json:"max_file_size_bytes"`
	MaxAppendGenerations int64               `json:"max_append_generations"`
}
type renderPseudoFSBlobs struct {
	LocalPath          string `json:"local_path"`
	CacheCapacityBytes int64  `json:"cache_capacity_bytes"`
	UploadConcurrency  int32  `json:"upload_concurrency"`
	GCGraceSeconds     int64  `json:"gc_grace_seconds"`
}
type renderPseudoFSSearch struct {
	DefaultTreeDepth         *int64 `json:"default_tree_depth,omitempty"`
	MaxTreeDepth             *int64 `json:"max_tree_depth,omitempty"`
	DefaultTreeResults       *int64 `json:"default_tree_results,omitempty"`
	MaxTreeResults           *int64 `json:"max_tree_results,omitempty"`
	DefaultGlobResults       int64  `json:"default_glob_results"`
	MaxGlobResults           int64  `json:"max_glob_results"`
	DefaultGrepMatches       int64  `json:"default_grep_matches"`
	MaxGrepMatches           int64  `json:"max_grep_matches"`
	MaxGrepContextLines      int64  `json:"max_grep_context_lines"`
	DefaultGrepFileSizeBytes int64  `json:"default_grep_file_size_bytes"`
	MaxGrepFileSizeBytes     int64  `json:"max_grep_file_size_bytes"`
	GrepConcurrency          int32  `json:"grep_concurrency"`
	MaxScannedEntries        int64  `json:"max_scanned_entries"`
	MaxGrepSeconds           int32  `json:"max_grep_seconds"`
}
type renderTracesPage struct {
	TargetSizeBytes int64 `json:"target_size_bytes"`
	MaxSizeBytes    int64 `json:"max_size_bytes"`
	MaxTraces       int64 `json:"max_traces"`
}
type renderTracesRequest struct {
	MaxRequestBytes        int64 `json:"max_request_bytes"`
	MaxDecodedRequestBytes int64 `json:"max_decoded_request_bytes"`
	RequestConcurrency     int32 `json:"request_concurrency"`
	QueryConcurrency       int32 `json:"query_concurrency"`
	MaxCandidates          int64 `json:"max_candidates"`
	MaxSpansPerTrace       int64 `json:"max_spans_per_trace"`
	MaxQueryLimit          int64 `json:"max_query_limit"`
}
type renderLogsPage struct {
	TargetSizeBytes int64 `json:"target_size_bytes"`
	MaxRows         int64 `json:"max_rows"`
	RowsPerBlock    int64 `json:"rows_per_block"`
}
type renderLogsRequest struct {
	MaxRequestBytes             int64 `json:"max_request_bytes"`
	MaxDecodedRequestBytes      int64 `json:"max_decoded_request_bytes"`
	MaxQueryEntries             int64 `json:"max_query_entries"`
	MaxQueryPages               int64 `json:"max_query_pages"`
	MaxStructuredMetadataFields int64 `json:"max_structured_metadata_fields"`
	QueryConcurrency            int32 `json:"query_concurrency"`
	MaxInFlightQueryBytes       int64 `json:"max_in_flight_query_bytes"`
	MaxInFlightBodyBytes        int64 `json:"max_in_flight_body_bytes"`
}
type renderCacheWarmer struct {
	Enabled                 bool                        `json:"enabled"`
	WarmRangeSeconds        *int64                      `json:"warm_range_seconds,omitempty"`
	PayloadWarmRangeSeconds *int64                      `json:"payload_warm_range_seconds,omitempty"`
	TimeoutSeconds          int64                       `json:"timeout_seconds"`
	Concurrency             int32                       `json:"concurrency"`
	IncludePayloads         bool                        `json:"include_payloads"`
	BlockReadiness          *bool                       `json:"block_readiness,omitempty"`
	MetadataBudgetPercent   *int32                      `json:"metadata_budget_percent,omitempty"`
	PayloadBudgetPercent    *int32                      `json:"payload_budget_percent,omitempty"`
	Continuous              renderContinuousCacheWarmer `json:"continuous"`
}
type renderContinuousCacheWarmer struct {
	Enabled                 bool   `json:"enabled"`
	IntervalSeconds         int64  `json:"interval_seconds"`
	WarmRangeSeconds        *int64 `json:"warm_range_seconds,omitempty"`
	PayloadWarmRangeSeconds *int64 `json:"payload_warm_range_seconds,omitempty"`
	IncludePayloads         bool   `json:"include_payloads"`
}
type renderListeners struct {
	HTTP       string `json:"http"`
	GRPC       string `json:"grpc"`
	OTLPGRPC   string `json:"otlp_grpc,omitempty"`
	JaegerGRPC string `json:"jaeger_grpc,omitempty"`
}
type renderStorage struct {
	Type         string            `json:"type"`
	Path         string            `json:"path"`
	ObjectStore  renderObjectStore `json:"object_store"`
	SettingsPath string            `json:"settings_path,omitempty"`
	// L0FlushParallelism sizes a writer's SlateDB L0 uploads, unflushed
	// bytes and L0 limit together; zero leaves the servers' defaults.
	L0FlushParallelism int64        `json:"l0_flush_parallelism,omitempty"`
	BlockCache         *renderCache `json:"block_cache,omitempty"`
	MetaCache          *renderCache `json:"meta_cache,omitempty"`
	Disk               *renderDisk  `json:"disk,omitempty"`
}
type renderDisk struct {
	ThroughputBytesPerSecond *int64 `json:"throughput_bytes_per_second,omitempty"`
	IOPS                     *int64 `json:"iops,omitempty"`
}
type renderObjectStore struct {
	Type               string `json:"type"`
	Path               string `json:"path,omitempty"`
	Region             string `json:"region,omitempty"`
	Bucket             string `json:"bucket,omitempty"`
	Endpoint           string `json:"endpoint,omitempty"`
	AllowHTTP          bool   `json:"allow_http,omitempty"`
	VirtualHostedStyle bool   `json:"virtual_hosted_style,omitempty"`
	Account            string `json:"account,omitempty"`
	Container          string `json:"container,omitempty"`
	BaseURL            string `json:"base_url,omitempty"`
}
type renderCache struct {
	Type                     string `json:"type"`
	MemoryCapacity           *int64 `json:"memory_capacity,omitempty"`
	DiskCapacity             *int64 `json:"disk_capacity,omitempty"`
	DiskPath                 string `json:"disk_path,omitempty"`
	Capacity                 *int64 `json:"capacity,omitempty"`
	Shards                   *int32 `json:"shards,omitempty"`
	WritePolicy              string `json:"write_policy,omitempty"`
	Flushers                 *int32 `json:"flushers,omitempty"`
	BufferPoolSize           *int64 `json:"buffer_pool_size,omitempty"`
	SubmitQueueSizeThreshold *int64 `json:"submit_queue_size_threshold,omitempty"`
}
type renderWrite struct {
	Durability                      string `json:"durability"`
	FlushIntervalSeconds            int64  `json:"flush_interval_seconds"`
	BufferQueueCapacity             int32  `json:"buffer_queue_capacity"`
	BufferFlushIntervalMilliseconds int64  `json:"buffer_flush_interval_milliseconds"`
	BufferSizeThresholdBytes        int64  `json:"buffer_size_threshold_bytes"`
	RemoteConcurrency               int32  `json:"remote_concurrency"`
	RemoteRetries                   int32  `json:"remote_retries"`
}
type renderReadGroups struct {
	Endpoint              string       `json:"endpoint"`
	HedgeAfterMs          int64        `json:"hedge_after_ms"`
	RequestTimeoutSeconds int64        `json:"request_timeout_seconds"`
	Split                 *renderSplit `json:"split,omitempty"`
}
type renderSplit struct {
	Enabled          bool                   `json:"enabled"`
	MaxFragments     int32                  `json:"max_fragments"`
	MaxLocalInflight int32                  `json:"max_local_inflight"`
	MinFragmentCost  *renderMinFragmentCost `json:"min_fragment_cost,omitempty"`
}

// renderMinFragmentCost carries one value for every product; a server reads
// only its own, since each product's CRD sets its own cost.
type renderMinFragmentCost struct {
	Metrics int64 `json:"metrics"`
	Logs    int64 `json:"logs"`
	Traces  int64 `json:"traces"`
}
type renderPushdown struct {
	Enabled bool `json:"enabled"`
}
type renderSharding struct {
	Shards               *int32            `json:"shards,omitempty"`
	ReadGroups           *renderReadGroups `json:"read_groups,omitempty"`
	IOConcurrencyLimit   int32             `json:"io_concurrency_limit"`
	Backend              string            `json:"backend"`
	Database             string            `json:"database,omitempty"`
	Namespace            string            `json:"namespace,omitempty"`
	StatefulSet          string            `json:"stateful_set,omitempty"`
	HeadlessService      string            `json:"headless_service,omitempty"`
	OwnerPort            int32             `json:"owner_port,omitempty"`
	ShardMap             string            `json:"shard_map,omitempty"`
	CoordinatorLease     string            `json:"coordinator_lease,omitempty"`
	ShardLeasePrefix     string            `json:"shard_lease_prefix,omitempty"`
	LeaseDurationSeconds int64             `json:"lease_duration_seconds,omitempty"`
	RenewIntervalSeconds int64             `json:"renew_interval_seconds,omitempty"`
}
type renderFileSecret struct {
	Source string `json:"source"`
	Path   string `json:"path"`
}
type renderJWKS struct {
	Source string `json:"source"`
	Path   string `json:"path,omitempty"`
	URL    string `json:"url,omitempty"`
}
type renderJWT struct {
	JWKS                   renderJWKS `json:"jwks"`
	Issuer                 string     `json:"issuer,omitempty"`
	Audience               string     `json:"audience,omitempty"`
	RefreshIntervalSeconds int64      `json:"refresh_interval_seconds"`
	RequestTimeoutSeconds  int64      `json:"request_timeout_seconds"`
}
type renderCredential struct {
	Type     string           `json:"type"`
	Username string           `json:"username"`
	Password renderFileSecret `json:"password"`
}
type renderAccess struct {
	Read  []renderCredential `json:"read"`
	Write []renderCredential `json:"write"`
}
type renderAuth struct {
	Unauthenticated bool              `json:"unauthenticated"`
	JWT             *renderJWT        `json:"jwt,omitempty"`
	Global          renderAccess      `json:"global"`
	Internal        *renderFileSecret `json:"internal,omitempty"`
}
type renderNamespace struct {
	Name                   string                                       `json:"name"`
	Auth                   renderAccess                                 `json:"auth"`
	UsageReportingEndpoint string                                       `json:"usage_reporting_endpoint,omitempty"`
	Schema                 map[string]telemetryv1alpha1.AttributeSchema `json:"schema,omitempty"`
}

// renderNamespaces merges NamespaceAuthentication-derived access with the
// datastore's configured namespace names. Conflicting usage reporting
// endpoints resolve to the lexicographically smallest so output is stable.
func renderNamespaces(data map[string][]byte, access []NamespaceAccess, configured []string, secretsPath string) []renderNamespace {
	namespaceAccess := map[string]renderAccess{}
	endpoints := map[string]string{}
	for _, namespace := range access {
		prefix := lo.CoalesceOrEmpty(namespace.KeyPrefix, namespace.Name)
		rendered := renderResolvedAccess(data, "namespace-"+prefix, namespace.Access, secretsPath)
		current := lo.ValueOr(namespaceAccess, namespace.Name, emptyAccess())
		current.Read = append(current.Read, rendered.Read...)
		current.Write = append(current.Write, rendered.Write...)
		namespaceAccess[namespace.Name] = current
		if endpoint := namespace.UsageReportingEndpoint; endpoint != "" {
			if existing, found := endpoints[namespace.Name]; !found || endpoint < existing {
				endpoints[namespace.Name] = endpoint
			}
		}
	}
	names := lo.Uniq(configured)
	if len(names) == 0 {
		names = []string{defaultNamespace}
	}
	names = lo.Uniq(append(names, lo.Keys(namespaceAccess)...))
	sort.Strings(names)
	return lo.Map(names, func(name string, _ int) renderNamespace {
		return renderNamespace{Name: name, Auth: lo.ValueOr(namespaceAccess, name, emptyAccess()), UsageReportingEndpoint: endpoints[name]}
	})
}
