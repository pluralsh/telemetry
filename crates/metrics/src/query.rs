use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::{self, StreamExt, TryStreamExt};
use roaring::RoaringBitmap;
use tokio::sync::{Semaphore, SemaphorePermit};

use crate::index::{ForwardIndexLookup, InvertedIndexLookup, SeriesSpec};
use crate::model::{Label, Labels, QueryOptions, SeriesData};
use crate::model::{SeriesId, TimeBucket};
use crate::util::Result;

/// In-flight per-series reads for the default `samples_many`.
pub(crate) const SAMPLES_MANY_CONCURRENCY: usize = 8;

/// In-flight per-series reads for the default `forward_index_many`.
pub(crate) const FORWARD_INDEX_MANY_CONCURRENCY: usize = 64;

/// A selector's fully resolved series within one bucket. Cross-query readers
/// cache this by bucket generation so repeated range queries can skip both
/// postings and forward-index work while retaining bucket-local series IDs.
#[derive(Debug)]
pub(crate) struct CachedSeriesResolution {
    pub(crate) series_ids: Arc<[SeriesId]>,
    pub(crate) labels: Arc<[Labels]>,
    /// Set by projected resolutions, whose `labels` are only the projected
    /// labels and so no longer identify their series.
    pub(crate) fingerprints: Option<Arc<[u128]>>,
}

/// Trait for read-only queries within a single time bucket.
/// This is the bucket-scoped interface that works with bucket-local series IDs.
#[async_trait]
pub(crate) trait BucketQueryReader: Send + Sync {
    /// Get a view into forward index data for the specified series IDs.
    /// This avoids cloning from head/frozen tiers - only storage data is loaded.
    async fn forward_index(
        &self,
        series_ids: &[SeriesId],
    ) -> Result<Box<dyn ForwardIndexLookup + Send + Sync + 'static>>;

    /// Get a view into all forward index data.
    /// Used when no match[] filter is provided to retrieve all series.
    async fn all_forward_index(
        &self,
    ) -> Result<Box<dyn ForwardIndexLookup + Send + Sync + 'static>>;

    /// Get a view into inverted index data for the specified terms.
    /// This avoids cloning bitmaps upfront - only storage data is pre-loaded.
    async fn inverted_index(
        &self,
        terms: &[Label],
    ) -> Result<Box<dyn InvertedIndexLookup + Send + Sync + 'static>>;

    /// Get a view into all inverted index data.
    /// Used for labels/label_values queries to access all attribute keys.
    async fn all_inverted_index(
        &self,
    ) -> Result<Box<dyn InvertedIndexLookup + Send + Sync + 'static>>;

    /// Get all unique values for a specific label name.
    /// This is more efficient than loading all inverted index data when
    /// only values for a single label are needed.
    async fn label_values(&self, label_name: &str) -> Result<Vec<String>>;

    /// Get float and histogram samples for a series within `(start_ms, end_ms]`,
    /// merged from all layers, sorted by timestamp with duplicates removed.
    async fn samples(
        &self,
        series_id: SeriesId,
        metric_name: &str,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<SeriesData>;

    /// [`Self::samples`] for several series of one metric, returned in
    /// `series_ids` order.
    async fn samples_many(
        &self,
        metric_name: &str,
        series_ids: &[SeriesId],
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Vec<SeriesData>> {
        // Futures are built up front so the stream type carries no closure;
        // a borrowing closure trips async_trait's `Send` inference.
        let fetches: Vec<_> = series_ids
            .iter()
            .map(|&series_id| self.samples(series_id, metric_name, start_ms, end_ms))
            .collect();
        stream::iter(fetches)
            .buffered(SAMPLES_MANY_CONCURRENCY)
            .try_collect()
            .await
    }

    /// Fetch a single forward-index entry by series id. Returns `None` if
    /// the series isn't present in the bucket. Intended for callers that
    /// want to own fan-out concurrency themselves (see
    /// `crate::promql::source_adapter`).
    async fn forward_index_one(&self, series_id: SeriesId) -> Result<Option<SeriesSpec>>;

    /// [`Self::forward_index_one`] for several series, returned in
    /// `series_ids` order.
    async fn forward_index_many(&self, series_ids: &[SeriesId]) -> Result<Vec<Option<SeriesSpec>>> {
        let fetches: Vec<_> = series_ids
            .iter()
            .map(|&series_id| self.forward_index_one(series_id))
            .collect();
        stream::iter(fetches)
            .buffered(FORWARD_INDEX_MANY_CONCURRENCY)
            .try_collect()
            .await
    }

    /// Each series' [`Labels::series_fingerprint`] as stored with it, in
    /// `series_ids` order; `None` for a series stored without one. `Ok(None)`
    /// when the reader cannot read fingerprints at all.
    async fn series_fingerprints(
        &self,
        _series_ids: &[SeriesId],
    ) -> Result<Option<Vec<Option<u128>>>> {
        Ok(None)
    }

    /// Fetch a single inverted-index posting by term. Returns `None` if
    /// the term isn't present in the bucket. See [`Self::forward_index_one`].
    async fn inverted_index_term(&self, term: &Label) -> Result<Option<RoaringBitmap>>;

    /// Every value of `label_name` in the bucket with its non-empty
    /// postings, in no particular order. Backs regex and empty-string
    /// matchers, which must consider all of a label's values.
    async fn label_postings(&self, label_name: &str) -> Result<Vec<(String, RoaringBitmap)>> {
        let values = self.label_values(label_name).await?;
        let terms: Vec<Label> = values
            .into_iter()
            .map(|value| Label::new(label_name, value))
            .collect();
        let fetches: Vec<_> = terms
            .iter()
            .map(|term| self.inverted_index_term(term))
            .collect();
        let postings: Vec<_> = stream::iter(fetches)
            .buffered(FORWARD_INDEX_MANY_CONCURRENCY)
            .try_collect()
            .await?;
        Ok(terms
            .into_iter()
            .zip(postings)
            .filter_map(|(term, postings)| {
                postings.filter(|p| !p.is_empty()).map(|p| (term.value, p))
            })
            .collect())
    }

    /// The series of a whole selector cached under `key` (see
    /// [`crate::postings_cache::selector_key`]), valid for this reader's view.
    async fn cached_selector(&self, _key: &Arc<str>) -> Option<Arc<RoaringBitmap>> {
        None
    }

    /// Offers a selector's series computed from this reader's view for reuse
    /// by later queries.
    async fn cache_selector(&self, _key: &Arc<str>, _postings: &RoaringBitmap) {}

    /// The sorted labels of this bucket's series matching the selector set
    /// `key`, as an earlier query over the same bucket data found them.
    async fn cached_series_set(&self, _key: &Arc<str>) -> Option<Arc<[Labels]>> {
        None
    }

    /// Offers a selector set's series from this reader's view for reuse by
    /// later queries.
    async fn cache_series_set(&self, _key: &Arc<str>, _series: Arc<[Labels]>) {}

    /// A selector's bucket-local IDs and labels from this reader's generation.
    async fn cached_selector_resolution(
        &self,
        _key: &Arc<str>,
    ) -> Option<Arc<CachedSeriesResolution>> {
        None
    }

    /// Offers a selector resolution for reuse by later queries.
    async fn cache_selector_resolution(
        &self,
        _key: &Arc<str>,
        _resolution: Arc<CachedSeriesResolution>,
    ) {
    }
}

/// Trait for read-only queries that may span multiple time buckets.
/// This is the high-level interface that properly handles bucket-scoped series IDs.
#[async_trait]
pub(crate) trait QueryReader: Send + Sync {
    /// Get available time buckets that this reader contains.
    async fn list_buckets(&self) -> Result<Vec<TimeBucket>>;

    /// Get a view into forward index data for the specified series IDs within a specific bucket.
    async fn forward_index(
        &self,
        bucket: &TimeBucket,
        series_ids: &[SeriesId],
    ) -> Result<Box<dyn ForwardIndexLookup + Send + Sync + 'static>>;

    /// Get a view into inverted index data for the specified terms within a specific bucket.
    async fn inverted_index(
        &self,
        bucket: &TimeBucket,
        terms: &[Label],
    ) -> Result<Box<dyn InvertedIndexLookup + Send + Sync + 'static>>;

    /// Get a view into inverted index data for the specified bucket
    async fn all_inverted_index(
        &self,
        bucket: &TimeBucket,
    ) -> Result<Box<dyn InvertedIndexLookup + Send + Sync + 'static>>;

    /// Get all unique values for a specific label name within a specific bucket.
    async fn label_values(&self, bucket: &TimeBucket, label_name: &str) -> Result<Vec<String>>;

    /// Get float and histogram samples for a series within `(start_ms, end_ms]`
    /// from a specific bucket.
    async fn samples(
        &self,
        bucket: &TimeBucket,
        series_id: SeriesId,
        metric_name: &str,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<SeriesData>;

    /// [`Self::samples`] for several series of one metric in `bucket`,
    /// returned in `series_ids` order. See [`BucketQueryReader::samples_many`].
    async fn samples_many(
        &self,
        bucket: &TimeBucket,
        metric_name: &str,
        series_ids: &[SeriesId],
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Vec<SeriesData>> {
        let fetches: Vec<_> = series_ids
            .iter()
            .map(|&series_id| self.samples(bucket, series_id, metric_name, start_ms, end_ms))
            .collect();
        stream::iter(fetches)
            .buffered(SAMPLES_MANY_CONCURRENCY)
            .try_collect()
            .await
    }

    /// Fetch a single forward-index entry within `bucket`. See
    /// [`BucketQueryReader::forward_index_one`].
    async fn forward_index_one(
        &self,
        bucket: &TimeBucket,
        series_id: SeriesId,
    ) -> Result<Option<SeriesSpec>>;

    /// Forward-index entries within `bucket`, returned in `series_ids`
    /// order. See [`BucketQueryReader::forward_index_many`].
    async fn forward_index_many(
        &self,
        bucket: &TimeBucket,
        series_ids: &[SeriesId],
    ) -> Result<Vec<Option<SeriesSpec>>> {
        let fetches: Vec<_> = series_ids
            .iter()
            .map(|&series_id| self.forward_index_one(bucket, series_id))
            .collect();
        stream::iter(fetches)
            .buffered(FORWARD_INDEX_MANY_CONCURRENCY)
            .try_collect()
            .await
    }

    /// Series fingerprints within `bucket`. See
    /// [`BucketQueryReader::series_fingerprints`].
    async fn series_fingerprints(
        &self,
        _bucket: &TimeBucket,
        _series_ids: &[SeriesId],
    ) -> Result<Option<Vec<Option<u128>>>> {
        Ok(None)
    }

    /// Fetch a single inverted-index posting within `bucket`. See
    /// [`BucketQueryReader::inverted_index_term`].
    async fn inverted_index_term(
        &self,
        bucket: &TimeBucket,
        term: &Label,
    ) -> Result<Option<RoaringBitmap>>;

    /// Every value of `label_name` in `bucket` with its postings. See
    /// [`BucketQueryReader::label_postings`].
    async fn label_postings(
        &self,
        bucket: &TimeBucket,
        label_name: &str,
    ) -> Result<Vec<(String, RoaringBitmap)>> {
        let values = self.label_values(bucket, label_name).await?;
        let terms: Vec<Label> = values
            .into_iter()
            .map(|value| Label::new(label_name, value))
            .collect();
        let fetches: Vec<_> = terms
            .iter()
            .map(|term| self.inverted_index_term(bucket, term))
            .collect();
        let postings: Vec<_> = stream::iter(fetches)
            .buffered(FORWARD_INDEX_MANY_CONCURRENCY)
            .try_collect()
            .await?;
        Ok(terms
            .into_iter()
            .zip(postings)
            .filter_map(|(term, postings)| {
                postings.filter(|p| !p.is_empty()).map(|p| (term.value, p))
            })
            .collect())
    }

    /// See [`BucketQueryReader::cached_selector`].
    async fn cached_selector(
        &self,
        _bucket: &TimeBucket,
        _key: &Arc<str>,
    ) -> Option<Arc<RoaringBitmap>> {
        None
    }

    /// See [`BucketQueryReader::cache_selector`].
    async fn cache_selector(
        &self,
        _bucket: &TimeBucket,
        _key: &Arc<str>,
        _postings: &RoaringBitmap,
    ) {
    }

    /// See [`BucketQueryReader::cached_series_set`].
    async fn cached_series_set(
        &self,
        _bucket: &TimeBucket,
        _key: &Arc<str>,
    ) -> Option<Arc<[Labels]>> {
        None
    }

    /// See [`BucketQueryReader::cache_series_set`].
    async fn cache_series_set(
        &self,
        _bucket: &TimeBucket,
        _key: &Arc<str>,
        _series: Arc<[Labels]>,
    ) {
    }

    /// See [`BucketQueryReader::cached_selector_resolution`].
    async fn cached_selector_resolution(
        &self,
        _bucket: &TimeBucket,
        _key: &Arc<str>,
    ) -> Option<Arc<CachedSeriesResolution>> {
        None
    }

    /// See [`BucketQueryReader::cache_selector_resolution`].
    async fn cache_selector_resolution(
        &self,
        _bucket: &TimeBucket,
        _key: &Arc<str>,
        _resolution: Arc<CachedSeriesResolution>,
    ) {
    }
}

/// Per-query caps from [`QueryOptions`] on reads that reach storage. The
/// query-scoped index cache sits above the reader, so cache hits are free.
#[derive(Clone)]
pub(crate) struct QueryLimits {
    metadata: Arc<Semaphore>,
    samples: Arc<Semaphore>,
}

impl QueryLimits {
    pub(crate) fn new(options: &QueryOptions) -> Self {
        Self {
            metadata: Arc::new(Semaphore::new(options.metadata_concurrency.max(1))),
            samples: Arc::new(Semaphore::new(options.sample_concurrency.max(1))),
        }
    }
}

async fn acquire(permits: &Semaphore) -> SemaphorePermit<'_> {
    permits
        .acquire()
        .await
        .expect("query limit semaphores are never closed")
}

/// Applies [`QueryLimits`] to every call on the wrapped reader.
pub(crate) struct LimitedQueryReader<R> {
    inner: R,
    limits: QueryLimits,
}

impl<R> LimitedQueryReader<R> {
    pub(crate) fn new(inner: R, limits: QueryLimits) -> Self {
        Self { inner, limits }
    }
}

#[async_trait]
impl<R: QueryReader> QueryReader for LimitedQueryReader<R> {
    async fn list_buckets(&self) -> Result<Vec<TimeBucket>> {
        let _permit = acquire(&self.limits.metadata).await;
        self.inner.list_buckets().await
    }

    async fn forward_index(
        &self,
        bucket: &TimeBucket,
        series_ids: &[SeriesId],
    ) -> Result<Box<dyn ForwardIndexLookup + Send + Sync + 'static>> {
        let _permit = acquire(&self.limits.metadata).await;
        self.inner.forward_index(bucket, series_ids).await
    }

    async fn inverted_index(
        &self,
        bucket: &TimeBucket,
        terms: &[Label],
    ) -> Result<Box<dyn InvertedIndexLookup + Send + Sync + 'static>> {
        let _permit = acquire(&self.limits.metadata).await;
        self.inner.inverted_index(bucket, terms).await
    }

    async fn all_inverted_index(
        &self,
        bucket: &TimeBucket,
    ) -> Result<Box<dyn InvertedIndexLookup + Send + Sync + 'static>> {
        let _permit = acquire(&self.limits.metadata).await;
        self.inner.all_inverted_index(bucket).await
    }

    async fn label_values(&self, bucket: &TimeBucket, label_name: &str) -> Result<Vec<String>> {
        let _permit = acquire(&self.limits.metadata).await;
        self.inner.label_values(bucket, label_name).await
    }

    async fn samples(
        &self,
        bucket: &TimeBucket,
        series_id: SeriesId,
        metric_name: &str,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<SeriesData> {
        let _permit = acquire(&self.limits.samples).await;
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
    ) -> Result<Vec<SeriesData>> {
        let _permit = acquire(&self.limits.samples).await;
        self.inner
            .samples_many(bucket, metric_name, series_ids, start_ms, end_ms)
            .await
    }

    async fn forward_index_one(
        &self,
        bucket: &TimeBucket,
        series_id: SeriesId,
    ) -> Result<Option<SeriesSpec>> {
        let _permit = acquire(&self.limits.metadata).await;
        self.inner.forward_index_one(bucket, series_id).await
    }

    async fn forward_index_many(
        &self,
        bucket: &TimeBucket,
        series_ids: &[SeriesId],
    ) -> Result<Vec<Option<SeriesSpec>>> {
        let _permit = acquire(&self.limits.metadata).await;
        self.inner.forward_index_many(bucket, series_ids).await
    }

    async fn series_fingerprints(
        &self,
        bucket: &TimeBucket,
        series_ids: &[SeriesId],
    ) -> Result<Option<Vec<Option<u128>>>> {
        let _permit = acquire(&self.limits.metadata).await;
        self.inner.series_fingerprints(bucket, series_ids).await
    }

    async fn inverted_index_term(
        &self,
        bucket: &TimeBucket,
        term: &Label,
    ) -> Result<Option<RoaringBitmap>> {
        let _permit = acquire(&self.limits.metadata).await;
        self.inner.inverted_index_term(bucket, term).await
    }

    async fn label_postings(
        &self,
        bucket: &TimeBucket,
        label_name: &str,
    ) -> Result<Vec<(String, RoaringBitmap)>> {
        let _permit = acquire(&self.limits.metadata).await;
        self.inner.label_postings(bucket, label_name).await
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

#[cfg(any(test, feature = "bench-internals"))]
pub(crate) mod test_utils {
    use super::*;
    use crate::index::{ForwardIndex, InvertedIndex, SeriesSpec};
    use crate::model::{HistogramSample, MetricType, Sample, TimeBucket};
    use std::collections::HashMap;

    /// Type alias for bucket data to reduce complexity
    type BucketData =
        HashMap<TimeBucket, (ForwardIndex, InvertedIndex, HashMap<SeriesId, SeriesData>)>;

    /// A mock QueryReader for testing that holds data in memory.
    /// Supports both single and multi-bucket scenarios.
    /// Use `MockQueryReaderBuilder` to construct instances.
    pub(crate) struct MockQueryReader {
        /// Map from bucket to its data
        bucket_data: BucketData,
        /// Buckets read as if written before series fingerprints were stored.
        without_fingerprints: std::collections::HashSet<TimeBucket>,
        /// Series sample reads started.
        sample_reads: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }

    impl MockQueryReader {
        /// Serve `bucket` as if an older writer wrote it, with no stored
        /// series fingerprints.
        pub(crate) fn without_fingerprints(mut self, bucket: TimeBucket) -> Self {
            self.without_fingerprints.insert(bucket);
            self
        }

        /// Counts series sample reads started from now on.
        pub(crate) fn sample_reads(&self) -> std::sync::Arc<std::sync::atomic::AtomicUsize> {
            std::sync::Arc::clone(&self.sample_reads)
        }
    }

    #[async_trait]
    impl QueryReader for MockQueryReader {
        async fn list_buckets(&self) -> Result<Vec<TimeBucket>> {
            Ok(self.bucket_data.keys().cloned().collect())
        }

        async fn series_fingerprints(
            &self,
            bucket: &TimeBucket,
            series_ids: &[SeriesId],
        ) -> Result<Option<Vec<Option<u128>>>> {
            let Some((fwd, _, _)) = self.bucket_data.get(bucket) else {
                return Ok(None);
            };
            let stored = !self.without_fingerprints.contains(bucket);
            Ok(Some(
                series_ids
                    .iter()
                    .map(|id| {
                        fwd.get_spec(id)
                            .filter(|_| stored)
                            .map(|spec| spec.labels.series_fingerprint())
                    })
                    .collect(),
            ))
        }

        async fn forward_index(
            &self,
            bucket: &TimeBucket,
            _series_ids: &[SeriesId],
        ) -> Result<Box<dyn ForwardIndexLookup + Send + Sync + 'static>> {
            if let Some((forward_index, _, _)) = self.bucket_data.get(bucket) {
                Ok(Box::new(forward_index.clone()))
            } else {
                Err(crate::error::Error::InvalidInput(format!(
                    "MockQueryReader does not have bucket {:?}",
                    bucket
                )))
            }
        }

        async fn inverted_index(
            &self,
            bucket: &TimeBucket,
            _terms: &[Label],
        ) -> Result<Box<dyn InvertedIndexLookup + Send + Sync + 'static>> {
            if let Some((_, inverted_index, _)) = self.bucket_data.get(bucket) {
                Ok(Box::new(inverted_index.clone()))
            } else {
                Err(crate::error::Error::InvalidInput(format!(
                    "MockQueryReader does not have bucket {:?}",
                    bucket
                )))
            }
        }

        async fn all_inverted_index(
            &self,
            bucket: &TimeBucket,
        ) -> Result<Box<dyn InvertedIndexLookup + Send + Sync + 'static>> {
            if let Some((_, inverted_index, _)) = self.bucket_data.get(bucket) {
                Ok(Box::new(inverted_index.clone()))
            } else {
                Err(crate::error::Error::InvalidInput(format!(
                    "MockQueryReader does not have bucket {:?}",
                    bucket
                )))
            }
        }

        async fn label_values(&self, bucket: &TimeBucket, label_name: &str) -> Result<Vec<String>> {
            if let Some((_, inverted_index, _)) = self.bucket_data.get(bucket) {
                let values: Vec<String> = inverted_index
                    .postings
                    .iter()
                    .filter(|entry| entry.key().name == label_name)
                    .map(|entry| entry.key().value.clone())
                    .collect();
                Ok(values)
            } else {
                Err(crate::error::Error::InvalidInput(format!(
                    "MockQueryReader does not have bucket {:?}",
                    bucket
                )))
            }
        }

        async fn samples(
            &self,
            bucket: &TimeBucket,
            series_id: SeriesId,
            _metric_name: &str,
            start_ms: i64,
            end_ms: i64,
        ) -> Result<SeriesData> {
            self.sample_reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            // As a storage read would, so concurrent reads overlap.
            tokio::task::yield_now().await;
            if let Some((_, _, samples_map)) = self.bucket_data.get(bucket) {
                let mut data = samples_map.get(&series_id).cloned().unwrap_or_default();
                data.retain_range(start_ms, end_ms);
                Ok(data)
            } else {
                Err(crate::error::Error::InvalidInput(format!(
                    "MockQueryReader does not have bucket {:?}",
                    bucket
                )))
            }
        }

        async fn forward_index_one(
            &self,
            bucket: &TimeBucket,
            series_id: SeriesId,
        ) -> Result<Option<SeriesSpec>> {
            match self.bucket_data.get(bucket) {
                Some((fwd, _, _)) => Ok(fwd.get_spec(&series_id)),
                None => Ok(None),
            }
        }

        async fn inverted_index_term(
            &self,
            bucket: &TimeBucket,
            term: &Label,
        ) -> Result<Option<RoaringBitmap>> {
            match self.bucket_data.get(bucket) {
                Some((_, inv, _)) => Ok(inv.postings.get(term).map(|entry| entry.value().clone())),
                None => Ok(None),
            }
        }
    }

    /// Builder for creating MockQueryReader instances from test data.
    /// Convenience wrapper for single-bucket scenarios.
    pub(crate) struct MockQueryReaderBuilder {
        inner: MockMultiBucketQueryReaderBuilder,
        bucket: TimeBucket,
    }

    impl MockQueryReaderBuilder {
        pub(crate) fn new(bucket: TimeBucket) -> Self {
            Self {
                inner: MockMultiBucketQueryReaderBuilder::new(),
                bucket,
            }
        }

        /// Add a sample with labels. If a series with the same labels already exists,
        /// the sample is added to that series. Otherwise, a new series is created.
        pub(crate) fn add_sample(
            &mut self,
            labels: Vec<Label>,
            metric_type: MetricType,
            sample: Sample,
        ) -> &mut Self {
            self.inner
                .add_sample(self.bucket, labels, metric_type, sample);
            self
        }

        /// Like [`Self::add_sample`] for a native histogram sample.
        pub(crate) fn add_histogram(
            &mut self,
            labels: Vec<Label>,
            metric_type: MetricType,
            sample: HistogramSample,
        ) -> &mut Self {
            self.inner
                .add_histogram(self.bucket, labels, metric_type, sample);
            self
        }

        pub(crate) fn build(self) -> MockQueryReader {
            self.inner.build()
        }
    }

    /// Builder for creating MockQueryReader instances from test data.
    /// Supports multi-bucket scenarios.
    pub(crate) struct MockMultiBucketQueryReaderBuilder {
        bucket_data: BucketData,
        /// Global series ID counter to ensure unique IDs across all buckets
        next_global_series_id: SeriesId,
        /// Maps label fingerprint to series ID for global deduplication
        global_fingerprint_to_id: HashMap<Vec<Label>, SeriesId>,
    }

    impl MockMultiBucketQueryReaderBuilder {
        pub(crate) fn new() -> Self {
            Self {
                bucket_data: HashMap::new(),
                next_global_series_id: 0,
                global_fingerprint_to_id: HashMap::new(),
            }
        }

        /// Add a sample with labels to a specific bucket. If a series with the same labels already exists globally,
        /// the existing series ID is reused. Otherwise, a new series is created with a global ID.
        pub(crate) fn add_sample(
            &mut self,
            bucket: TimeBucket,
            labels: Vec<Label>,
            metric_type: MetricType,
            sample: Sample,
        ) -> &mut Self {
            self.series_data(bucket, labels, metric_type).push(sample);
            self
        }

        /// Like [`Self::add_sample`] for a native histogram sample.
        pub(crate) fn add_histogram(
            &mut self,
            bucket: TimeBucket,
            labels: Vec<Label>,
            metric_type: MetricType,
            sample: HistogramSample,
        ) -> &mut Self {
            self.series_data(bucket, labels, metric_type)
                .histograms
                .push(sample);
            self
        }

        fn series_data(
            &mut self,
            bucket: TimeBucket,
            labels: Vec<Label>,
            metric_type: MetricType,
        ) -> &mut SeriesData {
            // Sort labels for consistent fingerprinting
            let mut sorted_attrs = labels.clone();
            // Sort by canonical Label ordering (name, then value) for fingerprinting
            sorted_attrs.sort();

            // Get or create global series ID
            let series_id = if let Some(&id) = self.global_fingerprint_to_id.get(&sorted_attrs) {
                id
            } else {
                let id = self.next_global_series_id;
                self.next_global_series_id += 1;
                self.global_fingerprint_to_id
                    .insert(sorted_attrs.clone(), id);
                id
            };

            // Get or create bucket data
            let (forward_index, inverted_index, samples_map) =
                self.bucket_data.entry(bucket).or_insert_with(|| {
                    (
                        ForwardIndex::default(),
                        InvertedIndex::default(),
                        HashMap::new(),
                    )
                });

            // Add to forward index for this bucket if not already present
            if !forward_index.series.contains_key(&series_id) {
                forward_index.series.insert(
                    series_id,
                    SeriesSpec {
                        unit: None,
                        metric_type: Some(metric_type),
                        labels: crate::model::Labels::sorted(labels.clone()),
                    },
                );

                // Add to inverted index for this bucket
                for label in &labels {
                    inverted_index
                        .postings
                        .entry(label.clone())
                        .or_default()
                        .insert(series_id);
                }
            }

            samples_map.entry(series_id).or_default()
        }

        pub(crate) fn build(self) -> MockQueryReader {
            MockQueryReader {
                bucket_data: self.bucket_data,
                without_fingerprints: Default::default(),
                sample_reads: Default::default(),
            }
        }
    }
}
