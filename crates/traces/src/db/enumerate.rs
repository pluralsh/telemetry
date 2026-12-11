// Copyright 2026 Plural, Inc.
//
// SPDX-License-Identifier: AGPL-3.0-only

//! Incremental TraceQL candidate listing.
//!
//! A search evaluates candidate groups in result order `(start, trace ID)`
//! and stops at its limit, so it needs only a prefix of them. Listing every
//! candidate in the window first costs metadata and postings reads, head
//! reads and memory in proportion to the window. [`Enumeration`] instead
//! scans the segments of every shard in lockstep, in ascending start order,
//! and hands out a group only once nothing still unscanned could change it.
//!
//! Exactness rests on where pages are written: a page lands in the segment
//! of its batch's earliest span, or in a rollup segment starting before
//! that one, so every trace a page holds starts no earlier than its
//! segment. Once every segment starting before `bound` is scanned, any part
//! not yet seen starts at or after `bound`. A candidate seen starting
//! before it is resolved once its heads, read on every shard, place none of
//! its pages in a segment still unscanned; its parts, confirmation and
//! start are then exactly those a full listing finds. A group goes out
//! once it starts before `bound` and before every candidate still
//! unresolved, which can only start where it was seen or later. Anything
//! that cannot be shown is simply scanned further: with every segment
//! scanned, every candidate is resolved without reading heads, which is the
//! full listing.

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::*;

/// Bytes of the candidate budget, per storage shard, that the candidates
/// of concurrent searches may hold while they are listed: a few million
/// candidates, far beyond what a limited search keeps, so only a listing
/// that must hold most of a very large window waits for it.
pub(in crate::db) const CANDIDATE_BUDGET_BYTES: usize = 256 << 20;
/// Granularity of candidate budget reservations.
const CANDIDATE_BUDGET_UNIT: usize = 64 << 10;
/// How long a listing waits for other searches to free budget before it
/// fails with [`Error::ReadBackpressure`].
const CANDIDATE_BUDGET_WAIT: Duration = Duration::from_secs(1);
/// What one candidate's entries cost besides its parts: its map entries
/// and order keys.
const CANDIDATE_ENTRY_BYTES: usize = 160;

/// Bounds the memory candidate listings of one shard hold together.
pub(in crate::db) struct CandidateBudget {
    permits: Arc<Semaphore>,
}

impl CandidateBudget {
    pub(in crate::db) fn new(bytes: usize) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(bytes.div_ceil(CANDIDATE_BUDGET_UNIT))),
        }
    }

    /// Bytes of the budget no listing holds.
    #[cfg(test)]
    fn available_bytes(&self) -> usize {
        self.permits.available_permits() * CANDIDATE_BUDGET_UNIT
    }
}

/// What one listing holds of a shard's [`CandidateBudget`], returned when
/// it is dropped.
struct CandidateCharge {
    permits: Arc<Semaphore>,
    held: Option<OwnedSemaphorePermit>,
    bytes: usize,
}

impl CandidateCharge {
    fn new(budget: &CandidateBudget) -> Self {
        Self {
            permits: Arc::clone(&budget.permits),
            held: None,
            bytes: 0,
        }
    }

    /// Charges `bytes` more of candidates held, reserving what the
    /// reservation made for them does not already cover.
    async fn add(&mut self, bytes: usize) -> Result<()> {
        self.bytes = self.bytes.saturating_add(bytes);
        self.cover(self.bytes).await
    }

    /// Reserves room for `bytes` more before they are read, so a listing
    /// that would not fit is turned away before it reads them.
    async fn reserve(&mut self, bytes: usize) -> Result<()> {
        self.cover(self.bytes.saturating_add(bytes)).await
    }

    /// Stops charging `bytes` charged before, as when what a scan read is
    /// replaced by what the listing keeps of it; [`Self::settle`] gives the
    /// permits back.
    fn release(&mut self, bytes: usize) {
        self.bytes = self.bytes.saturating_sub(bytes);
    }

    /// Gives back what was reserved beyond the bytes charged.
    fn settle(&mut self) {
        let needed = self.bytes.div_ceil(CANDIDATE_BUDGET_UNIT);
        if let Some(held) = &mut self.held
            && held.num_permits() > needed
        {
            drop(held.split(held.num_permits() - needed));
        }
    }

    /// Holds permits for `bytes`, waiting a while for other listings to
    /// free budget before giving way with backpressure.
    async fn cover(&mut self, bytes: usize) -> Result<()> {
        let needed = bytes.div_ceil(CANDIDATE_BUDGET_UNIT);
        let held = self.held.as_ref().map_or(0, |held| held.num_permits());
        let Some(more) = needed
            .checked_sub(held)
            .filter(|&more| more > 0)
            .map(|more| u32::try_from(more).unwrap_or(u32::MAX))
        else {
            return Ok(());
        };
        let permit = match Arc::clone(&self.permits).try_acquire_many_owned(more) {
            Ok(permit) => permit,
            Err(_) => {
                let waited = tokio::time::timeout(
                    CANDIDATE_BUDGET_WAIT,
                    Arc::clone(&self.permits).acquire_many_owned(more),
                )
                .await;
                match waited {
                    Ok(Ok(permit)) => permit,
                    _ => {
                        ::metrics::counter!(
                            "traces_memory_budget_rejections_total",
                            "budget" => "candidates"
                        )
                        .increment(1);
                        return Err(Error::ReadBackpressure);
                    }
                }
            }
        };
        match &mut self.held {
            Some(held) => held.merge(permit),
            None => self.held = Some(permit),
        }
        Ok(())
    }
}

/// What candidates cost while a scan reads them, before a listing holds
/// them: each found entry, as the scan collects it.
pub(in crate::db) const READ_SEEN_BYTES: usize = std::mem::size_of::<(Seen, bool)>();

/// A shard's [`CandidateCharge`], shared with the scan reading its
/// segments, which charges candidates page by page as it decodes them, so a
/// listing never holds more than one page of candidates it has not charged.
pub(in crate::db) struct ReadMeter(tokio::sync::Mutex<CandidateCharge>);

impl ReadMeter {
    pub(in crate::db) fn new(budget: &CandidateBudget) -> Self {
        Self(tokio::sync::Mutex::new(CandidateCharge::new(budget)))
    }

    /// Charges `bytes` of candidates a scan has read, drawing on what was
    /// reserved for it first.
    pub(in crate::db) async fn charge(&self, bytes: usize) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        self.0.lock().await.add(bytes).await
    }

    /// Stops charging `bytes` the scan no longer holds.
    pub(in crate::db) async fn release(&self, bytes: usize) {
        self.0.lock().await.release(bytes);
    }

    fn get_mut(&mut self) -> &mut CandidateCharge {
        self.0.get_mut()
    }
}

/// What a listing did, for tests and profiles.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::db) struct EnumerationStats {
    /// Segments listed across shards.
    pub(in crate::db) segments: usize,
    /// Segments scanned.
    pub(in crate::db) scanned: usize,
    /// Scans: slices read and charged one after another.
    pub(in crate::db) scans: usize,
    /// Most parts held at once.
    pub(in crate::db) held_peak: usize,
    /// Most budget bytes held at once.
    pub(in crate::db) bytes_peak: usize,
    /// Candidates whose heads were read to resolve them.
    pub(in crate::db) head_lookups: usize,
    /// Parts seen of candidates already resolved, which a correct
    /// resolution never leaves; nonzero only under concurrent writes.
    pub(in crate::db) late_parts: usize,
    /// Whether every segment was scanned before any group went out.
    pub(in crate::db) full: bool,
}

/// One shard's side of a listing.
struct ShardScan<'a> {
    database: &'a TraceDb,
    /// Segments to scan in `(start, width)` order, each with its next page
    /// sequence (zero when the listing does not read it).
    segments: Vec<(SegmentId, u64)>,
    /// Each segment's index in `segments`.
    position: HashMap<SegmentId, usize>,
    /// The first segment not yet scanned.
    next: usize,
    /// The clause candidates come from; `None` while it is chosen by the
    /// first scan, which then takes every segment.
    driving: Option<usize>,
    seen: HashMap<TraceId, Vec<Seen>>,
    /// Candidates some page confirmed: every clause posts them there.
    confirmed: HashSet<TraceId>,
    charge: ReadMeter,
}

impl ShardScan<'_> {
    fn scanned_all(&self) -> bool {
        self.next == self.segments.len()
    }

    /// Whether `locators`, a candidate's pages on this shard, all lie where
    /// the listing has scanned or never will; `None` when the candidate was
    /// seen here without a live head, which only scanning everything
    /// settles.
    fn covers(&self, locators: Option<&[TraceLocator]>) -> bool {
        match locators {
            Some(locators) => locators.iter().all(|locator| {
                self.position
                    .get(&locator.segment)
                    .is_none_or(|&index| index < self.next)
            }),
            None => self.scanned_all(),
        }
    }
}

/// Candidate groups of a TraceQL search, listed in result order as they are
/// taken; see the module documentation.
pub(in crate::db) struct Enumeration<'a> {
    shards: Vec<ShardScan<'a>>,
    permits: Option<&'a tokio::sync::Semaphore>,
    namespace: &'a Namespace,
    range: (u64, u64),
    clauses: &'a [PushdownClause],
    now: u64,
    existential: bool,
    /// Scan every segment before resolving any candidate.
    full: bool,
    /// Segments the next scan takes.
    slice: usize,
    /// Candidate bytes a segment is expected to hold, reserved for each one
    /// before it is read: the most per segment a scan has found yet.
    segment_bytes: usize,
    /// The least start of a segment not yet scanned; `None` once all are.
    bound: Option<u64>,
    /// Unresolved candidates by the earliest start seen of them.
    unresolved: BTreeSet<(u64, TraceId)>,
    seen_start: HashMap<TraceId, u64>,
    /// Pages on each shard of candidates whose heads were read but that a
    /// segment still unscanned may hold parts of.
    blocked: HashMap<TraceId, Vec<Option<Vec<TraceLocator>>>>,
    resolved: HashSet<TraceId>,
    ready: BTreeMap<(u64, TraceId), CandidateGroup>,
    held: usize,
    stats: EnumerationStats,
}

impl<'a> Enumeration<'a> {
    pub(in crate::db) async fn new(
        shards: &[&'a TraceDb],
        permits: Option<&'a tokio::sync::Semaphore>,
        namespace: &'a Namespace,
        (start_ns, end_ns): (u64, u64),
        clauses: &'a [PushdownClause],
        (now, existential): (u64, bool),
    ) -> Result<Self> {
        if end_ns < start_ns {
            return Err(Error::Invalid("end_ns must be >= start_ns".to_owned()));
        }
        let listed = futures::future::try_join_all(shards.iter().map(|&database| async move {
            let _permit = acquire(permits).await?;
            let segments = database
                .catalog_segments(namespace, start_ns, end_ns)
                .await?;
            let segments = if clauses.is_empty() {
                segments.into_iter().map(|segment| (segment, 0)).collect()
            } else {
                database.written_segments(namespace, segments).await?
            };
            // A shard whose segments one scan takes picks its driving
            // clause from the postings that scan reads; others count every
            // clause's postings first.
            let driving = if segments.len() <= SEGMENT_SCAN_CONCURRENCY {
                None
            } else {
                Some(
                    database
                        .driving_clause(namespace, &segments, clauses)
                        .await?,
                )
            };
            // While a rollup is copied, a trace's head may name only the
            // copy while the page it copied stays readable, so heads
            // cannot rule out pages.
            let full =
                database.full_enumeration || !database.rollups(namespace).unsealed().is_empty();
            Ok::<_, Error>((database, segments, driving, full))
        }))
        .await?;
        let mut full = false;
        let mut scans = Vec::with_capacity(listed.len());
        for (database, mut segments, driving, forced) in listed {
            full |= forced;
            segments.sort_unstable_by_key(|&(segment, _)| segment);
            let position = segments
                .iter()
                .enumerate()
                .map(|(index, &(segment, _))| (segment, index))
                .collect();
            scans.push(ShardScan {
                database,
                segments,
                position,
                next: 0,
                driving,
                seen: HashMap::new(),
                confirmed: HashSet::new(),
                charge: ReadMeter::new(&database.candidate_budget),
            });
        }
        let segments = scans.iter().map(|scan| scan.segments.len()).sum();
        let mut enumeration = Self {
            slice: SEGMENT_SCAN_CONCURRENCY * scans.len().max(1),
            segment_bytes: SEGMENT_BYTES_GUESS,
            shards: scans,
            permits,
            namespace,
            range: (start_ns, end_ns),
            clauses,
            now,
            existential,
            full,
            bound: None,
            unresolved: BTreeSet::new(),
            seen_start: HashMap::new(),
            blocked: HashMap::new(),
            resolved: HashSet::new(),
            ready: BTreeMap::new(),
            held: 0,
            stats: EnumerationStats {
                segments,
                full,
                ..EnumerationStats::default()
            },
        };
        enumeration.bound = enumeration.next_bound();
        Ok(enumeration)
    }

    /// Scans every segment before resolving any candidate, as a database
    /// set to list candidates whole does.
    #[cfg(test)]
    pub(in crate::db) fn force_full(&mut self) {
        self.full = true;
        self.stats.full = true;
    }

    #[cfg(test)]
    pub(in crate::db) fn stats(&self) -> EnumerationStats {
        self.stats
    }

    /// The next `wanted` groups in result order; fewer only once every
    /// candidate has been taken.
    pub(in crate::db) async fn take(&mut self, wanted: usize) -> Result<Vec<CandidateGroup>> {
        let mut taken = Vec::new();
        while taken.len() < wanted {
            if self.full && self.bound.is_some() {
                // Still in slices, each charged before the next is read.
                self.scan().await?;
                continue;
            }
            while taken.len() < wanted
                && let Some(entry) = self.ready.first_entry()
            {
                let key = *entry.key();
                let before_bound = self.bound.is_none_or(|bound| key.0 < bound);
                let before_unresolved = self.unresolved.first().is_none_or(|first| key < *first);
                if !(before_bound && before_unresolved) {
                    break;
                }
                taken.push(entry.remove());
            }
            if taken.len() == wanted {
                break;
            }
            if self.resolve(wanted - taken.len()).await? > 0 {
                continue;
            }
            if self.bound.is_some() {
                self.scan().await?;
                continue;
            }
            if self.unresolved.is_empty() && self.ready.is_empty() {
                break;
            }
        }
        Ok(taken)
    }

    /// The least start of a segment some shard has not scanned.
    fn next_bound(&self) -> Option<u64> {
        self.shards
            .iter()
            .filter_map(|scan| scan.segments.get(scan.next))
            .map(|(segment, _)| u64::try_from(segment.start_ns).unwrap_or(0))
            .min()
    }

    /// Scans the next slice of segments across shards, in start order, and
    /// widens the next one.
    async fn scan(&mut self) -> Result<()> {
        let mut upto = self.shards.iter().map(|scan| scan.next).collect::<Vec<_>>();
        let mut taken = 0;
        while taken < self.slice {
            let Some((shard, _)) = self
                .shards
                .iter()
                .enumerate()
                .filter_map(|(shard, scan)| Some((shard, scan.segments.get(upto[shard])?.0)))
                .min_by_key(|&(_, segment)| segment)
            else {
                break;
            };
            upto[shard] += 1;
            taken += 1;
        }
        for (scan, upto) in self.shards.iter().zip(&mut upto) {
            if scan.driving.is_none() && *upto > scan.next {
                *upto = scan.segments.len();
            }
        }
        // Room for what the slice is expected to hold is reserved before
        // it is read, so a listing that would not fit is turned away first.
        for (scan, &upto) in self.shards.iter_mut().zip(&upto) {
            let segments = upto - scan.next;
            if segments > 0 {
                scan.charge
                    .get_mut()
                    .reserve(segments.saturating_mul(self.segment_bytes))
                    .await?;
            }
        }
        let (namespace, range, clauses, now, permits) = (
            self.namespace,
            self.range,
            self.clauses,
            self.now,
            self.permits,
        );
        let found = futures::future::try_join_all(self.shards.iter().zip(&upto).map(
            |(scan, &upto)| async move {
                if upto == scan.next {
                    return Ok(Vec::new());
                }
                let _permit = acquire(permits).await?;
                scan.database
                    .scan_segments(
                        namespace,
                        &scan.segments[scan.next..upto],
                        range,
                        (clauses, scan.driving),
                        now,
                        Some(&scan.charge),
                    )
                    .await
            },
        ))
        .await?;
        self.stats.scans += 1;
        self.note_charged();
        let mut segments = 0;
        let mut bytes = 0;
        for ((shard, found), upto) in found.into_iter().enumerate().zip(upto) {
            segments += upto - self.shards[shard].next;
            self.stats.scanned += upto - self.shards[shard].next;
            self.shards[shard].next = upto;
            // What the scan charged as it read is replaced by what is kept.
            let read = found.len().saturating_mul(READ_SEEN_BYTES);
            self.shards[shard].charge.get_mut().release(read);
            bytes += self.insert(shard, found).await?;
            self.shards[shard].charge.get_mut().settle();
        }
        self.bound = self.next_bound();
        if segments > 0 {
            self.segment_bytes = self.segment_bytes.max(bytes.div_ceil(segments));
        }
        self.slice = next_slice(self.slice, self.shards.len(), self.segment_bytes);
        Ok(())
    }

    /// Adds what a scan of `shard` found, charging it to the shard's budget.
    /// Returns the bytes charged.
    async fn insert(&mut self, shard: usize, found: Vec<(Seen, bool)>) -> Result<usize> {
        let mut bytes = 0;
        for (seen, confirmed) in found {
            let trace_id = seen.trace.trace_id;
            if self.resolved.contains(&trace_id) {
                self.stats.late_parts += 1;
                continue;
            }
            let scan = &mut self.shards[shard];
            if confirmed {
                scan.confirmed.insert(trace_id);
            }
            let parts = scan.seen.entry(trace_id).or_default();
            if parts.is_empty() {
                bytes += CANDIDATE_ENTRY_BYTES;
            }
            if parts
                .iter()
                .any(|known| known.locator.page() == seen.locator.page())
            {
                continue;
            }
            parts.push(seen);
            bytes += std::mem::size_of::<Seen>();
            self.held += 1;
            let start = seen.trace.min_timestamp_ns;
            match self.seen_start.entry(trace_id) {
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(start);
                    self.unresolved.insert((start, trace_id));
                }
                std::collections::hash_map::Entry::Occupied(mut entry) => {
                    if start < *entry.get() {
                        self.unresolved.remove(&(*entry.get(), trace_id));
                        self.unresolved.insert((start, trace_id));
                        entry.insert(start);
                    }
                }
            }
        }
        self.shards[shard].charge.get_mut().add(bytes).await?;
        self.stats.held_peak = self.stats.held_peak.max(self.held);
        self.note_charged();
        Ok(bytes)
    }

    fn note_charged(&mut self) {
        let charged = self
            .shards
            .iter_mut()
            .map(|scan| scan.charge.get_mut().bytes)
            .sum();
        self.stats.bytes_peak = self.stats.bytes_peak.max(charged);
    }

    /// Resolves unresolved candidates in order, as many as `wanted` groups
    /// may still need, reading heads where segments remain unscanned.
    /// Returns how many it resolved.
    async fn resolve(&mut self, wanted: usize) -> Result<usize> {
        // Groups already resolved count toward what is wanted, but the first
        // unresolved candidate is always looked at, since it may be holding
        // them back.
        let room = wanted.saturating_sub(self.ready.len()).max(1);
        let mut done = Vec::new();
        let mut lookups = Vec::new();
        for &(start, trace_id) in self.unresolved.iter().take(room) {
            if self.bound.is_some_and(|bound| start >= bound) {
                break;
            }
            if self.bound.is_none() {
                done.push(trace_id);
                continue;
            }
            match self.blocked.get(&trace_id) {
                Some(locators) => {
                    if self.covers(locators) {
                        done.push(trace_id);
                    }
                }
                None => lookups.push(trace_id),
            }
        }
        if !lookups.is_empty() {
            self.stats.head_lookups += lookups.len();
            for (trace_id, locators) in self.lookup(lookups).await? {
                if self.covers(&locators) {
                    done.push(trace_id);
                } else {
                    self.blocked.insert(trace_id, locators);
                }
            }
        }
        let resolved = done.len();
        self.finish(done).await?;
        Ok(resolved)
    }

    fn covers(&self, locators: &[Option<Vec<TraceLocator>>]) -> bool {
        self.shards
            .iter()
            .zip(locators)
            .all(|(scan, locators)| scan.covers(locators.as_deref()))
    }

    /// Each candidate's live pages on every shard, from its head there.
    async fn lookup(
        &self,
        trace_ids: Vec<TraceId>,
    ) -> Result<Vec<(TraceId, Vec<Option<Vec<TraceLocator>>>)>> {
        let (namespace, now, permits) = (self.namespace, self.now, self.permits);
        let trace_ids = &trace_ids;
        let per_shard = futures::future::try_join_all(self.shards.iter().map(|scan| async move {
            let _permit = acquire(permits).await?;
            stream::iter(trace_ids.iter().copied())
                .map(|trace_id| async move {
                    let locators = scan
                        .database
                        .cached_locate(namespace, trace_id, now)
                        .await?;
                    let unknown = locators.is_empty() && scan.seen.contains_key(&trace_id);
                    Ok::<_, Error>((!unknown).then_some(locators))
                })
                .buffered(READ_CONCURRENCY)
                .try_collect::<Vec<_>>()
                .await
        }))
        .await?;
        let mut found = trace_ids
            .iter()
            .map(|&trace_id| (trace_id, Vec::with_capacity(per_shard.len())))
            .collect::<Vec<_>>();
        for shard in per_shard {
            for ((_, locators), shard_locators) in found.iter_mut().zip(shard) {
                locators.push(shard_locators);
            }
        }
        Ok(found)
    }

    /// Turns resolved candidates into groups as a full listing would: each
    /// shard's part is dropped when an existential query's clauses never
    /// confirmed it, or when it was seen on one page with a clear continued
    /// bit, unconfirmed, and its head counts no other page.
    async fn finish(&mut self, trace_ids: Vec<TraceId>) -> Result<()> {
        let mut pending = Vec::with_capacity(trace_ids.len());
        let mut counts = vec![Vec::new(); self.shards.len()];
        for trace_id in trace_ids {
            if let Some(start) = self.seen_start.remove(&trace_id) {
                self.unresolved.remove(&(start, trace_id));
            }
            self.blocked.remove(&trace_id);
            self.resolved.insert(trace_id);
            let mut parts = Vec::new();
            for (shard, scan) in self.shards.iter_mut().enumerate() {
                let Some(seen) = scan.seen.remove(&trace_id) else {
                    continue;
                };
                self.held -= seen.len();
                let unconfirmed = !self.clauses.is_empty() && !scan.confirmed.remove(&trace_id);
                if self.existential && unconfirmed {
                    continue;
                }
                let single = matches!(seen.as_slice(), [only] if !only.trace.continued);
                if single && unconfirmed {
                    counts[shard].push(trace_id);
                }
                parts.push((
                    shard,
                    Located::from_seen(trace_id, &seen),
                    single && unconfirmed,
                ));
            }
            pending.push((trace_id, parts));
        }
        let (namespace, now, permits) = (self.namespace, self.now, self.permits);
        let counted = futures::future::try_join_all(self.shards.iter().zip(counts).map(
            |(scan, trace_ids)| async move {
                if trace_ids.is_empty() {
                    return Ok(HashSet::new());
                }
                let _permit = acquire(permits).await?;
                stream::iter(trace_ids)
                    .map(|trace_id| async move {
                        let pages = scan.database.page_count(namespace, trace_id, now).await?;
                        Ok::<_, Error>(pages.is_some_and(|pages| pages > 1).then_some(trace_id))
                    })
                    .buffer_unordered(READ_CONCURRENCY)
                    .try_filter_map(|kept| async move { Ok(kept) })
                    .try_collect::<HashSet<_>>()
                    .await
            },
        ))
        .await?;
        for (trace_id, parts) in pending {
            let mut group: Option<CandidateGroup> = None;
            for (shard, located, counted_only) in parts {
                if counted_only && !counted[shard].contains(&trace_id) {
                    continue;
                }
                let group = group.get_or_insert_with(|| CandidateGroup {
                    start_ns: located.start_ns,
                    trace_id,
                    parts: Vec::new(),
                });
                group.start_ns = group.start_ns.min(located.start_ns);
                group.parts.push((shard, located));
            }
            if let Some(group) = group {
                self.ready.insert((group.start_ns, trace_id), group);
            }
        }
        Ok(())
    }
}

/// Candidate bytes one slice is expected to hold, all reserved before it is
/// read; only a slice holding more than expected is charged the rest after.
const SLICE_BYTES: usize = CANDIDATE_BUDGET_BYTES / 8;

/// Candidate bytes reserved per segment before any is read: a few hundred
/// candidates.
const SEGMENT_BYTES_GUESS: usize = 64 << 10;

/// The segments the next scan takes: twice as many as `slice`, up to 64 per
/// shard, and no more than fit [`SLICE_BYTES`] at `segment_bytes` each, at
/// least one.
fn next_slice(slice: usize, shards: usize, segment_bytes: usize) -> usize {
    let widest = SEGMENT_SCAN_CONCURRENCY * 8 * shards.max(1);
    let doubled = slice.saturating_mul(2).min(widest);
    doubled.min((SLICE_BYTES / segment_bytes.max(1)).max(1))
}

impl Drop for Enumeration<'_> {
    fn drop(&mut self) {
        let outcome = if self.stats.full {
            "fallback"
        } else if self.bound.is_some() {
            "early_stop"
        } else {
            "exhausted"
        };
        ::metrics::counter!("traces_candidate_listings_total", "outcome" => outcome).increment(1);
        ::metrics::counter!("traces_candidate_segments_total", "read" => "scanned")
            .increment(self.stats.scanned as u64);
        ::metrics::counter!("traces_candidate_segments_total", "read" => "skipped")
            .increment((self.stats.segments - self.stats.scanned) as u64);
    }
}

#[cfg(test)]
mod slice_tests {
    use super::*;

    #[test]
    fn slices_double_up_to_the_widest_and_shrink_to_fit_their_bytes() {
        let widest = SEGMENT_SCAN_CONCURRENCY * 8 * 2;
        // Cheap segments double, up to 64 segments a shard.
        assert_eq!(next_slice(16, 2, 1 << 10), 32);
        assert_eq!(next_slice(widest, 2, 1 << 10), widest);
        // Costly ones take as many as fit a slice's bytes.
        assert_eq!(next_slice(16, 2, SLICE_BYTES / 4), 4);
        // One too costly alone is still scanned, one at a time.
        assert_eq!(next_slice(16, 2, SLICE_BYTES * 3), 1);
    }

    #[tokio::test]
    async fn a_reservation_is_settled_to_what_was_charged() {
        let unit = CANDIDATE_BUDGET_UNIT;
        let budget = CandidateBudget::new(64 * unit);
        let mut charge = CandidateCharge::new(&budget);
        // Reserved before reading.
        charge.reserve(16 * unit).await.unwrap();
        assert_eq!(budget.available_bytes(), 48 * unit);
        // Fewer bytes found than reserved: the rest is given back.
        charge.add(unit + 1).await.unwrap();
        charge.settle();
        assert_eq!(budget.available_bytes(), 62 * unit);
        // More found than reserved is charged on top, up to the budget.
        charge.reserve(4 * unit).await.unwrap();
        charge.add(10 * unit).await.unwrap();
        charge.settle();
        assert_eq!(budget.available_bytes(), 52 * unit);
        // A reservation past the budget is refused.
        assert!(matches!(
            charge.reserve(64 * unit).await,
            Err(Error::ReadBackpressure)
        ));
        drop(charge);
        assert_eq!(budget.available_bytes(), 64 * unit);
    }
}
