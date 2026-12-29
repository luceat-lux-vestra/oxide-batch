//! Runtime-neutral chunk component and transaction-enlistment contracts.

use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use crate::{
    BoxFuture, Checkpoint, ChunkCounts, ComponentStateEnvelope, EffectId, ExecutionContext,
    FailureCategory, FaultProgress, JobExecutionId, SkipCounts, StepExecutionId, StopToken,
};

/// Borrowed call state for a reader.
#[derive(Clone, Copy, Debug)]
pub struct ReadContext<'a> {
    stop: &'a StopToken,
    lookahead: Option<ReadLookaheadMode<'a>>,
}

impl<'a> ReadContext<'a> {
    /// Constructs a reader call scope.
    #[must_use]
    pub const fn new(stop: &'a StopToken) -> Self {
        Self {
            stop,
            lookahead: None,
        }
    }

    /// Borrows the cooperative stop token.
    #[must_use]
    pub const fn stop_token(self) -> &'a StopToken {
        self.stop
    }

    pub(crate) const fn with_lookahead(self, marker: &'a ReadLookahead) -> Self {
        Self {
            stop: self.stop,
            lookahead: Some(ReadLookaheadMode::Direct(marker)),
        }
    }

    pub(crate) const fn with_nested_lookahead(self, marker: &'a ReadLookahead) -> Self {
        Self {
            stop: self.stop,
            lookahead: Some(ReadLookaheadMode::Nested(marker)),
        }
    }

    pub(crate) const fn is_lookahead(self) -> bool {
        self.lookahead.is_some()
    }

    pub(crate) const fn lookahead(self) -> Option<ReadLookaheadMode<'a>> {
        self.lookahead
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum ReadLookaheadMode<'a> {
    Direct(&'a ReadLookahead),
    Nested(&'a ReadLookahead),
}

impl<'a> ReadLookaheadMode<'a> {
    pub(crate) const fn ticket(self) -> &'a ReadLookahead {
        match self {
            Self::Direct(ticket) | Self::Nested(ticket) => ticket,
        }
    }
}

#[derive(Debug, Default)]
struct LookaheadProgress {
    // Tracking references are not decorator ownership. Only the private
    // owner wrapper changes this flag when its decorator is dropped.
    owner_dropped: AtomicBool,
    observed: AtomicU64,
    consumed: AtomicU64,
    invalidated: AtomicU64,
    // One live forwarding bound per downstream decorator, not one per peek.
    forwarded: Mutex<Vec<(u64, ReadLookahead)>>,
}

// One shared progress allocation per decorator, with monotonically identified
// speculative calls. Both the reader and its paired stream can observe
// acknowledgement without persisting the buffered application value.
#[derive(Clone, Debug)]
pub(crate) struct ReadLookahead {
    progress: Arc<LookaheadProgress>,
    generation: u64,
}

// The actual decorator owns exactly one controller; ReadLookahead clones
// are metadata tickets only. A private Drop member avoids changing the
// public PeekReader's Drop contract or introducing a second allocation.
pub(crate) struct ReadLookaheadOwner(ReadLookahead);

impl ReadLookaheadOwner {
    pub(crate) fn new() -> Self {
        Self(ReadLookahead::new())
    }

    pub(crate) const fn ticket(&self) -> &ReadLookahead {
        &self.0
    }

    pub(crate) const fn ticket_mut(&mut self) -> &mut ReadLookahead {
        &mut self.0
    }
}

impl Drop for ReadLookaheadOwner {
    fn drop(&mut self) {
        self.0.progress.owner_dropped.store(true, Ordering::Release);
    }
}

impl ReadLookahead {
    pub(crate) fn new() -> Self {
        Self {
            progress: Arc::new(LookaheadProgress::default()),
            generation: 1,
        }
    }

    pub(crate) fn prepare(&mut self) -> Result<(), ReaderError> {
        if self.is_consumed() || self.is_invalidated() {
            self.generation = self
                .generation
                .checked_add(1)
                .ok_or_else(|| ReaderError::with_category(FailureCategory::Invariant))?;
        }
        Ok(())
    }

    pub(crate) fn observe(&self) {
        self.progress
            .observed
            .store(self.generation, Ordering::Release);
    }

    pub(crate) fn is_pending(&self) -> bool {
        self.progress.observed.load(Ordering::Acquire) == self.generation
            && !self.is_consumed()
            && !self.is_invalidated()
    }

    pub(crate) fn consume(&self) {
        self.progress
            .consumed
            .store(self.generation, Ordering::Release);
    }

    pub(crate) fn is_consumed(&self) -> bool {
        self.progress.consumed.load(Ordering::Acquire) >= self.generation
    }

    pub(crate) fn forward_invalidation(&self, downstream: &Self) {
        let mut forwarded = self
            .progress
            .forwarded
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.is_invalidated() {
            // If the paired stream was opened in the meantime, the newly
            // forwarded buffer belongs to the invalidated read as well.
            drop(forwarded);
            downstream.invalidate();
            return;
        }
        Self::prune_retired_forwardings(&mut forwarded);
        Self::remember_forwarding(&mut forwarded, self.generation, downstream.clone());
    }

    fn remember_forwarding(forwarded: &mut Vec<(u64, Self)>, source: u64, downstream: Self) {
        if let Some((generation, existing)) = forwarded
            .iter_mut()
            .find(|(_, existing)| existing.same_decorator(&downstream))
        {
            // A newer destination ticket invalidates that decorator's older
            // generations too. If several source reads contribute to the
            // same destination ticket, retain the earliest forwarding bound.
            if existing.generation < downstream.generation {
                *generation = source;
                *existing = downstream;
            } else if existing.generation == downstream.generation {
                *generation = (*generation).min(source);
            }
        } else {
            forwarded.push((source, downstream));
        }
    }

    // The persistent source can outlive short-lived downstream decorators.
    // Retire abandoned destinations as with the reader's root list;
    // retain the originating source generation for any promoted links.
    fn prune_retired_forwardings(forwarded: &mut Vec<(u64, Self)>) {
        let mut index = 0;
        while index < forwarded.len() {
            if !forwarded[index].1.may_retire() {
                index += 1;
                continue;
            }
            let (source, retired) = forwarded.swap_remove(index);
            match retired.retire() {
                Ok(links) => {
                    for downstream in links {
                        Self::remember_forwarding(forwarded, source, downstream);
                    }
                    // Continue at this slot, including newly promoted links.
                }
                Err(shared) => {
                    forwarded.push((source, shared));
                    let last = forwarded.len() - 1;
                    forwarded.swap(index, last);
                    index += 1;
                }
            }
        }
    }

    pub(crate) fn invalidate(&self) {
        // The stream retains only the latest source ticket per decorator.
        // Its reset covers older generations too, including any forwarding
        // link whose source generation preceded a subsequent inner peek.
        // Older tickets must neither lower this high-water mark nor take a
        // forwarding link belonging to a newer generation.
        let invalidated_through = self
            .progress
            .invalidated
            .fetch_max(self.generation, Ordering::AcqRel)
            .max(self.generation);
        let forwarded: Vec<_> = self
            .progress
            .forwarded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extract_if(.., |(generation, _)| *generation <= invalidated_through)
            .map(|(_, downstream)| downstream)
            .collect();
        // Don't hold the progress mutex while walking a forwarding chain.
        for downstream in forwarded {
            downstream.invalidate();
        }
    }

    pub(crate) fn is_invalidated(&self) -> bool {
        self.progress.invalidated.load(Ordering::Acquire) >= self.generation
    }

    pub(crate) fn same_decorator(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.progress, &other.progress)
    }

    pub(crate) fn newer_generation_than(&self, other: &Self) -> bool {
        debug_assert!(self.same_decorator(other));
        self.generation > other.generation
    }

    pub(crate) fn is_unshared(&self) -> bool {
        Arc::strong_count(&self.progress) == 1
    }

    fn owner_dropped(&self) -> bool {
        self.progress.owner_dropped.load(Ordering::Acquire)
    }

    pub(crate) fn may_retire(&self) -> bool {
        self.is_unshared() || self.owner_dropped()
    }

    // Snapshot only the generations the existing invalidate operation covers.
    // Another reader/forwarding list may still hold this progress, so this
    // shared-owner path must not remove its edges. Snapshot one lock at a
    // time; a concurrent invalidate either consumes the links or observes
    // equivalent promoted tickets, whose invalidation is monotonic.
    fn covered_forwardings(&self) -> (u64, Vec<Self>) {
        let covered = self
            .generation
            .max(self.progress.invalidated.load(Ordering::Acquire));
        let links = self
            .progress
            .forwarded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|(source, _)| *source <= covered)
            .map(|(_, downstream)| downstream.clone())
            .collect();
        (covered, links)
    }

    fn live_forwarding_frontier(&self) -> Option<Vec<Self>> {
        enum Visit {
            Enter(ReadLookahead),
            Exit(usize),
        }
        let (covered, links) = self.covered_forwardings();
        if links.is_empty() {
            return Some(Vec::new());
        }
        let root = Arc::as_ptr(&self.progress).addr();
        let mut active = HashSet::from([root]);
        // Retain a ticket for every expanded identity, so pointer identity
        // remains valid even if another tracker invalidates an edge.
        let mut expanded = HashMap::from([(root, (covered, self.clone()))]);
        let mut pending = vec![Visit::Exit(root)];
        pending.extend(links.into_iter().map(Visit::Enter));
        let mut live = Vec::new();
        while let Some(visit) = pending.pop() {
            match visit {
                Visit::Exit(identity) => {
                    active.remove(&identity);
                }
                Visit::Enter(ticket) => {
                    if !ticket.owner_dropped() {
                        // Live owners remain tracked and will handle any
                        // forwarding they perform after this snapshot.
                        live.push(ticket);
                        continue;
                    }
                    let identity = Arc::as_ptr(&ticket.progress).addr();
                    if active.contains(&identity) {
                        // Arbitrary cyclic custom composition is not a new
                        // restart guarantee. Keep this root rather than
                        // orphaning an existing strong-reference cycle.
                        return None;
                    }
                    let (covered, links) = ticket.covered_forwardings();
                    if expanded
                        .get(&identity)
                        .is_some_and(|(prior, _)| *prior >= covered)
                    {
                        continue;
                    }
                    active.insert(identity);
                    expanded.insert(identity, (covered, ticket));
                    pending.push(Visit::Exit(identity));
                    pending.extend(links.into_iter().map(Visit::Enter));
                }
            }
        }
        Some(live)
    }

    pub(crate) fn retire(self) -> Result<Vec<Self>, Self> {
        let ticket = if self.is_unshared() {
            match self.retire_unshared() {
                Ok(links) => return Ok(links.collect()),
                Err(shared) => shared,
            }
        } else {
            self
        };
        if ticket.owner_dropped()
            && let Some(links) = ticket.live_forwarding_frontier()
        {
            return Ok(links);
        }
        Err(ticket)
    }

    // If only this ticket owns the progress, the decorator and all other
    // checkpoint/forwarding owners are gone. Transfer the covered forwarding
    // links rather than losing an outer decorator's pending invalidation.
    pub(crate) fn retire_unshared(self) -> Result<impl Iterator<Item = Self>, Self> {
        let Self {
            progress,
            generation,
        } = self;
        match Arc::try_unwrap(progress) {
            Ok(progress) => {
                let covered = generation.max(progress.invalidated.into_inner());
                let forwarded = progress
                    .forwarded
                    .into_inner()
                    .unwrap_or_else(PoisonError::into_inner);
                Ok(forwarded
                    .into_iter()
                    .filter_map(move |(source, downstream)| {
                        (source <= covered).then_some(downstream)
                    }))
            }
            Err(progress) => Err(Self {
                progress,
                generation,
            }),
        }
    }
}

#[cfg(test)]
mod lookahead_invalidation_tests {
    use super::*;

    // Borrowing is ordinary public ItemReader composition. The observer
    // only captures the private progress ticket so this unit test can check
    // retained metadata instead of depending on process-wide allocations.
    struct BorrowedReader<'a, R>(&'a mut R);

    impl<R: ItemReader<serde_json::Value>> ItemReader<serde_json::Value> for BorrowedReader<'_, R> {
        async fn read(
            &mut self,
            context: ReadContext<'_>,
        ) -> Result<ReadOutcome<serde_json::Value>, ReaderError> {
            self.0.read(context).await
        }
    }

    struct ObservedReader<R> {
        inner: R,
        latest: Arc<Mutex<Option<ReadLookahead>>>,
    }

    impl<R: ItemReader<serde_json::Value>> ItemReader<serde_json::Value> for ObservedReader<R> {
        async fn read(
            &mut self,
            context: ReadContext<'_>,
        ) -> Result<ReadOutcome<serde_json::Value>, ReaderError> {
            if let Some(mode) = context.lookahead() {
                *self.latest.lock().unwrap_or_else(PoisonError::into_inner) =
                    Some(mode.ticket().clone());
            }
            self.inner.read(context).await
        }
    }

    #[tokio::test]
    async fn short_lived_outer_adapters_retire_forwarding_destinations()
    -> Result<(), Box<dyn Error>> {
        use crate::item_components::{JsonLinesFormat, PeekOutcome, PeekReader, jsonl_reader};
        use crate::{ComponentStreamIdentity, ItemStream, StopSource, StreamOpenContext};
        use serde_json::{Value, json};

        let (_, stop) = StopSource::new();
        let context = ReadContext::new(&stop);
        let (delegate, stream, _) = jsonl_reader::<Value, _>(
            std::io::Cursor::new(b"1\n2\n3\n4\n"),
            JsonLinesFormat::new(),
            ComponentStreamIdentity::new("test.lookahead.forwarding.retirement")?,
        );
        let latest = Arc::new(Mutex::new(None));
        let mut inner = PeekReader::new(ObservedReader {
            inner: delegate,
            latest: Arc::clone(&latest),
        });
        for value in 1..=4 {
            assert_eq!(inner.peek(context).await?, PeekOutcome::Item(&json!(value)));
            {
                let mut outer = PeekReader::new(BorrowedReader(&mut inner));
                assert_eq!(outer.peek(context).await?, PeekOutcome::Item(&json!(value)));
                assert_eq!(outer.read(context).await?, ReadOutcome::Item(json!(value)));
            }
        }
        {
            let guard = latest.lock().unwrap_or_else(PoisonError::into_inner);
            let inner_ticket = guard.as_ref().ok_or("missing inner progress")?;
            assert_eq!(
                inner_ticket
                    .progress
                    .forwarded
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .len(),
                1
            );
        }
        stream.open(StreamOpenContext::new(None, &stop)).await?;
        assert_eq!(inner.read(context).await?, ReadOutcome::Item(json!(1)));
        Ok(())
    }

    #[tokio::test]
    async fn short_lived_outer_adapter_shared_by_both_lists_is_retired()
    -> Result<(), Box<dyn Error>> {
        use crate::item_components::{JsonLinesFormat, PeekOutcome, PeekReader, jsonl_reader};
        use crate::{ComponentStreamIdentity, ItemStream, StopSource, StreamOpenContext};
        use serde_json::{Value, json};

        let (_, stop) = StopSource::new();
        let context = ReadContext::new(&stop);
        let (delegate, stream, _) = jsonl_reader::<Value, _>(
            std::io::Cursor::new(b"1\n2\n3\n4\n5\n6\n"),
            JsonLinesFormat::new(),
            ComponentStreamIdentity::new("test.lookahead.shared.retirement")?,
        );
        let latest = Arc::new(Mutex::new(None));
        let mut inner = PeekReader::new(ObservedReader {
            inner: delegate,
            latest: Arc::clone(&latest),
        });
        // The outer wrapper first consumes the inner buffer, then directly
        // peeks from the same delegate. Both metadata lists hold its ticket.
        let mut retained_inner = None;
        for first in [1, 3, 5] {
            assert_eq!(inner.peek(context).await?, PeekOutcome::Item(&json!(first)));
            if retained_inner.is_none() {
                retained_inner = latest
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone();
            }
            let mut outer = PeekReader::new(BorrowedReader(&mut inner));
            assert_eq!(outer.peek(context).await?, PeekOutcome::Item(&json!(first)));
            assert_eq!(outer.read(context).await?, ReadOutcome::Item(json!(first)));
            assert_eq!(
                outer.peek(context).await?,
                PeekOutcome::Item(&json!(first + 1))
            );
            assert_eq!(
                outer.read(context).await?,
                ReadOutcome::Item(json!(first + 1))
            );
        }
        let ticket = retained_inner.ok_or("missing inner progress")?;
        let forwarded = ticket
            .progress
            .forwarded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len();
        assert_eq!((forwarded, stream.tracked_lookahead_count()), (1, 2));
        stream.open(StreamOpenContext::new(None, &stop)).await?;
        assert_eq!(inner.read(context).await?, ReadOutcome::Item(json!(1)));
        Ok(())
    }

    #[test]
    fn retirement_of_shared_dropped_owner_preserves_other_tracking_list() -> Result<(), ReaderError>
    {
        let source = ReadLookaheadOwner::new();
        let left = ReadLookaheadOwner::new();
        let right = ReadLookaheadOwner::new();
        let live = ReadLookaheadOwner::new();
        source.ticket().forward_invalidation(left.ticket());
        source.ticket().forward_invalidation(right.ticket());
        left.ticket().forward_invalidation(live.ticket());
        right.ticket().forward_invalidation(live.ticket());
        let first_tracker = source.ticket().clone();
        let second_tracker = source.ticket().clone();
        drop(source);
        drop(left);
        drop(right);

        // A shared dropped graph is a DAG: reclaim the first tracking
        // reference without mutating the second's graph or invalidating.
        assert!(first_tracker.may_retire());
        let Ok(frontier) = first_tracker.retire() else {
            return Err(ReaderError::with_category(FailureCategory::Invariant));
        };
        assert!(!frontier.is_empty());
        assert!(
            frontier
                .iter()
                .all(|target| target.same_decorator(live.ticket()))
        );
        assert!(!live.ticket().is_invalidated());
        second_tracker.invalidate();
        assert!(live.ticket().is_invalidated());
        Ok(())
    }

    #[test]
    fn retired_cycle_keeps_anchor_for_normal_invalidation() -> Result<(), ReaderError> {
        // This private two-ticket control verifies conservative handling
        // of cyclic custom graphs, not a supported new restart topology.
        let first = ReadLookaheadOwner::new();
        let second = ReadLookaheadOwner::new();
        first.ticket().forward_invalidation(second.ticket());
        second.ticket().forward_invalidation(first.ticket());
        let anchor = first.ticket().clone();
        let witness = second.ticket().clone();
        drop(first);
        drop(second);
        let Err(retained) = anchor.retire() else {
            return Err(ReaderError::with_category(FailureCategory::Invariant));
        };
        retained.invalidate();
        assert!(retained.is_invalidated());
        assert!(witness.is_invalidated());
        Ok(())
    }

    #[test]
    fn retired_forwarding_promotion_keeps_original_source_generation() -> Result<(), ReaderError> {
        let mut source = ReadLookahead::new();
        let old = source.clone();
        let middle = ReadLookahead::new();
        let outer = ReadLookahead::new();
        source.forward_invalidation(&middle);
        middle.forward_invalidation(&outer);
        drop(middle);
        source.consume();
        source.prepare()?;
        let later = ReadLookahead::new();
        source.forward_invalidation(&later);

        // Retiring middle may promote outer, but an invalidation of the
        // original source generation still reaches it, not the later link.
        old.invalidate();
        assert!(outer.is_invalidated());
        assert!(!later.is_invalidated());
        source.invalidate();
        assert!(later.is_invalidated());
        Ok(())
    }

    #[test]
    fn retired_forwarding_promotion_preserves_newest_destination_ticket() -> Result<(), ReaderError>
    {
        let mut source = ReadLookahead::new();
        let mut outer = ReadLookahead::new();
        let middle = ReadLookahead::new();
        source.forward_invalidation(&middle);
        middle.forward_invalidation(&outer);
        source.consume();
        source.prepare()?;
        outer.consume();
        outer.prepare()?;
        source.forward_invalidation(&outer);
        drop(middle);
        source.consume();
        source.prepare()?;
        let later = ReadLookahead::new();
        source.forward_invalidation(&later);

        assert_eq!(
            source
                .progress
                .forwarded
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len(),
            2
        );
        source.invalidate();
        assert!(outer.is_invalidated());
        assert!(later.is_invalidated());
        Ok(())
    }

    #[test]
    fn newer_ticket_invalidates_older_forwarding_chain() -> Result<(), ReaderError> {
        let mut source = ReadLookahead::new();
        let mut middle = ReadLookahead::new();
        let outer = ReadLookahead::new();
        source.forward_invalidation(&middle);
        middle.forward_invalidation(&outer);
        source.consume();
        middle.consume();
        source.prepare()?;
        middle.prepare()?;
        source.forward_invalidation(&middle);

        source.invalidate();
        assert!(middle.is_invalidated());
        assert!(outer.is_invalidated());
        Ok(())
    }

    #[test]
    fn older_ticket_cannot_erase_a_newer_link_or_lower_the_invalidated_bound()
    -> Result<(), ReaderError> {
        let mut source = ReadLookahead::new();
        let old = source.clone();
        let first = ReadLookahead::new();
        source.forward_invalidation(&first);
        source.consume();
        source.prepare()?;
        let second = ReadLookahead::new();
        source.forward_invalidation(&second);

        old.invalidate();
        assert!(first.is_invalidated());
        assert!(!second.is_invalidated());
        assert!(!source.is_invalidated());
        source.invalidate();
        assert!(second.is_invalidated());
        old.invalidate();
        assert!(source.is_invalidated());
        Ok(())
    }

    #[test]
    fn retirement_transfers_only_links_covered_by_retired_ticket() -> Result<(), ReaderError> {
        let mut source = ReadLookahead::new();
        let old = source.clone();
        let first = ReadLookahead::new();
        let second = ReadLookahead::new();
        source.forward_invalidation(&first);
        source.consume();
        source.prepare()?;
        source.forward_invalidation(&second);
        drop(source);
        assert!(old.is_unshared());
        let Ok(links) = old.retire_unshared() else {
            return Err(ReaderError::with_category(FailureCategory::Invariant));
        };
        let mut links = links;
        assert!(links.next().is_some_and(|link| link.same_decorator(&first)));
        assert!(links.next().is_none());
        assert!(!first.is_invalidated());
        assert!(!second.is_invalidated());
        Ok(())
    }

    #[test]
    fn repeated_forwarding_reuses_one_slot_per_destination_decorator() -> Result<(), ReaderError> {
        let mut source = ReadLookahead::new();
        let mut destination = ReadLookahead::new();
        let other = ReadLookahead::new();
        source.forward_invalidation(&other);
        for _ in 0..128 {
            source.forward_invalidation(&destination);
            source.consume();
            destination.consume();
            source.prepare()?;
            destination.prepare()?;
        }
        source.forward_invalidation(&destination);
        assert_eq!(
            source
                .progress
                .forwarded
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len(),
            2
        );
        source.invalidate();
        assert!(destination.is_invalidated());
        assert!(other.is_invalidated());
        assert!(
            source
                .progress
                .forwarded
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty()
        );
        Ok(())
    }
}

/// One item-reader call outcome.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ReadOutcome<I> {
    /// The next input item.
    Item(I),
    /// The source is exhausted normally.
    EndOfInput,
    /// Cooperative stop was observed before another item was produced.
    Stopped,
}

/// A stateful asynchronous item source.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not an OxideBatch item reader for `{I}`",
    label = "this component cannot read `{I}`",
    note = "implement `ItemReader<{I}>` with `async fn read(&mut self, context: ReadContext<'_>)`",
    note = "the returned future must be `Send`: do not hold a non-`Send` value across an await"
)]
pub trait ItemReader<I>: Send {
    /// Reads at most one item while borrowing the reader and call scope.
    fn read<'a>(
        &'a mut self,
        context: ReadContext<'a>,
    ) -> impl Future<Output = Result<ReadOutcome<I>, ReaderError>> + Send + 'a;
}

/// Borrowed call state for a processor.
#[derive(Clone, Copy, Debug)]
pub struct ProcessContext<'a> {
    stop: &'a StopToken,
}

impl<'a> ProcessContext<'a> {
    /// Constructs a processor call scope.
    #[must_use]
    pub const fn new(stop: &'a StopToken) -> Self {
        Self { stop }
    }

    /// Borrows the cooperative stop token.
    #[must_use]
    pub const fn stop_token(self) -> &'a StopToken {
        self.stop
    }
}

/// One item-processor call outcome.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ProcessOutcome<O> {
    /// An output item was produced.
    Item(O),
    /// The input was intentionally filtered without producing output.
    Filtered,
    /// Cooperative stop was observed before output was produced.
    Stopped,
}

/// A shared asynchronous item transformer.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not an OxideBatch item processor from `{I}` to `{O}`",
    label = "this component cannot process `{I}` into `{O}`",
    note = "implement `ItemProcessor<{I}, {O}>` with `async fn process(&self, item: &{I}, context: ProcessContext<'_>)`",
    note = "a processor is shared across the chunk, so it takes `&self` and must be `Sync`"
)]
pub trait ItemProcessor<I, O>: Send + Sync {
    /// Processes one borrowed item.
    fn process<'a>(
        &'a self,
        item: &'a I,
        context: ProcessContext<'a>,
    ) -> impl Future<Output = Result<ProcessOutcome<O>, ProcessorError>> + Send + 'a;
}

/// A stable, driver-neutral bound-value type for enlisted business statements.
///
/// Temporal, decimal, and UUID variants carry framework-owned semantic tags and
/// lexical values. Database-specific components translate those tags into their
/// own bind/cast representation; driver types never cross this boundary.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct BusinessValue<'a>(BusinessValueInner<'a>);

#[derive(Clone, Copy, Eq, PartialEq)]
enum BusinessValueInner<'a> {
    Text(&'a str),
    Bytes(&'a [u8]),
    I64(i64),
    Bool(bool),
    Date(&'a str),
    Time(&'a str),
    Timestamp(&'a str),
    TimestampTz(&'a str),
    Decimal(&'a str),
    Uuid(&'a str),
    Null(Option<BusinessValueKind>),
}

impl<'a> BusinessValue<'a> {
    /// Constructs a borrowed UTF-8 value.
    #[must_use]
    pub const fn text(value: &'a str) -> Self {
        Self(BusinessValueInner::Text(value))
    }

    /// Constructs a borrowed byte value.
    #[must_use]
    pub const fn bytes(value: &'a [u8]) -> Self {
        Self(BusinessValueInner::Bytes(value))
    }

    /// Constructs a signed integer value.
    #[must_use]
    pub const fn i64(value: i64) -> Self {
        Self(BusinessValueInner::I64(value))
    }

    /// Constructs a boolean value.
    #[must_use]
    pub const fn boolean(value: bool) -> Self {
        Self(BusinessValueInner::Bool(value))
    }

    /// Constructs an ISO-8601 calendar date (`YYYY-MM-DD`).
    #[must_use]
    pub const fn date(value: &'a str) -> Self {
        Self(BusinessValueInner::Date(value))
    }

    /// Constructs an ISO-8601 local time (`HH:MM:SS[.fraction]`) with no offset.
    #[must_use]
    pub const fn time(value: &'a str) -> Self {
        Self(BusinessValueInner::Time(value))
    }

    /// Constructs an ISO-8601 local timestamp
    /// (`YYYY-MM-DDTHH:MM:SS[.fraction]`) with no offset.
    #[must_use]
    pub const fn timestamp(value: &'a str) -> Self {
        Self(BusinessValueInner::Timestamp(value))
    }

    /// Constructs an RFC 3339 timestamp carrying an explicit UTC offset.
    ///
    /// This is the portable instant-bearing timestamp kind. A concrete adapter
    /// maps it to its own timestamp-with-time-zone representation.
    #[must_use]
    pub const fn timestamp_tz(value: &'a str) -> Self {
        Self(BusinessValueInner::TimestampTz(value))
    }

    /// Constructs a base-10 decimal lexical value.
    ///
    /// Concrete adapters must reject malformed or unsupported precision rather
    /// than silently reinterpret the value.
    #[must_use]
    pub const fn decimal(value: &'a str) -> Self {
        Self(BusinessValueInner::Decimal(value))
    }

    /// Constructs a canonical hyphenated UUID lexical value.
    #[must_use]
    pub const fn uuid(value: &'a str) -> Self {
        Self(BusinessValueInner::Uuid(value))
    }

    /// Constructs an untyped database null value.
    #[must_use]
    pub const fn null() -> Self {
        Self(BusinessValueInner::Null(None))
    }

    /// Constructs a database null carrying a portable target-type hint.
    ///
    /// The hint lets database components preserve typed-null semantics without
    /// exposing a concrete driver type. Passing `BusinessValueKind::Null` is
    /// equivalent to an untyped null.
    #[must_use]
    pub const fn null_of(kind: BusinessValueKind) -> Self {
        Self(BusinessValueInner::Null(Some(kind)))
    }

    /// Returns the stable value kind.
    #[must_use]
    pub const fn kind(self) -> BusinessValueKind {
        match self.0 {
            BusinessValueInner::Text(_) => BusinessValueKind::Text,
            BusinessValueInner::Bytes(_) => BusinessValueKind::Bytes,
            BusinessValueInner::I64(_) => BusinessValueKind::I64,
            BusinessValueInner::Bool(_) => BusinessValueKind::Bool,
            BusinessValueInner::Date(_) => BusinessValueKind::Date,
            BusinessValueInner::Time(_) => BusinessValueKind::Time,
            BusinessValueInner::Timestamp(_) => BusinessValueKind::Timestamp,
            BusinessValueInner::TimestampTz(_) => BusinessValueKind::TimestampTz,
            BusinessValueInner::Decimal(_) => BusinessValueKind::Decimal,
            BusinessValueInner::Uuid(_) => BusinessValueKind::Uuid,
            BusinessValueInner::Null(_) => BusinessValueKind::Null,
        }
    }

    /// Borrows the UTF-8 value when present.
    #[must_use]
    pub const fn as_text(self) -> Option<&'a str> {
        match self.0 {
            BusinessValueInner::Text(value) => Some(value),
            _ => None,
        }
    }

    /// Borrows the byte value when present.
    #[must_use]
    pub const fn as_bytes(self) -> Option<&'a [u8]> {
        match self.0 {
            BusinessValueInner::Bytes(value) => Some(value),
            _ => None,
        }
    }

    /// Returns the signed integer when present.
    #[must_use]
    pub const fn as_i64(self) -> Option<i64> {
        match self.0 {
            BusinessValueInner::I64(value) => Some(value),
            _ => None,
        }
    }

    /// Returns the boolean when present.
    #[must_use]
    pub const fn as_bool(self) -> Option<bool> {
        match self.0 {
            BusinessValueInner::Bool(value) => Some(value),
            _ => None,
        }
    }

    /// Borrows the calendar-date lexical value when present.
    #[must_use]
    pub const fn as_date(self) -> Option<&'a str> {
        match self.0 {
            BusinessValueInner::Date(value) => Some(value),
            _ => None,
        }
    }

    /// Borrows the local-time lexical value when present.
    #[must_use]
    pub const fn as_time(self) -> Option<&'a str> {
        match self.0 {
            BusinessValueInner::Time(value) => Some(value),
            _ => None,
        }
    }

    /// Borrows the local-timestamp lexical value when present.
    #[must_use]
    pub const fn as_timestamp(self) -> Option<&'a str> {
        match self.0 {
            BusinessValueInner::Timestamp(value) => Some(value),
            _ => None,
        }
    }

    /// Borrows the offset-bearing timestamp lexical value when present.
    #[must_use]
    pub const fn as_timestamp_tz(self) -> Option<&'a str> {
        match self.0 {
            BusinessValueInner::TimestampTz(value) => Some(value),
            _ => None,
        }
    }

    /// Borrows the decimal lexical value when present.
    #[must_use]
    pub const fn as_decimal(self) -> Option<&'a str> {
        match self.0 {
            BusinessValueInner::Decimal(value) => Some(value),
            _ => None,
        }
    }

    /// Borrows the UUID lexical value when present.
    #[must_use]
    pub const fn as_uuid(self) -> Option<&'a str> {
        match self.0 {
            BusinessValueInner::Uuid(value) => Some(value),
            _ => None,
        }
    }

    /// Returns the target kind carried by a typed null, when present.
    #[must_use]
    pub const fn null_kind(self) -> Option<BusinessValueKind> {
        match self.0 {
            BusinessValueInner::Null(None | Some(BusinessValueKind::Null)) => None,
            BusinessValueInner::Null(Some(kind)) => Some(kind),
            _ => None,
        }
    }
}

impl fmt::Debug for BusinessValue<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BusinessValue")
            .field("kind", &self.kind())
            .field("value", &"<redacted>")
            .finish()
    }
}

/// Stable discriminator for a bound business value.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[non_exhaustive]
pub enum BusinessValueKind {
    /// UTF-8 text.
    Text,
    /// Arbitrary bytes.
    Bytes,
    /// Signed 64-bit integer.
    I64,
    /// Boolean.
    Bool,
    /// ISO-8601 calendar date.
    Date,
    /// ISO-8601 local time without an offset.
    Time,
    /// ISO-8601 local timestamp without an offset.
    Timestamp,
    /// RFC 3339 timestamp carrying an explicit UTC offset.
    TimestampTz,
    /// Base-10 arbitrary-precision decimal lexical value.
    Decimal,
    /// Canonical hyphenated UUID lexical value.
    Uuid,
    /// Database null.
    Null,
}

/// A parameterized business write borrowed for one transaction call.
pub struct BusinessStatement<'a> {
    text: &'a str,
    values: &'a [BusinessValue<'a>],
}

impl<'a> BusinessStatement<'a> {
    /// Constructs a statement from SQL text and separately bound values.
    ///
    /// The `PostgreSQL` adapter binds every value; it never interpolates these
    /// values into `text`.
    #[must_use]
    pub const fn new(text: &'a str, values: &'a [BusinessValue<'a>]) -> Self {
        Self { text, values }
    }

    /// Borrows statement text for the authorized database adapter.
    #[must_use]
    pub const fn text(&self) -> &'a str {
        self.text
    }

    /// Borrows separately bound values.
    #[must_use]
    pub const fn values(&self) -> &'a [BusinessValue<'a>] {
        self.values
    }
}

impl fmt::Debug for BusinessStatement<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BusinessStatement")
            .field("text", &"<redacted>")
            .field("value_count", &self.values.len())
            .finish()
    }
}

/// Successful effect from one enlisted business statement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BusinessWriteResult {
    rows_affected: u64,
}

impl BusinessWriteResult {
    /// Constructs a result reported by a transaction adapter.
    #[must_use]
    pub const fn new(rows_affected: u64) -> Self {
        Self { rows_affected }
    }

    /// Returns the database-reported affected-row count.
    #[must_use]
    pub const fn rows_affected(self) -> u64 {
        self.rows_affected
    }
}

/// OxideBatch-owned port for the currently enlisted business transaction.
///
/// The durable adapter owns the concrete transaction and lends this port to a
/// writer only for the call. `SQLx` pool, connection, row, error, and transaction
/// types do not cross this boundary.
pub trait BusinessTransaction: Send {
    /// Executes one parameterized business write.
    fn execute<'a>(
        &'a mut self,
        statement: BusinessStatement<'a>,
    ) -> BoxFuture<'a, Result<BusinessWriteResult, BusinessTransactionError>>;
}

/// One bounded inbound-delivery guard request staged in the open chunk transaction.
///
/// The identities are runtime-only opaque bytes. Their canonicalization and
/// maximum encoded sizes are defined by the selected Gate-B contract and the
/// negotiated repository capability profile; an enlistment implementation must
/// reject values outside those bounds rather than truncate or reinterpret them.
pub struct GateBInboxGuard<'a> {
    inbound_identity: &'a [u8],
    request_identity: &'a [u8],
}

impl<'a> GateBInboxGuard<'a> {
    /// Constructs one runtime inbound guard request.
    #[must_use]
    pub const fn new(inbound_identity: &'a [u8], request_identity: &'a [u8]) -> Self {
        Self {
            inbound_identity,
            request_identity,
        }
    }

    /// Borrows the restart-stable inbound identity.
    #[must_use]
    pub const fn inbound_identity(&self) -> &'a [u8] {
        self.inbound_identity
    }

    /// Borrows the canonical request identity.
    #[must_use]
    pub const fn request_identity(&self) -> &'a [u8] {
        self.request_identity
    }
}

impl fmt::Debug for GateBInboxGuard<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GateBInboxGuard")
            .field("inbound_identity_bytes", &self.inbound_identity.len())
            .field("request_identity_bytes", &self.request_identity.len())
            .finish()
    }
}

/// Outcome of transaction-scoped `InboxDedup` guarding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum GateBInboxGuardOutcome {
    /// No matching durable marker exists in this transaction's authority.
    FirstDelivery,
    /// The same inbound and request identities are already protected.
    DuplicateSameRequest,
    /// The inbound identity exists with a conflicting request identity.
    Conflict,
}

/// One durable effect-intent request staged in the open chunk transaction.
///
/// Request, destination, and provider-binding identities remain opaque and are
/// never rendered by this type. Their bounds come from the selected portable
/// contract and negotiated repository profile rather than from a second set of
/// hard-coded runtime limits.
pub struct GateBEffectIntent<'a> {
    effect_id: &'a EffectId,
    request_identity: &'a [u8],
    destination_identity: &'a [u8],
    provider_key_binding: Option<&'a [u8]>,
}

impl<'a> GateBEffectIntent<'a> {
    /// Constructs one transaction-scoped durable effect intent.
    #[must_use]
    pub const fn new(
        effect_id: &'a EffectId,
        request_identity: &'a [u8],
        destination_identity: &'a [u8],
        provider_key_binding: Option<&'a [u8]>,
    ) -> Self {
        Self {
            effect_id,
            request_identity,
            destination_identity,
            provider_key_binding,
        }
    }

    /// Borrows the replay-stable logical effect identity.
    #[must_use]
    pub const fn effect_id(&self) -> &'a EffectId {
        self.effect_id
    }

    /// Borrows the canonical request identity.
    #[must_use]
    pub const fn request_identity(&self) -> &'a [u8] {
        self.request_identity
    }

    /// Borrows the logical destination/operation identity.
    #[must_use]
    pub const fn destination_identity(&self) -> &'a [u8] {
        self.destination_identity
    }

    /// Borrows the provider-key binding identity when the selected profile uses one.
    #[must_use]
    pub const fn provider_key_binding(&self) -> Option<&'a [u8]> {
        self.provider_key_binding
    }
}

impl fmt::Debug for GateBEffectIntent<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GateBEffectIntent")
            .field("effect_id", self.effect_id)
            .field("request_identity_bytes", &self.request_identity.len())
            .field(
                "destination_identity_bytes",
                &self.destination_identity.len(),
            )
            .field(
                "provider_key_binding_bytes",
                &self.provider_key_binding.map(<[u8]>::len),
            )
            .finish()
    }
}

/// One bounded outbound obligation staged in the open chunk transaction.
///
/// The encoded obligation is runtime persistence material, not definition
/// identity. Its maximum encoded size is negotiated by the repository
/// capability profile and must be enforced by the enlistment implementation.
pub struct GateBOutboxObligation<'a> {
    effect_id: &'a EffectId,
    destination_identity: &'a [u8],
    encoded_obligation: &'a [u8],
}

impl<'a> GateBOutboxObligation<'a> {
    /// Constructs one transaction-scoped outbound obligation.
    #[must_use]
    pub const fn new(
        effect_id: &'a EffectId,
        destination_identity: &'a [u8],
        encoded_obligation: &'a [u8],
    ) -> Self {
        Self {
            effect_id,
            destination_identity,
            encoded_obligation,
        }
    }

    /// Borrows the logical effect identity.
    #[must_use]
    pub const fn effect_id(&self) -> &'a EffectId {
        self.effect_id
    }

    /// Borrows the logical destination identity.
    #[must_use]
    pub const fn destination_identity(&self) -> &'a [u8] {
        self.destination_identity
    }

    /// Borrows the adapter-neutral encoded obligation.
    #[must_use]
    pub const fn encoded_obligation(&self) -> &'a [u8] {
        self.encoded_obligation
    }
}

impl fmt::Debug for GateBOutboxObligation<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GateBOutboxObligation")
            .field("effect_id", self.effect_id)
            .field(
                "destination_identity_bytes",
                &self.destination_identity.len(),
            )
            .field("encoded_obligation_bytes", &self.encoded_obligation.len())
            .finish()
    }
}

/// Result of idempotently staging one Gate-B durable record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum GateBEnlistmentOutcome {
    /// The record was created or already matched the same immutable identity.
    CreatedOrMatching,
    /// The stable identity exists with incompatible content.
    Conflict,
}

/// Stable, value-redacted Gate-B enlistment failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum GateBEnlistmentError {
    /// This transaction exposes no Gate-B enlistment capability.
    Unsupported,
    /// The transaction's certified capability profile cannot satisfy the request.
    IncompatibleCapability,
    /// The selected repository profile's bounded record/count limit would be exceeded.
    LimitExceeded,
    /// Adapter infrastructure failed before a successful chunk commit became authoritative.
    Infrastructure,
    /// Cooperative cancellation interrupted the enlistment operation.
    Cancelled,
}

impl fmt::Display for GateBEnlistmentError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Unsupported => "chunk transaction does not expose Gate-B enlistment",
            Self::IncompatibleCapability => {
                "chunk transaction Gate-B capability is incompatible with the request"
            }
            Self::LimitExceeded => "chunk transaction Gate-B bound was exceeded",
            Self::Infrastructure => "chunk transaction Gate-B enlistment failed",
            Self::Cancelled => "chunk transaction Gate-B enlistment was cancelled",
        })
    }
}

impl Error for GateBEnlistmentError {}

/// Transaction-scoped Gate-B persistence port owned by the real chunk transaction.
///
/// Every successful operation is provisional until the enclosing
/// [`ChunkTransaction`] commits. Rollback discards the staged Gate-B records,
/// and an unknown final commit remains governed by
/// [`ChunkTransactionError::CommitOutcomeUnknown`]. Implementations must use the
/// same physical correctness transaction as protected business/progress state;
/// an independent pre/post repository write does not satisfy this contract.
pub trait GateBEnlistment: Send {
    /// Guards one inbound identity before the protected local mutation.
    fn guard_inbox<'a>(
        &'a mut self,
        guard: GateBInboxGuard<'a>,
    ) -> BoxFuture<'a, Result<GateBInboxGuardOutcome, GateBEnlistmentError>>;

    /// Ensures one durable effect intent exists with matching immutable identity.
    fn ensure_effect_intent<'a>(
        &'a mut self,
        intent: GateBEffectIntent<'a>,
    ) -> BoxFuture<'a, Result<GateBEnlistmentOutcome, GateBEnlistmentError>>;

    /// Enqueues one outbound obligation in the same chunk transaction.
    fn enqueue_outbox<'a>(
        &'a mut self,
        obligation: GateBOutboxObligation<'a>,
    ) -> BoxFuture<'a, Result<GateBEnlistmentOutcome, GateBEnlistmentError>>;
}

/// Additive writer view over resources owned by one open [`ChunkTransaction`].
///
/// The view exists so a transaction implementation can lend disjoint business
/// and Gate-B ports together without the runtime borrowing the transaction
/// object twice. Existing business-only implementations continue to use the
/// default [`ChunkTransaction::writer_resources`] implementation.
pub struct ChunkWriterResources<'a> {
    business_transaction: Option<&'a mut dyn BusinessTransaction>,
    gate_b_enlistment: Option<&'a mut dyn GateBEnlistment>,
}

impl<'a> ChunkWriterResources<'a> {
    /// Constructs a writer resource view from the ports owned by one transaction.
    #[must_use]
    pub const fn new(
        business_transaction: Option<&'a mut dyn BusinessTransaction>,
        gate_b_enlistment: Option<&'a mut dyn GateBEnlistment>,
    ) -> Self {
        Self {
            business_transaction,
            gate_b_enlistment,
        }
    }

    /// Reborrows the enlisted business transaction when present.
    #[must_use]
    pub fn business_transaction(&mut self) -> Option<&mut (dyn BusinessTransaction + 'a)> {
        self.business_transaction.as_deref_mut()
    }

    /// Reborrows the transaction-scoped Gate-B enlistment when present.
    #[must_use]
    pub fn gate_b_enlistment(&mut self) -> Option<&mut (dyn GateBEnlistment + 'a)> {
        self.gate_b_enlistment.as_deref_mut()
    }

    /// Returns whether the legacy business-transaction port is present.
    #[must_use]
    pub const fn is_enlisted(&self) -> bool {
        self.business_transaction.is_some()
    }

    /// Returns whether this writer call can stage Gate-B records.
    #[must_use]
    pub const fn has_gate_b_enlistment(&self) -> bool {
        self.gate_b_enlistment.is_some()
    }
}

impl fmt::Debug for ChunkWriterResources<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ChunkWriterResources")
            .field("business_enlisted", &self.business_transaction.is_some())
            .field("gate_b_enlisted", &self.gate_b_enlistment.is_some())
            .finish()
    }
}

/// Evidence returned after one chunk transaction is known to have committed.
///
/// The receipt owns the durable checkpoint and execution context so
/// post-commit observers cannot borrow adapter-internal transaction state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChunkCommitReceipt {
    checkpoint: Checkpoint,
    execution_context: ExecutionContext,
}

impl ChunkCommitReceipt {
    /// Constructs committed durable-state evidence.
    #[must_use]
    pub const fn new(checkpoint: Checkpoint, execution_context: ExecutionContext) -> Self {
        Self {
            checkpoint,
            execution_context,
        }
    }

    /// Borrows the committed reader checkpoint.
    #[must_use]
    pub const fn checkpoint(&self) -> &Checkpoint {
        &self.checkpoint
    }

    /// Borrows the committed execution context.
    #[must_use]
    pub const fn execution_context(&self) -> &ExecutionContext {
        &self.execution_context
    }
}

/// Stable, payload-redacted chunk-transaction failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ChunkTransactionError {
    /// The operation is known not to have committed.
    NotCommitted,
    /// The adapter cannot determine whether commit reached durable storage.
    CommitOutcomeUnknown,
    /// The adapter does not support committing component state.
    ///
    /// Returned only when [`ItemStream`](crate::ItemStream)s are registered
    /// against a [`ChunkTransaction`] whose
    /// [`commit_with_component_state`](ChunkTransaction::commit_with_component_state)
    /// override is missing; an adapter that supports no streams at all never
    /// observes this variant.
    ComponentStateUnsupported,
}

impl fmt::Display for ChunkTransactionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::NotCommitted => "chunk transaction did not commit",
            Self::CommitOutcomeUnknown => "chunk transaction commit outcome is unknown",
            Self::ComponentStateUnsupported => {
                "chunk transaction does not support committing component state"
            }
        })
    }
}

impl Error for ChunkTransactionError {}

/// The fault-tolerance progress one chunk commit makes authoritative.
///
/// The values are deltas contributed by a single chunk attempt. A durable
/// adapter adds them to the committed totals it read when the transaction
/// began, so replaying an uncommitted chunk after a crash cannot double-count.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub struct ChunkFaultProgress {
    skips: SkipCounts,
    no_rollbacks: u64,
}

impl ChunkFaultProgress {
    /// The progress of a chunk that accepted no skip.
    pub const NONE: Self = Self {
        skips: SkipCounts::ZERO,
        no_rollbacks: 0,
    };

    /// Constructs the delta contributed by one chunk attempt.
    #[must_use]
    pub const fn new(skips: SkipCounts, no_rollbacks: u64) -> Self {
        Self {
            skips,
            no_rollbacks,
        }
    }

    /// Returns the per-phase skips this chunk accepted.
    #[must_use]
    pub const fn skips(self) -> SkipCounts {
        self.skips
    }

    /// Returns the accepted commit-safe skips this chunk committed.
    #[must_use]
    pub const fn no_rollbacks(self) -> u64 {
        self.no_rollbacks
    }
}

/// One adapter-owned transaction for a bounded chunk attempt.
///
/// The runtime invokes the writer while this value is open, then commits the
/// supplied checked counters or rolls the transaction back. Implementations
/// keep database-driver and serialization types private.
pub trait ChunkTransaction: Send {
    /// Reborrows an enlisted business transaction when the selected delivery
    /// mode supports same-resource atomicity.
    fn business_transaction(&mut self) -> Option<&mut dyn BusinessTransaction>;

    /// Reborrows transaction-scoped Gate-B enlistment when this transaction certifies it.
    ///
    /// Existing transaction implementations retain the no-capability default.
    /// Callers that require Gate-B semantics must fail closed instead of
    /// interpreting `None` as permission to perform an independent repository write.
    fn gate_b_enlistment(&mut self) -> Option<&mut dyn GateBEnlistment> {
        None
    }

    /// Requires transaction-scoped Gate-B enlistment or returns a typed unsupported failure.
    ///
    /// # Errors
    ///
    /// Returns [`GateBEnlistmentError::Unsupported`] when this transaction
    /// exposes no Gate-B enlistment capability.
    fn require_gate_b_enlistment(
        &mut self,
    ) -> Result<&mut dyn GateBEnlistment, GateBEnlistmentError> {
        self.gate_b_enlistment()
            .ok_or(GateBEnlistmentError::Unsupported)
    }

    /// Lends all writer-visible ports through one borrow of the chunk transaction.
    ///
    /// The default preserves every existing business-only implementation.
    /// A Gate-B-capable transaction overrides this method to borrow its disjoint
    /// business and Gate-B fields together and return them in one view.
    fn writer_resources(&mut self) -> ChunkWriterResources<'_> {
        ChunkWriterResources::new(self.business_transaction(), None)
    }

    /// Commits business work and the supplied progress, returning the durable
    /// checkpoint and context that became authoritative.
    ///
    /// `fault` carries the skips this chunk accepted. A durable adapter also
    /// clears the retained fault state of the superseded checkpoint generation
    /// in this transaction, so a skip, its counters, and the checkpoint that
    /// makes it authoritative commit or roll back together.
    fn commit(
        &mut self,
        counts: ChunkCounts,
        fault: ChunkFaultProgress,
    ) -> BoxFuture<'_, Result<ChunkCommitReceipt, ChunkTransactionError>>;

    /// Commits business work, progress, and per-namespace
    /// [`ItemStream`](crate::ItemStream) candidate state as one atomic
    /// outcome.
    ///
    /// The default delegates to [`commit`](Self::commit) and ignores
    /// `component_state` when it is empty, so every existing implementor is
    /// unaffected. An adapter that supports [`ItemStream`](crate::ItemStream)
    /// registration overrides this method to bind each candidate envelope
    /// into the same transaction/statement as the existing commit, never a
    /// second connection or transaction. A caller must not register a stream
    /// against a transaction manager whose commit does not override this: the
    /// default rejects a nonempty `component_state` with
    /// [`ChunkTransactionError::ComponentStateUnsupported`] rather than
    /// silently dropping it.
    fn commit_with_component_state<'a>(
        &'a mut self,
        counts: ChunkCounts,
        fault: ChunkFaultProgress,
        component_state: &'a [ComponentStateEnvelope],
    ) -> BoxFuture<'a, Result<ChunkCommitReceipt, ChunkTransactionError>> {
        if component_state.is_empty() {
            self.commit(counts, fault)
        } else {
            Box::pin(std::future::ready(Err(
                ChunkTransactionError::ComponentStateUnsupported,
            )))
        }
    }

    /// Reads and validates the durably persisted fault-state envelope through
    /// this open chunk transaction's own connection when the adapter supports
    /// in-transaction retry lookups.
    ///
    /// Returns `Ok(None)` by default for transactions that do not share a
    /// connection pool with a durable [`crate::FaultStateStore`], signaling
    /// the caller to fall back to [`crate::FaultStateStore::reserved_ordinal`].
    /// Returning `Ok(Some(...))` performs a live, transaction-scoped read
    /// validated against `retry_limit`, `state_limit`, and the durable
    /// checkpoint generation digest without acquiring a second pool
    /// connection; returning `Err(...)` surfaces storage or integrity failure
    /// directly so the runtime fails closed.
    fn load_fault_state(
        &mut self,
        _context: ChunkTransactionContext,
        _retry_limit: crate::RetryLimit,
        _state_limit: crate::RetryStateLimit,
    ) -> BoxFuture<'_, Result<Option<crate::FaultStateEnvelope>, crate::FaultStateError>> {
        Box::pin(std::future::ready(Ok(None)))
    }

    /// Rolls back all provisional work in this chunk attempt.
    fn rollback(&mut self) -> BoxFuture<'_, Result<(), ChunkTransactionError>>;
}

/// Repository execution identity for one launched chunk transaction.
///
/// Standalone chunk execution has no durable execution graph and therefore
/// uses [`ChunkTransactionManager::begin`]. The repository-backed launcher
/// supplies this context through [`ChunkTransactionManager::begin_for`].
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct ChunkTransactionContext {
    job_execution_id: JobExecutionId,
    step_execution_id: StepExecutionId,
}

impl ChunkTransactionContext {
    /// Constructs a durable chunk-transaction scope.
    #[must_use]
    pub const fn new(job_execution_id: JobExecutionId, step_execution_id: StepExecutionId) -> Self {
        Self {
            job_execution_id,
            step_execution_id,
        }
    }

    /// Returns the enclosing job execution.
    #[must_use]
    pub const fn job_execution_id(self) -> JobExecutionId {
        self.job_execution_id
    }

    /// Returns the step execution whose progress is committed.
    #[must_use]
    pub const fn step_execution_id(self) -> StepExecutionId {
        self.step_execution_id
    }
}

/// Committed step progress one chunk-step attempt inherits.
///
/// A restart resumes bounded policy limits and stable retry-key identity from
/// the durable state its attempt inherited, so a retry budget is not refilled
/// by restarting the process.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub struct InheritedStepProgress {
    read_ordinal: u64,
    checkpoint_digest: [u8; 32],
    fault: FaultProgress,
}

impl InheritedStepProgress {
    /// The progress a standalone or first-attempt chunk step inherits.
    pub const NONE: Self = Self {
        read_ordinal: 0,
        checkpoint_digest: [0; 32],
        fault: FaultProgress::NONE,
    };

    /// Constructs inherited progress from durable step state.
    #[must_use]
    pub const fn new(read_ordinal: u64, checkpoint_digest: [u8; 32], fault: FaultProgress) -> Self {
        Self {
            read_ordinal,
            checkpoint_digest,
            fault,
        }
    }

    /// Returns the stable reader ordinal the next chunk continues from.
    #[must_use]
    pub const fn read_ordinal(self) -> u64 {
        self.read_ordinal
    }

    /// Returns the digest of the last committed checkpoint.
    ///
    /// Retry keys are derived from this generation, so an inherited digest
    /// makes a reserved ordinal resumable after restart.
    #[must_use]
    pub const fn checkpoint_digest(self) -> [u8; 32] {
        self.checkpoint_digest
    }

    /// Returns the inherited committed fault-tolerance totals.
    #[must_use]
    pub const fn fault(self) -> FaultProgress {
        self.fault
    }
}

/// Begins isolated adapter-owned chunk transactions.
pub trait ChunkTransactionManager: Send + Sync {
    /// Starts one transaction for a bounded chunk attempt.
    fn begin(&self)
    -> BoxFuture<'_, Result<Box<dyn ChunkTransaction + '_>, ChunkTransactionError>>;

    /// Returns the durable progress this step attempt inherits.
    ///
    /// The default suits managers without durable state. A durable adapter
    /// overrides it and fails closed rather than restarting bounded policy
    /// limits from zero.
    fn inherited_progress(
        &self,
        _context: ChunkTransactionContext,
    ) -> BoxFuture<'_, Result<InheritedStepProgress, ChunkTransactionError>> {
        Box::pin(std::future::ready(Ok(InheritedStepProgress::NONE)))
    }

    /// Returns the last committed [`ItemStream`](crate::ItemStream) envelopes
    /// this step attempt inherits, one per registered namespace.
    ///
    /// The default suits managers without durable component state. A durable
    /// adapter overrides it and fails closed rather than silently reporting
    /// no committed state for a namespace that has one.
    fn inherited_component_state(
        &self,
        _context: ChunkTransactionContext,
    ) -> BoxFuture<'_, Result<Vec<ComponentStateEnvelope>, ChunkTransactionError>> {
        Box::pin(std::future::ready(Ok(Vec::new())))
    }

    /// Starts one transaction bound to a durable repository execution.
    ///
    /// The default preserves managers that do not need repository identity.
    /// Durable adapters override this method and reject unbound
    /// [`Self::begin`] calls rather than guessing an execution target.
    fn begin_for(
        &self,
        _context: ChunkTransactionContext,
    ) -> BoxFuture<'_, Result<Box<dyn ChunkTransaction + '_>, ChunkTransactionError>> {
        self.begin()
    }
}

/// Correctness-relevant durable outcome knowledge carried by a redacted failure.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum FailureOutcome {
    /// The adapter knows the failed operation did not commit.
    KnownNotCommitted,
    /// The adapter cannot prove whether the operation became durable.
    Unknown,
}

/// A bounded five-byte `SQLSTATE` code safe to expose without a driver error object.
///
/// Construction accepts exactly five `ASCII` uppercase letters or digits. Raw
/// database messages, SQL, bound values, connection details, and other driver
/// diagnostics are intentionally not represented by this type.
#[derive(Clone, Copy, Eq, Hash, PartialEq)]
pub struct SqlStateCode([u8; 5]);

impl SqlStateCode {
    /// Validates and copies one `SQLSTATE` code.
    #[must_use]
    pub fn new(value: &str) -> Option<Self> {
        let bytes = value.as_bytes();
        if bytes.len() != 5
            || !bytes
                .iter()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
        {
            return None;
        }
        let mut code = [0_u8; 5];
        code.copy_from_slice(bytes);
        Some(Self(code))
    }

    /// Returns the validated five-byte representation.
    #[must_use]
    pub const fn bytes(self) -> [u8; 5] {
        self.0
    }

    /// Tests this code against a string without allocating.
    #[must_use]
    pub fn matches(self, value: &str) -> bool {
        self.0.as_slice() == value.as_bytes()
    }
}

impl fmt::Debug for SqlStateCode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, formatter)
    }
}

impl fmt::Display for SqlStateCode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{}{}{}{}{}",
            char::from(self.0[0]),
            char::from(self.0[1]),
            char::from(self.0[2]),
            char::from(self.0[3]),
            char::from(self.0[4])
        )
    }
}

/// One bounded, reviewed backend code retained at a portable failure boundary.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum FailureCode {
    /// SQL-standard five-character state code.
    SqlState(SqlStateCode),
}

/// Stable, bounded, value-redacted provenance for a portable failure.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct FailureProvenance {
    outcome: FailureOutcome,
    code: Option<FailureCode>,
}

impl FailureProvenance {
    /// Constructs provenance with no backend code.
    #[must_use]
    pub const fn new(outcome: FailureOutcome) -> Self {
        Self {
            outcome,
            code: None,
        }
    }

    /// Constructs known-not-committed provenance with no backend code.
    #[must_use]
    pub const fn known_not_committed() -> Self {
        Self::new(FailureOutcome::KnownNotCommitted)
    }

    /// Constructs unknown-outcome provenance with no backend code.
    #[must_use]
    pub const fn unknown() -> Self {
        Self::new(FailureOutcome::Unknown)
    }

    /// Adds one bounded, reviewed backend code.
    #[must_use]
    pub const fn with_code(mut self, code: FailureCode) -> Self {
        self.code = Some(code);
        self
    }

    /// Returns the correctness-relevant outcome knowledge.
    #[must_use]
    pub const fn outcome(self) -> FailureOutcome {
        self.outcome
    }

    /// Returns the retained backend code, when one is available.
    #[must_use]
    pub const fn code(self) -> Option<FailureCode> {
        self.code
    }
}

/// Stable category for an enlisted-transaction failure.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum BusinessTransactionErrorKind {
    /// The transaction cannot safely continue after an infrastructure failure.
    Infrastructure,
    /// The statement was rejected permanently.
    Rejected,
    /// Cooperative cancellation interrupted the operation.
    Cancelled,
}

/// Stable, value-redacted enlisted-transaction failure.
///
/// The category remains driver-neutral. `FailureProvenance` may retain only
/// bounded, reviewed codes and outcome knowledge; raw driver diagnostics never
/// cross this boundary.
#[derive(Clone, Copy, Eq, PartialEq)]
#[non_exhaustive]
pub struct BusinessTransactionError {
    kind: BusinessTransactionErrorKind,
    provenance: FailureProvenance,
}

impl BusinessTransactionError {
    /// Source-compatible infrastructure value with no backend code.
    #[allow(
        non_upper_case_globals,
        reason = "preserves the former enum-variant spelling at the public boundary"
    )]
    pub const Infrastructure: Self = Self::with_provenance(
        BusinessTransactionErrorKind::Infrastructure,
        FailureProvenance::known_not_committed(),
    );

    /// Source-compatible permanent-rejection value with no backend code.
    #[allow(
        non_upper_case_globals,
        reason = "preserves the former enum-variant spelling at the public boundary"
    )]
    pub const Rejected: Self = Self::with_provenance(
        BusinessTransactionErrorKind::Rejected,
        FailureProvenance::known_not_committed(),
    );

    /// Source-compatible cancellation value with no backend code.
    #[allow(
        non_upper_case_globals,
        reason = "preserves the former enum-variant spelling at the public boundary"
    )]
    pub const Cancelled: Self = Self::with_provenance(
        BusinessTransactionErrorKind::Cancelled,
        FailureProvenance::known_not_committed(),
    );

    /// Constructs a value-redacted failure with explicit provenance.
    #[must_use]
    pub const fn with_provenance(
        kind: BusinessTransactionErrorKind,
        provenance: FailureProvenance,
    ) -> Self {
        Self { kind, provenance }
    }

    /// Returns the stable transaction-failure category.
    #[must_use]
    pub const fn kind(self) -> BusinessTransactionErrorKind {
        self.kind
    }

    /// Returns bounded, value-redacted provenance.
    #[must_use]
    pub const fn provenance(self) -> FailureProvenance {
        self.provenance
    }
}

impl fmt::Debug for BusinessTransactionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BusinessTransactionError")
            .field("kind", &self.kind)
            .field("provenance", &self.provenance)
            .finish()
    }
}

impl fmt::Display for BusinessTransactionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self.kind {
            BusinessTransactionErrorKind::Infrastructure => {
                "business transaction infrastructure failed"
            }
            BusinessTransactionErrorKind::Rejected => "business transaction statement was rejected",
            BusinessTransactionErrorKind::Cancelled => {
                "business transaction operation was cancelled"
            }
        })
    }
}

impl Error for BusinessTransactionError {}

/// Borrowed call state for a writer.
pub struct WriteContext<'a> {
    stop: &'a StopToken,
    resources: ChunkWriterResources<'a>,
}

impl<'a> WriteContext<'a> {
    /// Constructs a non-enlisted writer call scope.
    #[must_use]
    pub const fn non_transactional(stop: &'a StopToken) -> Self {
        Self {
            stop,
            resources: ChunkWriterResources::new(None, None),
        }
    }

    /// Constructs a writer call enlisted in an OxideBatch-owned business transaction.
    ///
    /// This source-compatible constructor intentionally supplies no Gate-B
    /// capability. The runtime uses [`Self::with_resources`] when the owning
    /// [`ChunkTransaction`] lends the additive combined resource view.
    #[must_use]
    pub fn enlisted(stop: &'a StopToken, transaction: &'a mut dyn BusinessTransaction) -> Self {
        Self {
            stop,
            resources: ChunkWriterResources::new(Some(transaction), None),
        }
    }

    /// Constructs a writer call from one transaction-owned combined resource view.
    #[must_use]
    pub const fn with_resources(stop: &'a StopToken, resources: ChunkWriterResources<'a>) -> Self {
        Self { stop, resources }
    }

    /// Borrows the cooperative stop token.
    #[must_use]
    pub const fn stop_token(&self) -> &'a StopToken {
        self.stop
    }

    /// Reborrows the enlisted business transaction when one is present.
    ///
    /// The method retains the pre-Gate-B source and semantic contract.
    #[must_use]
    pub fn transaction(&mut self) -> Option<&mut (dyn BusinessTransaction + 'a)> {
        self.resources.business_transaction()
    }

    /// Reborrows transaction-scoped Gate-B enlistment when the transaction supplies it.
    #[must_use]
    pub fn gate_b_enlistment(&mut self) -> Option<&mut (dyn GateBEnlistment + 'a)> {
        self.resources.gate_b_enlistment()
    }

    /// Requires the writer's Gate-B enlistment or fails closed.
    ///
    /// # Errors
    ///
    /// Returns [`GateBEnlistmentError::Unsupported`] when the writer context
    /// contains no transaction-scoped Gate-B enlistment.
    pub fn require_gate_b_enlistment(
        &mut self,
    ) -> Result<&mut (dyn GateBEnlistment + 'a), GateBEnlistmentError> {
        self.gate_b_enlistment()
            .ok_or(GateBEnlistmentError::Unsupported)
    }

    /// Returns whether this call participates in the legacy business transaction.
    #[must_use]
    pub const fn is_enlisted(&self) -> bool {
        self.resources.is_enlisted()
    }

    /// Returns whether this writer call may stage Gate-B records in the chunk transaction.
    #[must_use]
    pub const fn has_gate_b_enlistment(&self) -> bool {
        self.resources.has_gate_b_enlistment()
    }
}

impl fmt::Debug for WriteContext<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WriteContext")
            .field("stop_requested", &self.stop.is_stop_requested())
            .field("enlisted", &self.resources.is_enlisted())
            .finish()
    }
}

/// One item-writer call outcome.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum WriteOutcome {
    /// Every supplied item was accepted by the writer.
    Written,
    /// Cooperative stop was observed before the batch was accepted.
    Stopped,
}

/// A shared asynchronous batch writer.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not an OxideBatch item writer for `{I}`",
    label = "this component cannot write `{I}`",
    note = "implement `ItemWriter<{I}>` with `async fn write(&self, items: &[{I}], context: WriteContext<'_>)`",
    note = "a writer that delegates to another component must tie its lifetimes: `async fn write<'a>(&'a self, items: &'a [{I}], context: WriteContext<'a>)`"
)]
pub trait ItemWriter<I>: Send + Sync {
    /// Writes one borrowed, nonempty batch.
    ///
    /// A durable step supplies an enlisted transaction in `context`, borrowed
    /// for exactly this call.
    fn write<'a>(
        &'a self,
        items: &'a [I],
        context: WriteContext<'a>,
    ) -> impl Future<Output = Result<WriteOutcome, WriterError>> + Send + 'a;
}

/// The dyn-compatible mirror of the public component contract.
///
/// Nothing here is exported. Its only implementors are the blanket impls
/// below, so no external crate can observe or depend on this shape, and the
/// single `Box::pin` per call is the only boxing this item-component erasure
/// boundary introduces. Other ADR-0002 extension points — tasklets,
/// transactions, listeners, and the rest — remain boxed by design and are
/// unaffected by and unrelated to this module.
mod sealed {
    use super::{ItemProcessor, ItemReader, ItemWriter};
    use crate::{
        BoxFuture, ProcessContext, ProcessOutcome, ProcessorError, ReadContext, ReadOutcome,
        ReaderError, WriteContext, WriteOutcome, WriterError,
    };

    pub trait ReaderObject<I>: Send {
        fn read_boxed<'a>(
            &'a mut self,
            context: ReadContext<'a>,
        ) -> BoxFuture<'a, Result<ReadOutcome<I>, ReaderError>>;
    }

    impl<I, R: ItemReader<I>> ReaderObject<I> for R {
        fn read_boxed<'a>(
            &'a mut self,
            context: ReadContext<'a>,
        ) -> BoxFuture<'a, Result<ReadOutcome<I>, ReaderError>> {
            Box::pin(self.read(context))
        }
    }

    pub trait ProcessorObject<I, O>: Send + Sync {
        fn process_boxed<'a>(
            &'a self,
            item: &'a I,
            context: ProcessContext<'a>,
        ) -> BoxFuture<'a, Result<ProcessOutcome<O>, ProcessorError>>;
    }

    impl<I, O, P: ItemProcessor<I, O>> ProcessorObject<I, O> for P {
        fn process_boxed<'a>(
            &'a self,
            item: &'a I,
            context: ProcessContext<'a>,
        ) -> BoxFuture<'a, Result<ProcessOutcome<O>, ProcessorError>> {
            Box::pin(self.process(item, context))
        }
    }

    pub trait WriterObject<I>: Send + Sync {
        fn write_boxed<'a>(
            &'a self,
            items: &'a [I],
            context: WriteContext<'a>,
        ) -> BoxFuture<'a, Result<WriteOutcome, WriterError>>;
    }

    impl<I, W: ItemWriter<I>> WriterObject<I> for W {
        fn write_boxed<'a>(
            &'a self,
            items: &'a [I],
            context: WriteContext<'a>,
        ) -> BoxFuture<'a, Result<WriteOutcome, WriterError>> {
            Box::pin(self.write(items, context))
        }
    }
}

/// A reader of any concrete type, behind one dynamic dispatch.
///
/// Constructing one is the explicit, greppable point where the pipeline stops
/// being monomorphized and starts paying a boxed future per call.
pub struct BoxedReader<I>(Box<dyn sealed::ReaderObject<I>>);

impl<I> BoxedReader<I> {
    /// Erases a concrete reader.
    pub fn new<R: ItemReader<I> + 'static>(reader: R) -> Self {
        Self(Box::new(reader))
    }
}

impl<I> ItemReader<I> for BoxedReader<I> {
    fn read<'a>(
        &'a mut self,
        context: ReadContext<'a>,
    ) -> impl Future<Output = Result<ReadOutcome<I>, ReaderError>> + Send + 'a {
        self.0.read_boxed(context)
    }
}

/// A processor of any concrete type, behind one dynamic dispatch.
pub struct BoxedProcessor<I, O>(Box<dyn sealed::ProcessorObject<I, O>>);

impl<I, O> BoxedProcessor<I, O> {
    /// Erases a concrete processor.
    pub fn new<P: ItemProcessor<I, O> + 'static>(processor: P) -> Self {
        Self(Box::new(processor))
    }
}

impl<I, O> ItemProcessor<I, O> for BoxedProcessor<I, O> {
    fn process<'a>(
        &'a self,
        item: &'a I,
        context: ProcessContext<'a>,
    ) -> impl Future<Output = Result<ProcessOutcome<O>, ProcessorError>> + Send + 'a {
        self.0.process_boxed(item, context)
    }
}

/// A writer of any concrete type, behind one dynamic dispatch.
pub struct BoxedWriter<I>(Box<dyn sealed::WriterObject<I>>);

impl<I> BoxedWriter<I> {
    /// Erases a concrete writer.
    pub fn new<W: ItemWriter<I> + 'static>(writer: W) -> Self {
        Self(Box::new(writer))
    }
}

impl<I> ItemWriter<I> for BoxedWriter<I> {
    fn write<'a>(
        &'a self,
        items: &'a [I],
        context: WriteContext<'a>,
    ) -> impl Future<Output = Result<WriteOutcome, WriterError>> + Send + 'a {
        self.0.write_boxed(items, context)
    }
}

/// Read-only evidence passed after the chunk transaction commits.
#[derive(Clone, Copy, Debug)]
pub struct ChunkCompletionContext<'a> {
    checkpoint: &'a Checkpoint,
    execution_context: &'a ExecutionContext,
    counts: ChunkCounts,
    stop: &'a StopToken,
}

impl<'a> ChunkCompletionContext<'a> {
    /// Constructs committed chunk evidence.
    #[must_use]
    pub const fn new(
        checkpoint: &'a Checkpoint,
        execution_context: &'a ExecutionContext,
        counts: ChunkCounts,
        stop: &'a StopToken,
    ) -> Self {
        Self {
            checkpoint,
            execution_context,
            counts,
            stop,
        }
    }

    /// Borrows the committed checkpoint.
    #[must_use]
    pub const fn checkpoint(self) -> &'a Checkpoint {
        self.checkpoint
    }

    /// Borrows the committed execution context.
    #[must_use]
    pub const fn execution_context(self) -> &'a ExecutionContext {
        self.execution_context
    }

    /// Returns the committed chunk counts.
    #[must_use]
    pub const fn counts(self) -> ChunkCounts {
        self.counts
    }

    /// Borrows the cooperative stop token.
    #[must_use]
    pub const fn stop_token(self) -> &'a StopToken {
        self.stop
    }
}

/// Post-commit acknowledgement from a chunk-completion component.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ChunkCompletionOutcome {
    /// The component observed and acknowledged the durable commit.
    Acknowledged,
    /// Stop was observed after commit; the commit remains authoritative.
    StoppedAfterCommit,
}

/// An asynchronous observer called only after a durable chunk commit.
pub trait ChunkCompletion: Send + Sync {
    /// Acknowledges committed state without becoming a correctness authority.
    fn after_commit<'a>(
        &'a self,
        context: ChunkCompletionContext<'a>,
    ) -> BoxFuture<'a, Result<ChunkCompletionOutcome, ChunkCompletionError>>;
}

macro_rules! component_error {
    (
        $name:ident,
        $message:literal
        $(, $field:ident : $field_type:ty = $field_default:expr, $field_docs:literal)* $(,)?
    ) => {
        #[doc = $message]
        ///
        /// The adapter translates its own typed error into a stable
        /// [`FailureCategory`] at this boundary. The payload, display text, and
        /// source chain are dropped, so classification never inspects them.
        /// Explicit fields may retain only bounded, value-redacted provenance.
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        pub struct $name {
            category: FailureCategory,
            $(
                #[doc = $field_docs]
                $field: $field_type,
            )*
        }

        impl $name {
            /// Constructs a value-redacted [`FailureCategory::UserComponent`]
            /// failure.
            #[must_use]
            pub const fn new() -> Self {
                Self {
                    category: FailureCategory::UserComponent,
                    $($field: $field_default,)*
                }
            }

            /// Constructs a failure that declares its own stable category.
            ///
            /// A category that is not policy-eligible fails closed: the fault
            /// is never retried or skipped.
            #[must_use]
            pub const fn with_category(category: FailureCategory) -> Self {
                Self {
                    category,
                    $($field: $field_default,)*
                }
            }

            /// Classifies an arbitrary user error without retaining its
            /// payload or display text.
            #[must_use]
            pub fn from_error(error: impl Error + Send + Sync + 'static) -> Self {
                drop(error);
                Self::new()
            }

            /// Returns the stable category supplied by the adapter.
            #[must_use]
            pub const fn category(self) -> FailureCategory {
                self.category
            }
        }

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str($message)
            }
        }

        impl Error for $name {}
    };
}

component_error!(
    ReaderError,
    "item reader failed",
    checkpoint_advanced: bool = false,
    "Whether the reader proved its checkpoint moved past one failed input.",
);
component_error!(ProcessorError, "item processor failed");
component_error!(
    WriterError,
    "item writer failed",
    rolled_back_output: Option<usize> = None,
    "The located, known-rolled-back output index, when the writer supplied one.",
    provenance: Option<FailureProvenance> = None,
    "Bounded, value-redacted failure provenance retained from an enlisted transaction.",
);
component_error!(ChunkCompletionError, "chunk completion callback failed");

impl ReaderError {
    /// Records that the reader moved its checkpoint past exactly one failed
    /// input.
    ///
    /// A read skip requires this proof. Without it a repeated failure at the
    /// same position fails the step instead of skipping forever.
    #[must_use]
    pub const fn with_checkpoint_advanced(mut self, advanced: bool) -> Self {
        self.checkpoint_advanced = advanced;
        self
    }

    /// Returns whether the reader proved forward checkpoint progress.
    #[must_use]
    pub const fn has_checkpoint_advanced(self) -> bool {
        self.checkpoint_advanced
    }
}

impl WriterError {
    /// Maps an enlisted-transaction failure without dropping its provenance.
    #[must_use]
    pub const fn from_business_transaction(error: BusinessTransactionError) -> Self {
        let category = match error.kind() {
            BusinessTransactionErrorKind::Infrastructure => {
                FailureCategory::TransientInfrastructure
            }
            BusinessTransactionErrorKind::Rejected => FailureCategory::UserComponent,
            BusinessTransactionErrorKind::Cancelled => FailureCategory::Cancelled,
        };
        Self::with_category(category).with_provenance(error.provenance())
    }

    /// Retains bounded, value-redacted provenance from a lower portable boundary.
    #[must_use]
    pub const fn with_provenance(mut self, provenance: FailureProvenance) -> Self {
        self.provenance = Some(provenance);
        self
    }

    /// Returns bounded, value-redacted failure provenance when available.
    #[must_use]
    pub const fn provenance(self) -> Option<FailureProvenance> {
        self.provenance
    }

    /// Records that the batch is known to have rolled back and identifies the
    /// single failed output by its zero-based index in the supplied batch.
    ///
    /// A write skip requires this evidence. An unlocated, partially visible, or
    /// ambiguous write cannot be skipped.
    #[must_use]
    pub const fn with_rolled_back_output(mut self, index: usize) -> Self {
        self.rolled_back_output = Some(index);
        self
    }

    /// Returns the located failed output index, when the writer supplied one.
    #[must_use]
    pub const fn rolled_back_output(self) -> Option<usize> {
        self.rolled_back_output
    }
}
