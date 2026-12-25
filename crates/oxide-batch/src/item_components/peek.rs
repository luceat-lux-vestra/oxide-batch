//! Peek reader decorator (#146).
//!
//! [`PeekReader`] buffers at most one delegate outcome. Repeated peeks do not
//! call the delegate again, and the following [`crate::ItemReader::read`] call
//! consumes the buffered outcome. Physical lookahead and committed logical
//! position are distinct; see the supported restart boundary on [`PeekReader`].

use crate::chunk::{ReadLookahead, ReadLookaheadOwner};
use crate::{FailureCategory, ItemReader, ReadContext, ReadOutcome, ReaderError};

enum Peeked<I> {
    Item(I),
    EndOfInput,
    Stopped,
}

/// The outcome of [`PeekReader::peek`], borrowing the buffered item rather
/// than consuming it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum PeekOutcome<'a, I> {
    /// The next logical item, not yet consumed by `read`.
    Item(&'a I),
    /// The delegate reader is exhausted.
    EndOfInput,
    /// Cooperative stop was observed while looking ahead.
    Stopped,
}

/// A reader decorator that can look ahead at the next logical item.
///
/// # Contract
///
/// - **Input/output**: `I`, same as the delegate `R`.
/// - **State/checkpoint**: the buffer is in-memory only. The direct JSONL
///   reader and paired stream retain the last logically consumed byte
///   boundary until [`crate::ItemReader::read`] releases a peeked item.
/// - **Restartability**: other streams do not inherit this behavior.
///   Consume buffered lookahead before their checkpoint update, or a fresh
///   reader may skip an unconsumed item. Checkpointed JSONL does not support
///   handing its outstanding item off to another lookahead or using a
///   single speculative call to advance through several records. Adapters
///   must forward the supplied [`ReadContext`] rather than construct a fresh
///   context: replacing it loses the lookahead ticket, so an ordinary JSONL
///   read may advance the checkpoint before the outer peek is consumed.
///   Forwarding the context does not extend the direct-pair restart guarantee
///   to composite readers. An unopened JSONL stream leaves ordinary
///   same-attempt delegation unchanged.
///   Opening or reopening a paired JSONL stream invalidates a pending buffered
///   outcome; for other streams, drain any buffered outcome or construct a
///   fresh decorator before opening for another attempt.
/// - **Ordering**: preserves the delegate's order within an attempt; the
///   restart limitation above applies across attempts.
/// - **Thread safety**: used exclusively (`&mut self`) like every reader.
/// - **Bounded resource**: buffers at most one outcome.
/// - **Cancellation**: a [`PeekOutcome::Stopped`]/[`ReadOutcome::Stopped`]
///   observed while peeking is cached and returned by the next `read` too,
///   consistent with the delegate's own stable stop behavior.
/// - **Close**: nothing to close.
/// - **Malformed input**: errors are never cached. When JSONL rejects a
///   speculative record, it retains the prior boundary; an ordinary read
///   can still report checkpoint advancement for an actual read skip.
/// - **Support tier**: first-party.
/// - **Evidence**: `crates/oxide-batch-test/tests/item_components_decorators.rs`.
pub struct PeekReader<I, R> {
    inner: R,
    buffered: Option<Peeked<I>>,
    lookahead: Option<ReadLookaheadOwner>,
}

impl<I, R> PeekReader<I, R>
where
    R: ItemReader<I>,
{
    /// Wraps a delegate reader with one-outcome lookahead.
    #[must_use]
    pub const fn new(inner: R) -> Self {
        Self {
            inner,
            buffered: None,
            lookahead: None,
        }
    }

    /// Looks ahead at the next logical outcome without logically consuming it.
    ///
    /// The delegate may advance its stream position. See the restart
    /// limitation on [`PeekReader`] before allowing a checkpoint.
    ///
    /// Calling this repeatedly without an intervening [`ItemReader::read`]
    /// returns the same buffered outcome and calls the delegate at most once.
    ///
    /// # Errors
    ///
    /// Returns the delegate's [`ReaderError`],
    /// [`FailureCategory::UnsupportedCapability`] when checkpointed lookahead
    /// composition is unsupported, or [`FailureCategory::Invariant`] if a
    /// delegate violates lookahead tracking. Errors are not cached.
    pub async fn peek(
        &mut self,
        context: ReadContext<'_>,
    ) -> Result<PeekOutcome<'_, I>, ReaderError> {
        if self
            .lookahead
            .as_ref()
            .map(ReadLookaheadOwner::ticket)
            .is_some_and(ReadLookahead::is_invalidated)
        {
            self.buffered = None;
        }
        if self.buffered.is_none() {
            if self
                .lookahead
                .as_ref()
                .map(ReadLookaheadOwner::ticket)
                .is_some_and(ReadLookahead::is_pending)
            {
                // An adapter did not return the checkpointed item it read.
                // Retain the safe position and require a fresh reader.
                return Err(ReaderError::with_category(FailureCategory::Invariant));
            }
            let lookahead = self
                .lookahead
                .get_or_insert_with(ReadLookaheadOwner::new)
                .ticket_mut();
            lookahead.prepare()?;
            let next_context = if context.is_lookahead() {
                context.with_nested_lookahead(lookahead)
            } else {
                context.with_lookahead(lookahead)
            };
            let outcome = self.inner.read(next_context).await?;
            if !matches!(outcome, ReadOutcome::Item(_))
                && self
                    .lookahead
                    .as_ref()
                    .map(ReadLookaheadOwner::ticket)
                    .is_some_and(ReadLookahead::is_pending)
            {
                return Err(ReaderError::with_category(FailureCategory::Invariant));
            }
            self.buffered = Some(match outcome {
                ReadOutcome::Item(item) => Peeked::Item(item),
                ReadOutcome::EndOfInput => Peeked::EndOfInput,
                ReadOutcome::Stopped => Peeked::Stopped,
            });
        }
        Ok(match self.buffered.as_ref() {
            Some(Peeked::Item(item)) => PeekOutcome::Item(item),
            Some(Peeked::EndOfInput) | None => PeekOutcome::EndOfInput,
            Some(Peeked::Stopped) => PeekOutcome::Stopped,
        })
    }
}

impl<I, R> ItemReader<I> for PeekReader<I, R>
where
    I: Send + 'static,
    R: ItemReader<I>,
{
    async fn read(&mut self, context: ReadContext<'_>) -> Result<ReadOutcome<I>, ReaderError> {
        if self
            .lookahead
            .as_ref()
            .map(ReadLookaheadOwner::ticket)
            .is_some_and(ReadLookahead::is_invalidated)
        {
            self.buffered = None;
        }
        if self
            .lookahead
            .as_ref()
            .map(ReadLookaheadOwner::ticket)
            .is_some_and(ReadLookahead::is_pending)
        {
            if self.buffered.is_none() {
                // An adapter dropped a checkpointed item without returning it.
                return Err(ReaderError::with_category(FailureCategory::Invariant));
            }
            if context.is_lookahead() {
                // Handing an outstanding buffered item to another lookahead
                // does not acknowledge logical consumption.
                return Err(ReaderError::with_category(
                    FailureCategory::UnsupportedCapability,
                ));
            }
        }
        if let Some(buffered) = self.buffered.take() {
            if let Some(lookahead) = self.lookahead.as_ref().map(ReadLookaheadOwner::ticket) {
                if let Some(mode) = context.lookahead() {
                    lookahead.forward_invalidation(mode.ticket());
                }
                lookahead.consume();
            }
            return Ok(match buffered {
                Peeked::Item(item) => ReadOutcome::Item(item),
                Peeked::EndOfInput => ReadOutcome::EndOfInput,
                Peeked::Stopped => ReadOutcome::Stopped,
            });
        }
        self.inner.read(context).await
    }
}
