//! Restartable JSON Lines (JSONL) file components (#148, `IO-STRUCTURED-001`
//! M6 slice).
//!
//! One JSON value per line is one record: [`JsonLinesReader`] reads a bounded
//! line (mirroring [`crate::item_components::fixed_width`]'s line-reading
//! technique exactly -- see that module for the shared reasoning) and parses
//! its content with [`serde_json::from_slice`]. A malformed line is always
//! consumed through its line boundary before the parse is attempted, so its
//! next record boundary is independently knowable regardless of whether the
//! line's own content parses -- this is what makes a malformed JSONL record
//! safely skippable, unlike [`crate::item_components::json_array`]'s
//! per-element framing (see that module's documentation for why array
//! elements cannot make the same claim).
//!
//! Restart position is a plain byte offset at the last consumed line
//! boundary, tracked exactly like
//! [`crate::item_components::fixed_width::FixedWidthReader`]'s. Restart state
//! is carried by the paired [`JsonLinesReaderStream`]/[`JsonLinesWriterStream`]
//! through the existing M6 [`crate::ItemStream`] contract: [`jsonl_reader`]
//! and [`jsonl_writer`] return a `(component, stream, contract)` triple
//! sharing state through an `Arc`, the same pattern
//! [`crate::item_components::delimited`]/[`crate::item_components::fixed_width`]
//! use.
//!
//! The public item representation is [`serde_json::Value`] directly (`I: From<Value>`
//! for the reader, `I: Into<Value>` for the writer) -- no bespoke JSON AST:
//! `serde_json` is already a production dependency of this crate, and no
//! `serde_json` type other than `Value` and its own [`serde_json::Error`]
//! appears in a public signature here.

use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use serde_json::Value;

use crate::{
    CodecId, CodecVersion, ComponentStateEnvelope, ComponentStreamIdentity, DefaultComponentCodec,
    FailureCategory, ReadContext, ReadOutcome, ReaderError, RestartabilityDeclaration,
    StateCodecError, StateLimits, StateSchemaId, StateSchemaVersion, StateSensitivity,
    StreamCloseContext, StreamCloseError, StreamCloseOutcome, StreamOpenContext, StreamOpenError,
    StreamOpenOutcome, StreamStateContract, StreamUpdateContext, StreamUpdateError,
    VersionedStateCodec, WriteContext, WriteOutcome, WriterError,
};

/// The largest single line this module accepts by default: 1 MiB.
pub const DEFAULT_MAX_RECORD_BYTES: usize = 1024 * 1024;

/// The record terminator [`JsonLinesWriter`] emits; a reader accepts either
/// on input regardless of this setting (see [`JsonLinesReader`]'s contract).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum JsonLinesTerminator {
    /// Bare `\n`.
    Lf,
    /// `\r\n`.
    CrLf,
}

impl JsonLinesTerminator {
    const fn bytes(self) -> &'static [u8] {
        match self {
            Self::Lf => b"\n",
            Self::CrLf => b"\r\n",
        }
    }
}

/// A bounded, OxideBatch-owned JSON Lines format configuration.
#[derive(Clone, Copy, Debug)]
pub struct JsonLinesFormat {
    max_record_bytes: usize,
    terminator: JsonLinesTerminator,
}

impl JsonLinesFormat {
    /// The default format: [`DEFAULT_MAX_RECORD_BYTES`], `\n` output
    /// terminator.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            max_record_bytes: DEFAULT_MAX_RECORD_BYTES,
            terminator: JsonLinesTerminator::Lf,
        }
    }

    /// Sets the largest single line's raw byte span (excluding terminator)
    /// the reader accepts before failing closed.
    #[must_use]
    pub const fn with_max_record_bytes(mut self, max_record_bytes: usize) -> Self {
        self.max_record_bytes = max_record_bytes;
        self
    }

    /// Sets the record terminator [`JsonLinesWriter`] emits.
    #[must_use]
    pub const fn with_terminator(mut self, terminator: JsonLinesTerminator) -> Self {
        self.terminator = terminator;
        self
    }
}

impl Default for JsonLinesFormat {
    fn default() -> Self {
        Self::new()
    }
}

const READER_SCHEMA: &str = "oxide-batch.jsonl-reader-position";
const READER_CODEC: &str = "oxide-batch.jsonl-reader-position-codec";

#[derive(Clone, Copy)]
struct ReaderPositionSchema;

impl VersionedStateCodec<u64> for ReaderPositionSchema {
    fn schema_id(&self) -> &StateSchemaId {
        static SCHEMA: std::sync::OnceLock<StateSchemaId> = std::sync::OnceLock::new();
        #[allow(
            clippy::unwrap_used,
            reason = "fixed literal schema identity cannot fail validation"
        )]
        SCHEMA.get_or_init(|| StateSchemaId::new(READER_SCHEMA).unwrap())
    }

    fn current_version(&self) -> StateSchemaVersion {
        #[allow(
            clippy::unwrap_used,
            reason = "fixed literal schema version cannot fail validation"
        )]
        StateSchemaVersion::new(1).unwrap()
    }

    fn encode(&self, value: &u64) -> Result<Vec<u8>, StateCodecError> {
        serde_json::to_vec(&serde_json::json!({ "byte": value }))
            .map_err(|_| StateCodecError::InvalidPayload)
    }

    fn decode(&self, payload: &[u8]) -> Result<u64, StateCodecError> {
        let value: Value =
            serde_json::from_slice(payload).map_err(|_| StateCodecError::InvalidPayload)?;
        value
            .get("byte")
            .and_then(Value::as_u64)
            .ok_or(StateCodecError::InvalidPayload)
    }
}

#[allow(
    clippy::unwrap_used,
    reason = "fixed literal identities cannot fail validation"
)]
fn reader_position_codec() -> DefaultComponentCodec<ReaderPositionSchema> {
    DefaultComponentCodec::new(
        ReaderPositionSchema,
        CodecId::new(READER_CODEC).unwrap(),
        CodecVersion::new(1).unwrap(),
        RestartabilityDeclaration::Restartable,
    )
    .with_sensitivity(StateSensitivity::NonSensitive)
}

const WRITER_SCHEMA: &str = "oxide-batch.jsonl-writer-position";
const WRITER_CODEC: &str = "oxide-batch.jsonl-writer-position-codec";

#[derive(Clone, Copy)]
struct WriterPositionSchema;

impl VersionedStateCodec<u64> for WriterPositionSchema {
    fn schema_id(&self) -> &StateSchemaId {
        static SCHEMA: std::sync::OnceLock<StateSchemaId> = std::sync::OnceLock::new();
        #[allow(
            clippy::unwrap_used,
            reason = "fixed literal schema identity cannot fail validation"
        )]
        SCHEMA.get_or_init(|| StateSchemaId::new(WRITER_SCHEMA).unwrap())
    }

    fn current_version(&self) -> StateSchemaVersion {
        #[allow(
            clippy::unwrap_used,
            reason = "fixed literal schema version cannot fail validation"
        )]
        StateSchemaVersion::new(1).unwrap()
    }

    fn encode(&self, value: &u64) -> Result<Vec<u8>, StateCodecError> {
        serde_json::to_vec(&serde_json::json!({ "committed_bytes": value }))
            .map_err(|_| StateCodecError::InvalidPayload)
    }

    fn decode(&self, payload: &[u8]) -> Result<u64, StateCodecError> {
        let value: Value =
            serde_json::from_slice(payload).map_err(|_| StateCodecError::InvalidPayload)?;
        value
            .get("committed_bytes")
            .and_then(Value::as_u64)
            .ok_or(StateCodecError::InvalidPayload)
    }
}

#[allow(
    clippy::unwrap_used,
    reason = "fixed literal identities cannot fail validation"
)]
fn writer_position_codec() -> DefaultComponentCodec<WriterPositionSchema> {
    DefaultComponentCodec::new(
        WriterPositionSchema,
        CodecId::new(WRITER_CODEC).unwrap(),
        CodecVersion::new(1).unwrap(),
        RestartabilityDeclaration::Restartable,
    )
    .with_sensitivity(StateSensitivity::NonSensitive)
}

/// One bounded read of a line from a buffered source, at most `max_bytes`
/// retained regardless of how long the underlying line is.
///
/// Identical in shape to
/// [`crate::item_components::fixed_width`]'s own bounded-line reader -- see
/// that module's documentation for the reasoning -- duplicated rather than
/// shared across the two independently evolving families.
enum BoundedLine {
    /// A line was read, excluding its terminator.
    Line { bytes: Vec<u8>, consumed: u64 },
    /// The source was already exhausted; nothing was read.
    Eof,
    /// The line's raw byte span (before terminator) exceeded `max_bytes`.
    /// `consumed` is the total bytes through and including the terminator
    /// (or end of input), so the caller can still prove forward progress.
    TooLong { consumed: u64 },
}

/// Copies at most `max_bytes.saturating_sub(buf.len())` bytes of `segment`
/// into `buf`, so `buf.len()` can never exceed `max_bytes` -- not even
/// transiently. Sets `*too_long` and discards `buf`'s content the moment
/// `segment` would need more room than that.
fn copy_bounded(buf: &mut Vec<u8>, segment: &[u8], max_bytes: usize, too_long: &mut bool) {
    if *too_long {
        return;
    }
    let budget = max_bytes.saturating_sub(buf.len());
    if segment.len() <= budget {
        buf.extend_from_slice(segment);
    } else {
        buf.extend_from_slice(&segment[..budget]);
        *too_long = true;
        buf.clear();
        buf.shrink_to_fit();
    }
}

fn read_bounded_line<R: BufRead>(reader: &mut R, max_bytes: usize) -> io::Result<BoundedLine> {
    let mut buf: Vec<u8> = Vec::new();
    let mut consumed_total: u64 = 0;
    let mut too_long = false;
    let mut pending_cr = false;
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            if pending_cr {
                copy_bounded(&mut buf, b"\r", max_bytes, &mut too_long);
            }
            if consumed_total == 0 {
                return Ok(BoundedLine::Eof);
            }
            return Ok(if too_long {
                BoundedLine::TooLong {
                    consumed: consumed_total,
                }
            } else {
                BoundedLine::Line {
                    bytes: buf,
                    consumed: consumed_total,
                }
            });
        }
        if pending_cr {
            if available[0] == b'\n' {
                reader.consume(1);
                consumed_total += 1;
                return Ok(if too_long {
                    BoundedLine::TooLong {
                        consumed: consumed_total,
                    }
                } else {
                    BoundedLine::Line {
                        bytes: buf,
                        consumed: consumed_total,
                    }
                });
            }
            copy_bounded(&mut buf, b"\r", max_bytes, &mut too_long);
            pending_cr = false;
        }
        if let Some(newline) = available.iter().position(|&byte| byte == b'\n') {
            let payload_end =
                newline.saturating_sub(usize::from(newline > 0 && available[newline - 1] == b'\r'));
            copy_bounded(
                &mut buf,
                &available[..payload_end],
                max_bytes,
                &mut too_long,
            );
            let take = newline + 1;
            reader.consume(take);
            consumed_total += take as u64;
            return Ok(if too_long {
                BoundedLine::TooLong {
                    consumed: consumed_total,
                }
            } else {
                BoundedLine::Line {
                    bytes: buf,
                    consumed: consumed_total,
                }
            });
        }
        if available.last() == Some(&b'\r') {
            let payload_end = available.len() - 1;
            copy_bounded(
                &mut buf,
                &available[..payload_end],
                max_bytes,
                &mut too_long,
            );
            reader.consume(payload_end);
            consumed_total += payload_end as u64;
            reader.consume(1);
            consumed_total += 1;
            pending_cr = true;
            continue;
        }
        copy_bounded(&mut buf, available, max_bytes, &mut too_long);
        let chunk_len = available.len();
        reader.consume(chunk_len);
        consumed_total += chunk_len as u64;
    }
}

#[derive(Default)]
struct JsonLinesReaderPosition {
    // Before the paired stream is opened, retain ordinary same-attempt
    // reads: no runtime has registered a durable checkpoint boundary.
    checkpointing: bool,
    // Only a successful stream open requests a fresh physical seek.
    seek_on_read: bool,
    checkpoint: u64,
    tentative: Option<(u64, crate::chunk::ReadLookahead)>,
    // Most recent ticket per represented decorator (including pre-open, nested
    // pre-open, and EOF peeks). Retire abandoned decorator progress on later reads,
    // preserving any covered forwarded tickets for stream open.
    lookahead_tickets: Vec<crate::chunk::ReadLookahead>,
}

impl JsonLinesReaderPosition {
    fn checkpoint(&self) -> u64 {
        self.tentative
            .as_ref()
            .filter(|(_, ticket)| ticket.is_consumed())
            .map_or(self.checkpoint, |(after, _)| *after)
    }

    fn begin_read(&mut self) -> Result<u64, ReaderError> {
        if self
            .tentative
            .as_ref()
            .is_some_and(|(_, ticket)| !ticket.is_consumed())
        {
            // A checkpointed JSONL reader can have at most one outstanding
            // item. In particular, a speculative aggregate cannot silently
            // advance past further records using one item ticket.
            return Err(ReaderError::with_category(
                FailureCategory::UnsupportedCapability,
            ));
        }
        self.checkpoint = self.checkpoint();
        self.tentative = None;
        Ok(self.checkpoint)
    }

    fn remember_lookahead(&mut self, ticket: crate::chunk::ReadLookahead) {
        if let Some(slot) = self
            .lookahead_tickets
            .iter_mut()
            .find(|existing| existing.same_decorator(&ticket))
        {
            // A promoted forwarding link may be older than a ticket the
            // reader already tracked directly. Never lower its generation.
            if ticket.newer_generation_than(slot) {
                *slot = ticket;
            }
        } else {
            self.lookahead_tickets.push(ticket);
        }
    }

    fn prune_retired_lookaheads(&mut self) {
        let mut index = 0;
        while index < self.lookahead_tickets.len() {
            if !self.lookahead_tickets[index].may_retire() {
                index += 1;
                continue;
            }
            let retired = self.lookahead_tickets.swap_remove(index);
            match retired.retire() {
                Ok(forwarded) => {
                    for downstream in forwarded {
                        self.remember_lookahead(downstream);
                    }
                    // Inspect the swapped-in entry, including newly promoted
                    // destinations, before advancing. Nothing is invalidated
                    // here: this is reclamation, not a stream reopen.
                }
                Err(shared) => {
                    // Retain the root if safe reclamation is not established.
                    self.lookahead_tickets.push(shared);
                    let last = self.lookahead_tickets.len() - 1;
                    self.lookahead_tickets.swap(index, last);
                    index += 1;
                }
            }
        }
    }

    fn track_lookahead(&mut self, ticket: &crate::chunk::ReadLookahead) {
        self.prune_retired_lookaheads();
        self.remember_lookahead(ticket.clone());
    }

    fn record_item(&mut self, after: u64, lookahead: Option<&crate::chunk::ReadLookahead>) {
        if let Some(ticket) = lookahead {
            ticket.observe();
            self.tentative = Some((after, ticket.clone()));
        } else {
            self.checkpoint = after;
        }
    }
}

/// A restartable [`crate::ItemReader`] over any `Read + Seek` JSON Lines
/// source.
///
/// # Contract
///
/// - **Input/output**: produces one [`serde_json::Value`] per line.
/// - **State/checkpoint**: restart position is a plain byte offset at the
///   last consumed line boundary, persisted through the paired
///   [`JsonLinesReaderStream`] -- identical in shape to
///   [`crate::item_components::fixed_width::FixedWidthReader`]'s. A failed
///   seek or a read that fails partway through a line is
///   [`crate::FailureCategory::TransientInfrastructure`], never advances
///   this position, and forces the *next* call to re-seek to it (even when
///   it is byte 0) before reading anything -- a retry never continues from
///   an unconfirmed mid-line source position, so it can neither duplicate a
///   committed line nor resume inside one. When explicitly looked ahead by
///   [`crate::item_components::PeekReader`], the physical cursor can move
///   without updating the saved position. A fresh reader still sees an
///   outstanding item first; the durable state remains only a byte offset.
/// - **Ordering**: preserves file order.
/// - **Thread safety**: `Send`; used exclusively (`&mut self`).
/// - **Reentrancy**: not reentrant.
/// - **Transaction/delivery**: not applicable.
/// - **Bounded resource**: raw line bytes are read through the same bounded
///   `fill_buf`/`consume` loop
///   [`crate::item_components::fixed_width::FixedWidthReader`] uses, capped
///   at [`JsonLinesFormat::with_max_record_bytes`]: each chunk read from the
///   source is copied into the line buffer only up to the remaining budget
///   under that bound. Record-dependent parser/value allocations remain
///   `O(max_record_bytes)` for accepted input, while an oversized line is
///   rejected before source-sized raw accumulation. See
///   `crates/oxide-batch/tests/item_components_json_allocation.rs` for the
///   allocator-level positive controls.
/// - **Cancellation**: cooperative stop is observed by the driving
///   [`crate::ChunkStep`] between calls.
/// - **Close**: closed through the paired stream's
///   [`crate::ItemStream::close`].
/// - **Sensitive diagnostics**: restart state is a byte offset, never record
///   content, and is declared [`crate::StateSensitivity::NonSensitive`].
/// - **Malformed input**: a line whose content does not parse as one JSON
///   value (including an empty line, and a line whose raw byte length
///   exceeds the configured bound) on an ordinary read is a [`ReaderError`]
///   in [`crate::FailureCategory::UserComponent`] with
///   [`ReaderError::has_checkpoint_advanced`] `true`: the line's bytes
///   (through the next line terminator, or end of input) are always consumed
///   before the parse is attempted, so the next record's boundary is
///   independently knowable regardless of whether this line parses --
///   configure skip or fail for this failure class, not retry (a retry
///   re-invokes the reader against the *next* line, not the same one). A
///   failed speculative read instead retains the last logical position
///   and cannot supply checkpoint advancement for a read skip. A file's
///   final line is a record whether or not it carries a trailing
///   terminator; a file that ends exactly after a terminator produces no
///   phantom trailing empty record.
/// - **Support tier**: first-party.
/// - **Evidence**: `crates/oxide-batch-test/tests/item_components_jsonl.rs`,
///   `crates/oxide-batch-test/tests/postgres_json_restart.rs`.
pub struct JsonLinesReader<Src> {
    source: BufReader<Src>,
    max_record_bytes: usize,
    position: Arc<Mutex<JsonLinesReaderPosition>>,
    /// `true` until the source's physical position is *confirmed* to match
    /// the authoritative `position`: armed initially, and re-armed by any
    /// operation that leaves that match unproven (a failed seek, or a read
    /// failure partway through a line, which may have already consumed some
    /// of that line's bytes into the buffered reader without a matching
    /// commit). Never cleared until an actual `seek` call succeeds -- a
    /// retry must never trust an unconfirmed position, including byte 0.
    needs_seek: bool,
}

impl<Src: Read + Seek> JsonLinesReader<Src> {
    fn seek_if_needed(&mut self, target: u64) -> Result<(), ReaderError> {
        if !self.needs_seek {
            return Ok(());
        }
        self.source
            .seek(SeekFrom::Start(target))
            .map_err(|_| ReaderError::with_category(FailureCategory::TransientInfrastructure))?;
        self.needs_seek = false;
        Ok(())
    }
}

impl<I, Src> crate::ItemReader<I> for JsonLinesReader<Src>
where
    I: From<Value> + 'static,
    Src: Read + Seek + Send,
{
    async fn read(&mut self, context: ReadContext<'_>) -> Result<ReadOutcome<I>, ReaderError> {
        std::future::ready(()).await;
        let (before, lookahead, seek_on_read) = {
            let mut position = self.position.lock().unwrap_or_else(PoisonError::into_inner);
            let lookahead = match (position.checkpointing, context.lookahead()) {
                (true, Some(crate::chunk::ReadLookaheadMode::Direct(ticket))) => Some(ticket),
                (true, Some(crate::chunk::ReadLookaheadMode::Nested(_))) => {
                    return Err(ReaderError::with_category(
                        FailureCategory::UnsupportedCapability,
                    ));
                }
                _ => None,
            };
            let before = position.begin_read()?;
            if let Some(mode) = context.lookahead() {
                position.track_lookahead(mode.ticket());
            }
            (
                before,
                lookahead,
                std::mem::take(&mut position.seek_on_read),
            )
        };
        self.needs_seek |= seek_on_read;
        self.seek_if_needed(before)?;
        let Ok(outcome) = read_bounded_line(&mut self.source, self.max_record_bytes) else {
            // The line may be partially consumed into the buffered reader
            // at an arbitrary mid-record position with no matching
            // checkpoint update -- never resume from there. A retry must
            // re-seek to `before` (the last proven boundary, including 0)
            // rather than continue from wherever this failed attempt left
            // the source.
            self.needs_seek = true;
            return Err(ReaderError::with_category(
                FailureCategory::TransientInfrastructure,
            ));
        };
        let (item, consumed) = match outcome {
            BoundedLine::Eof => return Ok(ReadOutcome::EndOfInput),
            BoundedLine::TooLong { consumed } => (None, consumed),
            BoundedLine::Line { bytes, consumed } => {
                (serde_json::from_slice::<Value>(&bytes).ok(), consumed)
            }
        };
        if item.is_none() && lookahead.is_some() {
            // A failed peek did not consume an item or produce checkpoint
            // advancement proof. Re-seek to the previous logical byte on
            // retry; an ordinary read can still consume a known bad line.
            self.needs_seek = true;
            return Err(ReaderError::new());
        }
        self.position
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .record_item(before + consumed, lookahead);
        item.map_or_else(
            || Err(ReaderError::new().with_checkpoint_advanced(true)),
            |value| Ok(ReadOutcome::Item(value.into())),
        )
    }
}

/// The [`crate::ItemStream`] half of a [`JsonLinesReader`].
pub struct JsonLinesReaderStream {
    position: Arc<Mutex<JsonLinesReaderPosition>>,
    namespace: ComponentStreamIdentity,
}

#[cfg(test)]
impl JsonLinesReaderStream {
    pub(crate) fn tracked_lookahead_count(&self) -> usize {
        self.position
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .lookahead_tickets
            .len()
    }
}

impl crate::ItemStream for JsonLinesReaderStream {
    async fn open(
        &self,
        context: StreamOpenContext<'_>,
    ) -> Result<StreamOpenOutcome, StreamOpenError> {
        std::future::ready(()).await;
        let codec = reader_position_codec();
        let (restored, outcome) = if let Some(envelope) = context.inherited_state() {
            let restored = envelope
                .decode::<u64>(&codec)
                .map_err(|_| StreamOpenError::new())?;
            (restored, StreamOpenOutcome::Restored)
        } else {
            (0, StreamOpenOutcome::Initial)
        };
        let mut position = self.position.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, ticket)) = position.tentative.take()
            && !ticket.is_consumed()
        {
            ticket.invalidate();
        }
        for ticket in position.lookahead_tickets.drain(..) {
            ticket.invalidate();
        }
        *position = JsonLinesReaderPosition {
            checkpointing: true,
            seek_on_read: true,
            checkpoint: restored,
            tentative: None,
            lookahead_tickets: Vec::new(),
        };
        Ok(outcome)
    }

    async fn update(
        &self,
        _context: StreamUpdateContext<'_>,
    ) -> Result<ComponentStateEnvelope, StreamUpdateError> {
        std::future::ready(()).await;
        let codec = reader_position_codec();
        let current = self
            .position
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .checkpoint();
        ComponentStateEnvelope::encode(
            self.namespace.clone(),
            &current,
            &codec,
            StateLimits::default(),
        )
        .map_err(|_| StreamUpdateError::new())
    }

    async fn close(
        &self,
        _context: StreamCloseContext<'_>,
    ) -> Result<StreamCloseOutcome, StreamCloseError> {
        std::future::ready(()).await;
        Ok(StreamCloseOutcome::Closed)
    }
}

/// Builds a `(reader, stream, contract)` triple over any `Read + Seek`
/// source, namespaced under `identity`.
pub fn jsonl_reader<I, Src>(
    source: Src,
    format: JsonLinesFormat,
    identity: ComponentStreamIdentity,
) -> (
    JsonLinesReader<Src>,
    JsonLinesReaderStream,
    StreamStateContract,
)
where
    I: From<Value> + 'static,
    Src: Read + Seek + Send,
{
    let position = Arc::new(Mutex::new(JsonLinesReaderPosition::default()));
    let reader = JsonLinesReader {
        source: BufReader::new(source),
        max_record_bytes: format.max_record_bytes,
        position: Arc::clone(&position),
        needs_seek: true,
    };
    let stream = JsonLinesReaderStream {
        position,
        namespace: identity,
    };
    let contract = StreamStateContract::new(reader_position_codec());
    (reader, stream, contract)
}

/// Opens `path` for a restartable [`JsonLinesReader<File>`].
///
/// # Errors
///
/// Returns the [`io::Error`] opening `path` produces.
pub fn jsonl_file_reader<I>(
    path: impl AsRef<Path>,
    format: JsonLinesFormat,
    identity: ComponentStreamIdentity,
) -> io::Result<(
    JsonLinesReader<File>,
    JsonLinesReaderStream,
    StreamStateContract,
)>
where
    I: From<Value> + 'static,
{
    let file = File::open(path)?;
    Ok(jsonl_reader::<I, File>(file, format, identity))
}

/// The file and committed byte count a [`JsonLinesWriter`]/
/// [`JsonLinesWriterStream`] pair shares under one lock, so a physical
/// write and the resulting commit-count update can never be observed
/// half-applied or out of order.
struct JsonLinesWriterState {
    file: File,
    committed_bytes: u64,
}

/// A restartable [`crate::ItemWriter`] over a local JSON Lines file.
///
/// # Contract
///
/// - **Input/output**: accepts `I: Into<`[`serde_json::Value`]`>`; writes
///   exactly one JSON value plus terminator per item.
/// - **State/checkpoint**: committed output progress is the file's byte
///   length as of the last committed chunk, persisted through the paired
///   [`JsonLinesWriterStream`], reconciled identically to
///   [`crate::item_components::delimited::DelimitedWriter`] (trailing
///   uncommitted bytes truncated on restart; a shorter-than-committed file
///   fails closed).
/// - **Ordering**: writes items in the order supplied.
/// - **Thread safety**: `Send + Sync`; a single internal `Mutex` guards the
///   file handle *and* the committed byte count together, so the physical
///   write and the commit-count update form one coherent, serialized
///   transition -- a concurrent call can never publish a stale committed
///   length after a later call's write has already landed.
/// - **Reentrancy**: not reentrant against the same path from a second
///   concurrent attempt.
/// - **Transaction/delivery**: does not enlist; file bytes are outside the
///   OxideBatch-owned business transaction. No directory-entry fsync is
///   performed (each write batch is flushed with `File::sync_data`).
/// - **Bounded resource**: one file handle; serializes each item directly to
///   the file and does not materialize the serialized write batch.
/// - **Cancellation**: honors the call-scoped stop token before writing.
/// - **Close**: nothing beyond the paired stream's
///   [`crate::ItemStream::close`] -- each line is independently complete, so
///   no closing punctuation is deferred to close time (contrast
///   [`crate::item_components::json_array::JsonArrayWriter`]).
/// - **Sensitive diagnostics**: restart state is a byte count, never record
///   content, and is declared [`crate::StateSensitivity::NonSensitive`].
/// - **Malformed input**: not applicable; a writer never rejects an
///   already-typed item (serializing a [`serde_json::Value`] cannot fail in
///   practice, since a `Value` can never hold a non-finite number).
/// - **Support tier**: first-party.
/// - **Evidence**: `crates/oxide-batch-test/tests/item_components_jsonl.rs`,
///   `crates/oxide-batch-test/tests/postgres_json_restart.rs`.
pub struct JsonLinesWriter {
    state: Arc<Mutex<JsonLinesWriterState>>,
    terminator: JsonLinesTerminator,
}

impl<I> crate::ItemWriter<I> for JsonLinesWriter
where
    I: Send + Sync + Clone + Into<Value>,
{
    async fn write<'a>(
        &'a self,
        items: &'a [I],
        context: WriteContext<'a>,
    ) -> Result<WriteOutcome, WriterError> {
        std::future::ready(()).await;
        if context.stop_token().is_stop_requested() {
            return Ok(WriteOutcome::Stopped);
        }
        // The physical write and the committed-count update both happen
        // under this one lock: no other call can publish a committed byte
        // count until this entire transition -- write, sync, and commit --
        // completes.
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        for item in items {
            let value: Value = item.clone().into();
            serde_json::to_writer(&mut state.file, &value).map_err(|_| WriterError::new())?;
            state
                .file
                .write_all(self.terminator.bytes())
                .map_err(|_| WriterError::new())?;
        }
        state.file.sync_data().map_err(|_| WriterError::new())?;
        let candidate_bytes = state
            .file
            .stream_position()
            .map_err(|_| WriterError::new())?;
        state.committed_bytes = candidate_bytes;
        Ok(WriteOutcome::Written)
    }
}

/// The [`crate::ItemStream`] half of a [`JsonLinesWriter`].
pub struct JsonLinesWriterStream {
    state: Arc<Mutex<JsonLinesWriterState>>,
    namespace: ComponentStreamIdentity,
}

impl crate::ItemStream for JsonLinesWriterStream {
    async fn open(
        &self,
        context: StreamOpenContext<'_>,
    ) -> Result<StreamOpenOutcome, StreamOpenError> {
        std::future::ready(()).await;
        let codec = writer_position_codec();
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let (target, outcome) = if let Some(envelope) = context.inherited_state() {
            let restored = envelope
                .decode::<u64>(&codec)
                .map_err(|_| StreamOpenError::new())?;
            (restored, StreamOpenOutcome::Restored)
        } else {
            (0, StreamOpenOutcome::Initial)
        };
        let actual_len = state
            .file
            .metadata()
            .map_err(|_| StreamOpenError::new())?
            .len();
        if actual_len < target {
            return Err(StreamOpenError::with_category(FailureCategory::Invariant));
        }
        if actual_len != target {
            state
                .file
                .set_len(target)
                .map_err(|_| StreamOpenError::new())?;
        }
        state
            .file
            .seek(SeekFrom::Start(target))
            .map_err(|_| StreamOpenError::new())?;
        state.committed_bytes = target;
        Ok(outcome)
    }

    async fn update(
        &self,
        _context: StreamUpdateContext<'_>,
    ) -> Result<ComponentStateEnvelope, StreamUpdateError> {
        std::future::ready(()).await;
        let codec = writer_position_codec();
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let current = state.committed_bytes;
        drop(state);
        ComponentStateEnvelope::encode(
            self.namespace.clone(),
            &current,
            &codec,
            StateLimits::default(),
        )
        .map_err(|_| StreamUpdateError::new())
    }

    async fn close(
        &self,
        _context: StreamCloseContext<'_>,
    ) -> Result<StreamCloseOutcome, StreamCloseError> {
        std::future::ready(()).await;
        Ok(StreamCloseOutcome::Closed)
    }
}

/// Opens (creating if absent) `path` for a restartable
/// `(writer, stream, contract)` triple, namespaced under `identity`.
///
/// # Errors
///
/// Returns the [`io::Error`] opening `path` produces.
pub fn jsonl_writer(
    path: impl AsRef<Path>,
    format: JsonLinesFormat,
    identity: ComponentStreamIdentity,
) -> io::Result<(JsonLinesWriter, JsonLinesWriterStream, StreamStateContract)> {
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?;
    let state = Arc::new(Mutex::new(JsonLinesWriterState {
        file,
        committed_bytes: 0,
    }));
    let writer = JsonLinesWriter {
        state: Arc::clone(&state),
        terminator: format.terminator,
    };
    let stream = JsonLinesWriterStream {
        state,
        namespace: identity,
    };
    let contract = StreamStateContract::new(writer_position_codec());
    Ok((writer, stream, contract))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use std::thread;

    use serde_json::json;

    use super::*;
    use crate::{ComponentStatePayload, ItemStream, ItemWriter, StopSource};

    fn identity() -> ComponentStreamIdentity {
        ComponentStreamIdentity::new("oxide-batch.jsonl-writer-unit-test")
            .expect("static identity is valid")
    }

    fn temp_path(name: &str) -> std::path::PathBuf {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("time moves forward")
            .as_nanos();
        std::env::temp_dir().join(format!("oxide-batch-148-jsonl-unit-{name}-{nonce}.jsonl"))
    }

    fn committed_byte(envelope: &ComponentStateEnvelope) -> u64 {
        let ComponentStatePayload::Inline(payload) = envelope.payload().unwrap() else {
            panic!("writer checkpoints must use an inline payload");
        };
        serde_json::from_slice::<Value>(&payload)
            .unwrap()
            .get("committed_bytes")
            .and_then(Value::as_u64)
            .expect("writer checkpoint committed_bytes")
    }

    // A user-defined reader can borrow an existing delegate, so short-lived
    // PeekReader wrappers are valid even though PeekReader itself owns R.
    struct BorrowedReader<'a, R>(&'a mut R);

    impl<R: crate::ItemReader<Value>> crate::ItemReader<Value> for BorrowedReader<'_, R> {
        async fn read(
            &mut self,
            context: ReadContext<'_>,
        ) -> Result<ReadOutcome<Value>, ReaderError> {
            self.0.read(context).await
        }
    }

    #[tokio::test]
    async fn short_lived_adapters_keep_only_current_jsonl_lookahead_ticket() {
        use crate::ItemReader;
        use crate::item_components::{PeekOutcome, PeekReader};
        let (_, stop) = StopSource::new();
        let context = ReadContext::new(&stop);
        let (mut delegate, stream, _) = jsonl_reader::<Value, _>(
            std::io::Cursor::new(b"1\n2\n3\n4\n5\n6\n7\n8\n"),
            JsonLinesFormat::new(),
            identity(),
        );
        stream
            .open(StreamOpenContext::new(None, &stop))
            .await
            .unwrap();
        for index in 1..=8 {
            {
                let mut peek = PeekReader::new(BorrowedReader(&mut delegate));
                assert_eq!(
                    peek.peek(context).await.unwrap(),
                    PeekOutcome::Item(&json!(index))
                );
                assert_eq!(
                    peek.read(context).await.unwrap(),
                    ReadOutcome::Item(json!(index))
                );
            }
            let position = stream
                .position
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            assert_eq!(position.checkpoint(), index * 2);
        }
        let position = stream
            .position
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        assert_eq!(position.lookahead_tickets.len(), 1);
    }

    struct ShortLivedPeekThenEof<R>(R);

    impl<R: crate::ItemReader<Value>> crate::ItemReader<Value> for ShortLivedPeekThenEof<R> {
        async fn read(
            &mut self,
            context: ReadContext<'_>,
        ) -> Result<ReadOutcome<Value>, ReaderError> {
            use crate::item_components::{PeekOutcome, PeekReader};
            let outcome = {
                let mut inner = PeekReader::new(BorrowedReader(&mut self.0));
                inner.peek(context).await?;
                inner.read(context).await?
            };
            if let ReadOutcome::Item(_) = outcome {
                // This one-record fixture also checks EOF. The first inner
                // wrapper was dropped after handing the item to the outer peek.
                let mut inner = PeekReader::new(BorrowedReader(&mut self.0));
                assert_eq!(inner.peek(context).await?, PeekOutcome::EndOfInput);
            }
            Ok(outcome)
        }
    }

    #[tokio::test]
    async fn dropping_forwarding_adapter_before_open_still_invalidates_outer_buffer() {
        use crate::ItemReader;
        use crate::item_components::{PeekOutcome, PeekReader};
        let (_, stop) = StopSource::new();
        let context = ReadContext::new(&stop);
        let (delegate, stream, _) = jsonl_reader::<Value, _>(
            std::io::Cursor::new(b"1\n"),
            JsonLinesFormat::new(),
            identity(),
        );
        let mut reader = PeekReader::new(ShortLivedPeekThenEof(delegate));
        assert_eq!(
            reader.peek(context).await.unwrap(),
            PeekOutcome::Item(&json!(1))
        );
        stream
            .open(StreamOpenContext::new(None, &stop))
            .await
            .unwrap();
        assert_eq!(
            reader.read(context).await.unwrap(),
            ReadOutcome::Item(json!(1))
        );
        assert_eq!(
            stream
                .position
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .checkpoint(),
            2
        );
        assert_eq!(reader.read(context).await.unwrap(), ReadOutcome::EndOfInput);
    }

    #[tokio::test]
    async fn dropping_outstanding_checkpointed_adapter_does_not_acknowledge_item() {
        use crate::ItemReader;
        use crate::item_components::{PeekOutcome, PeekReader};
        let (_, stop) = StopSource::new();
        let context = ReadContext::new(&stop);
        let (mut delegate, stream, _) = jsonl_reader::<Value, _>(
            std::io::Cursor::new(b"1\n2\n"),
            JsonLinesFormat::new(),
            identity(),
        );
        stream
            .open(StreamOpenContext::new(None, &stop))
            .await
            .unwrap();
        {
            let mut inner = PeekReader::new(BorrowedReader(&mut delegate));
            assert_eq!(
                inner.peek(context).await.unwrap(),
                PeekOutcome::Item(&json!(1))
            );
        }
        let result: Result<ReadOutcome<Value>, ReaderError> = delegate.read(context).await;
        let error = result.unwrap_err();
        assert_eq!(error.category(), FailureCategory::UnsupportedCapability);
        assert_eq!(
            stream
                .position
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .checkpoint(),
            0
        );
        stream
            .open(StreamOpenContext::new(None, &stop))
            .await
            .unwrap();
        let next: ReadOutcome<Value> = delegate.read(context).await.unwrap();
        assert_eq!(next, ReadOutcome::Item(json!(1)));
        assert_eq!(
            stream
                .position
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .checkpoint(),
            2
        );
    }

    #[test]
    fn dropped_shared_destination_promotes_live_target_in_either_prune_order() {
        use crate::chunk::ReadLookaheadOwner;

        for roots_first in [true, false] {
            let mut position = JsonLinesReaderPosition::default();
            let mut source = ReadLookaheadOwner::new();
            let middle = ReadLookaheadOwner::new();
            let outer = ReadLookaheadOwner::new();
            source.ticket().forward_invalidation(middle.ticket());
            middle.ticket().forward_invalidation(outer.ticket());
            position.track_lookahead(middle.ticket());
            let old = source.ticket().clone();
            source.ticket().consume();
            source.ticket_mut().prepare().unwrap();
            let other_root = ReadLookaheadOwner::new();
            let later_destination = ReadLookaheadOwner::new();
            drop(middle);

            // The dropped middle progress is held by both lists. Removing
            // it from either cannot take the forwarding path from the other.
            if roots_first {
                position.track_lookahead(other_root.ticket());
                source
                    .ticket()
                    .forward_invalidation(later_destination.ticket());
            } else {
                source
                    .ticket()
                    .forward_invalidation(later_destination.ticket());
                position.track_lookahead(other_root.ticket());
            }
            assert_eq!(position.lookahead_tickets.len(), 2);
            assert!(
                position
                    .lookahead_tickets
                    .iter()
                    .any(|ticket| { ticket.same_decorator(outer.ticket()) })
            );
            assert!(!outer.ticket().is_invalidated());

            if roots_first {
                // The old source still reaches the promoted live outer,
                // and cannot touch its newer destination.
                old.invalidate();
                assert!(!later_destination.ticket().is_invalidated());
            } else {
                // Conversely the reader's promoted root remains sufficient.
                for root in &position.lookahead_tickets {
                    root.invalidate();
                }
            }
            assert!(outer.ticket().is_invalidated());
        }
    }

    #[test]
    fn pruning_retired_chain_preserves_newer_tracked_destination() {
        use crate::chunk::ReadLookahead;
        let mut position = JsonLinesReaderPosition::default();
        let mut outer = ReadLookahead::new();
        let old_outer = outer.clone();
        let middle = ReadLookahead::new();
        let inner = ReadLookahead::new();
        inner.forward_invalidation(&middle);
        middle.forward_invalidation(&old_outer);
        outer.consume();
        outer.prepare().unwrap();
        position.track_lookahead(&outer);
        position.track_lookahead(&inner);
        drop(inner);
        drop(middle);
        drop(old_outer);

        // Retire both abandoned intermediates. The old forwarded outer
        // generation must not replace the newer ticket already in the list.
        let other = ReadLookahead::new();
        position.track_lookahead(&other);
        assert_eq!(position.lookahead_tickets.len(), 2);
        for ticket in &position.lookahead_tickets {
            ticket.invalidate();
        }
        assert!(outer.is_invalidated());
        assert!(other.is_invalidated());
    }

    /// Proves the writer's physical write and its committed-byte update
    /// form one coherent, serialized transition -- not two independently
    /// lockable steps a concurrent call could interleave between, which
    /// could publish a stale (regressed) committed length after a later
    /// call's bytes had already landed in the file.
    ///
    /// This holds the writer's own lock directly -- the exact lock
    /// `write()` uses for its whole write-sync-commit transition -- before
    /// a concurrent `write()` call is even spawned. That deterministically
    /// guarantees the concurrent call cannot make *any* progress (not the
    /// physical write, not the commit) until this thread releases the
    /// lock, regardless of thread scheduling: no sleep, no retry loop, no
    /// probabilistic race window. Under the previous split-lock design
    /// (separate `Arc<Mutex<File>>` and `Arc<Mutex<u64>>` fields), holding
    /// only the file's lock would *not* have blocked a concurrent call's
    /// separately-locked committed-bytes update -- this technique's
    /// premise (one lock blocks the *entire* operation) is false for that
    /// shape, which is exactly the gap this fix closes.
    #[test]
    fn concurrent_write_is_fully_serialized_by_one_lock_never_a_stale_commit() {
        let path = temp_path("serialized");
        let (writer, stream, _contract) =
            jsonl_writer(&path, JsonLinesFormat::new(), identity()).unwrap();
        let writer = Arc::new(writer);
        let (_open_stop_source, open_stop_token) = StopSource::new();
        futures_executor::block_on(stream.open(StreamOpenContext::new(None, &open_stop_token)))
            .unwrap();

        let mut guard = writer.state.lock().unwrap_or_else(PoisonError::into_inner);

        let writer_for_thread = Arc::clone(&writer);
        let handle = thread::spawn(move || {
            let (_stop_source, stop_token) = StopSource::new();
            futures_executor::block_on(
                writer_for_thread.write(&[json!(2)], WriteContext::non_transactional(&stop_token)),
            )
            .unwrap();
        });

        // Reproduce exactly what `write()` does for one item, under the
        // same lock the spawned thread is blocked on (whether it has
        // already reached that block or not -- the lock, not timing,
        // guarantees the order below).
        let value = json!(1);
        serde_json::to_writer(&mut guard.file, &value).unwrap();
        guard
            .file
            .write_all(JsonLinesTerminator::Lf.bytes())
            .unwrap();
        guard.file.sync_data().unwrap();
        guard.committed_bytes = guard.file.stream_position().unwrap();
        drop(guard);

        handle.join().unwrap();

        let bytes = std::fs::read(&path).unwrap();
        assert_eq!(
            bytes,
            b"1\n2\n".to_vec(),
            "the concurrent write must be fully serialized after this thread's own write, never \
             interleaved or reordered"
        );

        let envelope = futures_executor::block_on(
            stream.update(crate::StreamUpdateContext::new(&open_stop_token)),
        )
        .unwrap();
        assert_eq!(
            committed_byte(&envelope),
            bytes.len() as u64,
            "the committed checkpoint must exactly match the real file length -- never a stale \
             value from whichever call happened to publish its commit last"
        );

        let _ = std::fs::remove_file(&path);
    }
}
