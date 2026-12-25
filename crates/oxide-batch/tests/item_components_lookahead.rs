//! The position carried by a checkpoint must reflect logical consumption.

use std::error::Error;
use std::io::Cursor;
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex, PoisonError};

use oxide_batch::item_components::{
    IdentityProcessor, JsonLinesFormat, PeekOutcome, PeekReader, jsonl_reader,
};
use oxide_batch::{
    BoxFuture, BoxedReader, BoxedStream, BusinessTransaction, Checkpoint, ChunkCommitReceipt,
    ChunkComponentRevisions, ChunkCounts, ChunkDeliveryMode, ChunkExecutionOutcome,
    ChunkFaultProgress, ChunkJob, ChunkRestartContract, ChunkSize, ChunkStep, ChunkTransaction,
    ChunkTransactionContext, ChunkTransactionError, ChunkTransactionManager, ComponentRevision,
    ComponentStateEnvelope, ComponentStatePayload, ComponentStreamIdentity, DefinitionRevision,
    ExecutionContext, FailureCategory, InMemoryJobRepository, ItemReader, ItemStream, ItemWriter,
    JobLauncher, JobName, JobParameters, NoopChunkCompletion, ReadContext, ReadOutcome,
    ReaderError, SequentialIdGenerator, StateLimits, StateSchemaId, StateSchemaVersion, StepName,
    StopSource, StreamOpenContext, StreamUpdateContext, SystemClock, WriteContext, WriteOutcome,
    WriterError,
};
use serde_json::{Value, json};

fn checkpoint_byte(state: &ComponentStateEnvelope) -> Result<u64, Box<dyn Error>> {
    let ComponentStatePayload::Inline(payload) = state.payload()? else {
        return Err("expected an inline JSONL reader position".into());
    };
    let value: Value = serde_json::from_slice(&payload)?;
    value["byte"]
        .as_u64()
        .ok_or_else(|| "missing byte position".into())
}

#[tokio::test]
async fn outstanding_peek_must_not_advance_the_committed_jsonl_position()
-> Result<(), Box<dyn Error>> {
    let bytes = b"1\n22\n333\n";
    let (_, stop) = StopSource::new();
    let id = ComponentStreamIdentity::new("test.lookahead.jsonl")?;
    let (delegate, stream, _) =
        jsonl_reader::<Value, _>(Cursor::new(bytes), JsonLinesFormat::new(), id.clone());
    stream.open(StreamOpenContext::new(None, &stop)).await?;
    let mut reader = PeekReader::new(delegate);
    let context = ReadContext::new(&stop);
    assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(1)));
    let prior = stream.update(StreamUpdateContext::new(&stop)).await?;
    assert_eq!(checkpoint_byte(&prior)?, 2);
    for _ in 0..3 {
        assert_eq!(reader.peek(context).await?, PeekOutcome::Item(&json!(22)));
    }

    let candidate = stream.update(StreamUpdateContext::new(&stop)).await?;
    let (mut fresh, fresh_stream, _) =
        jsonl_reader::<Value, _>(Cursor::new(bytes), JsonLinesFormat::new(), id);
    fresh_stream
        .open(StreamOpenContext::new(Some(&candidate), &stop))
        .await?;
    let next: ReadOutcome<Value> = fresh.read(context).await?;
    assert_eq!(
        (checkpoint_byte(&candidate)?, next),
        (2, ReadOutcome::Item(json!(22)))
    );
    Ok(())
}

#[tokio::test]
async fn erased_jsonl_tracks_consumed_bytes_through_eof_and_discarded_update()
-> Result<(), Box<dyn Error>> {
    let bytes = b"1\n22\n333";
    let (_, stop) = StopSource::new();
    let context = ReadContext::new(&stop);
    let update = StreamUpdateContext::new(&stop);
    let id = ComponentStreamIdentity::new("test.lookahead.erased")?;

    let (delegate, stream, _) =
        jsonl_reader::<Value, _>(Cursor::new(bytes), JsonLinesFormat::new(), id.clone());
    let stream = BoxedStream::new(stream);
    let mut reader = PeekReader::new(BoxedReader::<Value>::new(delegate));
    stream.open(StreamOpenContext::new(None, &stop)).await?;
    assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(1)));
    assert_eq!(reader.peek(context).await?, PeekOutcome::Item(&json!(22)));
    let committed = stream.update(update).await?;
    assert_eq!(checkpoint_byte(&committed)?, 2);
    assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(22)));
    assert_eq!(reader.peek(context).await?, PeekOutcome::Item(&json!(333)));
    let discarded = stream.update(update).await?;
    assert_eq!(checkpoint_byte(&discarded)?, 5);
    assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(333)));
    assert_eq!(reader.peek(context).await?, PeekOutcome::EndOfInput);
    assert_eq!(reader.peek(context).await?, PeekOutcome::EndOfInput);
    assert_eq!(checkpoint_byte(&stream.update(update).await?)?, 8);
    assert_eq!(reader.read(context).await?, ReadOutcome::EndOfInput);

    // Restore the earlier authoritative receipt, not a later prepared
    // envelope. This is a component check, not a PostgreSQL rollback test.
    let (fresh, fresh_stream, _) =
        jsonl_reader::<Value, _>(Cursor::new(bytes), JsonLinesFormat::new(), id);
    fresh_stream
        .open(StreamOpenContext::new(Some(&committed), &stop))
        .await?;
    let mut fresh = BoxedReader::<Value>::new(PeekReader::new(fresh));
    assert_eq!(fresh.read(context).await?, ReadOutcome::Item(json!(22)));
    assert_eq!(fresh.read(context).await?, ReadOutcome::Item(json!(333)));
    assert_eq!(fresh.read(context).await?, ReadOutcome::EndOfInput);
    Ok(())
}

#[tokio::test]
async fn failed_speculative_jsonl_read_does_not_claim_checkpoint_advance()
-> Result<(), Box<dyn Error>> {
    let bytes = b"1\ninvalid\n22\n";
    let (_, stop) = StopSource::new();
    let context = ReadContext::new(&stop);
    let update = StreamUpdateContext::new(&stop);
    let (delegate, stream, _) = jsonl_reader::<Value, _>(
        Cursor::new(bytes),
        JsonLinesFormat::new(),
        ComponentStreamIdentity::new("test.lookahead.malformed")?,
    );
    stream.open(StreamOpenContext::new(None, &stop)).await?;
    let mut reader = PeekReader::new(delegate);
    assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(1)));
    for _ in 0..2 {
        let Err(error) = reader.peek(context).await else {
            return Err("invalid JSONL unexpectedly peeked successfully".into());
        };
        assert!(!error.has_checkpoint_advanced());
        assert_eq!(checkpoint_byte(&stream.update(update).await?)?, 2);
    }
    let Err(error) = reader.read(context).await else {
        return Err("ordinary skip-eligible read must encounter the same malformed record".into());
    };
    assert!(error.has_checkpoint_advanced());
    assert_eq!(checkpoint_byte(&stream.update(update).await?)?, 10);
    assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(22)));
    Ok(())
}

#[tokio::test]
async fn passing_a_pending_jsonl_item_between_lookaheads_does_not_acknowledge_it()
-> Result<(), Box<dyn Error>> {
    let (_, stop) = StopSource::new();
    let context = ReadContext::new(&stop);
    let update = StreamUpdateContext::new(&stop);
    let (delegate, stream, _) = jsonl_reader::<Value, _>(
        Cursor::new(b"1\n22\n"),
        JsonLinesFormat::new(),
        ComponentStreamIdentity::new("test.lookahead.nested")?,
    );
    stream.open(StreamOpenContext::new(None, &stop)).await?;
    let mut inner = PeekReader::new(delegate);
    assert_eq!(inner.peek(context).await?, PeekOutcome::Item(&json!(1)));
    let mut outer = PeekReader::new(inner);
    let Err(error) = outer.peek(context).await else {
        return Err("nested lookahead handoff must fail closed".into());
    };
    assert_eq!(error.category(), FailureCategory::UnsupportedCapability);
    assert_eq!(checkpoint_byte(&stream.update(update).await?)?, 0);
    assert_eq!(outer.read(context).await?, ReadOutcome::Item(json!(1)));
    assert_eq!(checkpoint_byte(&stream.update(update).await?)?, 2);
    assert_eq!(outer.read(context).await?, ReadOutcome::Item(json!(22)));
    Ok(())
}

#[tokio::test]
async fn unopened_jsonl_preserves_nested_same_attempt_lookahead() -> Result<(), Box<dyn Error>> {
    let (_, stop) = StopSource::new();
    let context = ReadContext::new(&stop);
    let (delegate, _, _) = jsonl_reader::<Value, _>(
        Cursor::new(b"1\n22\n"),
        JsonLinesFormat::new(),
        ComponentStreamIdentity::new("test.lookahead.unpaired.nested")?,
    );
    let mut inner = PeekReader::new(delegate);
    assert_eq!(inner.peek(context).await?, PeekOutcome::Item(&json!(1)));
    let mut outer = PeekReader::new(inner);
    assert_eq!(outer.peek(context).await?, PeekOutcome::Item(&json!(1)));
    assert_eq!(outer.read(context).await?, ReadOutcome::Item(json!(1)));
    assert_eq!(outer.peek(context).await?, PeekOutcome::Item(&json!(22)));
    assert_eq!(outer.read(context).await?, ReadOutcome::Item(json!(22)));
    assert_eq!(outer.read(context).await?, ReadOutcome::EndOfInput);
    Ok(())
}

#[tokio::test]
async fn unopened_jsonl_preserves_aggregate_same_attempt_lookahead() -> Result<(), Box<dyn Error>> {
    use oxide_batch::item_components::AggregatingReader;
    let (_, stop) = StopSource::new();
    let context = ReadContext::new(&stop);
    let (delegate, _, _) = jsonl_reader::<Value, _>(
        Cursor::new(b"1\n22\n333\n"),
        JsonLinesFormat::new(),
        ComponentStreamIdentity::new("test.lookahead.unpaired.aggregate")?,
    );
    let aggregation =
        AggregatingReader::new(delegate, ChunkSize::new(2)?, |items: Vec<Value>| items);
    let mut reader = PeekReader::new(aggregation);
    let first = vec![json!(1), json!(22)];
    assert_eq!(reader.peek(context).await?, PeekOutcome::Item(&first));
    assert_eq!(reader.read(context).await?, ReadOutcome::Item(first));
    assert_eq!(
        reader.read(context).await?,
        ReadOutcome::Item(vec![json!(333)])
    );
    assert_eq!(reader.read(context).await?, ReadOutcome::EndOfInput);
    Ok(())
}

#[tokio::test]
async fn opening_a_previously_read_jsonl_reader_reseeks_to_initial_or_inherited_byte()
-> Result<(), Box<dyn Error>> {
    let (_, stop) = StopSource::new();
    let context = ReadContext::new(&stop);
    let update = StreamUpdateContext::new(&stop);
    let namespace = ComponentStreamIdentity::new("test.lookahead.reopen")?;
    let bytes = b"1\n22\n333\n";

    let (mut donor, donor_stream, _) = jsonl_reader::<Value, _>(
        Cursor::new(bytes),
        JsonLinesFormat::new(),
        namespace.clone(),
    );
    donor_stream
        .open(StreamOpenContext::new(None, &stop))
        .await?;
    assert_eq!(donor.read(context).await?, ReadOutcome::Item(json!(1)));
    let committed = donor_stream.update(update).await?;
    assert_eq!(checkpoint_byte(&committed)?, 2);

    let mut observed = Vec::new();
    for inherit in [None, Some(&committed)] {
        let (mut reader, stream, _) = jsonl_reader::<Value, _>(
            Cursor::new(bytes),
            JsonLinesFormat::new(),
            namespace.clone(),
        );
        assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(1)));
        assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(22)));
        stream.open(StreamOpenContext::new(inherit, &stop)).await?;
        observed.push((
            reader.read(context).await?,
            checkpoint_byte(&stream.update(update).await?)?,
        ));
    }
    assert_eq!(
        observed,
        [
            (ReadOutcome::Item(json!(1)), 2),
            (ReadOutcome::Item(json!(22)), 5)
        ]
    );
    Ok(())
}

struct PeekBeforeReturning<R>(PeekReader<Value, R>);

impl<R: ItemReader<Value>> ItemReader<Value> for PeekBeforeReturning<R> {
    async fn read(&mut self, context: ReadContext<'_>) -> Result<ReadOutcome<Value>, ReaderError> {
        let next = self.0.read(context).await?;
        if matches!(next, ReadOutcome::Item(_)) {
            self.0.peek(context).await?;
        }
        Ok(next)
    }
}

#[derive(Default)]
struct TrialState {
    pending_output: Vec<Value>,
    committed_output: Vec<Value>,
    committed_state: Option<ComponentStateEnvelope>,
    // Logical items, candidate byte offset, transaction decision.
    attempts: Vec<(u64, u64, bool)>,
}

struct TrialWriter(Arc<Mutex<TrialState>>);

impl ItemWriter<Value> for TrialWriter {
    async fn write(
        &self,
        items: &[Value],
        _context: WriteContext<'_>,
    ) -> Result<WriteOutcome, WriterError> {
        std::future::ready(()).await;
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pending_output = items.to_vec();
        Ok(WriteOutcome::Written)
    }
}

struct TrialTransactions {
    state: Arc<Mutex<TrialState>>,
    receipt: ChunkCommitReceipt,
    reject_second: bool,
}

struct TrialTransaction<'a>(&'a TrialTransactions);

impl ChunkTransactionManager for TrialTransactions {
    fn begin(
        &self,
    ) -> BoxFuture<'_, Result<Box<dyn ChunkTransaction + '_>, ChunkTransactionError>> {
        Box::pin(async { Ok(Box::new(TrialTransaction(self)) as Box<dyn ChunkTransaction>) })
    }

    fn inherited_component_state(
        &self,
        _context: ChunkTransactionContext,
    ) -> BoxFuture<'_, Result<Vec<ComponentStateEnvelope>, ChunkTransactionError>> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let inherited = state.committed_state.iter().cloned().collect();
        Box::pin(async { Ok(inherited) })
    }
}

impl ChunkTransaction for TrialTransaction<'_> {
    fn business_transaction(&mut self) -> Option<&mut dyn BusinessTransaction> {
        None
    }

    fn commit(
        &mut self,
        counts: ChunkCounts,
        fault: ChunkFaultProgress,
    ) -> BoxFuture<'_, Result<ChunkCommitReceipt, ChunkTransactionError>> {
        self.commit_with_component_state(counts, fault, &[])
    }

    fn commit_with_component_state(
        &mut self,
        counts: ChunkCounts,
        _fault: ChunkFaultProgress,
        candidate: &[ComponentStateEnvelope],
    ) -> BoxFuture<'_, Result<ChunkCommitReceipt, ChunkTransactionError>> {
        let result = (|| {
            let [candidate] = candidate else {
                return Err(ChunkTransactionError::NotCommitted);
            };
            let byte =
                checkpoint_byte(candidate).map_err(|_| ChunkTransactionError::NotCommitted)?;
            let mut state = self.0.state.lock().unwrap_or_else(PoisonError::into_inner);
            let accepted = !(self.0.reject_second && state.attempts.len() == 1);
            state.attempts.push((counts.read().get(), byte, accepted));
            let output = std::mem::take(&mut state.pending_output);
            if !accepted {
                return Err(ChunkTransactionError::NotCommitted);
            }
            state.committed_output.extend(output);
            state.committed_state = Some(candidate.clone());
            Ok(self.0.receipt.clone())
        })();
        Box::pin(async { result })
    }

    fn rollback(&mut self) -> BoxFuture<'_, Result<(), ChunkTransactionError>> {
        self.0
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pending_output
            .clear();
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn chunk_commit_and_known_rollback_keep_logical_outputs_separate_from_jsonl_bytes()
-> Result<(), Box<dyn Error>> {
    let bytes = b"1\n22\n333\n";
    let id = ComponentStreamIdentity::new("test.lookahead.chunk")?;
    let receipt = ChunkCommitReceipt::new(
        Checkpoint::from_json(
            br#"{"format":"oxide-batch.checkpoint","format_version":1,"schema":"test.checkpoint","schema_version":1,"payload":{}}"#,
            StateLimits::default(),
        )?,
        ExecutionContext::from_json(
            br#"{"format":"oxide-batch.execution-context","format_version":1,"schema":"test.context","schema_version":1,"payload":{}}"#,
            StateLimits::default(),
        )?,
    );
    let revisions = ChunkComponentRevisions::new(
        ComponentRevision::new("reader-v1")?,
        ComponentRevision::new("processor-v1")?,
        ComponentRevision::new("writer-v1")?,
        ComponentRevision::new("checkpoint-v1")?,
        ChunkRestartContract::new(
            StateSchemaId::new("test.checkpoint")?,
            StateSchemaVersion::new(1)?,
            StateSchemaId::new("test.context")?,
            StateSchemaVersion::new(1)?,
            ChunkDeliveryMode::AtLeastOnce,
        ),
    )
    .with_stream_revision(id.clone(), ComponentRevision::new("jsonl-v1")?);
    let name = JobName::new("test-lookahead")?;
    let definition = DefinitionRevision::new("v1")?;
    let clock = Arc::new(SystemClock);
    let ids = Arc::new(SequentialIdGenerator::new(NonZeroU64::MIN));
    let repository = InMemoryJobRepository::new(clock.clone(), ids.clone());
    let launcher = JobLauncher::new(&repository, clock.as_ref(), ids.as_ref());
    let state = Arc::new(Mutex::new(TrialState::default()));
    let (reader, stream, contract) =
        jsonl_reader::<Value, _>(Cursor::new(bytes), JsonLinesFormat::new(), id.clone());
    let (_, stop) = StopSource::new();
    let first_step = ChunkStep::new(
        StepName::new("jsonl")?,
        ChunkSize::new(1)?,
        PeekBeforeReturning(PeekReader::new(reader)),
        IdentityProcessor,
        TrialWriter(Arc::clone(&state)),
        Arc::new(TrialTransactions {
            state: Arc::clone(&state),
            receipt: receipt.clone(),
            reject_second: true,
        }),
        Arc::new(NoopChunkCompletion),
    )
    .with_item_stream(id.clone(), stream, contract);

    let mut first = ChunkJob::new(name.clone(), first_step, definition.clone(), &revisions)?;
    let first_result = launcher
        .launch_chunk(&mut first, &JobParameters::new(), &stop)
        .await?;
    let first_report = first_result.chunk().ok_or("first chunk step absent")?;
    assert!(matches!(
        first_report.outcome(),
        ChunkExecutionOutcome::Failed(_)
    ));
    assert_eq!(first_report.committed_counts().read().get(), 1);
    {
        let trail = state.lock().unwrap_or_else(PoisonError::into_inner);
        assert_eq!(trail.attempts.as_slice(), &[(1, 2, true), (1, 5, false)]);
        assert_eq!(trail.committed_output.as_slice(), &[json!(1)]);
        assert_eq!(
            checkpoint_byte(trail.committed_state.as_ref().ok_or("missing commit")?)?,
            2
        );
    }
    drop(first);

    let (fresh, stream, contract) =
        jsonl_reader::<Value, _>(Cursor::new(bytes), JsonLinesFormat::new(), id.clone());
    let restarted_step = ChunkStep::new(
        StepName::new("jsonl")?,
        ChunkSize::new(1)?,
        BoxedReader::new(PeekBeforeReturning(PeekReader::new(fresh))),
        IdentityProcessor,
        TrialWriter(Arc::clone(&state)),
        Arc::new(TrialTransactions {
            state: Arc::clone(&state),
            receipt,
            reject_second: false,
        }),
        Arc::new(NoopChunkCompletion),
    )
    .with_item_stream(id, BoxedStream::new(stream), contract);

    let mut restarted = ChunkJob::new(name, restarted_step, definition, &revisions)?;
    let restarted_result = launcher
        .launch_chunk(&mut restarted, &JobParameters::new(), &stop)
        .await?;
    let report = restarted_result
        .chunk()
        .ok_or("restart chunk step absent")?;
    assert_eq!(report.outcome(), ChunkExecutionOutcome::Completed);
    assert_eq!(report.committed_counts().read().get(), 2);
    let trail = state.lock().unwrap_or_else(PoisonError::into_inner);
    assert_eq!(
        trail.attempts.as_slice(),
        &[(1, 2, true), (1, 5, false), (1, 5, true), (1, 9, true)]
    );
    assert_eq!(
        trail.committed_output.as_slice(),
        &[json!(1), json!(22), json!(333)]
    );
    Ok(())
}

#[tokio::test]
async fn checkpointed_jsonl_refuses_multi_record_speculation_without_advancing()
-> Result<(), Box<dyn Error>> {
    use oxide_batch::item_components::AggregatingReader;
    let (_, stop) = StopSource::new();
    let (delegate, stream, _) = jsonl_reader::<Value, _>(
        Cursor::new(b"1\n22\n333\n"),
        JsonLinesFormat::new(),
        ComponentStreamIdentity::new("test.lookahead.aggregate")?,
    );
    stream.open(StreamOpenContext::new(None, &stop)).await?;
    let aggregation =
        AggregatingReader::new(delegate, ChunkSize::new(2)?, |items: Vec<Value>| items);
    let mut reader = PeekReader::new(aggregation);
    let Err(peek_error) = reader.peek(ReadContext::new(&stop)).await else {
        return Err("multi-record speculative peek must fail closed".into());
    };
    assert_eq!(
        peek_error.category(),
        FailureCategory::UnsupportedCapability
    );
    let Err(read_error) = reader.read(ReadContext::new(&stop)).await else {
        return Err("read after dropped lookahead item must fail closed".into());
    };
    assert_eq!(read_error.category(), FailureCategory::Invariant);
    assert_eq!(
        checkpoint_byte(&stream.update(StreamUpdateContext::new(&stop)).await?)?,
        0
    );
    Ok(())
}

#[tokio::test]
async fn uncheckpointed_nested_lookahead_retains_plain_reader_behavior() -> Result<(), ReaderError>
{
    use oxide_batch::item_components::IterReader;
    let (_, stop) = StopSource::new();
    let context = ReadContext::new(&stop);
    let mut inner = PeekReader::new(IterReader::new([1, 2]));
    assert_eq!(inner.peek(context).await?, PeekOutcome::Item(&1));
    let mut outer = PeekReader::new(inner);
    assert_eq!(outer.peek(context).await?, PeekOutcome::Item(&1));
    assert_eq!(outer.read(context).await?, ReadOutcome::Item(1));
    assert_eq!(outer.read(context).await?, ReadOutcome::Item(2));
    Ok(())
}

#[tokio::test]
async fn reopening_paired_jsonl_stream_invalidates_pending_peek_buffer()
-> Result<(), Box<dyn Error>> {
    let (_, stop) = StopSource::new();
    let context = ReadContext::new(&stop);
    let update = StreamUpdateContext::new(&stop);
    let (delegate, stream, _) = jsonl_reader::<Value, _>(
        Cursor::new(b"1\n22\n333\n"),
        JsonLinesFormat::new(),
        ComponentStreamIdentity::new("test.lookahead.reopen")?,
    );
    stream.open(StreamOpenContext::new(None, &stop)).await?;
    let mut reader = PeekReader::new(delegate);
    assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(1)));
    let after_first = stream.update(update).await?;
    assert_eq!(checkpoint_byte(&after_first)?, 2);
    assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(22)));

    // Peek the third record without consuming it, then reopen from byte 2.
    // The next peek must discard the stale buffered item and read record 2.
    assert_eq!(reader.peek(context).await?, PeekOutcome::Item(&json!(333)));
    stream
        .open(StreamOpenContext::new(Some(&after_first), &stop))
        .await?;
    assert_eq!(reader.peek(context).await?, PeekOutcome::Item(&json!(22)));
    assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(22)));
    assert_eq!(checkpoint_byte(&stream.update(update).await?)?, 5);

    // Peek the third record without consuming it, then reopen from byte 0.
    // The next read must discard the stale buffered item and read record 1.
    assert_eq!(reader.peek(context).await?, PeekOutcome::Item(&json!(333)));
    stream.open(StreamOpenContext::new(None, &stop)).await?;
    assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(1)));
    assert_eq!(checkpoint_byte(&stream.update(update).await?)?, 2);
    Ok(())
}

#[tokio::test]
async fn opening_paired_jsonl_stream_invalidates_pre_open_peek_buffer() -> Result<(), Box<dyn Error>>
{
    let (_, stop) = StopSource::new();
    let context = ReadContext::new(&stop);
    let update = StreamUpdateContext::new(&stop);
    let (delegate, stream, _) = jsonl_reader::<Value, _>(
        Cursor::new(b"1\n22\n"),
        JsonLinesFormat::new(),
        ComponentStreamIdentity::new("test.lookahead.preopen")?,
    );
    let mut reader = PeekReader::new(delegate);

    // Peek before the first open, then open from byte 0: reads must yield 1, 22 (not 1, 1).
    assert_eq!(reader.peek(context).await?, PeekOutcome::Item(&json!(1)));
    stream.open(StreamOpenContext::new(None, &stop)).await?;
    assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(1)));
    assert_eq!(checkpoint_byte(&stream.update(update).await?)?, 2);
    assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(22)));
    assert_eq!(checkpoint_byte(&stream.update(update).await?)?, 5);

    // Peek EOF, then reopen from byte 0: stale EOF must be discarded.
    assert_eq!(reader.peek(context).await?, PeekOutcome::EndOfInput);
    stream.open(StreamOpenContext::new(None, &stop)).await?;
    assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(1)));
    assert_eq!(checkpoint_byte(&stream.update(update).await?)?, 2);
    Ok(())
}

#[tokio::test]
async fn opening_paired_jsonl_stream_invalidates_nested_pre_open_peek_buffer()
-> Result<(), Box<dyn Error>> {
    let (_, stop) = StopSource::new();
    let context = ReadContext::new(&stop);
    let update = StreamUpdateContext::new(&stop);
    let (delegate, stream, _) = jsonl_reader::<Value, _>(
        Cursor::new(b"1\n22\n"),
        JsonLinesFormat::new(),
        ComponentStreamIdentity::new("test.lookahead.preopen.nested")?,
    );
    let mut inner = PeekReader::new(delegate);
    assert_eq!(inner.peek(context).await?, PeekOutcome::Item(&json!(1)));
    let mut outer = PeekReader::new(inner);
    assert_eq!(outer.peek(context).await?, PeekOutcome::Item(&json!(1)));

    // Opening must invalidate the forwarded outer buffer so reads yield 1, 22 (not 1, 1).
    stream.open(StreamOpenContext::new(None, &stop)).await?;
    assert_eq!(outer.read(context).await?, ReadOutcome::Item(json!(1)));
    assert_eq!(checkpoint_byte(&stream.update(update).await?)?, 2);
    assert_eq!(outer.read(context).await?, ReadOutcome::Item(json!(22)));
    assert_eq!(checkpoint_byte(&stream.update(update).await?)?, 5);
    Ok(())
}

#[tokio::test]
async fn opening_paired_jsonl_stream_invalidates_nested_pre_open_adapter_eof()
-> Result<(), Box<dyn Error>> {
    let (_, stop) = StopSource::new();
    let context = ReadContext::new(&stop);
    let update = StreamUpdateContext::new(&stop);
    let (delegate, stream, _) = jsonl_reader::<Value, _>(
        Cursor::new(b"1\n"),
        JsonLinesFormat::new(),
        ComponentStreamIdentity::new("test.lookahead.preopen.nested.eof")?,
    );
    let mut outer = PeekReader::new(PeekBeforeReturning(PeekReader::new(delegate)));

    // Outer peek reads record 1 while the inner adapter peek caches EOF pre-open.
    assert_eq!(outer.peek(context).await?, PeekOutcome::Item(&json!(1)));

    // Opening must invalidate both outer's buffered item and inner's cached EOF.
    stream.open(StreamOpenContext::new(None, &stop)).await?;
    assert_eq!(outer.read(context).await?, ReadOutcome::Item(json!(1)));
    assert_eq!(checkpoint_byte(&stream.update(update).await?)?, 2);
    assert_eq!(outer.read(context).await?, ReadOutcome::EndOfInput);
    Ok(())
}

#[tokio::test]
async fn opening_paired_jsonl_invalidates_forwarded_item_after_inner_peeks_again()
-> Result<(), Box<dyn Error>> {
    let (_, stop) = StopSource::new();
    let context = ReadContext::new(&stop);
    let update = StreamUpdateContext::new(&stop);
    let namespace = ComponentStreamIdentity::new("test.lookahead.preopen.forwarded")?;

    // Check both a subsequent item and EOF cached by the inner decorator.
    for bytes in [b"1\n22\n".as_slice(), b"1\n22\n333\n".as_slice()] {
        let (delegate, stream, _) = jsonl_reader::<Value, _>(
            Cursor::new(bytes),
            JsonLinesFormat::new(),
            namespace.clone(),
        );
        let mut reader = PeekReader::new(PeekBeforeReturning(PeekReader::new(delegate)));
        assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(1)));
        assert_eq!(reader.peek(context).await?, PeekOutcome::Item(&json!(22)));
        stream.open(StreamOpenContext::new(None, &stop)).await?;
        assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(1)));
        assert_eq!(checkpoint_byte(&stream.update(update).await?)?, 2);
        assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(22)));
        assert_eq!(checkpoint_byte(&stream.update(update).await?)?, 5);
        if bytes.len() > 5 {
            assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(333)));
            assert_eq!(checkpoint_byte(&stream.update(update).await?)?, 9);
        }
        assert_eq!(reader.read(context).await?, ReadOutcome::EndOfInput);
    }
    Ok(())
}

#[tokio::test]
async fn restoring_jsonl_offset_rereads_forwarded_buffer_even_when_item_matches()
-> Result<(), Box<dyn Error>> {
    let (_, stop) = StopSource::new();
    let context = ReadContext::new(&stop);
    let update = StreamUpdateContext::new(&stop);
    let namespace = ComponentStreamIdentity::new("test.lookahead.preopen.forwarded.restore")?;
    let bytes = b"1\n22\n333\n";
    let (mut donor, donor_stream, _) = jsonl_reader::<Value, _>(
        Cursor::new(bytes),
        JsonLinesFormat::new(),
        namespace.clone(),
    );
    donor_stream
        .open(StreamOpenContext::new(None, &stop))
        .await?;
    assert_eq!(donor.read(context).await?, ReadOutcome::Item(json!(1)));
    let committed = donor_stream.update(update).await?;
    assert_eq!(checkpoint_byte(&committed)?, 2);

    let (delegate, stream, _) =
        jsonl_reader::<Value, _>(Cursor::new(bytes), JsonLinesFormat::new(), namespace);
    let mut reader = PeekReader::new(PeekBeforeReturning(PeekReader::new(BoxedReader::new(
        delegate,
    ))));
    assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(1)));
    assert_eq!(reader.peek(context).await?, PeekOutcome::Item(&json!(22)));
    stream
        .open(StreamOpenContext::new(Some(&committed), &stop))
        .await?;

    // Merely returning 22 is insufficient: it must be physically reread
    // from the restored position and its logical consumption advance to 5.
    assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(22)));
    assert_eq!(checkpoint_byte(&stream.update(update).await?)?, 5);
    assert_eq!(reader.read(context).await?, ReadOutcome::Item(json!(333)));
    assert_eq!(checkpoint_byte(&stream.update(update).await?)?, 9);
    assert_eq!(reader.read(context).await?, ReadOutcome::EndOfInput);
    Ok(())
}
