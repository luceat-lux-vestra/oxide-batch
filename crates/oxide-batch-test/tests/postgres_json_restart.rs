//! #148 restart evidence (C, D) through real durable `PostgreSQL` committed
//! state: JSONL reader/writer restart, and streaming JSON-array
//! reader/writer restart across a genuine multi-line, delimiter-containing
//! element boundary.
//!
//! Mirrors `postgres_flat_file_restart.rs`'s pattern exactly:
//! `PostgresFixture` for durable committed state, `TestJob` + `JobLauncher`
//! for the real production restart path, and `oxide_batch_test::inject` for
//! distinguishable stop/commit-failure injection.
//!
//! Requires `OXIDEBATCH_POSTGRES_TEST_URL`; skips (not fails) otherwise, per
//! this repository's `PostgreSQL` evidence convention.

#![cfg(feature = "postgres")]
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::expect_used,
    clippy::similar_names,
    clippy::too_many_lines
)]

use std::error::Error;
use std::sync::{Arc, Mutex};

use oxide_batch::item_components::{
    IterReader, JsonArrayFormat, JsonLinesFormat, PeekReader, json_array_file_reader,
    json_array_writer, jsonl_file_reader, jsonl_writer,
};
use oxide_batch::{
    BatchStatus, BusinessStatement, BusinessValue, Checkpoint, ChunkCommitReceipt, ChunkCounts,
    ChunkDeliveryMode, ChunkJob, ChunkSize, ChunkStep, ChunkTransactionManager, ComponentRevision,
    ComponentStreamIdentity, DefinitionRevision, ExecutionContext, ExecutionCounts, ItemProcessor,
    ItemReader, ItemWriter, JobName, JobParameters, PostgresChunkStateError,
    PostgresChunkStateProvider, ProcessContext, ProcessOutcome, ProcessorError, ReadContext,
    ReadOutcome, ReaderError, StateLimits, WriteContext, WriteOutcome, WriterError,
};
use oxide_batch_test::inject::{
    ComponentAction, InjectedReader, InjectedTransactions, InjectionId, InjectionLog,
    PreCommitAction, Trigger,
};
use oxide_batch_test::postgres::PostgresFixture;
use oxide_batch_test::restart::ObservingTransactions;
use oxide_batch_test::{NoCompletion, TestJob, chunk_component_revisions_with_delivery_mode};
use serde_json::{Value, json};

fn state_provider() -> Arc<dyn PostgresChunkStateProvider> {
    Arc::new(|committed: ExecutionCounts, chunk: ChunkCounts| {
        let position = committed
            .read()
            .checked_add(chunk.read().get())
            .ok_or_else(PostgresChunkStateError::new)?;
        let checkpoint_bytes = format!(
            r#"{{"format":"oxide-batch.checkpoint","format_version":1,"schema":"oxide-batch-test.json-restart","schema_version":1,"payload":{{"position":{position}}}}}"#
        );
        let checkpoint = Checkpoint::from_json(checkpoint_bytes.as_bytes(), StateLimits::default())
            .map_err(|_| PostgresChunkStateError::new())?;
        let context = ExecutionContext::from_json(
            br#"{"format":"oxide-batch.execution-context","format_version":1,"schema":"oxide-batch-test.json-restart","schema_version":1,"payload":{}}"#,
            StateLimits::default(),
        )
        .map_err(|_| PostgresChunkStateError::new())?;
        Ok(ChunkCommitReceipt::new(checkpoint, context))
    })
}

fn runtime_url() -> Option<String> {
    std::env::var("OXIDEBATCH_POSTGRES_TEST_URL")
        .ok()
        .filter(|value| !value.is_empty())
}

struct Identity;

impl ItemProcessor<Value, Value> for Identity {
    async fn process(
        &self,
        item: &Value,
        _context: ProcessContext<'_>,
    ) -> Result<ProcessOutcome<Value>, ProcessorError> {
        std::future::ready(()).await;
        Ok(ProcessOutcome::Item(item.clone()))
    }
}

struct RecordingWriter(Arc<Mutex<Vec<Value>>>);

impl ItemWriter<Value> for RecordingWriter {
    async fn write(
        &self,
        items: &[Value],
        _context: WriteContext<'_>,
    ) -> Result<WriteOutcome, WriterError> {
        std::future::ready(()).await;
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend_from_slice(items);
        Ok(WriteOutcome::Written)
    }
}

fn nonce() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::SystemTime::UNIX_EPOCH)
        .expect("time moves forward")
        .as_nanos()
}

fn temp_path(name: &str, extension: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("oxide-batch-148-pg-{name}-{}.{extension}", nonce()))
}

fn fixture_stop_source() -> oxide_batch::StopSource {
    let (source, _token) = oxide_batch::StopSource::new();
    source
}

fn values(writer: &Arc<Mutex<Vec<Value>>>) -> Vec<Value> {
    writer
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

// ------------------------------------------------------------------ JSONL --

/// Proves JSONL reader restart resumes from exactly the last committed line
/// boundary through the real production restart path and real durable
/// committed state.
#[tokio::test]
async fn jsonl_reader_restarts_after_the_last_committed_line() -> Result<(), Box<dyn Error>> {
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    PostgresFixture::migrate(url.clone()).await?;
    let fixture = PostgresFixture::connect(url).await?;

    let source = "1\n2\n3\n4\n5\n";
    let path = temp_path("jsonl-reader-restart", "jsonl");
    std::fs::write(&path, source)?;

    let job_name = JobName::new(format!("oxide_batch_148_jsonl_reader_restart_{}", nonce()))?;
    let namespace = ComponentStreamIdentity::new("oxide-batch-test.jsonl-reader-restart")?;
    let revisions =
        chunk_component_revisions_with_delivery_mode(ChunkDeliveryMode::AtomicSameResource)
            .with_stream_revision(
                namespace.clone(),
                ComponentRevision::new("jsonl-reader-v1")?,
            );

    // Attempt A: chunk size 2. Lines 1+2 commit as chunk 1. Line 3 is
    // genuinely read (advancing the real position) and buffered into chunk
    // 2, then a stop is injected on line 4's read call, so chunk 2 (line 3 +
    // would-be-line 4) never commits: line 3 is consumed but not committed.
    let (reader_a, stream_a, contract_a) =
        jsonl_file_reader::<Value>(&path, JsonLinesFormat::new(), namespace.clone())?;
    let log = InjectionLog::new();
    let injected_reader_a = InjectedReader::new(
        reader_a,
        Trigger::after(3),
        ComponentAction::Stop(fixture_stop_source()),
        InjectionId::new(1),
        log.clone(),
    );
    let writer_a: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let step_a = ChunkStep::new(
        oxide_batch::StepName::new("jsonl_reader_restart")?,
        ChunkSize::new(2)?,
        injected_reader_a,
        Identity,
        RecordingWriter(Arc::clone(&writer_a)),
        Arc::new(fixture.transaction_manager(state_provider())),
        Arc::new(NoCompletion),
    )
    .with_item_stream(namespace.clone(), stream_a, contract_a);
    let chunk_job_a = ChunkJob::new(
        job_name.clone(),
        step_a,
        DefinitionRevision::new("jsonl-reader-restart-v1")?,
        &revisions,
    )?;
    let mut job_a = TestJob::new(
        chunk_job_a,
        fixture.repository().clone(),
        fixture.clock().clone(),
        fixture.ids().clone(),
    );
    let report_a = job_a.launch(&JobParameters::new()).await?;

    assert!(log.fired(InjectionId::new(1)));
    let chunk_report_a = report_a
        .chunk()
        .ok_or("attempt A must have reached the chunk step")?;
    assert_eq!(chunk_report_a.committed_counts().read().get(), 2);
    assert_eq!(
        report_a.launch().job_execution().metadata().status(),
        BatchStatus::Stopped,
    );
    assert_eq!(values(&writer_a), vec![json!(1), json!(2)]);

    // Attempt B: a fresh reader/stream pair over the same path.
    let (reader_b, stream_b, contract_b) =
        jsonl_file_reader::<Value>(&path, JsonLinesFormat::new(), namespace.clone())?;
    let writer_b: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::new(ObservingTransactions::new(
        fixture.transaction_manager(state_provider()),
    ));
    let step_b = ChunkStep::new(
        oxide_batch::StepName::new("jsonl_reader_restart")?,
        ChunkSize::new(2)?,
        reader_b,
        Identity,
        RecordingWriter(Arc::clone(&writer_b)),
        Arc::clone(&observed) as Arc<dyn ChunkTransactionManager>,
        Arc::new(NoCompletion),
    )
    .with_item_stream(namespace.clone(), stream_b, contract_b);
    let chunk_job_b = ChunkJob::new(
        job_name,
        step_b,
        DefinitionRevision::new("jsonl-reader-restart-v1")?,
        &revisions,
    )?;
    let mut job_b = TestJob::new(
        chunk_job_b,
        fixture.repository().clone(),
        fixture.clock().clone(),
        fixture.ids().clone(),
    );
    let report_b = job_b.launch(&JobParameters::new()).await?;

    assert_eq!(
        report_b.launch().job_execution().metadata().status(),
        BatchStatus::Completed,
    );
    let chunk_report_b = report_b
        .chunk()
        .ok_or("attempt B must have reached the chunk step")?;
    assert_eq!(
        chunk_report_b.committed_counts().read().get(),
        3,
        "attempt B committed exactly the uncommitted remainder: lines 3, 4, 5",
    );
    assert_eq!(
        values(&writer_b),
        vec![json!(3), json!(4), json!(5)],
        "attempt B resumed at line 3 -- not re-reading lines 1/2, not skipping line 3",
    );

    let mut combined = values(&writer_a);
    combined.extend(values(&writer_b));
    assert_eq!(
        combined,
        vec![json!(1), json!(2), json!(3), json!(4), json!(5)],
        "committed exactly once each across both attempts: no omission, no duplication",
    );

    let observed_progress = observed.observed_progress();
    assert_eq!(observed_progress.len(), 1);
    assert_eq!(observed_progress[0].read_ordinal(), 2);

    let _ = std::fs::remove_file(&path);
    Ok(())
}

/// Exercise the same-resource commit boundary with an outstanding lookahead.
/// The second chunk has written its output in the real PostgreSQL transaction
/// when injection rejects the candidate before issuing checkpoint SQL. The
/// rollback removes that output, and a fresh reader resumes from the prior
/// durable byte offset.
#[tokio::test]
async fn jsonl_peek_preserves_prior_checkpoint_after_enlisted_write_rollback()
-> Result<(), Box<dyn Error>> {
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    PostgresFixture::migrate(url.clone()).await?;
    let fixture = PostgresFixture::connect(url.clone()).await?;
    let inspector = prepare_peek_output(&url).await?;
    let input = temp_path("jsonl-peek-checkpoint", "jsonl");
    let _input_guard = RemoveFileOnDrop(&input);
    std::fs::write(&input, b"1\n22\n333\n")?;
    let job_name = JobName::new(format!("oxide_batch_753_jsonl_peek_{}", nonce()))?;
    let namespace = ComponentStreamIdentity::new("oxide-batch-test.jsonl-peek-checkpoint")?;
    let revisions =
        chunk_component_revisions_with_delivery_mode(ChunkDeliveryMode::AtomicSameResource)
            .with_stream_revision(namespace.clone(), ComponentRevision::new("jsonl-peek-v1")?);
    let log = InjectionLog::new();
    let parameters = JobParameters::new();

    for fail_second_chunk in [true, false] {
        let (reader, stream, contract) =
            jsonl_file_reader::<Value>(&input, JsonLinesFormat::new(), namespace.clone())?;
        let postgres = fixture.transaction_manager(state_provider());
        let transactions: Arc<dyn ChunkTransactionManager> = if fail_second_chunk {
            Arc::new(InjectedTransactions::new(
                postgres,
                2,
                PreCommitAction::Fail,
                InjectionId::new(1),
                log.clone(),
            ))
        } else {
            Arc::new(postgres)
        };
        let step = ChunkStep::new(
            oxide_batch::StepName::new("jsonl_peek")?,
            ChunkSize::new(1)?,
            PeekBeforeReturning(PeekReader::new(reader)),
            Identity,
            EnlistedPeekWriter(job_name.as_str().to_owned()),
            transactions,
            Arc::new(NoCompletion),
        )
        .with_item_stream(namespace.clone(), stream, contract);
        let definition = ChunkJob::new(
            job_name.clone(),
            step,
            DefinitionRevision::new("jsonl-peek-v1")?,
            &revisions,
        )?;
        let mut job = TestJob::new(
            definition,
            fixture.repository().clone(),
            fixture.clock().clone(),
            fixture.ids().clone(),
        );
        let report = job.launch(&parameters).await?;

        let status = report.launch().job_execution().metadata().status();
        let (output, offsets) = peek_output(&inspector, &job_name, &namespace).await?;

        if fail_second_chunk {
            assert!(log.fired(InjectionId::new(1)));
            assert_eq!(status, BatchStatus::Failed);
            assert_eq!(output, vec![1]);
            assert_eq!(offsets, vec![2]);
        } else {
            assert_eq!(status, BatchStatus::Completed);
            assert_eq!(output, vec![1, 22, 333]);
            assert_eq!(offsets, vec![2, 9]);
        }
    }
    inspector.close().await;
    Ok(())
}

async fn prepare_peek_output(url: &str) -> Result<sqlx::PgPool, sqlx::Error> {
    let inspector = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(url)
        .await?;
    sqlx::query("CREATE SCHEMA IF NOT EXISTS oxide_batch_business")
        .execute(&inspector)
        .await?;
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS oxide_batch_business.jsonl_peek_ordered_output (\
         job_name text NOT NULL, item bigint NOT NULL, \
         write_order bigint GENERATED ALWAYS AS IDENTITY, PRIMARY KEY (job_name, item))",
    )
    .execute(&inspector)
    .await?;

    Ok(inspector)
}

async fn peek_output(
    inspector: &sqlx::PgPool,
    job_name: &JobName,
    namespace: &ComponentStreamIdentity,
) -> Result<(Vec<i64>, Vec<i64>), sqlx::Error> {
    let output: Vec<i64> = sqlx::query_scalar(
        "SELECT item FROM oxide_batch_business.jsonl_peek_ordered_output WHERE job_name = $1 ORDER BY write_order",
    )
    .bind(job_name.as_str())
    .fetch_all(inspector)
    .await?;
    let offsets: Vec<i64> = sqlx::query_scalar(
        "SELECT (convert_from(c.payload, 'UTF8')::jsonb ->> 'byte')::bigint \
             FROM oxide_batch.ob_component_state c \
             JOIN oxide_batch.ob_step_execution s ON s.id = c.step_execution_id \
             JOIN oxide_batch.ob_job_execution j ON j.id = s.job_execution_id \
             JOIN oxide_batch.ob_job_instance i ON i.id = j.job_instance_id \
             WHERE i.job_name = $1 AND c.namespace = $2 ORDER BY s.id",
    )
    .bind(job_name.as_str())
    .bind(namespace.as_str())
    .fetch_all(inspector)
    .await?;

    Ok((output, offsets))
}

#[cfg(unix)]
mod jsonl_hard_stop {
    use std::os::unix::fs::DirBuilderExt;
    use std::os::unix::process::ExitStatusExt;
    use std::path::{Path, PathBuf};
    use std::process::{Child, Command, Stdio};
    use std::time::Duration;

    use oxide_batch::{
        ActorRef, BoxedReader, BoxedStream, FailureCategory, FailureId, FailureSummary, ItemStream,
        JobExecutionId, JobOperator, OperationId, OperatorOutcomeClass, OperatorRequest,
        OwnerToken, PostgresExplorer, ReasonCode, RecoveryDirective, RecoveryProposer,
        StaleThreshold, StreamStateContract, SystemClock, SystemMonotonicClock,
    };

    use super::*;

    const CHILD_DIR: &str = "OXIDEBATCH_JSONL_HARD_STOP_CHILD_DIR";
    const CHILD_JOB: &str = "OXIDEBATCH_JSONL_HARD_STOP_CHILD_JOB";
    const NAMESPACE: &str = "oxide-batch-test.jsonl-peek-hard-stop";
    const REACHED: &str = "second-write-staged";
    const INPUT: &str = "input.jsonl";
    const SIGKILL: i32 = 9; // std::process::Child::kill on the hosted Unix runner.

    fn disposable_ci_url() -> Result<Option<String>, Box<dyn Error>> {
        // This test deliberately hard-stops its own worker: never select a
        // locally configured or shared database, even when other PG tests use it.
        if std::env::var("GITHUB_ACTIONS").as_deref() != Ok("true")
            || std::env::var("RUNNER_ENVIRONMENT").as_deref() != Ok("github-hosted")
        {
            return Ok(None);
        }
        let requires_db = matches!(
            std::env::var("GITHUB_JOB").as_deref(),
            Ok("postgres-item-components" | "m6-conformance-shard")
        );
        let Some(url) = runtime_url() else {
            if requires_db {
                return Err(
                    "dedicated hosted PostgreSQL job did not configure OXIDEBATCH_POSTGRES_TEST_URL"
                        .into(),
                );
            }
            return Ok(None);
        };
        let options: sqlx::postgres::PgConnectOptions = url.parse()?;
        if options.get_host() != "127.0.0.1"
            || options.get_port() != 5432
            || options.get_socket().is_some()
            || !matches!(
                options.get_database(),
                Some("oxide_batch_item_components" | "oxide_batch_m6_conformance")
            )
        {
            return Err(
                "hard-stop validation requires a disposable hosted CI PostgreSQL DB".into(),
            );
        }
        Ok(Some(url))
    }

    struct TrialDirectory(PathBuf);
    impl Drop for TrialDirectory {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    struct OwnedChild(Child);
    impl Drop for OwnedChild {
        fn drop(&mut self) {
            if !matches!(self.0.try_wait(), Ok(Some(_))) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
    }

    struct ParkAfterSecondWrite {
        writer: EnlistedPeekWriter,
        marker: PathBuf,
    }

    impl ItemWriter<Value> for ParkAfterSecondWrite {
        async fn write<'a>(
            &'a self,
            items: &'a [Value],
            context: WriteContext<'a>,
        ) -> Result<WriteOutcome, WriterError> {
            let outcome = self.writer.write(items, context).await?;
            if items == [json!(22)] {
                // PostgreSQL acknowledged this INSERT inside an open chunk
                // transaction. This writer has not returned to the commit path.
                std::fs::write(&self.marker, b"enlisted insert acknowledged\n")
                    .map_err(|_| WriterError::new())?;
                tokio::time::sleep(Duration::from_secs(45)).await;
                return Err(WriterError::new());
            }
            Ok(outcome)
        }
    }

    async fn launch(
        fixture: &PostgresFixture,
        job_name: &JobName,
        reader: impl ItemReader<Value> + 'static,
        stream: impl ItemStream + 'static,
        contract: StreamStateContract,
        writer: impl ItemWriter<Value> + 'static,
    ) -> Result<BatchStatus, Box<dyn Error>> {
        let namespace = ComponentStreamIdentity::new(NAMESPACE)?;
        let revisions =
            chunk_component_revisions_with_delivery_mode(ChunkDeliveryMode::AtomicSameResource)
                .with_stream_revision(namespace.clone(), ComponentRevision::new("jsonl-peek-v1")?);
        let step = ChunkStep::new(
            oxide_batch::StepName::new("jsonl_peek")?,
            ChunkSize::new(1)?,
            reader,
            Identity,
            writer,
            Arc::new(fixture.transaction_manager(state_provider())),
            Arc::new(NoCompletion),
        )
        .with_item_stream(namespace, stream, contract);
        let definition = ChunkJob::new(
            job_name.clone(),
            step,
            DefinitionRevision::new("jsonl-peek-v1")?,
            &revisions,
        )?;
        let mut job = TestJob::new(
            definition,
            fixture.repository().clone(),
            fixture.clock().clone(),
            fixture.ids().clone(),
        );
        let report = job.launch(&JobParameters::new()).await?;
        Ok(report.launch().job_execution().metadata().status())
    }

    async fn resolve_killed_attempt(
        fixture: &PostgresFixture,
        execution: JobExecutionId,
    ) -> Result<(), Box<dyn Error>> {
        // The fixture intentionally timestamps metadata at its epoch; use
        // real wall and monotonic clocks for normal database staleness checks.
        let repository = fixture.repository();
        let proposal = RecoveryProposer::new(
            PostgresExplorer::new(repository.clone()),
            Arc::new(SystemClock),
            Arc::new(SystemMonotonicClock::new()),
            OwnerToken::from_bytes([5; 16]),
        )
        .with_stale_threshold(StaleThreshold::new(Duration::from_mins(1))?)
        .propose(execution)
        .await?;
        assert_eq!(proposal.evidence().status(), BatchStatus::Started);
        assert!(!proposal.evidence().unknown_commit());
        let request = OperatorRequest::recover(
            OperationId::new(format!("jsonl-hard-stop-{}", execution.get()))?,
            ActorRef::new("operator:test-jsonl-hard-stop")?,
            ReasonCode::new("PROCESS_KILL_INSPECTED")?,
            RecoveryDirective::MarkFailed(FailureSummary::new(
                FailureCategory::PermanentInfrastructure,
                FailureId::new(1)?,
            )),
            &proposal,
        );
        fixture.clock().advance(Duration::from_secs(1))?;
        let operator = JobOperator::new(repository.clone(), Arc::new(fixture.clock().clone()));
        let outcome = operator.execute(&request).await?;
        assert_eq!(outcome.class(), OperatorOutcomeClass::Applied);
        assert_eq!(outcome.record().result_status(), Some(BatchStatus::Failed));
        Ok(())
    }

    #[tokio::test]
    async fn jsonl_peek_restarts_exactly_once_after_worker_sigkill() -> Result<(), Box<dyn Error>> {
        let Some(url) = disposable_ci_url()? else {
            eprintln!(
                "skipped: hard-stop test requires the GitHub-hosted disposable PostgreSQL fixture"
            );
            return Ok(());
        };
        PostgresFixture::migrate(url.clone()).await?;
        let fixture = PostgresFixture::connect(url.clone()).await?;
        let inspector = prepare_peek_output(&url).await?;
        let path = temp_path("jsonl-hard-stop", "dir");
        std::fs::DirBuilder::new().mode(0o700).create(&path)?;
        let trial = TrialDirectory(path);
        let input = trial.0.join(INPUT);
        std::fs::write(&input, b"1\n22\n333\n")?;
        let job_name = JobName::new(format!("oxide_batch_753_jsonl_sigkill_{}", nonce()))?;
        let namespace = ComponentStreamIdentity::new(NAMESPACE)?;
        let mut worker = OwnedChild(
            Command::new(std::env::current_exe()?)
                .args([
                    "--exact",
                    "jsonl_hard_stop::jsonl_hard_stop_worker",
                    "--nocapture",
                ])
                .env(CHILD_DIR, &trial.0)
                .env(CHILD_JOB, job_name.as_str())
                .stdin(Stdio::null())
                .spawn()?,
        );
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Some(status) = worker.0.try_wait()? {
                    return Err(std::io::Error::other(format!(
                        "worker exited before acknowledgment: {status}"
                    )));
                }
                if trial.0.join(REACHED).is_file() {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await??;

        let started: Vec<(i64, String)> = sqlx::query_as(
            "SELECT j.id, j.status FROM oxide_batch.ob_job_execution j
             JOIN oxide_batch.ob_job_instance i ON i.id = j.job_instance_id
             WHERE i.job_name = $1 ORDER BY j.attempt",
        )
        .bind(job_name.as_str())
        .fetch_all(&inspector)
        .await?;
        let [(id, status)] = started.as_slice() else {
            return Err("expected exactly one execution owned by the trial worker".into());
        };
        assert_eq!(status, "STARTED");
        assert_eq!(
            peek_output(&inspector, &job_name, &namespace).await?,
            (vec![1], vec![2])
        );

        worker.0.kill()?;
        assert_eq!(worker.0.wait()?.signal(), Some(SIGKILL));
        assert_eq!(
            peek_output(&inspector, &job_name, &namespace).await?,
            (vec![1], vec![2])
        );
        resolve_killed_attempt(&fixture, JobExecutionId::new(u64::try_from(*id)?)?).await?;
        assert_eq!(
            peek_output(&inspector, &job_name, &namespace).await?,
            (vec![1], vec![2])
        );

        let (delegate, stream, contract) =
            jsonl_file_reader::<Value>(&input, JsonLinesFormat::new(), namespace.clone())?;
        let result = launch(
            &fixture,
            &job_name,
            PeekBeforeReturning(PeekReader::new(BoxedReader::<Value>::new(delegate))),
            BoxedStream::new(stream),
            contract,
            EnlistedPeekWriter(job_name.as_str().to_owned()),
        )
        .await?;
        assert_eq!(result, BatchStatus::Completed);
        assert_eq!(
            peek_output(&inspector, &job_name, &namespace).await?,
            (vec![1, 22, 333], vec![2, 9])
        );
        inspector.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn jsonl_hard_stop_worker() -> Result<(), Box<dyn Error>> {
        let Some(directory) = std::env::var_os(CHILD_DIR) else {
            return Ok(());
        };
        let job_name = JobName::new(std::env::var(CHILD_JOB)?)?;
        let url = disposable_ci_url()?.ok_or("worker requires hosted disposable fixture")?;
        let fixture = PostgresFixture::connect(url).await?;
        let directory = Path::new(&directory);
        let (reader, stream, contract) = jsonl_file_reader::<Value>(
            directory.join(INPUT),
            JsonLinesFormat::new(),
            ComponentStreamIdentity::new(NAMESPACE)?,
        )?;
        let result = launch(
            &fixture,
            &job_name,
            PeekBeforeReturning(PeekReader::new(reader)),
            stream,
            contract,
            ParkAfterSecondWrite {
                writer: EnlistedPeekWriter(job_name.as_str().to_owned()),
                marker: directory.join(REACHED),
            },
        )
        .await?;
        Err(format!("hard-stop worker returned instead of receiving SIGKILL: {result:?}").into())
    }
}

struct PeekBeforeReturning<R>(PeekReader<Value, R>);

impl<R: ItemReader<Value>> ItemReader<Value> for PeekBeforeReturning<R> {
    async fn read(&mut self, context: ReadContext<'_>) -> Result<ReadOutcome<Value>, ReaderError> {
        let read = self.0.read(context).await?;
        if matches!(read, ReadOutcome::Item(_)) {
            self.0.peek(context).await?;
        }
        Ok(read)
    }
}

struct EnlistedPeekWriter(String);

impl ItemWriter<Value> for EnlistedPeekWriter {
    async fn write(
        &self,
        items: &[Value],
        mut context: WriteContext<'_>,
    ) -> Result<WriteOutcome, WriterError> {
        let transaction = context.transaction().ok_or_else(WriterError::new)?;
        for item in items {
            let bindings = [
                BusinessValue::text(&self.0),
                BusinessValue::i64(item.as_i64().ok_or_else(WriterError::new)?),
            ];
            transaction.execute(BusinessStatement::new(
                "INSERT INTO oxide_batch_business.jsonl_peek_ordered_output (job_name, item) VALUES ($1, $2)",
                &bindings,
            )).await.map_err(WriterError::from_business_transaction)?;
        }
        Ok(WriteOutcome::Written)
    }
}

struct RemoveFileOnDrop<'a>(&'a std::path::Path);

impl Drop for RemoveFileOnDrop<'_> {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(self.0);
    }
}

/// Proves the JSONL writer truncates a physically-present but
/// never-committed tail on restart, and that the resumed record is written
/// exactly once.
#[tokio::test]
async fn jsonl_writer_truncates_uncommitted_tail_and_resumes_exactly_once()
-> Result<(), Box<dyn Error>> {
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    PostgresFixture::migrate(url.clone()).await?;
    let fixture = PostgresFixture::connect(url).await?;

    let path = temp_path("jsonl-writer-truncate", "jsonl");
    let job_name = JobName::new(format!("oxide_batch_148_jsonl_writer_restart_{}", nonce()))?;
    let namespace = ComponentStreamIdentity::new("oxide-batch-test.jsonl-writer-restart")?;
    let revisions =
        chunk_component_revisions_with_delivery_mode(ChunkDeliveryMode::AtomicSameResource)
            .with_stream_revision(
                namespace.clone(),
                ComponentRevision::new("jsonl-writer-v1")?,
            );

    let (writer_a, stream_a, contract_a) =
        jsonl_writer(&path, JsonLinesFormat::new(), namespace.clone())?;
    let log = InjectionLog::new();
    let injected_transactions_a = InjectedTransactions::new(
        fixture.transaction_manager(state_provider()),
        2,
        PreCommitAction::Fail,
        InjectionId::new(1),
        log.clone(),
    );
    let step_a = ChunkStep::new(
        oxide_batch::StepName::new("jsonl_writer_restart")?,
        ChunkSize::new(1)?,
        IterReader::new(vec![json!(1), json!(2), json!(3)]),
        Identity,
        writer_a,
        Arc::new(injected_transactions_a),
        Arc::new(NoCompletion),
    )
    .with_item_stream(namespace.clone(), stream_a, contract_a);
    let chunk_job_a = ChunkJob::new(
        job_name.clone(),
        step_a,
        DefinitionRevision::new("jsonl-writer-restart-v1")?,
        &revisions,
    )?;
    let mut job_a = TestJob::new(
        chunk_job_a,
        fixture.repository().clone(),
        fixture.clock().clone(),
        fixture.ids().clone(),
    );
    let report_a = job_a.launch(&JobParameters::new()).await?;

    assert!(log.fired(InjectionId::new(1)));
    let chunk_report_a = report_a
        .chunk()
        .ok_or("attempt A must have reached the chunk step")?;
    assert_eq!(chunk_report_a.committed_counts().written().get(), 1);

    let bytes_after_a = std::fs::read(&path)?;
    assert_eq!(
        bytes_after_a,
        b"1\n2\n".to_vec(),
        "record 2's bytes are physically present despite never committing"
    );

    let (writer_b, stream_b, contract_b) =
        jsonl_writer(&path, JsonLinesFormat::new(), namespace.clone())?;
    let step_b = ChunkStep::new(
        oxide_batch::StepName::new("jsonl_writer_restart")?,
        ChunkSize::new(1)?,
        IterReader::new(vec![json!(2), json!(3)]),
        Identity,
        writer_b,
        Arc::new(fixture.transaction_manager(state_provider())),
        Arc::new(NoCompletion),
    )
    .with_item_stream(namespace.clone(), stream_b, contract_b);
    let chunk_job_b = ChunkJob::new(
        job_name,
        step_b,
        DefinitionRevision::new("jsonl-writer-restart-v1")?,
        &revisions,
    )?;
    let mut job_b = TestJob::new(
        chunk_job_b,
        fixture.repository().clone(),
        fixture.clock().clone(),
        fixture.ids().clone(),
    );
    let report_b = job_b.launch(&JobParameters::new()).await?;

    assert_eq!(
        report_b.launch().job_execution().metadata().status(),
        BatchStatus::Completed,
    );
    let final_bytes = std::fs::read(&path)?;
    assert_eq!(
        final_bytes,
        b"1\n2\n3\n".to_vec(),
        "the committed prefix is preserved and record 2 appears exactly once"
    );

    let _ = std::fs::remove_file(&path);
    Ok(())
}

/// Proves the JSONL writer fails closed rather than fabricating progress
/// when the output file is shorter than the last committed byte length.
#[tokio::test]
async fn jsonl_writer_fails_closed_when_the_file_is_shorter_than_committed()
-> Result<(), Box<dyn Error>> {
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    PostgresFixture::migrate(url.clone()).await?;
    let fixture = PostgresFixture::connect(url).await?;

    let path = temp_path("jsonl-writer-fail-closed", "jsonl");
    let job_name = JobName::new(format!(
        "oxide_batch_148_jsonl_writer_fail_closed_{}",
        nonce()
    ))?;
    let namespace = ComponentStreamIdentity::new("oxide-batch-test.jsonl-writer-fail-closed")?;
    let revisions =
        chunk_component_revisions_with_delivery_mode(ChunkDeliveryMode::AtomicSameResource)
            .with_stream_revision(
                namespace.clone(),
                ComponentRevision::new("jsonl-writer-v1")?,
            );

    let (writer_a, stream_a, contract_a) =
        jsonl_writer(&path, JsonLinesFormat::new(), namespace.clone())?;
    let log = InjectionLog::new();
    let injected_reader_a = InjectedReader::new(
        IterReader::new(vec![json!(1), json!(2), json!(3)]),
        Trigger::after(1),
        ComponentAction::Stop(fixture_stop_source()),
        InjectionId::new(1),
        log.clone(),
    );
    let step_a = ChunkStep::new(
        oxide_batch::StepName::new("jsonl_writer_fail_closed")?,
        ChunkSize::new(1)?,
        injected_reader_a,
        Identity,
        writer_a,
        Arc::new(fixture.transaction_manager(state_provider())),
        Arc::new(NoCompletion),
    )
    .with_item_stream(namespace.clone(), stream_a, contract_a);
    let chunk_job_a = ChunkJob::new(
        job_name.clone(),
        step_a,
        DefinitionRevision::new("jsonl-writer-fail-closed-v1")?,
        &revisions,
    )?;
    let mut job_a = TestJob::new(
        chunk_job_a,
        fixture.repository().clone(),
        fixture.clock().clone(),
        fixture.ids().clone(),
    );
    let report_a = job_a.launch(&JobParameters::new()).await?;
    assert!(log.fired(InjectionId::new(1)));
    assert_eq!(
        report_a.launch().job_execution().metadata().status(),
        BatchStatus::Stopped,
    );
    assert_eq!(std::fs::read(&path)?, b"1\n".to_vec());

    std::fs::write(&path, b"")?;

    let (writer_b, stream_b, contract_b) =
        jsonl_writer(&path, JsonLinesFormat::new(), namespace.clone())?;
    let step_b = ChunkStep::new(
        oxide_batch::StepName::new("jsonl_writer_fail_closed")?,
        ChunkSize::new(1)?,
        IterReader::new(vec![json!(3)]),
        Identity,
        writer_b,
        Arc::new(fixture.transaction_manager(state_provider())),
        Arc::new(NoCompletion),
    )
    .with_item_stream(namespace.clone(), stream_b, contract_b);
    let chunk_job_b = ChunkJob::new(
        job_name,
        step_b,
        DefinitionRevision::new("jsonl-writer-fail-closed-v1")?,
        &revisions,
    )?;
    let mut job_b = TestJob::new(
        chunk_job_b,
        fixture.repository().clone(),
        fixture.clock().clone(),
        fixture.ids().clone(),
    );
    let report_b = job_b.launch(&JobParameters::new()).await?;

    assert_eq!(
        report_b.launch().job_execution().metadata().status(),
        BatchStatus::Failed,
    );
    assert_eq!(std::fs::read(&path)?, Vec::<u8>::new());

    let _ = std::fs::remove_file(&path);
    Ok(())
}

// ------------------------------------------------------------ JSON array --

fn json_array_source() -> &'static str {
    "[\n  \"first\",\n  {\n    \"note\": \"a,b]c\\\"d\"\n  },\n  \"third\",\n  \"fourth\",\n  \"fifth\"\n]\n"
}

/// Proves streaming JSON-array reader restart resumes at exactly the last
/// committed *element* boundary -- never mid the multi-line, delimiter- and
/// escape-containing second element, never re-reading committed elements,
/// never skipping the uncommitted one -- through the real production
/// restart path and real durable committed state. Also proves a
/// naive line-count-based restart would land at the wrong byte offset for
/// this exact fixture, since the second element alone spans several
/// physical lines.
#[tokio::test]
async fn json_array_reader_restarts_after_the_last_committed_element_never_mid_element()
-> Result<(), Box<dyn Error>> {
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    PostgresFixture::migrate(url.clone()).await?;
    let fixture = PostgresFixture::connect(url).await?;

    let source = json_array_source();
    let path = temp_path("json-array-reader-restart", "json");
    std::fs::write(&path, source)?;

    let job_name = JobName::new(format!(
        "oxide_batch_148_json_array_reader_restart_{}",
        nonce()
    ))?;
    let namespace = ComponentStreamIdentity::new("oxide-batch-test.json-array-reader-restart")?;
    let revisions =
        chunk_component_revisions_with_delivery_mode(ChunkDeliveryMode::AtomicSameResource)
            .with_stream_revision(
                namespace.clone(),
                ComponentRevision::new("json-array-reader-v1")?,
            );

    // Attempt A: chunk size 2. "first" + the multi-line object commit as
    // chunk 1. "third" is genuinely read (advancing the real position) and
    // buffered into chunk 2, then a stop is injected on "fourth"'s read
    // call, so chunk 2 never commits: "third" is consumed but not
    // committed.
    let (reader_a, stream_a, contract_a) =
        json_array_file_reader::<Value>(&path, JsonArrayFormat::new(), namespace.clone())?;
    let log = InjectionLog::new();
    let injected_reader_a = InjectedReader::new(
        reader_a,
        Trigger::after(3),
        ComponentAction::Stop(fixture_stop_source()),
        InjectionId::new(1),
        log.clone(),
    );
    let writer_a: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let step_a = ChunkStep::new(
        oxide_batch::StepName::new("json_array_reader_restart")?,
        ChunkSize::new(2)?,
        injected_reader_a,
        Identity,
        RecordingWriter(Arc::clone(&writer_a)),
        Arc::new(fixture.transaction_manager(state_provider())),
        Arc::new(NoCompletion),
    )
    .with_item_stream(namespace.clone(), stream_a, contract_a);
    let chunk_job_a = ChunkJob::new(
        job_name.clone(),
        step_a,
        DefinitionRevision::new("json-array-reader-restart-v1")?,
        &revisions,
    )?;
    let mut job_a = TestJob::new(
        chunk_job_a,
        fixture.repository().clone(),
        fixture.clock().clone(),
        fixture.ids().clone(),
    );
    let report_a = job_a.launch(&JobParameters::new()).await?;

    assert!(log.fired(InjectionId::new(1)));
    let chunk_report_a = report_a
        .chunk()
        .ok_or("attempt A must have reached the chunk step")?;
    assert_eq!(chunk_report_a.committed_counts().read().get(), 2);
    assert_eq!(
        report_a.launch().job_execution().metadata().status(),
        BatchStatus::Stopped,
    );
    assert_eq!(
        values(&writer_a),
        vec![json!("first"), json!({"note": "a,b]c\"d"})],
        "only the first two elements committed in attempt A",
    );

    // Positive control: a naive restart that resumed after the Nth physical
    // line (N = 2 committed elements) would land far short of the real
    // checkpoint, because the second element alone spans multiple lines.
    let newline_positions: Vec<usize> = source
        .bytes()
        .enumerate()
        .filter(|&(_, byte)| byte == b'\n')
        .map(|(index, _)| index)
        .collect();
    let naive_two_line_offset = newline_positions[1] + 1;
    assert!(
        naive_two_line_offset
            < source
                .find("\"third\"")
                .expect("fixture contains \"third\""),
        "sanity: a 2-line-based resume point must land before the real second element even ends"
    );

    // Attempt B: a fresh reader/stream pair over the same path.
    let (reader_b, stream_b, contract_b) =
        json_array_file_reader::<Value>(&path, JsonArrayFormat::new(), namespace.clone())?;
    let writer_b: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::new(ObservingTransactions::new(
        fixture.transaction_manager(state_provider()),
    ));
    let step_b = ChunkStep::new(
        oxide_batch::StepName::new("json_array_reader_restart")?,
        ChunkSize::new(2)?,
        reader_b,
        Identity,
        RecordingWriter(Arc::clone(&writer_b)),
        Arc::clone(&observed) as Arc<dyn ChunkTransactionManager>,
        Arc::new(NoCompletion),
    )
    .with_item_stream(namespace.clone(), stream_b, contract_b);
    let chunk_job_b = ChunkJob::new(
        job_name,
        step_b,
        DefinitionRevision::new("json-array-reader-restart-v1")?,
        &revisions,
    )?;
    let mut job_b = TestJob::new(
        chunk_job_b,
        fixture.repository().clone(),
        fixture.clock().clone(),
        fixture.ids().clone(),
    );
    let report_b = job_b.launch(&JobParameters::new()).await?;

    assert_eq!(
        report_b.launch().job_execution().metadata().status(),
        BatchStatus::Completed,
    );
    let chunk_report_b = report_b
        .chunk()
        .ok_or("attempt B must have reached the chunk step")?;
    assert_eq!(
        chunk_report_b.committed_counts().read().get(),
        3,
        "attempt B committed exactly the uncommitted remainder: third, fourth, fifth",
    );
    assert_eq!(
        values(&writer_b),
        vec![json!("third"), json!("fourth"), json!("fifth")],
        "attempt B resumed at \"third\" -- not re-reading the first two elements, not skipping \
         \"third\", not landing mid the multi-line second element",
    );

    let mut combined = values(&writer_a);
    combined.extend(values(&writer_b));
    assert_eq!(
        combined,
        vec![
            json!("first"),
            json!({"note": "a,b]c\"d"}),
            json!("third"),
            json!("fourth"),
            json!("fifth"),
        ],
        "committed exactly once each across both attempts",
    );

    let observed_progress = observed.observed_progress();
    assert_eq!(observed_progress.len(), 1);
    assert_eq!(observed_progress[0].read_ordinal(), 2);

    let _ = std::fs::remove_file(&path);
    Ok(())
}

/// Proves the JSON-array writer truncates a physically-present but
/// never-committed tail on restart, resumes with correct comma state (the
/// restart happens after at least one committed element), and produces
/// valid, exactly-once JSON when the array is finally closed.
#[tokio::test]
async fn json_array_writer_truncates_uncommitted_tail_and_resumes_exactly_once()
-> Result<(), Box<dyn Error>> {
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    PostgresFixture::migrate(url.clone()).await?;
    let fixture = PostgresFixture::connect(url).await?;

    let path = temp_path("json-array-writer-truncate", "json");
    let job_name = JobName::new(format!(
        "oxide_batch_148_json_array_writer_restart_{}",
        nonce()
    ))?;
    let namespace = ComponentStreamIdentity::new("oxide-batch-test.json-array-writer-restart")?;
    let revisions =
        chunk_component_revisions_with_delivery_mode(ChunkDeliveryMode::AtomicSameResource)
            .with_stream_revision(
                namespace.clone(),
                ComponentRevision::new("json-array-writer-v1")?,
            );

    let (writer_a, stream_a, contract_a) = json_array_writer(&path, namespace.clone())?;
    let log = InjectionLog::new();
    let injected_transactions_a = InjectedTransactions::new(
        fixture.transaction_manager(state_provider()),
        2,
        PreCommitAction::Fail,
        InjectionId::new(1),
        log.clone(),
    );
    let step_a = ChunkStep::new(
        oxide_batch::StepName::new("json_array_writer_restart")?,
        ChunkSize::new(1)?,
        IterReader::new(vec![json!(1), json!(2), json!(3)]),
        Identity,
        writer_a,
        Arc::new(injected_transactions_a),
        Arc::new(NoCompletion),
    )
    .with_item_stream(namespace.clone(), stream_a, contract_a);
    let chunk_job_a = ChunkJob::new(
        job_name.clone(),
        step_a,
        DefinitionRevision::new("json-array-writer-restart-v1")?,
        &revisions,
    )?;
    let mut job_a = TestJob::new(
        chunk_job_a,
        fixture.repository().clone(),
        fixture.clock().clone(),
        fixture.ids().clone(),
    );
    let report_a = job_a.launch(&JobParameters::new()).await?;

    assert!(log.fired(InjectionId::new(1)));
    let chunk_report_a = report_a
        .chunk()
        .ok_or("attempt A must have reached the chunk step")?;
    assert_eq!(
        chunk_report_a.committed_counts().written().get(),
        1,
        "only chunk 1 (item 1) committed durably in attempt A",
    );

    let bytes_after_a = std::fs::read(&path)?;
    assert_eq!(
        bytes_after_a,
        b"[1,2".to_vec(),
        "item 2's bytes are physically present despite never committing, and the array is not \
         yet closed"
    );

    let (writer_b, stream_b, contract_b) = json_array_writer(&path, namespace.clone())?;
    let step_b = ChunkStep::new(
        oxide_batch::StepName::new("json_array_writer_restart")?,
        ChunkSize::new(1)?,
        IterReader::new(vec![json!(2), json!(3)]),
        Identity,
        writer_b,
        Arc::new(fixture.transaction_manager(state_provider())),
        Arc::new(NoCompletion),
    )
    .with_item_stream(namespace.clone(), stream_b, contract_b);
    let chunk_job_b = ChunkJob::new(
        job_name,
        step_b,
        DefinitionRevision::new("json-array-writer-restart-v1")?,
        &revisions,
    )?;
    let mut job_b = TestJob::new(
        chunk_job_b,
        fixture.repository().clone(),
        fixture.clock().clone(),
        fixture.ids().clone(),
    );
    let report_b = job_b.launch(&JobParameters::new()).await?;

    assert_eq!(
        report_b.launch().job_execution().metadata().status(),
        BatchStatus::Completed,
    );
    let final_bytes = std::fs::read(&path)?;
    assert_eq!(
        final_bytes,
        b"[1,2,3]".to_vec(),
        "the committed prefix is preserved, comma state resumed correctly (no doubled/missing \
         comma), item 2 appears exactly once, and the array is closed exactly once",
    );
    let reparsed: Value = serde_json::from_slice(&final_bytes)?;
    assert_eq!(reparsed, json!([1, 2, 3]));

    let _ = std::fs::remove_file(&path);
    Ok(())
}

/// Proves the JSON-array writer fails closed rather than fabricating
/// progress when the output file is shorter than the last committed byte
/// length.
#[tokio::test]
async fn json_array_writer_fails_closed_when_the_file_is_shorter_than_committed()
-> Result<(), Box<dyn Error>> {
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    PostgresFixture::migrate(url.clone()).await?;
    let fixture = PostgresFixture::connect(url).await?;

    let path = temp_path("json-array-writer-fail-closed", "json");
    let job_name = JobName::new(format!(
        "oxide_batch_148_json_array_writer_fail_closed_{}",
        nonce()
    ))?;
    let namespace = ComponentStreamIdentity::new("oxide-batch-test.json-array-writer-fail-closed")?;
    let revisions =
        chunk_component_revisions_with_delivery_mode(ChunkDeliveryMode::AtomicSameResource)
            .with_stream_revision(
                namespace.clone(),
                ComponentRevision::new("json-array-writer-v1")?,
            );

    let (writer_a, stream_a, contract_a) = json_array_writer(&path, namespace.clone())?;
    let log = InjectionLog::new();
    let injected_reader_a = InjectedReader::new(
        IterReader::new(vec![json!(1), json!(2), json!(3)]),
        Trigger::after(1),
        ComponentAction::Stop(fixture_stop_source()),
        InjectionId::new(1),
        log.clone(),
    );
    let step_a = ChunkStep::new(
        oxide_batch::StepName::new("json_array_writer_fail_closed")?,
        ChunkSize::new(1)?,
        injected_reader_a,
        Identity,
        writer_a,
        Arc::new(fixture.transaction_manager(state_provider())),
        Arc::new(NoCompletion),
    )
    .with_item_stream(namespace.clone(), stream_a, contract_a);
    let chunk_job_a = ChunkJob::new(
        job_name.clone(),
        step_a,
        DefinitionRevision::new("json-array-writer-fail-closed-v1")?,
        &revisions,
    )?;
    let mut job_a = TestJob::new(
        chunk_job_a,
        fixture.repository().clone(),
        fixture.clock().clone(),
        fixture.ids().clone(),
    );
    let report_a = job_a.launch(&JobParameters::new()).await?;
    assert!(log.fired(InjectionId::new(1)));
    assert_eq!(
        report_a.launch().job_execution().metadata().status(),
        BatchStatus::Stopped,
    );
    assert_eq!(std::fs::read(&path)?, b"[1".to_vec());

    std::fs::write(&path, b"")?;

    let (writer_b, stream_b, contract_b) = json_array_writer(&path, namespace.clone())?;
    let step_b = ChunkStep::new(
        oxide_batch::StepName::new("json_array_writer_fail_closed")?,
        ChunkSize::new(1)?,
        IterReader::new(vec![json!(3)]),
        Identity,
        writer_b,
        Arc::new(fixture.transaction_manager(state_provider())),
        Arc::new(NoCompletion),
    )
    .with_item_stream(namespace.clone(), stream_b, contract_b);
    let chunk_job_b = ChunkJob::new(
        job_name,
        step_b,
        DefinitionRevision::new("json-array-writer-fail-closed-v1")?,
        &revisions,
    )?;
    let mut job_b = TestJob::new(
        chunk_job_b,
        fixture.repository().clone(),
        fixture.clock().clone(),
        fixture.ids().clone(),
    );
    let report_b = job_b.launch(&JobParameters::new()).await?;

    assert_eq!(
        report_b.launch().job_execution().metadata().status(),
        BatchStatus::Failed,
        "an output shorter than its committed checkpoint must fail closed",
    );
    assert_eq!(std::fs::read(&path)?, Vec::<u8>::new());

    let _ = std::fs::remove_file(&path);
    Ok(())
}
