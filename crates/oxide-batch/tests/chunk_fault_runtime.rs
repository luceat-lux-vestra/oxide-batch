//! Deterministic retry, backoff, skip, rollback, and item-listener execution.
//!
//! These scenarios cover the M3 chunk-integration slice of `FT-RETRY-001`,
//! `FT-BACKOFF-001`, `FT-SKIP-001`, `FT-ROLLBACK-001`, and
//! `LISTENER-ITEM-001`. Crash, restart, and durable-reservation evidence is
//! owned by the `PostgreSQL` workstream.

#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::similar_names,
    clippy::type_complexity
)]

#[allow(dead_code)]
#[path = "support/clock.rs"]
mod clock;
#[path = "support/failure_ids.rs"]
mod failure_ids;
#[allow(dead_code)]
#[path = "support/ids.rs"]
mod ids;
#[allow(dead_code)]
#[path = "support/secrets.rs"]
mod secrets;

use std::collections::VecDeque;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, UNIX_EPOCH};

use clock::ManualClock;
use ids::DeterministicIds;

use oxide_batch::{
    BackoffOutcome, BackoffPolicy, BackoffSleeper, BoxFuture, BusinessTransaction,
    BusinessTransactionError, BusinessWriteResult, Checkpoint, ChunkCommitReceipt, ChunkCompletion,
    ChunkCompletionContext, ChunkCompletionError, ChunkCompletionOutcome, ChunkComponentRevisions,
    ChunkCounts, ChunkDeliveryMode, ChunkExecutionOutcome, ChunkExecutionReport, ChunkFailure,
    ChunkFaultProgress, ChunkJob, ChunkListener, ChunkRestartContract, ChunkSize, ChunkStep,
    ChunkTransaction, ChunkTransactionContext, ChunkTransactionError, ChunkTransactionManager,
    ClassifierRevision, ComponentRevision, DefinitionRevision, ExecutionAttempt, ExecutionContext,
    ExecutionCorrelation, FailureCategory, FaultAction, FaultClassifier, FaultDescriptor,
    FaultPhase, FaultPolicy, FaultPolicyError, FaultProgress, FaultRule, FaultRuntime,
    FaultStateStore, FlowExecutionOutcome, FlowGraph, FlowJob, FlowLauncher, FlowNode, FlowTarget,
    InMemoryFaultState, InMemoryJobRepository, InheritedStepProgress, ItemListenerContext,
    ItemListenerSet, ItemProcessor, ItemReader, ItemWriter, JobExecutionId, JobInstanceId,
    JobLauncher, JobName, JobParameters, JobRepository, LifecycleEvent, LifecycleEventKind,
    LifecycleEventSink, ListenerError, NodeId, ProcessContext, ProcessListener, ProcessOutcome,
    ProcessorError, ReadContext, ReadListener, ReadOutcome, ReaderError, RepeatCallbackError,
    RepeatContext, RepeatDefinition, RepeatId, RepeatInterceptor, RepeatInterceptorDefinition,
    RepeatInterceptorId, RepeatInterceptorKind, RepeatInterceptorRegistration, RepeatPolicy,
    RepeatPolicyConfiguration, RepeatPolicyDefinition, RepeatPolicyKind, RepeatPolicyOutcome,
    RepeatPolicyRegistration, RepeatRuntimeRegistration, RepeatStateSchema, RetryCounts,
    RetryLimit, RetryOrdinal, RetryOutcome, RetryReservation, RetryStateLimit, RollbackDisposition,
    SkipCounts, SkipLimit, SkipListener, StateLimits, StateSchemaId, StateSchemaVersion,
    StepComponents, StepExecutionId, StepName, StepNode, StopSource, StopToken, TerminalKind,
    WriteContext, WriteListener, WriteOutcome, WriterError,
};
use secrets::assert_sentinel_absent;

// ---------------------------------------------------------------- fixtures --

fn correlation() -> ExecutionCorrelation {
    let attempt =
        |value: u64| ExecutionAttempt::new(NonZeroU64::new(value).expect("attempt is nonzero"));
    ExecutionCorrelation::new(
        JobName::new("fault_job").expect("static job name is valid"),
        JobInstanceId::new(1).expect("static instance id is nonzero"),
        JobExecutionId::new(1).expect("static execution id is nonzero"),
        attempt(1),
        StepName::new("fault_step").expect("static step name is valid"),
        StepExecutionId::new(1).expect("static execution id is nonzero"),
        attempt(1),
    )
}

fn receipt() -> ChunkCommitReceipt {
    let checkpoint = Checkpoint::from_json(
        br#"{"format":"oxide-batch.checkpoint","format_version":1,"schema":"test.position","schema_version":1,"payload":{"position":0}}"#,
        StateLimits::default(),
    )
    .expect("checkpoint fixture must be valid");
    let context = ExecutionContext::from_json(
        br#"{"format":"oxide-batch.execution-context","format_version":1,"schema":"test.context","schema_version":1,"payload":{}}"#,
        StateLimits::default(),
    )
    .expect("context fixture must be valid");
    ChunkCommitReceipt::new(checkpoint, context)
}

/// An ordered, shared log of framework and component boundaries.
#[derive(Clone, Default)]
struct Trace(Arc<Mutex<Vec<String>>>);

impl Trace {
    fn record(&self, entry: impl Into<String>) {
        self.0
            .lock()
            .expect("trace lock poisoned")
            .push(entry.into());
    }

    fn entries(&self) -> Vec<String> {
        self.0.lock().expect("trace lock poisoned").clone()
    }

    fn count(&self, entry: &str) -> usize {
        self.0
            .lock()
            .expect("trace lock poisoned")
            .iter()
            .filter(|value| value.as_str() == entry)
            .count()
    }

    fn position(&self, entry: &str) -> Option<usize> {
        self.entries().iter().position(|value| value == entry)
    }
}

/// A reader that yields a fixed script and can fail a bounded number of times.
struct Reader {
    items: VecDeque<i32>,
    failures: Mutex<u32>,
    error: Option<ReaderError>,
    trace: Trace,
}

impl Reader {
    fn new(items: impl IntoIterator<Item = i32>, trace: Trace) -> Self {
        Self {
            items: items.into_iter().collect(),
            failures: Mutex::new(0),
            error: None,
            trace,
        }
    }

    fn failing(mut self, times: u32, error: ReaderError) -> Self {
        *self.failures.get_mut().expect("failure lock poisoned") = times;
        self.error = Some(error);
        self
    }
}

impl ItemReader<i32> for Reader {
    async fn read(&mut self, _context: ReadContext<'_>) -> Result<ReadOutcome<i32>, ReaderError> {
        std::future::ready(()).await;
        self.trace.record("reader");
        let remaining = self.failures.get_mut().expect("failure lock poisoned");
        if *remaining > 0
            && let Some(error) = self.error
        {
            *remaining -= 1;
            return Err(error);
        }
        Ok(self
            .items
            .pop_front()
            .map_or(ReadOutcome::EndOfInput, ReadOutcome::Item))
    }
}

/// A processor that can fail for one nominated input value.
struct Processor {
    failing_item: Option<i32>,
    error: ProcessorError,
    remaining: Mutex<u32>,
    filter: Option<i32>,
    trace: Trace,
}

impl Processor {
    fn new(trace: Trace) -> Self {
        Self {
            failing_item: None,
            error: ProcessorError::new(),
            remaining: Mutex::new(0),
            filter: None,
            trace,
        }
    }

    fn failing(mut self, item: i32, times: u32, error: ProcessorError) -> Self {
        self.failing_item = Some(item);
        self.error = error;
        *self.remaining.get_mut().expect("failure lock poisoned") = times;
        self
    }
}

impl ItemProcessor<i32, i32> for Processor {
    async fn process(
        &self,
        item: &i32,
        _context: ProcessContext<'_>,
    ) -> Result<ProcessOutcome<i32>, ProcessorError> {
        std::future::ready(()).await;
        self.trace.record(format!("processor:{item}"));
        if self.failing_item == Some(*item) {
            let mut remaining = self.remaining.lock().expect("failure lock poisoned");
            if *remaining > 0 {
                *remaining -= 1;
                return Err(self.error);
            }
        }
        if self.filter == Some(*item) {
            return Ok(ProcessOutcome::Filtered);
        }
        Ok(ProcessOutcome::Item(item * 10))
    }
}

/// A writer that records accepted batches and can fail a bounded number of
/// times.
struct Writer {
    remaining: Mutex<u32>,
    error: WriterError,
    batches: Arc<Mutex<Vec<Vec<i32>>>>,
    trace: Trace,
}

impl Writer {
    fn new(trace: Trace) -> (Self, Arc<Mutex<Vec<Vec<i32>>>>) {
        let batches = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                remaining: Mutex::new(0),
                error: WriterError::new(),
                batches: Arc::clone(&batches),
                trace,
            },
            batches,
        )
    }

    fn failing(mut self, times: u32, error: WriterError) -> Self {
        *self.remaining.get_mut().expect("failure lock poisoned") = times;
        self.error = error;
        self
    }
}

impl ItemWriter<i32> for Writer {
    async fn write(
        &self,
        items: &[i32],
        _context: WriteContext<'_>,
    ) -> Result<WriteOutcome, WriterError> {
        std::future::ready(()).await;
        self.trace.record("writer");
        let mut remaining = self.remaining.lock().expect("failure lock poisoned");
        if *remaining > 0 {
            *remaining -= 1;
            return Err(self.error);
        }
        self.batches
            .lock()
            .expect("batch lock poisoned")
            .push(items.to_vec());
        Ok(WriteOutcome::Written)
    }
}

struct Completion;

impl ChunkCompletion for Completion {
    fn after_commit<'a>(
        &'a self,
        _context: ChunkCompletionContext<'a>,
    ) -> BoxFuture<'a, Result<ChunkCompletionOutcome, ChunkCompletionError>> {
        Box::pin(async { Ok(ChunkCompletionOutcome::Acknowledged) })
    }
}

struct Transactions {
    trace: Trace,
    enlisted: bool,
    commit_error: Option<ChunkTransactionError>,
    rollback_error: Option<(usize, ChunkTransactionError)>,
    accepted: Arc<Mutex<Vec<ChunkFaultProgress>>>,
    inherited: Option<InheritedStepProgress>,
}

impl Transactions {
    fn new(trace: Trace) -> Self {
        Self {
            trace,
            enlisted: false,
            commit_error: None,
            rollback_error: None,
            accepted: Arc::new(Mutex::new(Vec::new())),
            inherited: Some(InheritedStepProgress::NONE),
        }
    }

    /// Declares the durable progress a restarted attempt inherits.
    fn inheriting(mut self, inherited: InheritedStepProgress) -> Self {
        self.inherited = Some(inherited);
        self
    }

    /// Makes the durable progress unreadable, as corrupt state would.
    fn unreadable_progress(mut self) -> Self {
        self.inherited = None;
        self
    }

    /// Returns the fault progress every committed chunk made authoritative.
    fn accepted(&self) -> Arc<Mutex<Vec<ChunkFaultProgress>>> {
        Arc::clone(&self.accepted)
    }

    fn enlisted(mut self) -> Self {
        self.enlisted = true;
        self
    }

    fn failing_replay_rollback(mut self, error: ChunkTransactionError) -> Self {
        self.rollback_error = Some((1, error));
        self
    }

    fn failing_commit(mut self, error: ChunkTransactionError) -> Self {
        self.commit_error = Some(error);
        self
    }
}

impl ChunkTransactionManager for Transactions {
    fn begin(
        &self,
    ) -> BoxFuture<'_, Result<Box<dyn ChunkTransaction + '_>, ChunkTransactionError>> {
        let transaction = TestTransaction {
            trace: self.trace.clone(),
            business: if self.enlisted {
                Some(NoopBusiness)
            } else {
                None
            },
            commit_error: self.commit_error,
            rollback_error: self
                .rollback_error
                .and_then(|(at, err)| (self.trace.count("rollback") == at).then_some(err)),
            accepted: Arc::clone(&self.accepted),
        };
        Box::pin(async move { Ok(Box::new(transaction) as Box<dyn ChunkTransaction>) })
    }

    fn inherited_progress(
        &self,
        _context: ChunkTransactionContext,
    ) -> BoxFuture<'_, Result<InheritedStepProgress, ChunkTransactionError>> {
        let inherited = self.inherited;
        Box::pin(async move { inherited.ok_or(ChunkTransactionError::NotCommitted) })
    }
}

struct NoopBusiness;

impl BusinessTransaction for NoopBusiness {
    fn execute<'a>(
        &'a mut self,
        _statement: oxide_batch::BusinessStatement<'a>,
    ) -> BoxFuture<'a, Result<BusinessWriteResult, BusinessTransactionError>> {
        Box::pin(async { Ok(BusinessWriteResult::new(1)) })
    }
}

struct TestTransaction {
    trace: Trace,
    business: Option<NoopBusiness>,
    commit_error: Option<ChunkTransactionError>,
    rollback_error: Option<ChunkTransactionError>,
    accepted: Arc<Mutex<Vec<ChunkFaultProgress>>>,
}

impl ChunkTransaction for TestTransaction {
    fn business_transaction(&mut self) -> Option<&mut dyn BusinessTransaction> {
        self.business
            .as_mut()
            .map(|business| business as &mut dyn BusinessTransaction)
    }

    fn commit(
        &mut self,
        _counts: ChunkCounts,
        fault: ChunkFaultProgress,
    ) -> BoxFuture<'_, Result<ChunkCommitReceipt, ChunkTransactionError>> {
        if let Some(error) = self.commit_error {
            self.trace.record("commit_failed");
            return Box::pin(async move { Err(error) });
        }
        self.accepted
            .lock()
            .expect("accepted fault progress lock poisoned")
            .push(fault);
        self.trace.record("commit");
        Box::pin(async { Ok(receipt()) })
    }

    fn rollback(&mut self) -> BoxFuture<'_, Result<(), ChunkTransactionError>> {
        self.trace.record("rollback");
        let result = self.rollback_error.map_or(Ok(()), Err);
        Box::pin(std::future::ready(result))
    }
}

/// A deterministic sleeper that records requested delays and never waits.
struct RecordingSleeper {
    delays: Mutex<Vec<Duration>>,
    stop_on_wait: Option<StopSource>,
}

impl RecordingSleeper {
    const fn new() -> Self {
        Self {
            delays: Mutex::new(Vec::new()),
            stop_on_wait: None,
        }
    }

    /// Requests cooperative stop while the wait is in progress.
    fn stopping(mut self, source: StopSource) -> Self {
        self.stop_on_wait = Some(source);
        self
    }

    fn recorded(&self) -> Vec<Duration> {
        self.delays.lock().expect("delay lock poisoned").clone()
    }
}

impl BackoffSleeper for RecordingSleeper {
    fn sleep<'a>(&'a self, delay: Duration, stop: &'a StopToken) -> BoxFuture<'a, BackoffOutcome> {
        self.delays.lock().expect("delay lock poisoned").push(delay);
        if let Some(source) = self.stop_on_wait.as_ref() {
            source.request_stop();
        }
        let stopped = stop.is_stop_requested();
        Box::pin(async move {
            if stopped {
                BackoffOutcome::Stopped
            } else {
                BackoffOutcome::Elapsed
            }
        })
    }
}

// ----------------------------------------------------------------- builders --

fn policy(
    rules: impl IntoIterator<Item = FaultRule>,
    retry_limit: u32,
    skip_limit: u64,
    backoff: BackoffPolicy,
) -> FaultPolicy {
    FaultPolicy::new(
        FaultClassifier::new(
            ClassifierRevision::new("fault_test_v1").expect("static revision is valid"),
            rules,
        )
        .expect("static classifier is valid"),
        RetryLimit::new(retry_limit).expect("static retry limit is valid"),
        RetryStateLimit::new(16).expect("static retry state limit is valid"),
        SkipLimit::new(skip_limit),
        backoff,
    )
    .expect("static policy is valid")
}

fn runtime(
    policy: FaultPolicy,
    sleeper: Arc<RecordingSleeper>,
    delivery_mode: ChunkDeliveryMode,
) -> FaultRuntime {
    let state = Arc::new(InMemoryFaultState::new(policy.retry_state_limit()));
    FaultRuntime::new(policy, sleeper, state, delivery_mode).expect("static runtime is valid")
}

fn rule(phase: FaultPhase, category: FailureCategory, action: FaultAction) -> FaultRule {
    FaultRule::new(phase, category, action).expect("static rule is valid")
}

fn chunk_size(value: u32) -> ChunkSize {
    ChunkSize::new(value).expect("static chunk size is nonzero")
}

fn step_name() -> StepName {
    StepName::new("fault_step").expect("static step name is valid")
}

fn block_on<F: Future>(future: F) -> F::Output {
    futures_executor::block_on(future)
}

struct CompleteRepeatPolicy {
    calls: Arc<AtomicUsize>,
}

impl RepeatPolicy for CompleteRepeatPolicy {
    fn decide<'a>(
        &'a self,
        _context: RepeatContext<'a>,
    ) -> BoxFuture<'a, Result<RepeatPolicyOutcome, RepeatCallbackError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let state = ExecutionContext::from_json(
                br#"{"format":"oxide-batch.execution-context","format_version":1,"schema":"test.repeat","schema_version":1,"payload":{}}"#,
                StateLimits::default(),
            )
            .expect("static repeat state is valid");
            Ok(RepeatPolicyOutcome::complete_with(state))
        })
    }
}

struct CountingRepeatInterceptor {
    before: Arc<AtomicUsize>,
    after: Arc<AtomicUsize>,
}

impl RepeatInterceptor for CountingRepeatInterceptor {
    fn before<'a>(
        &'a self,
        _context: RepeatContext<'a>,
    ) -> BoxFuture<'a, Result<(), RepeatCallbackError>> {
        Box::pin(async move {
            self.before.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }

    fn after<'a>(
        &'a self,
        _context: RepeatContext<'a>,
        _outcome: oxide_batch::TaskletExecutionOutcome,
    ) -> BoxFuture<'a, Result<(), RepeatCallbackError>> {
        Box::pin(async move {
            self.after.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }
}

fn one_iteration_repeat_definition() -> RepeatDefinition {
    RepeatDefinition::new(
        RepeatId::new("fault-repeat").expect("static repeat id is valid"),
        RepeatPolicyDefinition::new(
            RepeatPolicyKind::new("test-complete").expect("static policy kind is valid"),
            ComponentRevision::new("repeat-policy-v1").expect("static revision is valid"),
            RepeatPolicyConfiguration::new("complete").expect("static configuration is valid"),
        ),
        vec![RepeatInterceptorDefinition::new(
            RepeatInterceptorId::new("entry").expect("static interceptor id is valid"),
            RepeatInterceptorKind::new("test-counting").expect("static interceptor kind is valid"),
            ComponentRevision::new("repeat-interceptor-v1").expect("static revision is valid"),
        )],
        RepeatStateSchema::new(
            StateSchemaId::new("test.repeat").expect("static schema is valid"),
            StateSchemaVersion::new(1).expect("static schema version is valid"),
        ),
    )
    .expect("static repeat definition is valid")
}

fn one_iteration_repeat_registration(
    before: Arc<AtomicUsize>,
    after: Arc<AtomicUsize>,
    policy_calls: Arc<AtomicUsize>,
) -> RepeatRuntimeRegistration {
    RepeatRuntimeRegistration::new(
        RepeatId::new("fault-repeat").expect("static repeat id is valid"),
        RepeatPolicyRegistration::new(
            RepeatPolicyKind::new("test-complete").expect("static policy kind is valid"),
            ComponentRevision::new("repeat-policy-v1").expect("static revision is valid"),
            RepeatPolicyConfiguration::new("complete").expect("static configuration is valid"),
            Arc::new(CompleteRepeatPolicy {
                calls: policy_calls,
            }),
        ),
        vec![RepeatInterceptorRegistration::new(
            RepeatInterceptorId::new("entry").expect("static interceptor id is valid"),
            RepeatInterceptorKind::new("test-counting").expect("static interceptor kind is valid"),
            ComponentRevision::new("repeat-interceptor-v1").expect("static revision is valid"),
            Arc::new(CountingRepeatInterceptor { before, after }),
        )],
    )
}

// ------------------------------------------------------------- retry --------

#[tokio::test]
async fn retry_inside_repeat_iteration_does_not_reenter_repeat_before() {
    let trace = Trace::default();
    let (writer, batches) = Writer::new(trace.clone());
    let writer = writer.failing(1, WriterError::with_category(FailureCategory::Timeout));
    let transactions = Arc::new(Transactions::new(trace.clone()));
    let fault_policy = policy(
        [rule(
            FaultPhase::Write,
            FailureCategory::Timeout,
            FaultAction::retry(),
        )],
        1,
        0,
        BackoffPolicy::none(),
    );
    let step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        Processor::new(trace.clone()),
        writer,
        transactions,
        Arc::new(Completion),
    )
    .with_fault_runtime(runtime(
        fault_policy.clone(),
        Arc::new(RecordingSleeper::new()),
        ChunkDeliveryMode::AtLeastOnce,
    ));
    let revisions = chunk_revisions(ChunkDeliveryMode::AtLeastOnce);
    let node = NodeId::new("fault-repeat-step").expect("static node id is valid");
    let name = JobName::new("fault_repeat_job").expect("static job name is valid");
    let compiled_step = StepNode::new(
        node.clone(),
        step_name(),
        StepComponents::Chunk {
            size: chunk_size(1),
            revisions: Box::new(revisions.clone()),
        },
    )
    .with_fault_policy(fault_policy)
    .with_repeat_definition(one_iteration_repeat_definition());
    let plan = FlowGraph::new(node.clone())
        .with_node(FlowNode::step(compiled_step))
        .with_sequence(node.clone(), FlowTarget::Terminal(TerminalKind::Complete))
        .expect("static sequence is valid")
        .compile(
            &name,
            DefinitionRevision::new("repeat-fault-v1").expect("static revision is valid"),
        )
        .expect("static flow compiles");

    let before = Arc::new(AtomicUsize::new(0));
    let after = Arc::new(AtomicUsize::new(0));
    let policy_calls = Arc::new(AtomicUsize::new(0));
    let job = FlowJob::new(name, plan)
        .expect("repeat flow is valid")
        .with_chunk_step(node.clone(), step, &revisions)
        .expect("chunk declaration matches the plan")
        .with_repeat_registration(
            node,
            one_iteration_repeat_registration(
                Arc::clone(&before),
                Arc::clone(&after),
                Arc::clone(&policy_calls),
            ),
        )
        .expect("repeat registration matches the plan");
    let clock = ManualClock::new(UNIX_EPOCH + Duration::from_secs(75));
    let ids = DeterministicIds::new(NonZeroU64::MIN);
    let repository = InMemoryJobRepository::new(Arc::new(clock.clone()), Arc::new(ids.clone()));
    let (_source, stop) = StopSource::new();

    let report = FlowLauncher::new(&repository, &clock, &ids)
        .launch(&job, &JobParameters::new(), &stop)
        .await
        .expect("repeat-wrapped chunk launch completes");

    assert_eq!(report.outcome(), &FlowExecutionOutcome::Completed);
    assert_eq!(before.load(Ordering::SeqCst), 1);
    assert_eq!(policy_calls.load(Ordering::SeqCst), 1);
    assert_eq!(after.load(Ordering::SeqCst), 1);
    assert_eq!(trace.count("writer"), 2);
    // One rollback closes the failed write attempt; the second closes the empty EOF probe
    // transaction after the committed item. Neither re-enters the repeat wrapper.
    assert_eq!(trace.count("rollback"), 2);
    assert_eq!(trace.count("commit"), 1);
    assert_eq!(
        batches.lock().expect("batch lock poisoned").as_slice(),
        &[vec![10]]
    );
}

#[tokio::test]
async fn retry_skip_and_rollback_stay_inside_one_repeat_iteration() {
    let trace = Trace::default();
    let (writer, batches) = Writer::new(trace.clone());
    let listeners = ItemListenerSet::<i32, i32>::new()
        .with_skip_listener(Arc::new(TracingListener::new("repeat", trace.clone())))
        .expect("registration is bounded");
    let fault_policy = policy(
        [
            rule(
                FaultPhase::Process,
                FailureCategory::Timeout,
                FaultAction::retry(),
            ),
            rule(
                FaultPhase::Process,
                FailureCategory::UserComponent,
                FaultAction::skip(RollbackDisposition::Rollback),
            ),
        ],
        1,
        1,
        BackoffPolicy::none(),
    );
    let step = ChunkStep::new(
        step_name(),
        chunk_size(2),
        Reader::new([1, 2], trace.clone()),
        DualFaultProcessor {
            retry_once_for: 1,
            skip_for: 2,
            retried: Mutex::new(false),
            trace: trace.clone(),
        },
        writer,
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_item_listeners(listeners)
    .with_fault_runtime(runtime(
        fault_policy.clone(),
        Arc::new(RecordingSleeper::new()),
        ChunkDeliveryMode::AtLeastOnce,
    ));
    let revisions = chunk_revisions(ChunkDeliveryMode::AtLeastOnce);
    let node = NodeId::new("fault-repeat-skip-step").expect("static node id is valid");
    let name = JobName::new("fault_repeat_skip_job").expect("static job name is valid");
    let compiled_step = StepNode::new(
        node.clone(),
        step_name(),
        StepComponents::Chunk {
            size: chunk_size(2),
            revisions: Box::new(revisions.clone()),
        },
    )
    .with_fault_policy(fault_policy)
    .with_repeat_definition(one_iteration_repeat_definition());
    let plan = FlowGraph::new(node.clone())
        .with_node(FlowNode::step(compiled_step))
        .with_sequence(node.clone(), FlowTarget::Terminal(TerminalKind::Complete))
        .expect("static sequence is valid")
        .compile(
            &name,
            DefinitionRevision::new("repeat-fault-skip-v1").expect("static revision is valid"),
        )
        .expect("static flow compiles");

    let before = Arc::new(AtomicUsize::new(0));
    let after = Arc::new(AtomicUsize::new(0));
    let policy_calls = Arc::new(AtomicUsize::new(0));
    let job = FlowJob::new(name, plan)
        .expect("repeat flow is valid")
        .with_chunk_step(node.clone(), step, &revisions)
        .expect("chunk declaration matches the plan")
        .with_repeat_registration(
            node,
            one_iteration_repeat_registration(
                Arc::clone(&before),
                Arc::clone(&after),
                Arc::clone(&policy_calls),
            ),
        )
        .expect("repeat registration matches the plan");
    let clock = ManualClock::new(UNIX_EPOCH + Duration::from_secs(76));
    let ids = DeterministicIds::new(NonZeroU64::MIN);
    let repository = InMemoryJobRepository::new(Arc::new(clock.clone()), Arc::new(ids.clone()));
    let (_source, stop) = StopSource::new();

    let report = FlowLauncher::new(&repository, &clock, &ids)
        .launch(&job, &JobParameters::new(), &stop)
        .await
        .expect("repeat-wrapped chunk launch completes");

    assert_eq!(report.outcome(), &FlowExecutionOutcome::Completed);
    assert_eq!(before.load(Ordering::SeqCst), 1);
    assert_eq!(policy_calls.load(Ordering::SeqCst), 1);
    assert_eq!(after.load(Ordering::SeqCst), 1);
    assert_eq!(trace.count("repeat:skip_process"), 1);
    assert!(
        trace.count("rollback") >= 2,
        "retry and rollback-skip must stay inside the one logical repeat iteration"
    );
    assert_eq!(
        batches.lock().expect("batch lock poisoned").as_slice(),
        &[vec![10]]
    );
}

#[test]
fn retryable_failure_succeeds_within_limit() {
    let trace = Trace::default();
    let (writer, batches) = Writer::new(trace.clone());
    let writer = writer.failing(1, WriterError::with_category(FailureCategory::Timeout));
    let sleeper = Arc::new(RecordingSleeper::new());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(2),
        Reader::new([1, 2], trace.clone()),
        Processor::new(trace.clone()),
        writer,
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Write,
                FailureCategory::Timeout,
                FaultAction::retry(),
            )],
            2,
            0,
            BackoffPolicy::none(),
        ),
        Arc::clone(&sleeper),
        ChunkDeliveryMode::AtLeastOnce,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(report.outcome(), ChunkExecutionOutcome::Completed);
    assert_eq!(report.retry_counts().write(), 1);
    assert_eq!(report.rollback_count(), 1);
    assert_eq!(trace.count("writer"), 2);
    assert_eq!(
        batches.lock().expect("batch lock poisoned").as_slice(),
        [vec![10, 20]]
    );
    assert_eq!(report.committed_counts().written().get(), 2);
}

#[test]
fn retry_exhaustion_uses_initial_plus_reserved_retries() {
    let trace = Trace::default();
    let (writer, _batches) = Writer::new(trace.clone());
    let writer = writer.failing(9, WriterError::with_category(FailureCategory::Timeout));
    let sleeper = Arc::new(RecordingSleeper::new());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        Processor::new(trace.clone()),
        writer,
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Write,
                FailureCategory::Timeout,
                FaultAction::retry(),
            )],
            2,
            0,
            BackoffPolicy::none(),
        ),
        Arc::clone(&sleeper),
        ChunkDeliveryMode::AtLeastOnce,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(
        report.outcome(),
        ChunkExecutionOutcome::Failed(ChunkFailure::Writer)
    );
    // One initial call plus exactly two durably reserved retries.
    assert_eq!(trace.count("writer"), 3);
    assert_eq!(report.retry_counts().write(), 2);
    assert_eq!(report.committed_chunks().get(), 0);
}

#[test]
fn retry_rolls_back_before_reinvoke() {
    let trace = Trace::default();
    let (writer, _batches) = Writer::new(trace.clone());
    let writer = writer.failing(1, WriterError::with_category(FailureCategory::Timeout));
    let sleeper = Arc::new(RecordingSleeper::new());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        Processor::new(trace.clone()),
        writer,
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Write,
                FailureCategory::Timeout,
                FaultAction::retry(),
            )],
            1,
            0,
            BackoffPolicy::none(),
        ),
        Arc::clone(&sleeper),
        ChunkDeliveryMode::AtLeastOnce,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(report.outcome(), ChunkExecutionOutcome::Completed);
    let entries = trace.entries();
    let first_write = entries
        .iter()
        .position(|entry| entry == "writer")
        .expect("the writer ran");
    let rollback = entries
        .iter()
        .position(|entry| entry == "rollback")
        .expect("the attempt rolled back");
    let second_write = entries
        .iter()
        .enumerate()
        .filter(|(_, entry)| *entry == "writer")
        .nth(1)
        .map(|(index, _)| index)
        .expect("the writer was re-invoked");
    assert!(first_write < rollback, "rollback follows the failed call");
    assert!(rollback < second_write, "re-invocation follows rollback");
    assert!(
        entries
            .iter()
            .position(|entry| entry == "commit")
            .expect("commit ran")
            > second_write
    );
}

#[test]
fn backoff_uses_injected_monotonic_time() {
    let trace = Trace::default();
    let (writer, _batches) = Writer::new(trace.clone());
    let writer = writer.failing(2, WriterError::with_category(FailureCategory::Timeout));
    let sleeper = Arc::new(RecordingSleeper::new());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        Processor::new(trace.clone()),
        writer,
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Write,
                FailureCategory::Timeout,
                FaultAction::retry(),
            )],
            3,
            0,
            BackoffPolicy::exponential(Duration::from_millis(50), 2, Duration::from_secs(5))
                .expect("static backoff is valid"),
        ),
        Arc::clone(&sleeper),
        ChunkDeliveryMode::AtLeastOnce,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(report.outcome(), ChunkExecutionOutcome::Completed);
    assert_eq!(
        sleeper.recorded(),
        [Duration::from_millis(50), Duration::from_millis(100)]
    );
}

#[test]
fn stop_during_backoff_consumes_reservation_without_reinvoke() {
    exercise_stop_during_backoff(false);
}

#[test]
fn cancelled_retry_listener_error_preserves_stopped_disposition() {
    exercise_stop_during_backoff(true);
}

struct CancelledRetryListener {
    trace: Trace,
    fail: bool,
}

impl oxide_batch::RetryListener for CancelledRetryListener {
    fn before_retry<'a>(
        &'a self,
        _fault: FaultDescriptor,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.trace.record("before_retry");
        Box::pin(async { Ok(()) })
    }

    fn after_retry<'a>(
        &'a self,
        _fault: FaultDescriptor,
        outcome: RetryOutcome,
        context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.trace.record(format!("after_retry:{outcome:?}"));
        if context.stop_token().is_stop_requested() {
            self.trace.record("retry:live-stop");
        }
        Box::pin(async move {
            if self.fail {
                Err(ListenerError::new())
            } else {
                Ok(())
            }
        })
    }
}

fn exercise_stop_during_backoff(fail: bool) {
    let trace = Trace::default();
    let (source, stop) = StopSource::new();
    let (writer, _batches) = Writer::new(trace.clone());
    let writer = writer.failing(9, WriterError::with_category(FailureCategory::Timeout));
    let sleeper = Arc::new(RecordingSleeper::new().stopping(source));
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        Processor::new(trace.clone()),
        writer,
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Write,
                FailureCategory::Timeout,
                FaultAction::retry(),
            )],
            3,
            0,
            BackoffPolicy::fixed(Duration::from_millis(20)).expect("static backoff is valid"),
        ),
        Arc::clone(&sleeper),
        ChunkDeliveryMode::AtLeastOnce,
    ))
    .with_item_listeners(
        ItemListenerSet::new()
            .with_retry_listener(Arc::new(CancelledRetryListener {
                trace: trace.clone(),
                fail,
            }))
            .expect("registration is bounded"),
    )
    .with_chunk_listener(Arc::new(ChunkTracer {
        trace: trace.clone(),
    }));

    let report = block_on(step.execute(&correlation(), &stop));

    if fail {
        assert_eq!(
            report.original_outcome(),
            Some(ChunkExecutionOutcome::Stopped)
        );
        assert_eq!(report.item_listener_failures().len(), 1);
        assert!(matches!(report.outcome(), ChunkExecutionOutcome::Failed(_)));
    } else {
        assert_eq!(report.outcome(), ChunkExecutionOutcome::Stopped);
    }
    assert_eq!(trace.count("chunk:after:Stopped"), 1);
    assert_eq!(trace.count("retry:live-stop"), 1);
    // The reservation is consumed even though the component never ran again.
    assert_eq!(report.retry_counts().write(), 1);
    assert_eq!(report.rollback_count(), 1);
    assert_eq!(report.rolled_back_chunks().get(), 1);
    assert_eq!(trace.count("before_retry"), 1);
    assert_eq!(trace.count("after_retry:Cancelled"), 1);
    assert_eq!(trace.count("writer"), 1);
    assert_eq!(sleeper.recorded(), [Duration::from_millis(20)]);
    assert_eq!(report.committed_chunks().get(), 0);
}

// ------------------------------------------------------------- skip ---------

#[test]
fn skip_limit_is_shared_across_phases() {
    let trace = Trace::default();
    let (writer, batches) = Writer::new(trace.clone());
    let writer = writer.failing(
        1,
        WriterError::with_category(FailureCategory::UserComponent).with_rolled_back_output(0),
    );
    let sleeper = Arc::new(RecordingSleeper::new());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(3),
        Reader::new([1, 2, 3], trace.clone()),
        Processor::new(trace.clone()).failing(
            2,
            9,
            ProcessorError::with_category(FailureCategory::UserComponent),
        ),
        writer,
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_fault_runtime(runtime(
        policy(
            [
                rule(
                    FaultPhase::Process,
                    FailureCategory::UserComponent,
                    FaultAction::skip(RollbackDisposition::Rollback),
                ),
                rule(
                    FaultPhase::Write,
                    FailureCategory::UserComponent,
                    FaultAction::skip(RollbackDisposition::Rollback),
                ),
            ],
            0,
            2,
            BackoffPolicy::none(),
        ),
        Arc::clone(&sleeper),
        ChunkDeliveryMode::AtLeastOnce,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(report.outcome(), ChunkExecutionOutcome::Completed);
    assert_eq!(report.skip_counts().process(), 1);
    assert_eq!(report.skip_counts().write(), 1);
    assert_eq!(
        report
            .skip_counts()
            .checked_total()
            .expect("skip totals do not overflow"),
        2
    );
    // Item 2 was skipped in process; item 1's output was skipped in write.
    assert_eq!(
        batches.lock().expect("batch lock poisoned").as_slice(),
        [vec![30]]
    );
}

#[test]
fn next_skip_after_limit_fails() {
    let trace = Trace::default();
    let (writer, _batches) = Writer::new(trace.clone());
    let sleeper = Arc::new(RecordingSleeper::new());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(3),
        Reader::new([1, 2, 3], trace.clone()),
        Processor::new(trace.clone()).failing(
            1,
            9,
            ProcessorError::with_category(FailureCategory::UserComponent),
        ),
        writer,
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Process,
                FailureCategory::UserComponent,
                FaultAction::skip(RollbackDisposition::Rollback),
            )],
            0,
            0,
            BackoffPolicy::none(),
        ),
        Arc::clone(&sleeper),
        ChunkDeliveryMode::AtLeastOnce,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(
        report.outcome(),
        ChunkExecutionOutcome::Failed(ChunkFailure::Processor)
    );
    assert_eq!(report.skip_counts().process(), 0);
    assert_eq!(report.committed_chunks().get(), 0);
}

#[test]
fn skip_count_commits_with_chunk() {
    let trace = Trace::default();
    let (writer, _batches) = Writer::new(trace.clone());
    let sleeper = Arc::new(RecordingSleeper::new());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(2),
        Reader::new([1, 2], trace.clone()),
        Processor::new(trace.clone()).failing(
            1,
            9,
            ProcessorError::with_category(FailureCategory::UserComponent),
        ),
        writer,
        Arc::new(
            Transactions::new(trace.clone()).failing_commit(ChunkTransactionError::NotCommitted),
        ),
        Arc::new(Completion),
    )
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Process,
                FailureCategory::UserComponent,
                FaultAction::skip(RollbackDisposition::Rollback),
            )],
            0,
            4,
            BackoffPolicy::none(),
        ),
        Arc::clone(&sleeper),
        ChunkDeliveryMode::AtLeastOnce,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(
        report.outcome(),
        ChunkExecutionOutcome::Failed(ChunkFailure::TransactionCommit)
    );
    // The skip was accepted but never committed, so it is not authoritative.
    assert_eq!(report.skip_counts().process(), 0);
}

#[test]
fn write_skip_requires_located_known_rollback() {
    for (located, expected) in [
        (false, ChunkExecutionOutcome::Failed(ChunkFailure::Writer)),
        (true, ChunkExecutionOutcome::Completed),
    ] {
        let trace = Trace::default();
        let (writer, _batches) = Writer::new(trace.clone());
        let error = WriterError::with_category(FailureCategory::UserComponent);
        let writer = writer.failing(
            1,
            if located {
                error.with_rolled_back_output(0)
            } else {
                error
            },
        );
        let sleeper = Arc::new(RecordingSleeper::new());
        let mut step = ChunkStep::new(
            step_name(),
            chunk_size(1),
            Reader::new([1], trace.clone()),
            Processor::new(trace.clone()),
            writer,
            Arc::new(Transactions::new(trace.clone())),
            Arc::new(Completion),
        )
        .with_fault_runtime(runtime(
            policy(
                [rule(
                    FaultPhase::Write,
                    FailureCategory::UserComponent,
                    FaultAction::skip(RollbackDisposition::Rollback),
                )],
                0,
                4,
                BackoffPolicy::none(),
            ),
            Arc::clone(&sleeper),
            ChunkDeliveryMode::AtLeastOnce,
        ));

        let report = block_on(step.execute(&correlation(), &StopSource::new().1));

        assert_eq!(report.outcome(), expected, "located = {located}");
        assert_eq!(report.skip_counts().write(), u64::from(located));
    }
}

#[test]
fn read_skip_requires_forward_checkpoint_proof() {
    for (advanced, expected) in [
        (false, ChunkExecutionOutcome::Failed(ChunkFailure::Reader)),
        (true, ChunkExecutionOutcome::Completed),
    ] {
        let trace = Trace::default();
        let (writer, _batches) = Writer::new(trace.clone());
        let sleeper = Arc::new(RecordingSleeper::new());
        let mut step = ChunkStep::new(
            step_name(),
            chunk_size(2),
            Reader::new([1], trace.clone()).failing(
                1,
                ReaderError::with_category(FailureCategory::UserComponent)
                    .with_checkpoint_advanced(advanced),
            ),
            Processor::new(trace.clone()),
            writer,
            Arc::new(Transactions::new(trace.clone())),
            Arc::new(Completion),
        )
        .with_fault_runtime(runtime(
            policy(
                [rule(
                    FaultPhase::Read,
                    FailureCategory::UserComponent,
                    FaultAction::skip(RollbackDisposition::Rollback),
                )],
                0,
                4,
                BackoffPolicy::none(),
            ),
            Arc::clone(&sleeper),
            ChunkDeliveryMode::AtLeastOnce,
        ));

        let report = block_on(step.execute(&correlation(), &StopSource::new().1));

        assert_eq!(report.outcome(), expected, "advanced = {advanced}");
        assert_eq!(report.skip_counts().read(), u64::from(advanced));
    }
}

// ------------------------------------------------------- rollback/no-rollback

#[test]
fn commit_safe_skip_requires_capability() {
    let commit_safe = || {
        policy(
            [rule(
                FaultPhase::Process,
                FailureCategory::UserComponent,
                FaultAction::skip(RollbackDisposition::CommitSafeSkip),
            )],
            0,
            4,
            BackoffPolicy::none(),
        )
    };

    // The declared delivery mode cannot commit a skip atomically.
    let rejected = FaultRuntime::new(
        commit_safe(),
        Arc::new(RecordingSleeper::new()),
        Arc::new(InMemoryFaultState::new(
            RetryStateLimit::new(4).expect("static limit is valid"),
        )),
        ChunkDeliveryMode::AtLeastOnce,
    );
    assert_eq!(
        rejected.err(),
        Some(FaultPolicyError::CommitSafeSkipUnsupported)
    );

    // The mode is declared, but the resource does not enlist a transaction.
    let trace = Trace::default();
    let (writer, _batches) = Writer::new(trace.clone());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        Processor::new(trace.clone()),
        writer,
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_fault_runtime(runtime(
        commit_safe(),
        Arc::new(RecordingSleeper::new()),
        ChunkDeliveryMode::AtomicSameResource,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(
        report.outcome(),
        ChunkExecutionOutcome::Failed(ChunkFailure::UnsupportedCapability)
    );
    // The capability mismatch failed before any user work.
    assert!(trace.entries().iter().all(|entry| entry != "reader"));
}

#[test]
fn commit_safe_skip_counts_a_skip_without_rolling_back() {
    let trace = Trace::default();
    let (writer, batches) = Writer::new(trace.clone());
    let sleeper = Arc::new(RecordingSleeper::new());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(2),
        Reader::new([1, 2], trace.clone()),
        Processor::new(trace.clone()).failing(
            1,
            9,
            ProcessorError::with_category(FailureCategory::UserComponent),
        ),
        writer,
        Arc::new(Transactions::new(trace.clone()).enlisted()),
        Arc::new(Completion),
    )
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Process,
                FailureCategory::UserComponent,
                FaultAction::skip(RollbackDisposition::CommitSafeSkip),
            )],
            0,
            4,
            BackoffPolicy::none(),
        ),
        Arc::clone(&sleeper),
        ChunkDeliveryMode::AtomicSameResource,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(report.outcome(), ChunkExecutionOutcome::Completed);
    assert_eq!(report.skip_counts().process(), 1);
    assert_eq!(report.no_rollback_count(), 1);
    assert_eq!(report.rolled_back_chunks().get(), 0);
    assert_eq!(
        batches.lock().expect("batch lock poisoned").as_slice(),
        [vec![20]]
    );
}

#[test]
fn unknown_commit_is_never_retried() {
    let trace = Trace::default();
    let (writer, _batches) = Writer::new(trace.clone());
    let sleeper = Arc::new(RecordingSleeper::new());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        Processor::new(trace.clone()),
        writer,
        Arc::new(
            Transactions::new(trace.clone())
                .failing_commit(ChunkTransactionError::CommitOutcomeUnknown),
        ),
        Arc::new(Completion),
    )
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Write,
                FailureCategory::Timeout,
                FaultAction::retry(),
            )],
            2,
            4,
            BackoffPolicy::none(),
        ),
        Arc::clone(&sleeper),
        ChunkDeliveryMode::AtLeastOnce,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(report.outcome(), ChunkExecutionOutcome::Unknown);
    assert_eq!(report.retry_counts().write(), 0);
    assert_eq!(sleeper.recorded().len(), 0);
    assert_eq!(
        trace.count("rollback"),
        0,
        "an unknown commit is not rolled back"
    );
}

#[test]
fn unknown_commit_category_is_never_retried_or_skipped() {
    let trace = Trace::default();
    let (writer, _batches) = Writer::new(trace.clone());
    let writer = writer.failing(
        9,
        WriterError::with_category(FailureCategory::UnknownCommit),
    );
    let sleeper = Arc::new(RecordingSleeper::new());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        Processor::new(trace.clone()),
        writer,
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Write,
                FailureCategory::Timeout,
                FaultAction::retry(),
            )],
            2,
            4,
            BackoffPolicy::none(),
        ),
        Arc::clone(&sleeper),
        ChunkDeliveryMode::AtLeastOnce,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(report.outcome(), ChunkExecutionOutcome::Unknown);
    assert_eq!(trace.count("writer"), 1);
    assert_eq!(report.retry_counts().write(), 0);
}

// An unacknowledged item may be presented again by a reader. The
// second read is deliberately the same item, not an end-of-input control.
#[test]
fn direct_unknown_blocks_reuse_without_new_component_work() {
    for writer_unknown in [false, true] {
        let trace = Trace::default();
        let (writer, batches) = Writer::new(trace.clone());
        let writer = if writer_unknown {
            writer.failing(
                1,
                WriterError::with_category(FailureCategory::UnknownCommit),
            )
        } else {
            writer
        };
        let transactions = Transactions::new(trace.clone());
        let transactions = if writer_unknown {
            transactions
        } else {
            transactions.failing_commit(ChunkTransactionError::CommitOutcomeUnknown)
        };
        let mut step = ChunkStep::new(
            step_name(),
            chunk_size(1),
            Reader::new([1, 1], trace.clone()),
            Processor::new(trace.clone()),
            writer,
            Arc::new(transactions),
            Arc::new(Completion),
        );
        let (_, stop) = StopSource::new();
        let first = block_on(step.execute(&correlation(), &stop));
        assert_eq!(first.outcome(), ChunkExecutionOutcome::Unknown);
        assert_eq!(trace.count("writer"), 1);
        assert_eq!(trace.count("rollback"), 0);
        let prior = trace.entries();
        let prior_batches = batches.lock().expect("batch lock").clone();
        let blocked = block_on(step.execute(&correlation(), &stop));
        assert_eq!(blocked.outcome(), ChunkExecutionOutcome::Unknown);
        assert_eq!(blocked.committed_counts(), ChunkCounts::default());
        assert_eq!(blocked.committed_chunks(), oxide_batch::ChunkCount::ZERO);
        assert_eq!(trace.entries(), prior);
        assert_eq!(*batches.lock().expect("batch lock"), prior_batches);
    }
}

struct RecordingAttemptPolicy(Trace);

impl oxide_batch::CompletionPolicy for RecordingAttemptPolicy {
    fn begin_chunk(&self) {
        self.0.record("policy_begin");
    }

    fn is_complete(&self, _items_read: oxide_batch::ChunkCount) -> bool {
        false
    }

    fn end_chunk(&self, outcome: oxide_batch::ChunkAttemptOutcome) {
        self.0.record(format!("policy_end:{outcome:?}"));
    }
}

struct SuspendAttemptCleanup(Trace);

impl ChunkListener for SuspendAttemptCleanup {
    fn before_chunk<'a>(
        &'a self,
        _context: oxide_batch::ChunkListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), oxide_batch::ChunkListenerError>> {
        Box::pin(async { Ok(()) })
    }

    fn after_chunk<'a>(
        &'a self,
        _context: oxide_batch::ChunkListenerContext<'a>,
        outcome: oxide_batch::ChunkAttemptOutcome,
    ) -> BoxFuture<'a, Result<(), oxide_batch::ChunkListenerError>> {
        self.0.record(format!("cleanup_pending:{outcome:?}"));
        Box::pin(std::future::pending())
    }
}

impl oxide_batch::RetryListener for SuspendAttemptCleanup {
    fn before_retry<'a>(
        &'a self,
        _fault: FaultDescriptor,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.0.record("retry_cleanup_pending");
        Box::pin(std::future::pending())
    }
}

#[tokio::test]
async fn dropped_attempt_cleanup_preserves_established_policy_disposition() {
    for (writer_failure, retry, expected) in [
        (false, false, "Committed"),
        (true, false, "RolledBack"),
        (true, true, "RolledBack"),
    ] {
        let trace = Trace::default();
        let (writer, _) = Writer::new(trace.clone());
        let writer = if writer_failure {
            writer.failing(1, WriterError::with_category(FailureCategory::Timeout))
        } else {
            writer
        };
        let listener = Arc::new(SuspendAttemptCleanup(trace.clone()));
        let mut step = ChunkStep::new(
            step_name(),
            chunk_size(1),
            Reader::new([1], trace.clone()),
            Processor::new(trace.clone()),
            writer,
            Arc::new(Transactions::new(trace.clone())),
            Arc::new(Completion),
        )
        .with_completion_policy(Arc::new(RecordingAttemptPolicy(trace.clone())))
        .with_chunk_listener(listener.clone());
        if retry {
            step = step
                .with_fault_runtime(runtime(
                    policy(
                        [rule(
                            FaultPhase::Write,
                            FailureCategory::Timeout,
                            FaultAction::retry(),
                        )],
                        3,
                        0,
                        BackoffPolicy::none(),
                    ),
                    Arc::new(RecordingSleeper::new()),
                    ChunkDeliveryMode::AtLeastOnce,
                ))
                .with_item_listeners(
                    ItemListenerSet::new()
                        .with_retry_listener(listener)
                        .expect("bounded registration"),
                );
        }
        let (_, stop) = StopSource::new();
        let correlation = correlation();
        {
            let mut execution = std::pin::pin!(step.execute(&correlation, &stop));
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(std::future::Future::poll(execution.as_mut(), &mut context).is_pending());
            if retry {
                assert_eq!(trace.count("retry_cleanup_pending"), 1);
            } else {
                assert_eq!(trace.count(&format!("cleanup_pending:{expected}")), 1);
            }
            assert_eq!(trace.count("policy_begin"), 1);
            assert_eq!(trace.count(&format!("policy_end:{expected}")), 0);
        }
        assert_eq!(trace.count(&format!("policy_end:{expected}")), 1);
        assert_eq!(trace.count("policy_end:Unknown"), 0);
        assert_eq!(trace.count("commit"), usize::from(!writer_failure));
        assert_eq!(trace.count("rollback"), usize::from(writer_failure));
    }
}

struct SuspendUnknownCleanup {
    trace: Trace,
}

impl SuspendUnknownCleanup {
    fn suspend(&self) -> BoxFuture<'_, Result<(), ListenerError>> {
        self.trace.record("unknown_cleanup_pending");
        Box::pin(std::future::pending())
    }
}

impl ReadListener<i32> for SuspendUnknownCleanup {
    fn on_read_error<'a>(
        &'a self,
        _fault: FaultDescriptor,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.suspend()
    }
}

impl ProcessListener<i32, i32> for SuspendUnknownCleanup {
    fn on_process_error<'a>(
        &'a self,
        _input: &'a i32,
        _fault: FaultDescriptor,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.suspend()
    }
}

impl WriteListener<i32> for SuspendUnknownCleanup {
    fn on_write_error<'a>(
        &'a self,
        _outputs: &'a [i32],
        _fault: FaultDescriptor,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.suspend()
    }
}

impl ChunkListener for SuspendUnknownCleanup {
    fn before_chunk<'a>(
        &'a self,
        _context: oxide_batch::ChunkListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), oxide_batch::ChunkListenerError>> {
        Box::pin(async { Ok(()) })
    }

    fn after_chunk<'a>(
        &'a self,
        _context: oxide_batch::ChunkListenerContext<'a>,
        outcome: oxide_batch::ChunkAttemptOutcome,
    ) -> BoxFuture<'a, Result<(), oxide_batch::ChunkListenerError>> {
        assert_eq!(outcome, oxide_batch::ChunkAttemptOutcome::Unknown);
        self.trace.record("unknown_cleanup_pending");
        Box::pin(std::future::pending())
    }
}

#[tokio::test]
async fn dropping_direct_unknown_during_cleanup_blocks_reuse_and_job_binding() {
    // None selects transaction commit uncertainty instead of an item error.
    for phase in [
        Some(FaultPhase::Read),
        Some(FaultPhase::Process),
        Some(FaultPhase::Write),
        None,
    ] {
        let trace = Trace::default();
        let (writer, _) = Writer::new(trace.clone());
        let mut reader = Reader::new([1, 1], trace.clone());
        let mut processor = Processor::new(trace.clone());
        let mut writer = writer;
        let mut transactions = Transactions::new(trace.clone());
        match phase {
            Some(FaultPhase::Read) => {
                reader = reader.failing(
                    1,
                    ReaderError::with_category(FailureCategory::UnknownCommit),
                );
            }
            Some(FaultPhase::Process) => {
                processor = processor.failing(
                    1,
                    1,
                    ProcessorError::with_category(FailureCategory::UnknownCommit),
                );
            }
            Some(FaultPhase::Write) => {
                writer = writer.failing(
                    1,
                    WriterError::with_category(FailureCategory::UnknownCommit),
                );
            }
            None => {
                transactions =
                    transactions.failing_commit(ChunkTransactionError::CommitOutcomeUnknown);
            }
            _ => unreachable!("only the tested phases are selected"),
        }
        let listener = Arc::new(SuspendUnknownCleanup {
            trace: trace.clone(),
        });
        let listeners = ItemListenerSet::new()
            .with_read_listener(listener.clone())
            .expect("bounded registration")
            .with_process_listener(listener.clone())
            .expect("bounded registration")
            .with_write_listener(listener.clone())
            .expect("bounded registration");
        let mut step = ChunkStep::new(
            step_name(),
            chunk_size(1),
            reader,
            processor,
            writer,
            Arc::new(transactions),
            Arc::new(Completion),
        )
        .with_item_listeners(listeners)
        .with_chunk_listener(listener);
        let (_, stop) = StopSource::new();
        let correlation = correlation();
        {
            let mut execution = std::pin::pin!(step.execute(&correlation, &stop));
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(std::future::Future::poll(execution.as_mut(), &mut context).is_pending());
            assert_eq!(trace.count("unknown_cleanup_pending"), 1);
        }
        assert_eq!(trace.count("rollback"), 0);
        let prior = trace.entries();
        let report = {
            let mut execution = std::pin::pin!(step.execute(&correlation, &stop));
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            match std::future::Future::poll(execution.as_mut(), &mut context) {
                std::task::Poll::Ready(report) => report,
                std::task::Poll::Pending => panic!("blocked step entered async work again"),
            }
        };
        assert_eq!(report.outcome(), ChunkExecutionOutcome::Unknown);
        assert_eq!(report.committed_counts(), ChunkCounts::default());
        assert_eq!(report.committed_chunks(), oxide_batch::ChunkCount::ZERO);
        assert_eq!(trace.entries(), prior);

        let mut job = ChunkJob::new(
            JobName::new("direct_unknown_cancelled").expect("valid name"),
            step,
            DefinitionRevision::new("v1").expect("valid revision"),
            &chunk_revisions(ChunkDeliveryMode::AtLeastOnce),
        )
        .expect("valid chunk job");
        let clock = ManualClock::new(UNIX_EPOCH + Duration::from_secs(100));
        let ids = DeterministicIds::new(NonZeroU64::MIN);
        let repository = InMemoryJobRepository::new(Arc::new(clock.clone()), Arc::new(ids.clone()));
        let report = tokio::time::timeout(
            Duration::from_secs(5),
            JobLauncher::new(&repository, &clock, &ids).launch_chunk(
                &mut job,
                &JobParameters::new(),
                &stop,
            ),
        )
        .await
        .expect("blocked job launch must finish without entering pending cleanup")
        .expect("blocked report");
        assert_eq!(
            report.launch().outcome(),
            oxide_batch::TaskletExecutionOutcome::Unknown
        );
        assert_eq!(trace.entries(), prior);
    }
}

#[test]
fn direct_known_rollback_allows_reuse() {
    let trace = Trace::default();
    let (writer, batches) = Writer::new(trace.clone());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1, 1], trace.clone()),
        Processor::new(trace.clone()),
        writer.failing(1, WriterError::new()),
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    );
    let (_, stop) = StopSource::new();
    let first = block_on(step.execute(&correlation(), &stop));
    assert!(matches!(first.outcome(), ChunkExecutionOutcome::Failed(_)));
    assert_eq!(trace.count("rollback"), 1);
    let second = block_on(step.execute(&correlation(), &stop));
    assert_eq!(second.outcome(), ChunkExecutionOutcome::Completed);
    assert_eq!(trace.count("writer"), 2);
    assert_eq!(*batches.lock().expect("batch lock"), vec![vec![10]]);
    let third = block_on(step.execute(&correlation(), &stop));
    assert_eq!(third.outcome(), ChunkExecutionOutcome::Completed);
    assert_eq!(trace.count("writer"), 2);
}

#[tokio::test]
async fn direct_unknown_cannot_be_cleared_by_job_binding() {
    let trace = Trace::default();
    let (writer, _) = Writer::new(trace.clone());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1, 1], trace.clone()),
        Processor::new(trace.clone()),
        writer.failing(
            1,
            WriterError::with_category(FailureCategory::UnknownCommit),
        ),
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    );
    let (_, stop) = StopSource::new();
    assert_eq!(
        step.execute(&correlation(), &stop).await.outcome(),
        ChunkExecutionOutcome::Unknown
    );
    let prior = trace.entries();
    let mut job = ChunkJob::new(
        JobName::new("direct_unknown_binding").expect("valid name"),
        step,
        DefinitionRevision::new("v1").expect("valid revision"),
        &chunk_revisions(ChunkDeliveryMode::AtLeastOnce),
    )
    .expect("valid chunk job");
    let clock = ManualClock::new(UNIX_EPOCH + Duration::from_secs(100));
    let ids = DeterministicIds::new(NonZeroU64::MIN);
    let repository = InMemoryJobRepository::new(Arc::new(clock.clone()), Arc::new(ids.clone()));
    let report = JobLauncher::new(&repository, &clock, &ids)
        .launch_chunk(&mut job, &JobParameters::new(), &stop)
        .await
        .expect("blocked report");
    assert_eq!(
        report.launch().outcome(),
        oxide_batch::TaskletExecutionOutcome::Unknown
    );
    assert_eq!(
        report.chunk().expect("chunk report").outcome(),
        ChunkExecutionOutcome::Unknown
    );
    assert_eq!(trace.entries(), prior);
}

#[test]
fn writer_unknown_survives_optional_fault_runtime_and_error_listener_failure() {
    for configured in [false, true] {
        for listener_fails in [false, true] {
            let trace = Trace::default();
            let (writer, _batches) = Writer::new(trace.clone());
            let writer = writer.failing(
                9,
                WriterError::with_category(FailureCategory::UnknownCommit),
            );
            let listener = TracingListener::new("audit", trace.clone());
            let listener = if listener_fails {
                listener.failing("write_error")
            } else {
                listener
            };
            let listeners = ItemListenerSet::<i32, i32>::new()
                .with_write_listener(Arc::new(listener))
                .expect("registration is bounded");
            let sleeper = Arc::new(RecordingSleeper::new());
            let mut step = ChunkStep::new(
                step_name(),
                chunk_size(1),
                Reader::new([1], trace.clone()),
                Processor::new(trace.clone()),
                writer,
                Arc::new(Transactions::new(trace.clone())),
                Arc::new(Completion),
            )
            .with_item_listeners(listeners);
            if configured {
                step = step.with_fault_runtime(runtime(
                    policy(
                        [rule(
                            FaultPhase::Write,
                            FailureCategory::Timeout,
                            FaultAction::retry(),
                        )],
                        2,
                        4,
                        BackoffPolicy::none(),
                    ),
                    Arc::clone(&sleeper),
                    ChunkDeliveryMode::AtLeastOnce,
                ));
            }

            let report = block_on(step.execute(&correlation(), &StopSource::new().1));

            assert_eq!(
                report.outcome(),
                ChunkExecutionOutcome::Unknown,
                "configured={configured}, listener_fails={listener_fails}"
            );
            assert_eq!(trace.count("writer"), 1);
            assert_eq!(trace.count("audit:write_error"), 1);
            assert_eq!(trace.count("rollback"), 0);
            assert_eq!(trace.count("commit"), 0);
            assert_eq!(report.committed_counts(), ChunkCounts::default());
            assert_eq!(report.retry_counts().write(), 0);
            assert_eq!(report.skip_counts().write(), 0);
            assert_eq!(sleeper.recorded(), [] as [std::time::Duration; 0]);
            assert_eq!(
                report.item_listener_failures().len(),
                usize::from(listener_fails)
            );
            assert_redacted(&report);
        }
    }
}

struct TimeoutThenUnknownWriter {
    calls: AtomicUsize,
    trace: Trace,
}

impl ItemWriter<i32> for TimeoutThenUnknownWriter {
    async fn write(
        &self,
        _items: &[i32],
        _context: WriteContext<'_>,
    ) -> Result<WriteOutcome, WriterError> {
        std::future::ready(()).await;
        self.trace.record("writer");
        let category = if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            FailureCategory::Timeout
        } else {
            FailureCategory::UnknownCommit
        };
        Err(WriterError::with_category(category))
    }
}

struct FailingRetryCompletion {
    trace: Trace,
}

impl oxide_batch::RetryListener for FailingRetryCompletion {
    fn before_retry<'a>(
        &'a self,
        _fault: FaultDescriptor,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.trace.record("before_retry");
        Box::pin(async { Ok(()) })
    }

    fn after_retry<'a>(
        &'a self,
        _fault: FaultDescriptor,
        outcome: RetryOutcome,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.trace.record(format!("after_retry:{outcome:?}"));
        Box::pin(async { Err(ListenerError::new()) })
    }

    fn on_retry_exhausted<'a>(
        &'a self,
        _fault: FaultDescriptor,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.trace.record("retry_exhausted");
        Box::pin(async { Ok(()) })
    }
}

#[test]
fn writer_unknown_after_known_retry_survives_retry_completion_failure() {
    let trace = Trace::default();
    let listeners = ItemListenerSet::<i32, i32>::new()
        .with_retry_listener(Arc::new(FailingRetryCompletion {
            trace: trace.clone(),
        }))
        .expect("registration is bounded");
    let sleeper = Arc::new(RecordingSleeper::new());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        Processor::new(trace.clone()),
        TimeoutThenUnknownWriter {
            calls: AtomicUsize::new(0),
            trace: trace.clone(),
        },
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_item_listeners(listeners)
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Write,
                FailureCategory::Timeout,
                FaultAction::retry(),
            )],
            2,
            4,
            BackoffPolicy::none(),
        ),
        Arc::clone(&sleeper),
        ChunkDeliveryMode::AtLeastOnce,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(report.outcome(), ChunkExecutionOutcome::Unknown);
    assert_eq!(trace.count("writer"), 2);
    assert_eq!(
        trace.count("rollback"),
        1,
        "only the known timeout rolls back"
    );
    assert_eq!(trace.count("commit"), 0);
    assert_eq!(report.retry_counts().write(), 1);
    assert_eq!(report.skip_counts().write(), 0);
    assert_eq!(trace.count("before_retry"), 1);
    assert_eq!(trace.count("after_retry:Failed"), 1);
    assert_eq!(trace.count("retry_exhausted"), 0);
    assert_eq!(report.item_listener_failures().len(), 1);
    assert_redacted(&report);
}

struct ReplayUnknownProcessor {
    calls: AtomicUsize,
    trace: Trace,
}

impl ItemProcessor<i32, i32> for ReplayUnknownProcessor {
    async fn process(
        &self,
        item: &i32,
        _context: ProcessContext<'_>,
    ) -> Result<ProcessOutcome<i32>, ProcessorError> {
        std::future::ready(()).await;
        self.trace.record(format!("processor:{item}"));
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            Ok(ProcessOutcome::Item(item * 10))
        } else {
            Err(ProcessorError::with_category(
                FailureCategory::UnknownCommit,
            ))
        }
    }
}

#[test]
fn replay_unknown_closes_pending_retry_at_different_key() {
    let trace = Trace::default();
    let listeners = ItemListenerSet::<i32, i32>::new()
        .with_retry_listener(Arc::new(FailingRetryCompletion {
            trace: trace.clone(),
        }))
        .expect("registration is bounded");
    let sleeper = Arc::new(RecordingSleeper::new());
    let (writer, _batches) = Writer::new(trace.clone());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        ReplayUnknownProcessor {
            calls: AtomicUsize::new(0),
            trace: trace.clone(),
        },
        writer.failing(1, WriterError::with_category(FailureCategory::Timeout)),
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_item_listeners(listeners)
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Write,
                FailureCategory::Timeout,
                FaultAction::retry(),
            )],
            2,
            4,
            BackoffPolicy::none(),
        ),
        Arc::clone(&sleeper),
        ChunkDeliveryMode::AtLeastOnce,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(report.outcome(), ChunkExecutionOutcome::Unknown);
    assert_eq!(trace.count("writer"), 1);
    assert_eq!(trace.count("processor:1"), 2);
    assert_eq!(
        trace.count("rollback"),
        1,
        "only the known timeout rolls back"
    );
    assert_eq!(trace.count("commit"), 0);
    assert_eq!(report.retry_counts().write(), 1);
    assert_eq!(report.skip_counts().write(), 0);
    assert_eq!(trace.count("before_retry"), 1);
    assert_eq!(trace.count("after_retry:Cancelled"), 1);
    assert_eq!(trace.count("retry_exhausted"), 0);
    assert_eq!(report.item_listener_failures().len(), 1);
    assert_redacted(&report);
}

struct ReplaySwitchProcessor {
    calls: AtomicUsize,
    trace: Trace,
}

impl ItemProcessor<i32, i32> for ReplaySwitchProcessor {
    async fn process(
        &self,
        item: &i32,
        _context: ProcessContext<'_>,
    ) -> Result<ProcessOutcome<i32>, ProcessorError> {
        std::future::ready(()).await;
        self.trace.record(format!("processor:{item}"));
        match self.calls.fetch_add(1, Ordering::SeqCst) {
            0 => Ok(ProcessOutcome::Item(item * 10)),
            1 => Err(ProcessorError::with_category(FailureCategory::Timeout)),
            _ => Err(ProcessorError::with_category(
                FailureCategory::UnknownCommit,
            )),
        }
    }
}

#[test]
fn replay_switching_retry_keys_completes_both_scopes() {
    let trace = Trace::default();
    let listeners = ItemListenerSet::<i32, i32>::new()
        .with_retry_listener(Arc::new(RetryTracer {
            trace: trace.clone(),
        }))
        .expect("registration is bounded");
    let sleeper = Arc::new(RecordingSleeper::new());
    let (writer, _batches) = Writer::new(trace.clone());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        ReplaySwitchProcessor {
            calls: AtomicUsize::new(0),
            trace: trace.clone(),
        },
        writer.failing(1, WriterError::with_category(FailureCategory::Timeout)),
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_item_listeners(listeners)
    .with_fault_runtime(runtime(
        policy(
            [
                rule(
                    FaultPhase::Write,
                    FailureCategory::Timeout,
                    FaultAction::retry(),
                ),
                rule(
                    FaultPhase::Process,
                    FailureCategory::Timeout,
                    FaultAction::retry(),
                ),
            ],
            2,
            4,
            BackoffPolicy::none(),
        ),
        Arc::clone(&sleeper),
        ChunkDeliveryMode::AtLeastOnce,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(report.outcome(), ChunkExecutionOutcome::Unknown);
    assert_eq!(trace.count("writer"), 1);
    assert_eq!(trace.count("processor:1"), 3);
    assert_eq!(
        trace.count("rollback"),
        2,
        "only the two known timeouts roll back"
    );
    assert_eq!(trace.count("commit"), 0);
    assert_eq!(report.retry_counts().write(), 1);
    assert_eq!(report.retry_counts().process(), 1);
    assert_eq!(report.skip_counts().write(), 0);
    assert_eq!(trace.count("before_retry"), 2);
    assert_eq!(trace.count("after_retry:Failed"), 1);
    assert_eq!(trace.count("after_retry:Cancelled"), 1);
    assert_eq!(trace.count("retry_exhausted"), 0);
    assert_eq!(report.item_listener_failures(), []);
    assert_redacted(&report);
}

struct BeginUnknownOnReplay {
    inner: Transactions,
    calls: AtomicUsize,
}

impl ChunkTransactionManager for BeginUnknownOnReplay {
    fn begin(
        &self,
    ) -> BoxFuture<'_, Result<Box<dyn ChunkTransaction + '_>, ChunkTransactionError>> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            self.inner.begin()
        } else {
            Box::pin(async { Err(ChunkTransactionError::CommitOutcomeUnknown) })
        }
    }
}

#[test]
fn replay_begin_unknown_closes_pending_retry() {
    let trace = Trace::default();
    let listeners = ItemListenerSet::<i32, i32>::new()
        .with_retry_listener(Arc::new(FailingRetryCompletion {
            trace: trace.clone(),
        }))
        .expect("registration is bounded");
    let sleeper = Arc::new(RecordingSleeper::new());
    let (writer, _batches) = Writer::new(trace.clone());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        Processor::new(trace.clone()),
        writer.failing(1, WriterError::with_category(FailureCategory::Timeout)),
        Arc::new(BeginUnknownOnReplay {
            inner: Transactions::new(trace.clone()),
            calls: AtomicUsize::new(0),
        }),
        Arc::new(Completion),
    )
    .with_item_listeners(listeners)
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Write,
                FailureCategory::Timeout,
                FaultAction::retry(),
            )],
            2,
            4,
            BackoffPolicy::none(),
        ),
        Arc::clone(&sleeper),
        ChunkDeliveryMode::AtLeastOnce,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(report.outcome(), ChunkExecutionOutcome::Unknown);
    assert_eq!(trace.count("writer"), 1);
    assert_eq!(trace.count("processor:1"), 1);
    assert_eq!(
        trace.count("rollback"),
        1,
        "only the known timeout rolls back"
    );
    assert_eq!(trace.count("commit"), 0);
    assert_eq!(report.retry_counts().write(), 1);
    assert_eq!(report.skip_counts().write(), 0);
    assert_eq!(trace.count("before_retry"), 1);
    assert_eq!(trace.count("after_retry:Cancelled"), 1);
    assert_eq!(trace.count("retry_exhausted"), 0);
    assert_eq!(report.item_listener_failures().len(), 1);
    assert_redacted(&report);
}

#[tokio::test]
async fn writer_unknown_persists_unknown_and_blocks_unreconciled_relaunch() {
    for fault in [
        UnknownPersistenceFault::None,
        UnknownPersistenceFault::StepReject,
        UnknownPersistenceFault::StepAndJobReject,
        UnknownPersistenceFault::StepAck,
        UnknownPersistenceFault::JobReject,
        UnknownPersistenceFault::JobAck,
        UnknownPersistenceFault::StepAckInspectionFailure,
        UnknownPersistenceFault::StepAckMismatch,
        UnknownPersistenceFault::JobAckInspectionFailure,
    ] {
        exercise_standalone_unknown_persistence(fault).await;
    }
}

async fn exercise_standalone_unknown_persistence(fault: UnknownPersistenceFault) {
    use oxide_batch::{BatchStatus, LaunchError, RepositoryError};

    let trace = Trace::default();
    let (writer, _batches) = Writer::new(trace.clone());
    let listeners = ItemListenerSet::<i32, i32>::new()
        .with_write_listener(Arc::new(
            TracingListener::new("audit", trace.clone()).failing("write_error"),
        ))
        .expect("registration is bounded");
    let step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        Processor::new(trace.clone()),
        writer.failing(
            9,
            WriterError::with_category(FailureCategory::UnknownCommit),
        ),
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_item_listeners(listeners);
    let mut job = ChunkJob::new(
        JobName::new("writer_unknown_job").expect("static job name is valid"),
        step,
        DefinitionRevision::new("test-v1").expect("static definition revision is valid"),
        &chunk_revisions(ChunkDeliveryMode::AtLeastOnce),
    )
    .expect("static chunk definition is valid");
    let clock = ManualClock::new(UNIX_EPOCH + Duration::from_secs(100));
    let generator = DeterministicIds::new(NonZeroU64::MIN);
    let repository =
        InMemoryJobRepository::new(Arc::new(clock.clone()), Arc::new(generator.clone()));
    let launcher = JobLauncher::new(&repository, &clock, &generator);
    let (_source, stop) = StopSource::new();
    let parameters = JobParameters::new();

    fault.inject(&repository);
    let result = launcher.launch_chunk(&mut job, &parameters, &stop).await;
    assert_eq!(repository.terminal_ack_loss_observed(), fault.loses_ack());
    assert_eq!(
        repository.stale_terminal_ack_read_observed(),
        matches!(fault, UnknownPersistenceFault::StepAckMismatch)
    );
    let report = match (fault, result) {
        (
            UnknownPersistenceFault::StepReject
            | UnknownPersistenceFault::StepAckInspectionFailure
            | UnknownPersistenceFault::StepAckMismatch,
            Err(LaunchError::UnknownStepPersistence {
                step_execution_id,
                cause,
            }),
        ) => {
            let (expected_step, expected_cause) =
                if matches!(fault, UnknownPersistenceFault::StepReject) {
                    (
                        BatchStatus::Started,
                        LaunchError::Repository(RepositoryError::Unavailable),
                    )
                } else if matches!(fault, UnknownPersistenceFault::StepAckMismatch) {
                    (
                        BatchStatus::Unknown,
                        LaunchError::Repository(RepositoryError::CommitOutcomeUnknown),
                    )
                } else {
                    (
                        BatchStatus::Unknown,
                        LaunchError::CommitReconciliation {
                            cause: Box::new(LaunchError::Repository(RepositoryError::Unavailable)),
                        },
                    )
                };
            assert_eq!(*cause, expected_cause);
            let mut inspection = repository.begin().await.expect("fresh inspection");
            let step = inspection
                .get_step_execution(step_execution_id)
                .await
                .expect("read step")
                .expect("step exists");
            let parent = inspection
                .get_job_execution(step.job_execution_id())
                .await
                .expect("read job")
                .expect("job exists");
            assert_eq!(step.metadata().status(), expected_step);
            assert_eq!(parent.metadata().status(), BatchStatus::Unknown);
            inspection.rollback().await.expect("close inspection");
            None
        }
        (
            UnknownPersistenceFault::StepAndJobReject,
            Err(LaunchError::UnknownStepJobFinalization {
                job_execution_id,
                prior,
                cause,
            }),
        ) => {
            assert_eq!(
                *cause,
                LaunchError::Repository(RepositoryError::Unavailable)
            );
            let LaunchError::UnknownStepPersistence {
                step_execution_id,
                cause,
            } = *prior
            else {
                panic!("original UNKNOWN step error missing");
            };
            assert_eq!(
                *cause,
                LaunchError::Repository(RepositoryError::Unavailable)
            );
            let mut inspection = repository.begin().await.expect("fresh inspection");
            let step = inspection
                .get_step_execution(step_execution_id)
                .await
                .expect("read step")
                .expect("step exists");
            let job = inspection
                .get_job_execution(job_execution_id)
                .await
                .expect("read job")
                .expect("job exists");
            assert_eq!(step.job_execution_id(), job_execution_id);
            assert_eq!(step.metadata().status(), BatchStatus::Started);
            assert_eq!(job.metadata().status(), BatchStatus::Started);
            inspection.rollback().await.expect("close inspection");
            None
        }
        (
            UnknownPersistenceFault::JobReject | UnknownPersistenceFault::JobAckInspectionFailure,
            Err(LaunchError::UnknownJobFinalization {
                job_execution_id,
                step_execution_id,
                cause,
            }),
        ) => {
            let (expected_job, expected_cause) =
                if matches!(fault, UnknownPersistenceFault::JobReject) {
                    (
                        BatchStatus::Started,
                        LaunchError::Repository(RepositoryError::Unavailable),
                    )
                } else {
                    (
                        BatchStatus::Unknown,
                        LaunchError::CommitReconciliation {
                            cause: Box::new(LaunchError::Repository(RepositoryError::Unavailable)),
                        },
                    )
                };
            assert_eq!(*cause, expected_cause);
            let mut inspection = repository.begin().await.expect("fresh inspection");
            let step = inspection
                .get_step_execution(step_execution_id)
                .await
                .expect("read step")
                .expect("step exists");
            let parent = inspection
                .get_job_execution(job_execution_id)
                .await
                .expect("read job")
                .expect("job exists");
            assert_eq!(step.job_execution_id(), job_execution_id);
            assert_eq!(step.metadata().status(), BatchStatus::Unknown);
            assert_eq!(parent.metadata().status(), expected_job);
            inspection.rollback().await.expect("close inspection");
            None
        }
        (
            UnknownPersistenceFault::None
            | UnknownPersistenceFault::StepAck
            | UnknownPersistenceFault::JobAck,
            Ok(report),
        ) => Some(report),
        _ => panic!("unexpected standalone UNKNOWN persistence result"),
    };
    let Some(report) = report else {
        assert!(matches!(
            launcher.launch_chunk(&mut job, &parameters, &stop).await,
            Err(LaunchError::Repository(
                RepositoryError::ExecutionAlreadyActive { .. }
            ))
        ));
        assert_eq!(trace.count("writer"), 1);
        assert_eq!(trace.count("rollback"), 0);
        return;
    };

    let mut inspection = repository.begin().await.expect("fresh inspection");
    let durable_step = inspection
        .get_step_execution(report.launch().step_execution().id())
        .await
        .expect("read step")
        .expect("step exists");
    let durable_job = inspection
        .get_job_execution(report.launch().job_execution().id())
        .await
        .expect("read job")
        .expect("job exists");
    assert_eq!(&durable_step, report.launch().step_execution());
    assert_eq!(&durable_job, report.launch().job_execution());
    inspection.rollback().await.expect("close inspection");

    assert_eq!(
        report.launch().outcome(),
        oxide_batch::TaskletExecutionOutcome::Unknown
    );
    assert_eq!(
        report.launch().job_execution().metadata().status(),
        oxide_batch::BatchStatus::Unknown
    );
    assert_eq!(
        report.launch().step_execution().metadata().status(),
        oxide_batch::BatchStatus::Unknown
    );
    let chunk = report.chunk().expect("chunk body ran");
    assert_eq!(chunk.outcome(), ChunkExecutionOutcome::Unknown);
    assert_eq!(chunk.item_listener_failures().len(), 1);
    assert_eq!(trace.count("rollback"), 0);

    assert!(matches!(
        launcher.launch_chunk(&mut job, &parameters, &stop).await,
        Err(oxide_batch::LaunchError::Repository(
            oxide_batch::RepositoryError::ExecutionAlreadyActive {
                status: oxide_batch::BatchStatus::Unknown,
                ..
            }
        ))
    ));
    assert_eq!(trace.count("writer"), 1, "unreconciled work cannot replay");
    assert_eq!(trace.count("rollback"), 0);
}

struct ReadProcessUnknownListener {
    trace: Trace,
    fail: bool,
}

impl ReadProcessUnknownListener {
    fn observe(&self, name: &'static str) -> BoxFuture<'_, Result<(), ListenerError>> {
        self.trace.record(name);
        let fail = self.fail;
        Box::pin(async move {
            if fail {
                Err(ListenerError::new())
            } else {
                Ok(())
            }
        })
    }
}

impl ReadListener<i32> for ReadProcessUnknownListener {
    fn on_read_error<'a>(
        &'a self,
        _fault: FaultDescriptor,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.observe("read_unknown")
    }
}

impl ProcessListener<i32, i32> for ReadProcessUnknownListener {
    fn on_process_error<'a>(
        &'a self,
        _input: &'a i32,
        _fault: FaultDescriptor,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.observe("process_unknown")
    }
}

#[test]
fn read_and_process_unknown_survive_policy_and_error_listener_paths() {
    for phase in [FaultPhase::Read, FaultPhase::Process] {
        for configured in [false, true] {
            for listener_fails in [false, true] {
                let trace = Trace::default();
                let reader = Reader::new([1], trace.clone());
                let processor = Processor::new(trace.clone());
                let (reader, processor, callback) = if phase == FaultPhase::Read {
                    (
                        reader.failing(
                            9,
                            ReaderError::with_category(FailureCategory::UnknownCommit),
                        ),
                        processor,
                        "read_unknown",
                    )
                } else {
                    (
                        reader,
                        processor.failing(
                            1,
                            9,
                            ProcessorError::with_category(FailureCategory::UnknownCommit),
                        ),
                        "process_unknown",
                    )
                };
                let (writer, _batches) = Writer::new(trace.clone());
                let listeners = ItemListenerSet::<i32, i32>::new()
                    .with_read_listener(Arc::new(ReadProcessUnknownListener {
                        trace: trace.clone(),
                        fail: listener_fails,
                    }))
                    .expect("registration is bounded")
                    .with_process_listener(Arc::new(ReadProcessUnknownListener {
                        trace: trace.clone(),
                        fail: listener_fails,
                    }))
                    .expect("registration is bounded");
                let sleeper = Arc::new(RecordingSleeper::new());
                let mut step = ChunkStep::new(
                    step_name(),
                    chunk_size(1),
                    reader,
                    processor,
                    writer,
                    Arc::new(Transactions::new(trace.clone())),
                    Arc::new(Completion),
                )
                .with_item_listeners(listeners);
                if configured {
                    step = step.with_fault_runtime(runtime(
                        policy(
                            [rule(phase, FailureCategory::Timeout, FaultAction::retry())],
                            2,
                            4,
                            BackoffPolicy::none(),
                        ),
                        Arc::clone(&sleeper),
                        ChunkDeliveryMode::AtLeastOnce,
                    ));
                }
                let report = block_on(step.execute(&correlation(), &StopSource::new().1));
                assert_eq!(report.outcome(), ChunkExecutionOutcome::Unknown);
                assert_eq!(trace.count(callback), 1);
                assert_eq!(trace.count("writer"), 0);
                assert_eq!(trace.count("rollback"), 0);
                assert_eq!(trace.count("commit"), 0);
                assert_eq!(report.retry_counts(), RetryCounts::default());
                assert_eq!(report.skip_counts(), SkipCounts::default());
                assert_eq!(
                    report.item_listener_failures().len(),
                    usize::from(listener_fails)
                );
                assert_eq!(sleeper.recorded(), [] as [std::time::Duration; 0]);
            }
        }
    }
}

struct UnknownAfterStep {
    trace: Trace,
}

impl oxide_batch::StepExecutionListener for UnknownAfterStep {
    fn before_step<'a>(
        &'a self,
        _context: oxide_batch::ListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        Box::pin(async { Ok(()) })
    }

    fn after_step<'a>(
        &'a self,
        _context: oxide_batch::ListenerContext<'a>,
        outcome: oxide_batch::TaskletExecutionOutcome,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.trace.record(format!("after_step:{outcome:?}"));
        Box::pin(async { Err(ListenerError::new()) })
    }
}

struct UnknownRepeatAfter {
    trace: Trace,
}

impl RepeatInterceptor for UnknownRepeatAfter {
    fn before<'a>(
        &'a self,
        _context: RepeatContext<'a>,
    ) -> BoxFuture<'a, Result<(), RepeatCallbackError>> {
        Box::pin(async { Ok(()) })
    }

    fn after<'a>(
        &'a self,
        _context: RepeatContext<'a>,
        outcome: oxide_batch::TaskletExecutionOutcome,
    ) -> BoxFuture<'a, Result<(), RepeatCallbackError>> {
        self.trace.record(format!("repeat_after:{outcome:?}"));
        Box::pin(async { Err(RepeatCallbackError::new()) })
    }
}

fn unknown_repeat_registration(
    trace: Trace,
    policy_calls: Arc<AtomicUsize>,
) -> RepeatRuntimeRegistration {
    RepeatRuntimeRegistration::new(
        RepeatId::new("fault-repeat").expect("static repeat id is valid"),
        RepeatPolicyRegistration::new(
            RepeatPolicyKind::new("test-complete").expect("static policy kind is valid"),
            ComponentRevision::new("repeat-policy-v1").expect("static revision is valid"),
            RepeatPolicyConfiguration::new("complete").expect("static configuration is valid"),
            Arc::new(CompleteRepeatPolicy {
                calls: policy_calls,
            }),
        ),
        vec![RepeatInterceptorRegistration::new(
            RepeatInterceptorId::new("entry").expect("static interceptor id is valid"),
            RepeatInterceptorKind::new("test-counting").expect("static interceptor kind is valid"),
            ComponentRevision::new("repeat-interceptor-v1").expect("static revision is valid"),
            Arc::new(UnknownRepeatAfter { trace }),
        )],
    )
}

#[derive(Default)]
struct UnknownDiagnosticSink(std::sync::Mutex<Vec<oxide_batch::FlowEventKind>>);

impl oxide_batch::FlowEventSink for UnknownDiagnosticSink {
    fn emit(&self, event: &oxide_batch::FlowEvent) {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(event.kind());
    }
}

impl UnknownDiagnosticSink {
    fn missing_diagnostic_events(&self) -> usize {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|kind| **kind == oxide_batch::FlowEventKind::StepAfterListenerFailed)
            .count()
    }
}

#[derive(Clone, Copy)]
enum UnknownPersistenceFault {
    None,
    StepReject,
    StepAndJobReject,
    StepAck,
    JobReject,
    JobAck,
    StepAckInspectionFailure,
    StepAckMismatch,
    JobAckInspectionFailure,
}

impl UnknownPersistenceFault {
    fn inject(self, repository: &InMemoryJobRepository) {
        match self {
            Self::None => {}
            Self::StepReject => repository.inject_next_step_terminal_commit_failure(),
            Self::StepAndJobReject => {
                repository.inject_next_step_terminal_commit_failure();
                repository.inject_next_job_terminal_commit_failure();
            }
            Self::StepAckMismatch => repository.inject_next_step_terminal_ack_mismatch(),
            Self::JobReject => repository.inject_next_job_terminal_commit_failure(),
            Self::StepAck | Self::StepAckInspectionFailure => {
                repository.inject_next_step_terminal_commit_unknown();
            }
            Self::JobAck | Self::JobAckInspectionFailure => {
                repository.inject_next_job_terminal_commit_unknown();
            }
        }
        if matches!(
            self,
            Self::StepAckInspectionFailure | Self::JobAckInspectionFailure
        ) {
            repository.inject_next_terminal_ack_inspection_failure();
        }
    }

    const fn loses_ack(self) -> bool {
        matches!(
            self,
            Self::StepAck
                | Self::JobAck
                | Self::StepAckInspectionFailure
                | Self::StepAckMismatch
                | Self::JobAckInspectionFailure
        )
    }
}

#[tokio::test]
async fn flow_writer_unknown_survives_step_and_repeat_unwind_failures() {
    use oxide_batch::{BatchStatus, FlowRuntimeError, RepositoryError};

    for (repeat, step_listener, diagnostic_ids_available, persistence_fault) in [
        (false, true, true, UnknownPersistenceFault::None),
        (true, false, true, UnknownPersistenceFault::None),
        (true, true, true, UnknownPersistenceFault::None),
        (false, true, false, UnknownPersistenceFault::None),
        (true, true, false, UnknownPersistenceFault::None),
        (false, true, true, UnknownPersistenceFault::StepReject),
        (true, true, true, UnknownPersistenceFault::StepReject),
        (false, true, true, UnknownPersistenceFault::StepAndJobReject),
        (true, true, true, UnknownPersistenceFault::StepAndJobReject),
        (false, true, true, UnknownPersistenceFault::StepAck),
        (true, true, true, UnknownPersistenceFault::JobReject),
        (true, true, true, UnknownPersistenceFault::JobAck),
        (
            false,
            true,
            true,
            UnknownPersistenceFault::StepAckInspectionFailure,
        ),
        (false, true, true, UnknownPersistenceFault::StepAckMismatch),
        (
            true,
            true,
            true,
            UnknownPersistenceFault::JobAckInspectionFailure,
        ),
    ] {
        let trace = Trace::default();
        let (writer, _batches) = Writer::new(trace.clone());
        let mut step = ChunkStep::new(
            step_name(),
            chunk_size(1),
            Reader::new([1], trace.clone()),
            Processor::new(trace.clone()),
            writer.failing(
                9,
                WriterError::with_category(FailureCategory::UnknownCommit),
            ),
            Arc::new(Transactions::new(trace.clone())),
            Arc::new(Completion),
        );
        if step_listener {
            step = step.with_listener(Arc::new(UnknownAfterStep {
                trace: trace.clone(),
            }));
        }
        let revisions = chunk_revisions(ChunkDeliveryMode::AtLeastOnce);
        let node = NodeId::new("unknown-step").expect("static node id is valid");
        let name = JobName::new("unknown_flow").expect("static job name is valid");
        let mut compiled_step = StepNode::new(
            node.clone(),
            step_name(),
            StepComponents::Chunk {
                size: chunk_size(1),
                revisions: Box::new(revisions.clone()),
            },
        );
        if repeat {
            compiled_step = compiled_step.with_repeat_definition(one_iteration_repeat_definition());
        }
        let plan = FlowGraph::new(node.clone())
            .with_node(FlowNode::step(compiled_step))
            .with_sequence(node.clone(), FlowTarget::Terminal(TerminalKind::Complete))
            .expect("static sequence is valid")
            .compile(
                &name,
                DefinitionRevision::new("unknown-v1").expect("static revision is valid"),
            )
            .expect("static flow compiles");
        let policy_calls = Arc::new(AtomicUsize::new(0));
        let mut job = FlowJob::new(name, plan)
            .expect("flow is valid")
            .with_chunk_step(node.clone(), step, &revisions)
            .expect("chunk declaration matches the plan");
        if repeat {
            job = job
                .with_repeat_registration(
                    node.clone(),
                    unknown_repeat_registration(trace.clone(), Arc::clone(&policy_calls)),
                )
                .expect("repeat registration matches the plan");
        }
        let clock = ManualClock::new(UNIX_EPOCH + Duration::from_secs(75));
        let ids = DeterministicIds::new(NonZeroU64::MIN);
        let repository = InMemoryJobRepository::new(Arc::new(clock.clone()), Arc::new(ids.clone()));
        let unavailable = failure_ids::WithoutFailureIds(&ids);
        let launch_ids: &dyn oxide_batch::IdGenerator = if diagnostic_ids_available {
            &ids
        } else {
            &unavailable
        };
        let events = UnknownDiagnosticSink::default();
        let launcher = FlowLauncher::new(&repository, &clock, launch_ids).with_event_sink(&events);
        let (_source, stop) = StopSource::new();
        let parameters = JobParameters::new();
        persistence_fault.inject(&repository);
        let result = launcher.launch(&job, &parameters, &stop).await;
        assert_eq!(
            repository.terminal_ack_loss_observed(),
            persistence_fault.loses_ack()
        );
        assert_eq!(
            repository.stale_terminal_ack_read_observed(),
            matches!(persistence_fault, UnknownPersistenceFault::StepAckMismatch)
        );
        if matches!(
            persistence_fault,
            UnknownPersistenceFault::StepReject
                | UnknownPersistenceFault::StepAndJobReject
                | UnknownPersistenceFault::JobReject
                | UnknownPersistenceFault::StepAckInspectionFailure
                | UnknownPersistenceFault::StepAckMismatch
                | UnknownPersistenceFault::JobAckInspectionFailure
        ) {
            let mut inspection = repository.begin().await.expect("fresh inspection");
            let job_execution_id = match (persistence_fault, result) {
                (
                    UnknownPersistenceFault::StepReject,
                    Err(FlowRuntimeError::UnknownStepPersistence {
                        step_execution_id,
                        diagnostic,
                        cause,
                    }),
                ) => {
                    if repeat {
                        assert!(matches!(
                            diagnostic.as_deref(),
                            Some(oxide_batch::FlowFailure::Repeat { .. })
                        ));
                    } else {
                        assert!(diagnostic.is_none());
                    }
                    assert_eq!(
                        *cause,
                        FlowRuntimeError::Repository(RepositoryError::Unavailable)
                    );
                    let step = inspection
                        .get_step_execution(step_execution_id)
                        .await
                        .expect("read step")
                        .expect("step exists");
                    assert_eq!(step.metadata().status(), BatchStatus::Started);
                    step.job_execution_id()
                }
                (
                    UnknownPersistenceFault::StepAndJobReject,
                    Err(FlowRuntimeError::UnknownJobFinalization {
                        job_execution_id,
                        confirmed_unknown: false,
                        prior: Some(prior),
                        diagnostic: None,
                        cause,
                    }),
                ) => {
                    assert_eq!(
                        *cause,
                        FlowRuntimeError::Repository(RepositoryError::Unavailable)
                    );
                    let FlowRuntimeError::UnknownStepPersistence {
                        step_execution_id,
                        diagnostic,
                        cause,
                    } = *prior
                    else {
                        panic!("original UNKNOWN step error missing");
                    };
                    if repeat {
                        assert!(matches!(
                            diagnostic.as_deref(),
                            Some(oxide_batch::FlowFailure::Repeat { .. })
                        ));
                    } else {
                        assert!(diagnostic.is_none());
                    }
                    assert_eq!(
                        *cause,
                        FlowRuntimeError::Repository(RepositoryError::Unavailable)
                    );
                    let step = inspection
                        .get_step_execution(step_execution_id)
                        .await
                        .expect("read step")
                        .expect("step exists");
                    assert_eq!(step.job_execution_id(), job_execution_id);
                    assert_eq!(step.metadata().status(), BatchStatus::Started);
                    job_execution_id
                }
                (
                    UnknownPersistenceFault::JobReject,
                    Err(FlowRuntimeError::UnknownJobFinalization {
                        job_execution_id,
                        confirmed_unknown: true,
                        prior,
                        diagnostic,
                        cause,
                    }),
                ) => {
                    assert!(prior.is_none());
                    assert!(matches!(
                        diagnostic.as_deref(),
                        Some(oxide_batch::FlowFailure::Repeat { .. })
                    ));
                    assert_eq!(
                        *cause,
                        FlowRuntimeError::Repository(RepositoryError::Unavailable)
                    );
                    let step = inspection
                        .flow_step_execution(job_execution_id, &node)
                        .await
                        .expect("read step")
                        .expect("step exists");
                    assert_eq!(step.metadata().status(), BatchStatus::Unknown);
                    job_execution_id
                }
                (
                    UnknownPersistenceFault::StepAckMismatch,
                    Err(FlowRuntimeError::UnknownStepPersistence {
                        step_execution_id,
                        diagnostic,
                        cause,
                    }),
                ) => {
                    assert!(diagnostic.is_none());
                    assert_eq!(
                        *cause,
                        FlowRuntimeError::Repository(RepositoryError::CommitOutcomeUnknown)
                    );
                    let step = inspection
                        .get_step_execution(step_execution_id)
                        .await
                        .expect("read step")
                        .expect("step exists");
                    assert_eq!(step.metadata().status(), BatchStatus::Unknown);
                    step.job_execution_id()
                }
                (
                    UnknownPersistenceFault::StepAckInspectionFailure,
                    Err(FlowRuntimeError::UnknownStepPersistence {
                        step_execution_id,
                        diagnostic,
                        cause,
                    }),
                ) => {
                    assert!(diagnostic.is_none());
                    assert!(
                        matches!(*cause, FlowRuntimeError::CommitReconciliation { cause }
                        if *cause == FlowRuntimeError::Repository(RepositoryError::Unavailable))
                    );
                    let step = inspection
                        .get_step_execution(step_execution_id)
                        .await
                        .expect("read step")
                        .expect("step exists");
                    assert_eq!(step.metadata().status(), BatchStatus::Unknown);
                    step.job_execution_id()
                }
                (
                    UnknownPersistenceFault::JobAckInspectionFailure,
                    Err(FlowRuntimeError::UnknownJobFinalization {
                        job_execution_id,
                        confirmed_unknown: true,
                        prior,
                        diagnostic,
                        cause,
                    }),
                ) => {
                    assert!(prior.is_none());
                    assert!(matches!(
                        diagnostic.as_deref(),
                        Some(oxide_batch::FlowFailure::Repeat { .. })
                    ));
                    assert!(
                        matches!(*cause, FlowRuntimeError::CommitReconciliation { cause }
                        if *cause == FlowRuntimeError::Repository(RepositoryError::Unavailable))
                    );
                    let step = inspection
                        .flow_step_execution(job_execution_id, &node)
                        .await
                        .expect("read step")
                        .expect("step exists");
                    assert_eq!(step.metadata().status(), BatchStatus::Unknown);
                    job_execution_id
                }
                _ => panic!("terminal rejection must preserve the original uncertainty"),
            };
            let durable_job = inspection
                .get_job_execution(job_execution_id)
                .await
                .expect("read job")
                .expect("job exists");
            let expected_job_status = if matches!(
                persistence_fault,
                UnknownPersistenceFault::JobReject | UnknownPersistenceFault::StepAndJobReject
            ) {
                BatchStatus::Started
            } else {
                BatchStatus::Unknown
            };
            assert_eq!(durable_job.metadata().status(), expected_job_status);
            inspection.rollback().await.expect("close inspection");
            assert!(matches!(
                launcher.launch(&job, &parameters, &stop).await,
                Err(FlowRuntimeError::Repository(
                    RepositoryError::ExecutionAlreadyActive { .. }
                ))
            ));
            assert_eq!(trace.count("writer"), 1);
            assert_eq!(trace.count("rollback"), 0);
            continue;
        }
        let report = result.expect("unknown flow produces a report");
        let mut inspection = repository.begin().await.expect("fresh inspection");
        let durable_job = inspection
            .get_job_execution(report.job_execution().id())
            .await
            .expect("read job")
            .expect("job exists");
        let durable_step = inspection
            .flow_step_execution(durable_job.id(), &node)
            .await
            .expect("read step")
            .expect("step exists");
        assert_eq!(durable_job.metadata().status(), BatchStatus::Unknown);
        assert_eq!(durable_step.metadata().status(), BatchStatus::Unknown);
        assert_eq!(&durable_job, report.job_execution());
        assert_eq!(&durable_step, &report.step_executions()[0]);
        inspection.rollback().await.expect("close inspection");
        assert_eq!(report.outcome(), &FlowExecutionOutcome::Unknown);
        assert_eq!(
            report.job_execution().metadata().status(),
            oxide_batch::BatchStatus::Unknown
        );
        assert_eq!(report.step_executions().len(), 1);
        assert_eq!(
            report.step_executions()[0].metadata().status(),
            oxide_batch::BatchStatus::Unknown
        );
        assert_eq!(report.decisions(), []);
        assert_eq!(
            events.missing_diagnostic_events(),
            usize::from(step_listener && !diagnostic_ids_available)
        );
        assert_eq!(
            trace.count("after_step:Unknown"),
            usize::from(step_listener)
        );
        assert_eq!(trace.count("repeat_after:Unknown"), usize::from(repeat));
        assert_eq!(
            report.listener_failures().len(),
            usize::from(step_listener && diagnostic_ids_available)
        );
        assert_eq!(policy_calls.load(Ordering::SeqCst), 0);
        if repeat {
            assert!(matches!(
                report.unknown_failure(),
                Some(oxide_batch::FlowFailure::Repeat { failure, .. })
                    if matches!(
                        failure.primary(),
                        oxide_batch::RepeatFailureCause::Callback(callback)
                            if callback.phase() == oxide_batch::RepeatCallbackPhase::After
                    )
            ));
        } else {
            assert!(report.unknown_failure().is_none());
        }
        assert!(matches!(
            launcher.launch(&job, &parameters, &stop).await,
            Err(oxide_batch::FlowRuntimeError::Repository(
                oxide_batch::RepositoryError::ExecutionAlreadyActive {
                    status: oxide_batch::BatchStatus::Unknown,
                    ..
                }
            ))
        ));
        assert_eq!(trace.count("writer"), 1);
        assert_eq!(trace.count("rollback"), 0);
        assert_eq!(trace.count("commit"), 0);
    }
}

// ----------------------------------------------------------- item listeners --

#[derive(Clone)]
struct TracingListener {
    label: &'static str,
    trace: Trace,
    fail_at: Option<&'static str>,
}

impl TracingListener {
    const fn new(label: &'static str, trace: Trace) -> Self {
        Self {
            label,
            trace,
            fail_at: None,
        }
    }

    const fn failing(mut self, boundary: &'static str) -> Self {
        self.fail_at = Some(boundary);
        self
    }

    fn enter(&self, boundary: &'static str) -> BoxFuture<'_, Result<(), ListenerError>> {
        self.trace.record(format!("{}:{boundary}", self.label));
        let failed = self.fail_at == Some(boundary);
        Box::pin(async move {
            if failed {
                Err(ListenerError::from_error(std::io::Error::other(
                    secrets::SENTINEL_SECRET,
                )))
            } else {
                Ok(())
            }
        })
    }
}

impl ReadListener<i32> for TracingListener {
    fn before_read<'a>(
        &'a self,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.enter("before_read")
    }

    fn after_read<'a>(
        &'a self,
        _item: &'a i32,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.enter("after_read")
    }

    fn on_read_error<'a>(
        &'a self,
        _fault: FaultDescriptor,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.enter("read_error")
    }
}

impl ProcessListener<i32, i32> for TracingListener {
    fn before_process<'a>(
        &'a self,
        _input: &'a i32,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.enter("before_process")
    }

    fn after_process<'a>(
        &'a self,
        _input: &'a i32,
        _output: Option<&'a i32>,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.enter("after_process")
    }
}

impl WriteListener<i32> for TracingListener {
    fn before_write<'a>(
        &'a self,
        _outputs: &'a [i32],
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.enter("before_write")
    }

    fn after_write<'a>(
        &'a self,
        _outputs: &'a [i32],
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.enter("after_write")
    }

    fn on_write_error<'a>(
        &'a self,
        _outputs: &'a [i32],
        _fault: FaultDescriptor,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.enter("write_error")
    }
}

impl SkipListener<i32, i32> for TracingListener {
    fn on_skip_in_process<'a>(
        &'a self,
        _input: &'a i32,
        _fault: FaultDescriptor,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.enter("skip_process")
    }
}

struct RetryTracer {
    trace: Trace,
}

impl oxide_batch::RetryListener for RetryTracer {
    fn before_retry<'a>(
        &'a self,
        _fault: FaultDescriptor,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.trace.record("before_retry");
        Box::pin(async { Ok(()) })
    }

    fn after_retry<'a>(
        &'a self,
        _fault: FaultDescriptor,
        outcome: RetryOutcome,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.trace.record(format!("after_retry:{outcome:?}"));
        Box::pin(async { Ok(()) })
    }

    fn on_retry_exhausted<'a>(
        &'a self,
        _fault: FaultDescriptor,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.trace.record("retry_exhausted");
        Box::pin(async { Ok(()) })
    }
}

#[test]
fn item_listeners_nest_and_reverse_after_order() {
    let trace = Trace::default();
    let (writer, _batches) = Writer::new(trace.clone());
    let listeners = ItemListenerSet::<i32, i32>::new()
        .with_read_listener(Arc::new(TracingListener::new("first", trace.clone())))
        .expect("registration is bounded")
        .with_read_listener(Arc::new(TracingListener::new("second", trace.clone())))
        .expect("registration is bounded")
        .with_process_listener(Arc::new(TracingListener::new("first", trace.clone())))
        .expect("registration is bounded")
        .with_process_listener(Arc::new(TracingListener::new("second", trace.clone())))
        .expect("registration is bounded")
        .with_write_listener(Arc::new(TracingListener::new("first", trace.clone())))
        .expect("registration is bounded")
        .with_write_listener(Arc::new(TracingListener::new("second", trace.clone())))
        .expect("registration is bounded");

    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        Processor::new(trace.clone()),
        writer,
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_item_listeners(listeners);

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(report.outcome(), ChunkExecutionOutcome::Completed);
    let entries = trace.entries();
    let prefix: Vec<&str> = entries.iter().map(String::as_str).take(16).collect();
    assert_eq!(
        prefix,
        [
            "first:before_read",
            "second:before_read",
            "reader",
            "second:after_read",
            "first:after_read",
            "first:before_process",
            "second:before_process",
            "processor:1",
            "second:after_process",
            "first:after_process",
            "first:before_write",
            "second:before_write",
            "writer",
            "second:after_write",
            "first:after_write",
            "commit",
        ]
    );
}

#[test]
fn item_error_precedes_policy_decision() {
    let trace = Trace::default();
    let (writer, _batches) = Writer::new(trace.clone());
    let writer = writer.failing(1, WriterError::with_category(FailureCategory::Timeout));
    let listeners = ItemListenerSet::<i32, i32>::new()
        .with_write_listener(Arc::new(TracingListener::new("audit", trace.clone())))
        .expect("registration is bounded")
        .with_retry_listener(Arc::new(RetryTracer {
            trace: trace.clone(),
        }))
        .expect("registration is bounded");

    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        Processor::new(trace.clone()),
        writer,
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_item_listeners(listeners)
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Write,
                FailureCategory::Timeout,
                FaultAction::retry(),
            )],
            1,
            0,
            BackoffPolicy::none(),
        ),
        Arc::new(RecordingSleeper::new()),
        ChunkDeliveryMode::AtLeastOnce,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(report.outcome(), ChunkExecutionOutcome::Completed);
    let error = trace
        .position("audit:write_error")
        .expect("the error callback ran");
    let rollback = trace.position("rollback").expect("the attempt rolled back");
    let before_retry = trace.position("before_retry").expect("the retry scope ran");
    assert!(error < rollback, "the item error precedes the decision");
    assert!(rollback < before_retry, "reservation follows rollback");
    assert_eq!(trace.count("after_retry:Recovered"), 1);
    assert_eq!(trace.count("retry_exhausted"), 0);
}

#[test]
fn retry_exhaustion_runs_its_callback_once() {
    let trace = Trace::default();
    let (writer, _batches) = Writer::new(trace.clone());
    let writer = writer.failing(9, WriterError::with_category(FailureCategory::Timeout));
    let listeners = ItemListenerSet::<i32, i32>::new()
        .with_retry_listener(Arc::new(RetryTracer {
            trace: trace.clone(),
        }))
        .expect("registration is bounded");

    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        Processor::new(trace.clone()),
        writer,
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_item_listeners(listeners)
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Write,
                FailureCategory::Timeout,
                FaultAction::retry(),
            )],
            1,
            0,
            BackoffPolicy::none(),
        ),
        Arc::new(RecordingSleeper::new()),
        ChunkDeliveryMode::AtLeastOnce,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(
        report.outcome(),
        ChunkExecutionOutcome::Failed(ChunkFailure::Writer)
    );
    assert_eq!(trace.count("before_retry"), 1);
    assert_eq!(trace.count("after_retry:Failed"), 1);
    assert_eq!(trace.count("retry_exhausted"), 1);
}

#[test]
fn skip_listener_effect_commits_once_with_skip() {
    let trace = Trace::default();
    let (writer, _batches) = Writer::new(trace.clone());
    let listeners = ItemListenerSet::<i32, i32>::new()
        .with_skip_listener(Arc::new(TracingListener::new("audit", trace.clone())))
        .expect("registration is bounded");

    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(2),
        Reader::new([1, 2], trace.clone()),
        Processor::new(trace.clone()).failing(
            1,
            9,
            ProcessorError::with_category(FailureCategory::UserComponent),
        ),
        writer,
        Arc::new(Transactions::new(trace.clone()).enlisted()),
        Arc::new(Completion),
    )
    .with_item_listeners(listeners)
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Process,
                FailureCategory::UserComponent,
                FaultAction::skip(RollbackDisposition::CommitSafeSkip),
            )],
            0,
            4,
            BackoffPolicy::none(),
        ),
        Arc::new(RecordingSleeper::new()),
        ChunkDeliveryMode::AtomicSameResource,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(report.outcome(), ChunkExecutionOutcome::Completed);
    assert_eq!(report.skip_counts().process(), 1);
    assert_eq!(trace.count("audit:skip_process"), 1);
    let skip = trace
        .position("audit:skip_process")
        .expect("the skip callback ran");
    let commit = trace.position("commit").expect("the chunk committed");
    assert!(skip < commit, "the skip callback precedes its commit");
}

#[test]
fn listener_failure_rolls_back_and_redacts() {
    let trace = Trace::default();
    let (writer, batches) = Writer::new(trace.clone());
    let listeners = ItemListenerSet::<i32, i32>::new()
        .with_write_listener(Arc::new(
            TracingListener::new("audit", trace.clone()).failing("after_write"),
        ))
        .expect("registration is bounded");

    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        Processor::new(trace.clone()),
        writer,
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_item_listeners(listeners);

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(
        report.outcome(),
        ChunkExecutionOutcome::Failed(ChunkFailure::ItemListener)
    );
    assert_eq!(
        trace.count("commit"),
        0,
        "an uncommitted chunk cannot commit"
    );
    assert_eq!(trace.count("rollback"), 1);
    assert_eq!(report.committed_chunks().get(), 0);
    // The non-transactional writer already ran; only the commit is prevented.
    assert_eq!(batches.lock().expect("batch lock poisoned").len(), 1);
    let failures = report.item_listener_failures();
    assert_eq!(failures.len(), 1);
    assert_eq!(
        failures[0].phase(),
        oxide_batch::ItemListenerPhase::AfterWrite
    );
    assert_redacted(&report);
}

fn assert_redacted(report: &ChunkExecutionReport) {
    let rendered = format!("{report:?}");
    assert_sentinel_absent([("chunk execution report", rendered.as_str())]);
    assert!(
        !rendered.contains("audit"),
        "the report exposes no component or listener payload"
    );
}

// ------------------------------------------ cross-family order fixtures -----
//
// `item_listeners_nest_and_reverse_after_order` and the tests above each
// exercise one listener family (or one family plus retry/skip) against the
// chunk lifecycle in isolation. The two tests below assert one combined,
// deterministic order across the chunk listener, every item-listener family,
// and the fault runtime's retry/skip callbacks together, per
// `LISTENER-ITEM-001`'s "complete taxonomy" requirement.

/// A [`ChunkListener`] that records into the shared [`Trace`].
struct ChunkTracer {
    trace: Trace,
}

impl ChunkListener for ChunkTracer {
    fn before_chunk<'a>(
        &'a self,
        _context: oxide_batch::ChunkListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), oxide_batch::ChunkListenerError>> {
        self.trace.record("chunk:before");
        Box::pin(async { Ok(()) })
    }

    fn after_chunk<'a>(
        &'a self,
        _context: oxide_batch::ChunkListenerContext<'a>,
        outcome: oxide_batch::ChunkAttemptOutcome,
    ) -> BoxFuture<'a, Result<(), oxide_batch::ChunkListenerError>> {
        self.trace.record(format!("chunk:after:{outcome:?}"));
        Box::pin(async { Ok(()) })
    }
}

/// A processor that fails one nominated item once with a retryable category,
/// and fails a second nominated item every time with a skippable category --
/// so one chunk can exercise both the retry and skip scopes.
struct DualFaultProcessor {
    retry_once_for: i32,
    skip_for: i32,
    retried: Mutex<bool>,
    trace: Trace,
}

impl ItemProcessor<i32, i32> for DualFaultProcessor {
    async fn process(
        &self,
        item: &i32,
        _context: ProcessContext<'_>,
    ) -> Result<ProcessOutcome<i32>, ProcessorError> {
        std::future::ready(()).await;
        self.trace.record(format!("processor:{item}"));
        if *item == self.retry_once_for {
            let mut retried = self.retried.lock().expect("retry flag lock poisoned");
            if !*retried {
                *retried = true;
                return Err(ProcessorError::with_category(FailureCategory::Timeout));
            }
        }
        if *item == self.skip_for {
            return Err(ProcessorError::with_category(
                FailureCategory::UserComponent,
            ));
        }
        Ok(ProcessOutcome::Item(item * 10))
    }
}

#[test]
fn chunk_read_process_write_and_retry_listeners_interleave_in_one_committed_attempt() {
    let trace = Trace::default();
    let (writer, batches) = Writer::new(trace.clone());
    let listeners = ItemListenerSet::<i32, i32>::new()
        .with_read_listener(Arc::new(TracingListener::new("audit", trace.clone())))
        .expect("registration is bounded")
        .with_process_listener(Arc::new(TracingListener::new("audit", trace.clone())))
        .expect("registration is bounded")
        .with_write_listener(Arc::new(TracingListener::new("audit", trace.clone())))
        .expect("registration is bounded")
        .with_retry_listener(Arc::new(RetryTracer {
            trace: trace.clone(),
        }))
        .expect("registration is bounded");

    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        DualFaultProcessor {
            retry_once_for: 1,
            skip_for: -1,
            retried: Mutex::new(false),
            trace: trace.clone(),
        },
        writer,
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_item_listeners(listeners)
    .with_chunk_listener(Arc::new(ChunkTracer {
        trace: trace.clone(),
    }))
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Process,
                FailureCategory::Timeout,
                FaultAction::retry(),
            )],
            1,
            0,
            BackoffPolicy::none(),
        ),
        Arc::new(RecordingSleeper::new()),
        ChunkDeliveryMode::AtLeastOnce,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(report.outcome(), ChunkExecutionOutcome::Completed);
    assert_eq!(
        batches.lock().expect("batch lock poisoned").as_slice(),
        [vec![10]]
    );
    let entries = trace.entries();
    assert_eq!(
        entries,
        [
            // Attempt 1: process fails, so the chunk rolls back and a retry
            // is reserved. `TracingListener` does not override
            // `on_process_error` (its default is a silent no-op), so no
            // "audit:process_error" entry is expected here.
            "chunk:before",
            "audit:before_read",
            "reader",
            "audit:after_read",
            "audit:before_process",
            "processor:1",
            "rollback",
            "before_retry",
            "chunk:after:RolledBack",
            // Attempt 2 (the reserved retry): the already-buffered item is
            // not re-read -- only the failed phase (process) re-runs -- and
            // this attempt commits.
            "chunk:before",
            "audit:before_process",
            "processor:1",
            "audit:after_process",
            "after_retry:Recovered",
            "audit:before_write",
            "writer",
            "audit:after_write",
            "commit",
            "chunk:after:Committed",
            // Attempt 3: the step's final, empty end-of-input probe -- read
            // observes end-of-input with nothing buffered, so the runtime
            // discards that empty attempt's transaction before reporting the
            // step `Completed`.
            "chunk:before",
            "audit:before_read",
            "reader",
            "rollback",
            "chunk:after:RolledBack",
        ],
        "the chunk, item, and retry listener families interleave in one \
         deterministic order across the failed and recovered attempt"
    );
}

#[test]
fn chunk_and_item_listeners_observe_a_skip_before_its_commit() {
    let trace = Trace::default();
    let (writer, batches) = Writer::new(trace.clone());
    let listeners = ItemListenerSet::<i32, i32>::new()
        .with_read_listener(Arc::new(TracingListener::new("audit", trace.clone())))
        .expect("registration is bounded")
        .with_write_listener(Arc::new(TracingListener::new("audit", trace.clone())))
        .expect("registration is bounded")
        .with_skip_listener(Arc::new(TracingListener::new("audit", trace.clone())))
        .expect("registration is bounded");

    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(2),
        Reader::new([1, 2], trace.clone()),
        DualFaultProcessor {
            retry_once_for: -1,
            skip_for: 2,
            retried: Mutex::new(false),
            trace: trace.clone(),
        },
        writer,
        Arc::new(Transactions::new(trace.clone()).enlisted()),
        Arc::new(Completion),
    )
    .with_item_listeners(listeners)
    .with_chunk_listener(Arc::new(ChunkTracer {
        trace: trace.clone(),
    }))
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Process,
                FailureCategory::UserComponent,
                FaultAction::skip(RollbackDisposition::CommitSafeSkip),
            )],
            0,
            4,
            BackoffPolicy::none(),
        ),
        Arc::new(RecordingSleeper::new()),
        ChunkDeliveryMode::AtomicSameResource,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(report.outcome(), ChunkExecutionOutcome::Completed);
    assert_eq!(report.skip_counts().process(), 1);
    assert_eq!(
        batches.lock().expect("batch lock poisoned").as_slice(),
        [vec![10]]
    );

    let before_chunk = trace.position("chunk:before").expect("chunk listener ran");
    let skip = trace
        .position("audit:skip_process")
        .expect("the skip callback ran");
    let write = trace.position("audit:before_write").expect("write ran");
    let commit = trace.position("commit").expect("the chunk committed");
    let after_chunk = trace
        .position("chunk:after:Committed")
        .expect("chunk listener observed the commit");

    assert!(before_chunk < write, "chunk listener brackets item work");
    assert!(skip < commit, "the skip callback precedes its commit");
    assert!(commit < after_chunk, "chunk listener observes after commit");
}

// ------------------------------------------------------- reservation state --

#[test]
fn stale_retry_reservation_loses_cas() {
    let state = InMemoryFaultState::new(RetryStateLimit::new(2).expect("static limit is valid"));
    let key = reservation_key();
    let first = RetryReservation::new(
        key,
        FaultPhase::Write,
        FailureCategory::Timeout,
        RetryOrdinal::new(1).expect("static ordinal is valid"),
    );

    assert!(block_on(state.reserve(first)).is_ok());
    // The same ordinal cannot be spent twice.
    assert_eq!(
        block_on(state.reserve(first)).err(),
        Some(oxide_batch::FaultStateError::StaleReservation)
    );
    // Skipping an ordinal also loses.
    let skipped = RetryReservation::new(
        key,
        FaultPhase::Write,
        FailureCategory::Timeout,
        RetryOrdinal::new(3).expect("static ordinal is valid"),
    );
    assert_eq!(
        block_on(state.reserve(skipped)).err(),
        Some(oxide_batch::FaultStateError::StaleReservation)
    );
    assert_eq!(
        block_on(state.reserved_ordinal(key)).expect("state is available"),
        Some(RetryOrdinal::new(1).expect("static ordinal is valid"))
    );
}

#[test]
fn retry_state_capacity_fails_before_reserving_another_key() {
    let state = InMemoryFaultState::new(RetryStateLimit::new(1).expect("static limit is valid"));
    let first = RetryReservation::new(
        reservation_key(),
        FaultPhase::Write,
        FailureCategory::Timeout,
        RetryOrdinal::new(1).expect("static ordinal is valid"),
    );
    assert!(block_on(state.reserve(first)).is_ok());
    assert_eq!(block_on(state.unresolved()).expect("state is available"), 1);

    let second = RetryReservation::new(
        other_reservation_key(),
        FaultPhase::Process,
        FailureCategory::Timeout,
        RetryOrdinal::new(1).expect("static ordinal is valid"),
    );
    assert_eq!(
        block_on(state.reserve(second)).err(),
        Some(oxide_batch::FaultStateError::CapacityExhausted { max: 1 })
    );

    // A resolved key is cleared in the commit that advances the checkpoint.
    assert!(block_on(state.resolve(first.key())).is_ok());
    assert!(block_on(state.clear_resolved()).is_ok());
    assert_eq!(block_on(state.unresolved()).expect("state is available"), 0);
    assert!(block_on(state.reserve(second)).is_ok());
}

fn reservation_key() -> oxide_batch::RetryKey {
    oxide_batch::RetryKey::from_bytes([1; 32])
}

fn other_reservation_key() -> oxide_batch::RetryKey {
    oxide_batch::RetryKey::from_bytes([2; 32])
}

// ------------------------------------------------------------------ events --

#[derive(Default)]
struct EventRecorder(Mutex<Vec<(LifecycleEventKind, Vec<(String, String)>)>>);

impl LifecycleEventSink for EventRecorder {
    fn emit(&self, event: &LifecycleEvent) {
        self.0.lock().expect("event lock poisoned").push((
            event.kind(),
            event
                .span_fields()
                .iter()
                .map(|field| (field.key().to_owned(), field.value().to_owned()))
                .collect(),
        ));
    }
}

fn chunk_revisions(delivery_mode: ChunkDeliveryMode) -> ChunkComponentRevisions {
    let revision =
        |value: &str| ComponentRevision::new(value).expect("static component revision is valid");
    ChunkComponentRevisions::new(
        revision("reader-v1"),
        revision("processor-v1"),
        revision("writer-v1"),
        revision("checkpoint-v1"),
        ChunkRestartContract::new(
            StateSchemaId::new("test.position").expect("static schema is valid"),
            StateSchemaVersion::new(1).expect("static schema version is valid"),
            StateSchemaId::new("test.context").expect("static schema is valid"),
            StateSchemaVersion::new(1).expect("static schema version is valid"),
            delivery_mode,
        ),
    )
}

/// Builds a one-step chunk job whose process phase skips item 2.
fn skipping_job(
    transactions: Arc<Transactions>,
    skip_limit: u64,
) -> ChunkJob<i32, i32, Reader, Processor, Writer> {
    let trace = Trace::default();
    let (writer, _batches) = Writer::new(trace.clone());
    let step = ChunkStep::new(
        step_name(),
        chunk_size(3),
        Reader::new([1, 2, 3], trace.clone()),
        Processor::new(trace.clone()).failing(
            2,
            9,
            ProcessorError::with_category(FailureCategory::UserComponent),
        ),
        writer,
        transactions,
        Arc::new(Completion),
    )
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Process,
                FailureCategory::UserComponent,
                FaultAction::skip(RollbackDisposition::Rollback),
            )],
            0,
            skip_limit,
            BackoffPolicy::none(),
        ),
        Arc::new(RecordingSleeper::new()),
        ChunkDeliveryMode::AtLeastOnce,
    ));
    ChunkJob::new(
        JobName::new("skip_job").expect("static job name is valid"),
        step,
        DefinitionRevision::new("test-v1").expect("static definition revision is valid"),
        &chunk_revisions(ChunkDeliveryMode::AtLeastOnce),
    )
    .expect("static chunk definition is valid")
}

async fn launch(job: &mut ChunkJob<i32, i32, Reader, Processor, Writer>) -> ChunkExecutionReport {
    let clock = ManualClock::new(UNIX_EPOCH + Duration::from_secs(100));
    let generator = DeterministicIds::new(NonZeroU64::MIN);
    let repository =
        InMemoryJobRepository::new(Arc::new(clock.clone()), Arc::new(generator.clone()));
    let launcher = JobLauncher::new(&repository, &clock, &generator);
    let (_source, stop) = StopSource::new();
    launcher
        .launch_chunk(job, &JobParameters::new(), &stop)
        .await
        .expect("chunk launch must complete")
        .chunk()
        .expect("the chunk body ran")
        .clone()
}

#[tokio::test]
async fn accepted_skips_are_committed_as_one_delta() {
    let transactions = Arc::new(Transactions::new(Trace::default()));
    let accepted = transactions.accepted();
    let mut job = skipping_job(Arc::clone(&transactions), 4);

    let report = launch(&mut job).await;

    assert_eq!(report.outcome(), ChunkExecutionOutcome::Completed);
    assert_eq!(report.skip_counts().process(), 1);
    let committed = accepted.lock().expect("accepted lock poisoned").clone();
    // Exactly one commit carried the skip, and it carried it once.
    let skipping: Vec<_> = committed
        .iter()
        .filter(|progress| *progress != &ChunkFaultProgress::NONE)
        .collect();
    assert_eq!(skipping.len(), 1);
    assert_eq!(skipping[0].skips().process(), 1);
    assert_eq!(skipping[0].skips().read(), 0);
    assert_eq!(skipping[0].skips().write(), 0);
    assert_eq!(skipping[0].no_rollbacks(), 0);
}

#[tokio::test]
async fn inherited_skip_totals_exhaust_the_shared_limit() {
    let inherited = InheritedStepProgress::new(
        7,
        [4; 32],
        FaultProgress::new(RetryCounts::ZERO, SkipCounts::new(1, 0, 0), 3, 0),
    );
    let transactions = Arc::new(Transactions::new(Trace::default()).inheriting(inherited));
    let mut job = skipping_job(Arc::clone(&transactions), 1);

    let report = launch(&mut job).await;

    // The inherited read skip already spent the shared limit of one, so the
    // next skippable failure fails the step instead of skipping again.
    assert_eq!(
        report.outcome(),
        ChunkExecutionOutcome::Failed(ChunkFailure::Processor)
    );
    assert_eq!(report.skip_counts().read(), 1);
    assert_eq!(report.skip_counts().process(), 0);
    assert_eq!(report.no_rollback_count(), 0);
}

#[tokio::test]
async fn unreadable_durable_progress_fails_before_component_work() {
    let trace = Trace::default();
    let transactions = Arc::new(Transactions::new(trace.clone()).unreadable_progress());
    let mut job = skipping_job(Arc::clone(&transactions), 4);

    let report = launch(&mut job).await;

    assert_eq!(
        report.outcome(),
        ChunkExecutionOutcome::Failed(ChunkFailure::FaultState)
    );
    assert_eq!(report.committed_chunks().get(), 0);
    assert!(
        transactions
            .accepted()
            .lock()
            .expect("lock poisoned")
            .is_empty(),
        "no chunk may commit after unusable durable state"
    );
}

#[tokio::test]
async fn fault_events_are_non_authoritative_and_bounded() {
    let trace = Trace::default();
    let (writer, _batches) = Writer::new(trace.clone());
    let writer = writer.failing(1, WriterError::with_category(FailureCategory::Timeout));
    let step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        Processor::new(trace.clone()),
        writer,
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Write,
                FailureCategory::Timeout,
                FaultAction::retry(),
            )],
            1,
            0,
            BackoffPolicy::fixed(Duration::from_millis(25)).expect("static backoff is valid"),
        ),
        Arc::new(RecordingSleeper::new()),
        ChunkDeliveryMode::AtLeastOnce,
    ));
    let mut job = ChunkJob::new(
        JobName::new("fault_job").expect("static job name is valid"),
        step,
        DefinitionRevision::new("test-v1").expect("static definition revision is valid"),
        &chunk_revisions(ChunkDeliveryMode::AtLeastOnce),
    )
    .expect("static chunk definition is valid");

    let clock = ManualClock::new(UNIX_EPOCH + Duration::from_secs(100));
    let generator = DeterministicIds::new(NonZeroU64::MIN);
    let repository =
        InMemoryJobRepository::new(Arc::new(clock.clone()), Arc::new(generator.clone()));
    let events = EventRecorder::default();
    let launcher = JobLauncher::new(&repository, &clock, &generator).with_event_sink(&events);
    let (_source, stop) = StopSource::new();

    let report = launcher
        .launch_chunk(&mut job, &JobParameters::new(), &stop)
        .await
        .expect("chunk launch must complete");

    assert_eq!(
        report.chunk().expect("the chunk body ran").outcome(),
        ChunkExecutionOutcome::Completed
    );

    let recorded = events.0.lock().expect("event lock poisoned").clone();
    let fault_events: Vec<LifecycleEventKind> = recorded
        .iter()
        .map(|(kind, _)| *kind)
        .filter(|kind| {
            matches!(
                kind,
                LifecycleEventKind::RetryReserved
                    | LifecycleEventKind::RetryBackoffStarted
                    | LifecycleEventKind::RetryBackoffCancelled
                    | LifecycleEventKind::RetryExhausted
                    | LifecycleEventKind::ItemSkipped
                    | LifecycleEventKind::FaultRollbackCommitted
                    | LifecycleEventKind::FaultNoRollbackCommitted
            )
        })
        .collect();
    assert_eq!(
        fault_events,
        [
            LifecycleEventKind::RetryReserved,
            LifecycleEventKind::FaultRollbackCommitted,
            LifecycleEventKind::RetryBackoffStarted,
        ]
    );

    let reserved = recorded
        .iter()
        .find(|(kind, _)| *kind == LifecycleEventKind::RetryReserved)
        .expect("the reservation was observed");
    let keys: Vec<&str> = reserved.1.iter().map(|(key, _)| key.as_str()).collect();
    assert!(keys.contains(&"fault.phase"));
    assert!(keys.contains(&"retry.ordinal"));
    assert!(keys.contains(&"failure.category"));
    // Digests, item values, and error text are never event fields.
    assert!(
        !keys
            .iter()
            .any(|key| key.contains("item") || key.contains("digest"))
    );

    let rendered = recorded
        .iter()
        .flat_map(|(_, fields)| fields.iter().map(|(key, value)| format!("{key}={value}")))
        .collect::<Vec<_>>()
        .join(" ");
    assert_sentinel_absent([("lifecycle events", rendered.as_str())]);
    assert!(!rendered.contains("item reader failed"));
}

struct StopAtRetryBoundary {
    trace: Trace,
    source: StopSource,
    before: bool,
    fail: bool,
}

impl oxide_batch::RetryListener for StopAtRetryBoundary {
    fn before_retry<'a>(
        &'a self,
        _fault: FaultDescriptor,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.trace.record("before_retry");
        if self.before {
            self.source.request_stop();
        }
        Box::pin(async move {
            if self.before && self.fail {
                Err(ListenerError::new())
            } else {
                Ok(())
            }
        })
    }

    fn after_retry<'a>(
        &'a self,
        _fault: FaultDescriptor,
        outcome: RetryOutcome,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.trace.record(format!("after_retry:{outcome:?}"));
        if !self.before {
            self.source.request_stop();
        }
        Box::pin(async move {
            if !self.before && self.fail {
                Err(ListenerError::new())
            } else {
                Ok(())
            }
        })
    }
}

#[test]
fn replay_retry_boundary_rollback_unknown() {
    let trace = Trace::default();
    let listeners = ItemListenerSet::<i32, i32>::new()
        .with_retry_listener(Arc::new(RetryTracer {
            trace: trace.clone(),
        }))
        .expect("registration is bounded");
    let sleeper = Arc::new(RecordingSleeper::new());
    let (writer, _batches) = Writer::new(trace.clone());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        ReplaySwitchProcessor {
            calls: AtomicUsize::new(0),
            trace: trace.clone(),
        },
        writer.failing(1, WriterError::with_category(FailureCategory::Timeout)),
        Arc::new(
            Transactions::new(trace.clone())
                .failing_replay_rollback(ChunkTransactionError::CommitOutcomeUnknown),
        ),
        Arc::new(Completion),
    )
    .with_item_listeners(listeners)
    .with_fault_runtime(runtime(
        policy(
            [
                rule(
                    FaultPhase::Write,
                    FailureCategory::Timeout,
                    FaultAction::retry(),
                ),
                rule(
                    FaultPhase::Process,
                    FailureCategory::Timeout,
                    FaultAction::retry(),
                ),
            ],
            2,
            4,
            BackoffPolicy::none(),
        ),
        Arc::clone(&sleeper),
        ChunkDeliveryMode::AtLeastOnce,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(report.outcome(), ChunkExecutionOutcome::Unknown);
    assert_eq!(trace.count("writer"), 1);
    assert_eq!(trace.count("processor:1"), 2);
    assert_eq!(trace.count("rollback"), 2);
    assert_eq!(trace.count("commit"), 0);
    assert_eq!(report.retry_counts().write(), 1);
    assert_eq!(report.retry_counts().process(), 0);
    assert_eq!(trace.count("before_retry"), 1);
    assert_eq!(trace.count("after_retry:Cancelled"), 1);
    assert_eq!(trace.count("retry_exhausted"), 0);
    assert_redacted(&report);
}
#[test]
fn replay_retry_boundary_terminal_rollback_unknown() {
    let trace = Trace::default();
    let listeners = ItemListenerSet::<i32, i32>::new()
        .with_retry_listener(Arc::new(RetryTracer {
            trace: trace.clone(),
        }))
        .expect("registration is bounded");
    let sleeper = Arc::new(RecordingSleeper::new());
    let (writer, _batches) = Writer::new(trace.clone());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        ReplaySwitchProcessor {
            calls: AtomicUsize::new(0),
            trace: trace.clone(),
        },
        writer.failing(1, WriterError::with_category(FailureCategory::Timeout)),
        Arc::new(
            Transactions::new(trace.clone())
                .failing_replay_rollback(ChunkTransactionError::CommitOutcomeUnknown),
        ),
        Arc::new(Completion),
    )
    .with_item_listeners(listeners)
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Write,
                FailureCategory::Timeout,
                FaultAction::retry(),
            )],
            2,
            4,
            BackoffPolicy::none(),
        ),
        Arc::clone(&sleeper),
        ChunkDeliveryMode::AtLeastOnce,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(report.outcome(), ChunkExecutionOutcome::Unknown);
    assert_eq!(trace.count("writer"), 1);
    assert_eq!(trace.count("processor:1"), 2);
    assert_eq!(trace.count("rollback"), 2);
    assert_eq!(trace.count("commit"), 0);
    assert_eq!(report.retry_counts().write(), 1);
    assert_eq!(report.retry_counts().process(), 0);
    assert_eq!(trace.count("before_retry"), 1);
    assert_eq!(trace.count("after_retry:Cancelled"), 1);
    assert_eq!(trace.count("retry_exhausted"), 0);
    assert_redacted(&report);
}
#[test]
fn replay_retry_boundary_callback_stop() {
    exercise_retry_boundary_callback_stop(false, false);
}

#[test]
fn replay_retry_boundary_callback_stop_with_error() {
    exercise_retry_boundary_callback_stop(false, true);
}

#[test]
fn before_retry_callback_stop() {
    exercise_retry_boundary_callback_stop(true, false);
}

#[test]
fn before_retry_callback_stop_with_error() {
    exercise_retry_boundary_callback_stop(true, true);
}

fn exercise_retry_boundary_callback_stop(before: bool, fail: bool) {
    let trace = Trace::default();
    let (source, stop) = StopSource::new();
    let listeners = ItemListenerSet::<i32, i32>::new()
        .with_retry_listener(Arc::new(StopAtRetryBoundary {
            trace: trace.clone(),
            source,
            before,
            fail,
        }))
        .expect("registration is bounded");
    let sleeper = Arc::new(RecordingSleeper::new());
    let (writer, _batches) = Writer::new(trace.clone());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        ReplaySwitchProcessor {
            calls: AtomicUsize::new(0),
            trace: trace.clone(),
        },
        writer.failing(1, WriterError::with_category(FailureCategory::Timeout)),
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_item_listeners(listeners)
    .with_fault_runtime(runtime(
        policy(
            [
                rule(
                    FaultPhase::Write,
                    FailureCategory::Timeout,
                    FaultAction::retry(),
                ),
                rule(
                    FaultPhase::Process,
                    FailureCategory::Timeout,
                    FaultAction::retry(),
                ),
            ],
            2,
            4,
            BackoffPolicy::none(),
        ),
        Arc::clone(&sleeper),
        ChunkDeliveryMode::AtLeastOnce,
    ))
    .with_chunk_listener(Arc::new(ChunkTracer {
        trace: trace.clone(),
    }));

    let report = block_on(step.execute(&correlation(), &stop));

    if fail {
        assert_eq!(
            report.outcome(),
            ChunkExecutionOutcome::Failed(ChunkFailure::ItemListener)
        );
        assert_eq!(
            report.original_outcome(),
            Some(ChunkExecutionOutcome::Stopped)
        );
        assert_eq!(report.item_listener_failures().len(), 1);
    } else {
        assert_eq!(report.outcome(), ChunkExecutionOutcome::Stopped);
        assert_eq!(report.item_listener_failures(), []);
    }
    assert_eq!(trace.count("chunk:after:Stopped"), 1);
    assert_eq!(trace.count("writer"), 1);
    assert_eq!(trace.count("processor:1"), if before { 1 } else { 2 });
    assert_eq!(report.retry_counts().write(), 1);
    assert_eq!(report.retry_counts().process(), 0);
    assert_eq!(trace.count("before_retry"), 1);
    assert_eq!(
        trace.count("after_retry:Cancelled"),
        usize::from(!before || !fail)
    );
    assert_eq!(sleeper.recorded().len(), usize::from(!before));
    assert_redacted(&report);
}
#[test]
fn replay_retry_boundary_known_rollback_failure() {
    let trace = Trace::default();
    let listeners = ItemListenerSet::<i32, i32>::new()
        .with_retry_listener(Arc::new(RetryTracer {
            trace: trace.clone(),
        }))
        .expect("registration is bounded");
    let sleeper = Arc::new(RecordingSleeper::new());
    let (writer, _batches) = Writer::new(trace.clone());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        ReplaySwitchProcessor {
            calls: AtomicUsize::new(0),
            trace: trace.clone(),
        },
        writer.failing(1, WriterError::with_category(FailureCategory::Timeout)),
        Arc::new(
            Transactions::new(trace.clone())
                .failing_replay_rollback(ChunkTransactionError::NotCommitted),
        ),
        Arc::new(Completion),
    )
    .with_item_listeners(listeners)
    .with_fault_runtime(runtime(
        policy(
            [
                rule(
                    FaultPhase::Write,
                    FailureCategory::Timeout,
                    FaultAction::retry(),
                ),
                rule(
                    FaultPhase::Process,
                    FailureCategory::Timeout,
                    FaultAction::retry(),
                ),
            ],
            2,
            4,
            BackoffPolicy::none(),
        ),
        Arc::clone(&sleeper),
        ChunkDeliveryMode::AtLeastOnce,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(
        report.outcome(),
        ChunkExecutionOutcome::Failed(ChunkFailure::TransactionRollback)
    );
    assert_eq!(trace.count("writer"), 1);
    assert_eq!(trace.count("processor:1"), 2);
    assert_eq!(report.retry_counts().process(), 0);
    assert_eq!(trace.count("before_retry"), 1);
    assert_redacted(&report);
}

struct StopOnReplayProcessor {
    inner: ReplaySwitchProcessor,
    source: StopSource,
}

impl ItemProcessor<i32, i32> for StopOnReplayProcessor {
    async fn process(
        &self,
        item: &i32,
        context: ProcessContext<'_>,
    ) -> Result<ProcessOutcome<i32>, ProcessorError> {
        let result = self.inner.process(item, context).await;
        if result.is_err() {
            self.source.request_stop();
        }
        result
    }
}

#[test]
fn rollback_unknown_retry_cleanup_observes_live_shutdown() {
    let trace = Trace::default();
    let (source, stop) = StopSource::new();
    let listeners = ItemListenerSet::<i32, i32>::new()
        .with_retry_listener(Arc::new(CancelledRetryListener {
            trace: trace.clone(),
            fail: true,
        }))
        .expect("registration is bounded");
    let (writer, _batches) = Writer::new(trace.clone());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        StopOnReplayProcessor {
            inner: ReplaySwitchProcessor {
                calls: AtomicUsize::new(0),
                trace: trace.clone(),
            },
            source,
        },
        writer.failing(1, WriterError::with_category(FailureCategory::Timeout)),
        Arc::new(
            Transactions::new(trace.clone())
                .failing_replay_rollback(ChunkTransactionError::CommitOutcomeUnknown),
        ),
        Arc::new(Completion),
    )
    .with_item_listeners(listeners)
    .with_fault_runtime(runtime(
        policy(
            [
                rule(
                    FaultPhase::Write,
                    FailureCategory::Timeout,
                    FaultAction::retry(),
                ),
                rule(
                    FaultPhase::Process,
                    FailureCategory::Timeout,
                    FaultAction::retry(),
                ),
            ],
            2,
            4,
            BackoffPolicy::none(),
        ),
        Arc::new(RecordingSleeper::new()),
        ChunkDeliveryMode::AtLeastOnce,
    ));
    let report = block_on(step.execute(&correlation(), &stop));
    assert_eq!(report.outcome(), ChunkExecutionOutcome::Unknown);
    assert_eq!(trace.count("writer"), 1);
    assert_eq!(trace.count("rollback"), 2);
    assert_eq!(trace.count("after_retry:Cancelled"), 1);
    assert_eq!(trace.count("retry:live-stop"), 1);
    assert_eq!(report.item_listener_failures().len(), 1);
}

struct AmbiguousRetryReservation {
    inner: InMemoryFaultState,
    committed: bool,
}

impl FaultStateStore for AmbiguousRetryReservation {
    fn reserved_ordinal(
        &self,
        key: oxide_batch::RetryKey,
    ) -> BoxFuture<'_, Result<Option<RetryOrdinal>, oxide_batch::FaultStateError>> {
        self.inner.reserved_ordinal(key)
    }

    fn reserve(
        &self,
        reservation: RetryReservation,
    ) -> BoxFuture<'_, Result<(), oxide_batch::FaultStateError>> {
        Box::pin(async move {
            if self.committed {
                self.inner.reserve(reservation).await?;
            }
            Err(oxide_batch::FaultStateError::ReservationCommitUnknown)
        })
    }

    fn resolve(
        &self,
        key: oxide_batch::RetryKey,
    ) -> BoxFuture<'_, Result<(), oxide_batch::FaultStateError>> {
        self.inner.resolve(key)
    }

    fn clear_resolved(&self) -> BoxFuture<'_, Result<(), oxide_batch::FaultStateError>> {
        self.inner.clear_resolved()
    }

    fn unresolved(&self) -> BoxFuture<'_, Result<u32, oxide_batch::FaultStateError>> {
        self.inner.unresolved()
    }
}

#[tokio::test]
async fn ambiguous_retry_reservation_fences_job_without_guessing_rollback_accounting() {
    use oxide_batch::{BatchStatus, LaunchError, RepositoryError};

    for committed in [false, true] {
        let trace = Trace::default();
        let (writer, _) = Writer::new(trace.clone());
        let sleeper = Arc::new(RecordingSleeper::new());
        let fault_policy = policy(
            [rule(
                FaultPhase::Write,
                FailureCategory::Timeout,
                FaultAction::retry(),
            )],
            1,
            0,
            BackoffPolicy::none(),
        );
        let state = Arc::new(AmbiguousRetryReservation {
            inner: InMemoryFaultState::new(fault_policy.retry_state_limit()),
            committed,
        });
        let step = ChunkStep::new(
            step_name(),
            chunk_size(1),
            Reader::new([1], trace.clone()),
            Processor::new(trace.clone()),
            writer.failing(1, WriterError::with_category(FailureCategory::Timeout)),
            Arc::new(Transactions::new(trace.clone())),
            Arc::new(Completion),
        )
        .with_fault_runtime(
            FaultRuntime::new(
                fault_policy,
                sleeper.clone(),
                state.clone(),
                ChunkDeliveryMode::AtLeastOnce,
            )
            .expect("static runtime is valid"),
        );
        let mut job = ChunkJob::new(
            JobName::new("ambiguous_retry_reservation").expect("static job name"),
            step,
            DefinitionRevision::new("test-v1").expect("static revision"),
            &chunk_revisions(ChunkDeliveryMode::AtLeastOnce),
        )
        .expect("static chunk definition");
        let clock = ManualClock::new(UNIX_EPOCH + Duration::from_secs(100));
        let ids = DeterministicIds::new(NonZeroU64::MIN);
        let repository = InMemoryJobRepository::new(Arc::new(clock.clone()), Arc::new(ids.clone()));
        let launcher = JobLauncher::new(&repository, &clock, &ids);
        let (_, stop) = StopSource::new();
        let parameters = JobParameters::new();
        let report = launcher
            .launch_chunk(&mut job, &parameters, &stop)
            .await
            .expect("unambiguous UNKNOWN publication");
        let chunk = report.chunk().expect("chunk report");
        assert_eq!(chunk.outcome(), ChunkExecutionOutcome::Unknown);
        assert_eq!(chunk.rollback_count(), 1);
        assert_eq!(chunk.retry_counts().write(), 0);
        assert_eq!(
            report.launch().step_execution().metadata().status(),
            BatchStatus::Unknown
        );
        assert_eq!(
            report.launch().job_execution().metadata().status(),
            BatchStatus::Unknown
        );
        // The fake store does not write the repository counter; a terminal
        // write would guess whether the reservation already charged it.
        assert_eq!(
            report
                .launch()
                .step_execution()
                .metadata()
                .counts()
                .rolled_back(),
            0
        );
        assert_eq!(
            state.unresolved().await.expect("retained keys"),
            u32::from(committed)
        );
        assert_eq!(sleeper.recorded(), [] as [std::time::Duration; 0]);
        assert!(matches!(
            launcher.launch_chunk(&mut job, &parameters, &stop).await,
            Err(LaunchError::Repository(
                RepositoryError::ExecutionAlreadyActive {
                    status: BatchStatus::Unknown,
                    ..
                }
            ))
        ));
        assert_eq!(trace.count("writer"), 1);
        assert_eq!(trace.count("rollback"), 1);
        assert_eq!(trace.count("commit"), 0);
    }
}

struct FilterAfterFirstCall {
    calls: AtomicUsize,
    trace: Trace,
}

impl ItemProcessor<i32, i32> for FilterAfterFirstCall {
    async fn process(
        &self,
        item: &i32,
        _context: ProcessContext<'_>,
    ) -> Result<ProcessOutcome<i32>, ProcessorError> {
        std::future::ready(()).await;
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        self.trace.record(format!("processor:{item}"));
        if call == 0 {
            Ok(ProcessOutcome::Item(item * 10))
        } else {
            Ok(ProcessOutcome::Filtered)
        }
    }
}

struct ScriptedRetryCleanupListener {
    trace: Trace,
    fail_after_retry: bool,
    outcomes: Arc<Mutex<Vec<RetryOutcome>>>,
}

impl oxide_batch::RetryListener for ScriptedRetryCleanupListener {
    fn before_retry<'a>(
        &'a self,
        _fault: FaultDescriptor,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.trace.record("before_retry");
        Box::pin(async { Ok(()) })
    }

    fn after_retry<'a>(
        &'a self,
        _fault: FaultDescriptor,
        outcome: RetryOutcome,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.trace.record("after_retry");
        self.outcomes
            .lock()
            .expect("retry outcomes lock poisoned")
            .push(outcome);
        let fail = self.fail_after_retry;
        Box::pin(async move {
            if fail {
                Err(ListenerError::new())
            } else {
                Ok(())
            }
        })
    }
}

#[tokio::test]
async fn unused_writer_retry_closes_before_chunk_commit_and_blocks_commit_on_error() {
    for (fail_after_retry, replay_rollback_error) in [
        (true, None),
        (true, Some(ChunkTransactionError::CommitOutcomeUnknown)),
        (false, None),
    ] {
        let trace = Trace::default();
        let (writer, batches) = Writer::new(trace.clone());
        let outcomes = Arc::new(Mutex::new(Vec::new()));
        let fault_policy = policy(
            [rule(
                FaultPhase::Write,
                FailureCategory::Timeout,
                FaultAction::retry(),
            )],
            1,
            0,
            BackoffPolicy::none(),
        );
        let state = Arc::new(InMemoryFaultState::new(fault_policy.retry_state_limit()));
        let mut transactions = Transactions::new(trace.clone());
        if let Some(error) = replay_rollback_error {
            transactions = transactions.failing_replay_rollback(error);
        }
        let listeners = ItemListenerSet::new()
            .with_retry_listener(Arc::new(ScriptedRetryCleanupListener {
                trace: trace.clone(),
                fail_after_retry,
                outcomes: Arc::clone(&outcomes),
            }))
            .expect("static retry listener");
        let mut step = ChunkStep::new(
            step_name(),
            chunk_size(1),
            Reader::new([1], trace.clone()),
            FilterAfterFirstCall {
                calls: AtomicUsize::new(0),
                trace: trace.clone(),
            },
            writer.failing(1, WriterError::with_category(FailureCategory::Timeout)),
            Arc::new(transactions),
            Arc::new(Completion),
        )
        .with_item_listeners(listeners)
        .with_fault_runtime(
            FaultRuntime::new(
                fault_policy,
                Arc::new(RecordingSleeper::new()),
                state,
                ChunkDeliveryMode::AtLeastOnce,
            )
            .expect("static runtime is valid"),
        );
        let (_, stop) = StopSource::new();
        let report = step.execute(&correlation(), &stop).await;

        assert_eq!(
            *outcomes.lock().expect("retry outcomes lock poisoned"),
            vec![RetryOutcome::Cancelled]
        );
        assert_eq!(trace.count("writer"), 1);
        assert!(batches.lock().expect("batch lock poisoned").is_empty());

        if !fail_after_retry {
            assert_eq!(report.outcome(), ChunkExecutionOutcome::Completed);
            assert_eq!(report.committed_chunks().get(), 1);
            assert_eq!(trace.count("commit"), 1);
            assert!(
                trace.position("after_retry").expect("after_retry recorded")
                    < trace.position("commit").expect("commit recorded"),
                "unused retry must close before commit"
            );
        } else if replay_rollback_error.is_some() {
            assert_eq!(report.outcome(), ChunkExecutionOutcome::Unknown);
            assert_eq!(report.committed_chunks().get(), 0);
            assert_eq!(trace.count("commit"), 0);
        } else {
            assert_eq!(
                report.outcome(),
                ChunkExecutionOutcome::Failed(ChunkFailure::ItemListener)
            );
            assert_eq!(report.committed_chunks().get(), 0);
            assert_eq!(report.rollback_count(), 2);
            assert_eq!(trace.count("commit"), 0);
            assert_eq!(trace.count("rollback"), 2);
        }
    }
}

struct FailSecondBeforeProcess(AtomicUsize);

impl ProcessListener<i32, i32> for FailSecondBeforeProcess {
    fn before_process<'a>(
        &'a self,
        _item: &'a i32,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        let call = self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if call == 1 {
                Err(ListenerError::new())
            } else {
                Ok(())
            }
        })
    }
}

struct SuspendAfterRetry {
    entered: Arc<tokio::sync::Notify>,
}

impl oxide_batch::RetryListener for SuspendAfterRetry {
    fn after_retry<'a>(
        &'a self,
        _fault: FaultDescriptor,
        _outcome: RetryOutcome,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        let entered = Arc::clone(&self.entered);
        Box::pin(async move {
            entered.notify_one();
            std::future::pending::<()>().await;
            Ok(())
        })
    }
}

struct RecordingLifecycleEvents(Arc<Mutex<Vec<LifecycleEventKind>>>);

impl LifecycleEventSink for RecordingLifecycleEvents {
    fn emit(&self, event: &LifecycleEvent) {
        self.0
            .lock()
            .expect("lifecycle events lock poisoned")
            .push(event.kind());
    }
}

#[tokio::test(flavor = "current_thread")]
async fn dropped_future_during_retry_cleanup_still_publishes_confirmed_rollback() {
    let trace = Trace::default();
    let (writer, _) = Writer::new(trace.clone());
    let fault_policy = policy(
        [rule(
            FaultPhase::Write,
            FailureCategory::Timeout,
            FaultAction::retry(),
        )],
        1,
        0,
        BackoffPolicy::none(),
    );
    let state = Arc::new(InMemoryFaultState::new(fault_policy.retry_state_limit()));
    let entered = Arc::new(tokio::sync::Notify::new());
    let listeners = ItemListenerSet::new()
        .with_process_listener(Arc::new(FailSecondBeforeProcess(AtomicUsize::new(0))))
        .expect("static process listener")
        .with_retry_listener(Arc::new(SuspendAfterRetry {
            entered: Arc::clone(&entered),
        }))
        .expect("static retry listener");
    let events = Arc::new(Mutex::new(Vec::new()));
    let sink = RecordingLifecycleEvents(Arc::clone(&events));
    let step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        Reader::new([1], trace.clone()),
        Processor::new(trace.clone()),
        writer.failing(1, WriterError::with_category(FailureCategory::Timeout)),
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_item_listeners(listeners)
    .with_fault_runtime(
        FaultRuntime::new(
            fault_policy,
            Arc::new(RecordingSleeper::new()),
            state,
            ChunkDeliveryMode::AtLeastOnce,
        )
        .expect("static runtime is valid"),
    );
    let mut job = ChunkJob::new(
        JobName::new("dropped_retry_cleanup_rollback_event").expect("static job name"),
        step,
        DefinitionRevision::new("test-v1").expect("static revision"),
        &chunk_revisions(ChunkDeliveryMode::AtLeastOnce),
    )
    .expect("static chunk definition");
    let clock = ManualClock::new(UNIX_EPOCH + Duration::from_secs(100));
    let ids = DeterministicIds::new(NonZeroU64::MIN);
    let repository = InMemoryJobRepository::new(Arc::new(clock.clone()), Arc::new(ids.clone()));
    let launcher = JobLauncher::new(&repository, &clock, &ids).with_event_sink(&sink);
    let (_, stop) = StopSource::new();
    let parameters = JobParameters::new();
    {
        let future = launcher.launch_chunk(&mut job, &parameters, &stop);
        tokio::pin!(future);

        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                biased;
                () = entered.notified() => {}
                _ = &mut future => panic!("retry cleanup should remain suspended"),
            }
        })
        .await
        .expect("retry cleanup should be reached within bounded wait");
    }

    let rollback_events = events
        .lock()
        .expect("lifecycle events lock poisoned")
        .iter()
        .filter(|kind| **kind == LifecycleEventKind::ChunkRolledBack)
        .count();
    assert_eq!(trace.count("rollback"), 2);
    assert_eq!(
        rollback_events, 2,
        "confirmed physical rollback must be emitted before awaiting retry cleanup"
    );
}

struct StopOnAfterRetryListener {
    source: StopSource,
    trace: Trace,
    outcomes: Arc<Mutex<Vec<RetryOutcome>>>,
}

impl oxide_batch::RetryListener for StopOnAfterRetryListener {
    fn after_retry<'a>(
        &'a self,
        _fault: FaultDescriptor,
        outcome: RetryOutcome,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.trace.record("after_retry");
        self.outcomes
            .lock()
            .expect("retry outcomes lock poisoned")
            .push(outcome);
        self.source.request_stop();
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test(flavor = "current_thread")]
async fn pre_commit_retry_cleanup_stop_honors_rollback_chunk_and_preserves_finish_chunk() {
    use oxide_batch::InFlightPolicy;

    for (in_flight_policy, replay_rollback_error) in [
        (InFlightPolicy::RollbackChunk, None),
        (
            InFlightPolicy::RollbackChunk,
            Some(ChunkTransactionError::CommitOutcomeUnknown),
        ),
        (InFlightPolicy::FinishChunk, None),
    ] {
        let trace = Trace::default();
        let (writer, batches) = Writer::new(trace.clone());
        let outcomes = Arc::new(Mutex::new(Vec::new()));
        let fault_policy = policy(
            [rule(
                FaultPhase::Write,
                FailureCategory::Timeout,
                FaultAction::retry(),
            )],
            1,
            0,
            BackoffPolicy::none(),
        );
        let state = Arc::new(InMemoryFaultState::new(fault_policy.retry_state_limit()));
        let mut transactions = Transactions::new(trace.clone());
        if let Some(error) = replay_rollback_error {
            transactions = transactions.failing_replay_rollback(error);
        }
        let (stop_source, stop) = StopSource::new();
        let listeners = ItemListenerSet::new()
            .with_retry_listener(Arc::new(StopOnAfterRetryListener {
                source: stop_source,
                trace: trace.clone(),
                outcomes: Arc::clone(&outcomes),
            }))
            .expect("static retry listener");
        let step = ChunkStep::new(
            step_name(),
            chunk_size(1),
            Reader::new([1], trace.clone()),
            FilterAfterFirstCall {
                calls: AtomicUsize::new(0),
                trace: trace.clone(),
            },
            writer.failing(1, WriterError::with_category(FailureCategory::Timeout)),
            Arc::new(transactions),
            Arc::new(Completion),
        )
        .with_item_listeners(listeners)
        .with_fault_runtime(
            FaultRuntime::new(
                fault_policy,
                Arc::new(RecordingSleeper::new()),
                state,
                ChunkDeliveryMode::AtLeastOnce,
            )
            .expect("static runtime is valid"),
        );
        let revisions = ChunkComponentRevisions::new(
            ComponentRevision::new("reader-v1").expect("static reader revision is valid"),
            ComponentRevision::new("processor-v1").expect("static processor revision is valid"),
            ComponentRevision::new("writer-v1").expect("static writer revision is valid"),
            ComponentRevision::new("checkpoint-v1").expect("static checkpoint revision is valid"),
            ChunkRestartContract::new(
                StateSchemaId::new("test.chunk.checkpoint").expect("static schema is valid"),
                StateSchemaVersion::new(1).expect("static schema version is valid"),
                StateSchemaId::new("test.chunk.context").expect("static schema is valid"),
                StateSchemaVersion::new(1).expect("static schema version is valid"),
                ChunkDeliveryMode::AtLeastOnce,
            )
            .with_in_flight_policy(in_flight_policy),
        );
        let mut job = ChunkJob::new(
            JobName::new("pre_commit_retry_stop_policy").expect("static job name"),
            step,
            DefinitionRevision::new("test-v1").expect("static revision"),
            &revisions,
        )
        .expect("static chunk definition");
        let clock = ManualClock::new(UNIX_EPOCH + Duration::from_secs(100));
        let ids = DeterministicIds::new(NonZeroU64::MIN);
        let repository = InMemoryJobRepository::new(Arc::new(clock.clone()), Arc::new(ids.clone()));
        let launcher = JobLauncher::new(&repository, &clock, &ids);
        let parameters = JobParameters::new();
        let report = launcher
            .launch_chunk(&mut job, &parameters, &stop)
            .await
            .expect("chunk launch completes cleanly");
        let chunk_report = report.chunk().expect("chunk step ran");

        assert_eq!(
            *outcomes.lock().expect("retry outcomes lock poisoned"),
            vec![RetryOutcome::Cancelled]
        );
        assert!(batches.lock().expect("batch lock poisoned").is_empty());

        match (in_flight_policy, replay_rollback_error) {
            (InFlightPolicy::RollbackChunk, None) => {
                assert_eq!(chunk_report.outcome(), ChunkExecutionOutcome::Stopped);
                assert_eq!(chunk_report.committed_chunks().get(), 0);
                assert_eq!(trace.count("commit"), 0);
                assert_eq!(trace.count("rollback"), 2);
            }
            (InFlightPolicy::RollbackChunk, Some(_)) => {
                assert_eq!(chunk_report.outcome(), ChunkExecutionOutcome::Unknown);
                assert_eq!(chunk_report.committed_chunks().get(), 0);
                assert_eq!(trace.count("commit"), 0);
            }
            (InFlightPolicy::FinishChunk, None) => {
                assert_eq!(chunk_report.outcome(), ChunkExecutionOutcome::Stopped);
                assert_eq!(chunk_report.committed_chunks().get(), 1);
                assert_eq!(trace.count("commit"), 1);
                assert_eq!(trace.count("rollback"), 1);
            }
            _ => unreachable!(),
        }
    }
}

struct FailSecondProcessWithTimeout(AtomicUsize);

impl ItemProcessor<i32, i32> for FailSecondProcessWithTimeout {
    fn process<'a>(
        &'a self,
        item: &'a i32,
        _context: ProcessContext<'a>,
    ) -> impl Future<Output = Result<ProcessOutcome<i32>, ProcessorError>> + Send + 'a {
        let call = self.0.fetch_add(1, Ordering::SeqCst);
        std::future::ready(if call == 1 {
            Err(ProcessorError::with_category(FailureCategory::Timeout))
        } else {
            Ok(ProcessOutcome::Item(*item))
        })
    }
}

#[tokio::test(flavor = "current_thread")]
async fn schedule_retry_publishes_replay_rollback_before_closing_previous_retry() {
    for suspend in [true, false] {
        let trace = Trace::default();
        let (writer, _) = Writer::new(trace.clone());
        let fault_policy = policy(
            [
                rule(
                    FaultPhase::Write,
                    FailureCategory::Timeout,
                    FaultAction::retry(),
                ),
                rule(
                    FaultPhase::Process,
                    FailureCategory::Timeout,
                    FaultAction::retry(),
                ),
            ],
            2,
            0,
            BackoffPolicy::none(),
        );
        let state = Arc::new(InMemoryFaultState::new(fault_policy.retry_state_limit()));
        let entered = Arc::new(tokio::sync::Notify::new());
        let listeners = if suspend {
            ItemListenerSet::new()
                .with_retry_listener(Arc::new(SuspendAfterRetry {
                    entered: Arc::clone(&entered),
                }))
                .expect("static retry listener")
        } else {
            ItemListenerSet::new()
        };
        let events = Arc::new(Mutex::new(Vec::new()));
        let sink = RecordingLifecycleEvents(Arc::clone(&events));
        let step = ChunkStep::new(
            step_name(),
            chunk_size(1),
            Reader::new([1], trace.clone()),
            FailSecondProcessWithTimeout(AtomicUsize::new(0)),
            writer.failing(1, WriterError::with_category(FailureCategory::Timeout)),
            Arc::new(Transactions::new(trace.clone())),
            Arc::new(Completion),
        )
        .with_item_listeners(listeners)
        .with_fault_runtime(
            FaultRuntime::new(
                fault_policy,
                Arc::new(RecordingSleeper::new()),
                state,
                ChunkDeliveryMode::AtLeastOnce,
            )
            .expect("static runtime is valid"),
        );
        let mut job = ChunkJob::new(
            JobName::new("schedule_retry_rollback_before_cleanup").expect("static job name"),
            step,
            DefinitionRevision::new("test-v1").expect("static revision"),
            &chunk_revisions(ChunkDeliveryMode::AtLeastOnce),
        )
        .expect("static chunk definition");
        let clock = ManualClock::new(UNIX_EPOCH + Duration::from_secs(100));
        let ids = DeterministicIds::new(NonZeroU64::MIN);
        let repository = InMemoryJobRepository::new(Arc::new(clock.clone()), Arc::new(ids.clone()));
        let launcher = JobLauncher::new(&repository, &clock, &ids).with_event_sink(&sink);
        let (_, stop) = StopSource::new();
        let parameters = JobParameters::new();

        if suspend {
            let future = launcher.launch_chunk(&mut job, &parameters, &stop);
            tokio::pin!(future);
            tokio::time::timeout(Duration::from_secs(5), async {
                tokio::select! {
                    biased;
                    () = entered.notified() => {}
                    _ = &mut future => panic!("previous retry cleanup should remain suspended"),
                }
            })
            .await
            .expect("previous retry cleanup should be reached within bounded wait");
        } else {
            let report = launcher
                .launch_chunk(&mut job, &parameters, &stop)
                .await
                .expect("replay completes after second retry");
            let chunk_report = report.chunk().expect("chunk step ran");
            assert_eq!(chunk_report.outcome(), ChunkExecutionOutcome::Completed);
            assert_eq!(chunk_report.committed_chunks().get(), 1);
            assert_eq!(chunk_report.rolled_back_chunks().get(), 2);
        }

        let rollback_events = events
            .lock()
            .expect("lifecycle events lock poisoned")
            .iter()
            .filter(|kind| **kind == LifecycleEventKind::ChunkRolledBack)
            .count();
        let expected_rollbacks = if suspend { 2 } else { 3 };
        assert_eq!(trace.count("rollback"), expected_rollbacks);
        assert_eq!(
            rollback_events, expected_rollbacks,
            "confirmed rollback must be emitted before previous retry cleanup and never duplicated"
        );
    }
}

struct StopOnSkipProcessListener {
    source: StopSource,
    calls: Arc<AtomicUsize>,
}

impl SkipListener<i32, i32> for StopOnSkipProcessListener {
    fn on_skip_in_process<'a>(
        &'a self,
        _input: &'a i32,
        _fault: FaultDescriptor,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.source.request_stop();
        Box::pin(async { Ok(()) })
    }
}

struct FailProcessAlways;

impl ItemProcessor<i32, i32> for FailProcessAlways {
    fn process<'a>(
        &'a self,
        _item: &'a i32,
        _context: ProcessContext<'a>,
    ) -> impl Future<Output = Result<ProcessOutcome<i32>, ProcessorError>> + Send + 'a {
        std::future::ready(Err(ProcessorError::with_category(FailureCategory::Timeout)))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn skip_listener_stop_honors_rollback_chunk_and_preserves_finish_chunk() {
    use oxide_batch::InFlightPolicy;

    for (in_flight_policy, rollback_error) in [
        (InFlightPolicy::RollbackChunk, None),
        (
            InFlightPolicy::RollbackChunk,
            Some(ChunkTransactionError::CommitOutcomeUnknown),
        ),
        (InFlightPolicy::FinishChunk, None),
    ] {
        let trace = Trace::default();
        let (writer, batches) = Writer::new(trace.clone());
        let skip_calls = Arc::new(AtomicUsize::new(0));
        let fault_policy = policy(
            [rule(
                FaultPhase::Process,
                FailureCategory::Timeout,
                FaultAction::skip(RollbackDisposition::Rollback),
            )],
            0,
            1,
            BackoffPolicy::none(),
        );
        let state = Arc::new(InMemoryFaultState::new(fault_policy.retry_state_limit()));
        let mut transactions = Transactions::new(trace.clone());
        if let Some(error) = rollback_error {
            transactions = transactions.failing_replay_rollback(error);
        }
        let (stop_source, stop) = StopSource::new();
        let listeners = ItemListenerSet::new()
            .with_skip_listener(Arc::new(StopOnSkipProcessListener {
                source: stop_source,
                calls: Arc::clone(&skip_calls),
            }))
            .expect("static skip listener");
        let step = ChunkStep::new(
            step_name(),
            chunk_size(1),
            Reader::new([1], trace.clone()),
            FailProcessAlways,
            writer,
            Arc::new(transactions),
            Arc::new(Completion),
        )
        .with_item_listeners(listeners)
        .with_fault_runtime(
            FaultRuntime::new(
                fault_policy,
                Arc::new(RecordingSleeper::new()),
                state,
                ChunkDeliveryMode::AtLeastOnce,
            )
            .expect("static runtime is valid"),
        );
        let revisions = ChunkComponentRevisions::new(
            ComponentRevision::new("reader-v1").expect("static reader revision is valid"),
            ComponentRevision::new("processor-v1").expect("static processor revision is valid"),
            ComponentRevision::new("writer-v1").expect("static writer revision is valid"),
            ComponentRevision::new("checkpoint-v1").expect("static checkpoint revision is valid"),
            ChunkRestartContract::new(
                StateSchemaId::new("test.chunk.checkpoint").expect("static schema is valid"),
                StateSchemaVersion::new(1).expect("static schema version is valid"),
                StateSchemaId::new("test.chunk.context").expect("static schema is valid"),
                StateSchemaVersion::new(1).expect("static schema version is valid"),
                ChunkDeliveryMode::AtLeastOnce,
            )
            .with_in_flight_policy(in_flight_policy),
        );
        let mut job = ChunkJob::new(
            JobName::new("skip_listener_stop_policy").expect("static job name"),
            step,
            DefinitionRevision::new("test-v1").expect("static revision"),
            &revisions,
        )
        .expect("static chunk definition");
        let clock = ManualClock::new(UNIX_EPOCH + Duration::from_secs(100));
        let ids = DeterministicIds::new(NonZeroU64::MIN);
        let repository = InMemoryJobRepository::new(Arc::new(clock.clone()), Arc::new(ids.clone()));
        let launcher = JobLauncher::new(&repository, &clock, &ids);
        let parameters = JobParameters::new();
        let report = launcher
            .launch_chunk(&mut job, &parameters, &stop)
            .await
            .expect("chunk launch completes cleanly");
        let chunk_report = report.chunk().expect("chunk step ran");

        assert_eq!(skip_calls.load(Ordering::SeqCst), 1);
        assert!(batches.lock().expect("batch lock poisoned").is_empty());

        match (in_flight_policy, rollback_error) {
            (InFlightPolicy::RollbackChunk, None) => {
                assert_eq!(chunk_report.outcome(), ChunkExecutionOutcome::Stopped);
                assert_eq!(chunk_report.committed_chunks().get(), 0);
                assert_eq!(trace.count("commit"), 0);
                assert_eq!(trace.count("rollback"), 2);
            }
            (InFlightPolicy::RollbackChunk, Some(_)) => {
                assert_eq!(chunk_report.outcome(), ChunkExecutionOutcome::Unknown);
                assert_eq!(chunk_report.committed_chunks().get(), 0);
                assert_eq!(trace.count("commit"), 0);
            }
            (InFlightPolicy::FinishChunk, None) => {
                assert_eq!(chunk_report.outcome(), ChunkExecutionOutcome::Stopped);
                assert_eq!(chunk_report.committed_chunks().get(), 1);
                assert_eq!(trace.count("commit"), 1);
                assert_eq!(trace.count("rollback"), 1);
            }
            _ => unreachable!(),
        }
    }
}

struct FaultInjectingLookupStore {
    inner: InMemoryFaultState,
    fail_on_lookup: Option<usize>,
    error: oxide_batch::FaultStateError,
    lookups: AtomicUsize,
    reserves: AtomicUsize,
}

impl FaultInjectingLookupStore {
    fn new(
        limit: RetryStateLimit,
        fail_on_lookup: Option<usize>,
        error: oxide_batch::FaultStateError,
    ) -> Self {
        Self {
            inner: InMemoryFaultState::new(limit),
            fail_on_lookup,
            error,
            lookups: AtomicUsize::new(0),
            reserves: AtomicUsize::new(0),
        }
    }
}

impl FaultStateStore for FaultInjectingLookupStore {
    fn reserved_ordinal(
        &self,
        key: oxide_batch::RetryKey,
    ) -> BoxFuture<'_, Result<Option<RetryOrdinal>, oxide_batch::FaultStateError>> {
        if self.fail_on_lookup == Some(self.lookups.fetch_add(1, Ordering::SeqCst)) {
            let error = self.error;
            return Box::pin(std::future::ready(Err(error)));
        }
        self.inner.reserved_ordinal(key)
    }

    fn reserve(
        &self,
        reservation: RetryReservation,
    ) -> BoxFuture<'_, Result<(), oxide_batch::FaultStateError>> {
        self.reserves.fetch_add(1, Ordering::SeqCst);
        self.inner.reserve(reservation)
    }

    fn unresolved(&self) -> BoxFuture<'_, Result<u32, oxide_batch::FaultStateError>> {
        self.inner.unresolved()
    }

    fn clear_resolved(&self) -> BoxFuture<'_, Result<(), oxide_batch::FaultStateError>> {
        self.inner.clear_resolved()
    }

    fn resolve(
        &self,
        key: oxide_batch::RetryKey,
    ) -> BoxFuture<'_, Result<(), oxide_batch::FaultStateError>> {
        self.inner.resolve(key)
    }
}

struct LookupTraceListener {
    trace: Trace,
}

impl LookupTraceListener {
    fn record_fault(
        &self,
        event: &str,
        fault: FaultDescriptor,
    ) -> BoxFuture<'_, Result<(), ListenerError>> {
        self.trace
            .record(format!("{event}:{}", fault.retry_ordinal().get()));
        Box::pin(std::future::ready(Ok(())))
    }
}

impl ReadListener<i32> for LookupTraceListener {
    fn on_read_error<'a>(
        &'a self,
        fault: FaultDescriptor,
        _: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.record_fault("on_read_error", fault)
    }
}

impl ProcessListener<i32, i32> for LookupTraceListener {
    fn on_process_error<'a>(
        &'a self,
        _: &'a i32,
        fault: FaultDescriptor,
        _: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.record_fault("on_process_error", fault)
    }
}

impl WriteListener<i32> for LookupTraceListener {
    fn on_write_error<'a>(
        &'a self,
        _: &'a [i32],
        fault: FaultDescriptor,
        _: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.record_fault("on_write_error", fault)
    }
}

impl oxide_batch::RetryListener for LookupTraceListener {
    fn before_retry<'a>(
        &'a self,
        fault: FaultDescriptor,
        _: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.record_fault("before_retry", fault)
    }

    fn after_retry<'a>(
        &'a self,
        fault: FaultDescriptor,
        outcome: RetryOutcome,
        _: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.trace.record(format!(
            "after_retry:{}:{outcome:?}",
            fault.retry_ordinal().get()
        ));
        Box::pin(std::future::ready(Ok(())))
    }

    fn on_retry_exhausted<'a>(
        &'a self,
        fault: FaultDescriptor,
        _: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        self.record_fault("retry_exhausted", fault)
    }
}

struct LookupScenarioResult {
    report: oxide_batch::ChunkExecutionReport,
    trace: Trace,
    sleeper: Arc<RecordingSleeper>,
    store: Arc<FaultInjectingLookupStore>,
}

fn attach_lookup_listeners(
    step: ChunkStep<i32, i32, Reader, Processor, Writer>,
    trace: &Trace,
) -> ChunkStep<i32, i32, Reader, Processor, Writer> {
    let listener = Arc::new(LookupTraceListener {
        trace: trace.clone(),
    });
    let listeners = ItemListenerSet::<i32, i32>::new()
        .with_read_listener(listener.clone())
        .expect("bounded")
        .with_process_listener(listener.clone())
        .expect("bounded")
        .with_write_listener(listener.clone())
        .expect("bounded")
        .with_retry_listener(listener)
        .expect("bounded");
    step.with_item_listeners(listeners)
}

fn run_lookup_error_scenario(
    phase: FaultPhase,
    component_category: FailureCategory,
    component_failures: u32,
    retry_limit: u32,
    fail_on_lookup: Option<usize>,
    lookup_error: oxide_batch::FaultStateError,
    attach_listeners: bool,
) -> LookupScenarioResult {
    let trace = Trace::default();
    let sleeper = Arc::new(RecordingSleeper::new());
    let fault_policy = policy(
        [rule(phase, FailureCategory::Timeout, FaultAction::retry())],
        retry_limit,
        0,
        BackoffPolicy::none(),
    );
    let store = Arc::new(FaultInjectingLookupStore::new(
        fault_policy.retry_state_limit(),
        fail_on_lookup,
        lookup_error,
    ));
    let mut reader = Reader::new([1], trace.clone());
    let mut processor = Processor::new(trace.clone());
    let (mut writer, _) = Writer::new(trace.clone());
    match phase {
        FaultPhase::Read => {
            reader = reader.failing(
                component_failures,
                ReaderError::with_category(component_category),
            );
        }
        FaultPhase::Process => {
            processor = processor.failing(
                1,
                component_failures,
                ProcessorError::with_category(component_category),
            );
        }
        FaultPhase::Write => {
            writer = writer.failing(
                component_failures,
                WriterError::with_category(component_category),
            );
        }
        _ => unreachable!("unexpected phase: {phase:?}"),
    }
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(1),
        reader,
        processor,
        writer,
        Arc::new(Transactions::new(trace.clone())),
        Arc::new(Completion),
    )
    .with_fault_runtime(
        FaultRuntime::new(
            fault_policy,
            sleeper.clone(),
            store.clone(),
            ChunkDeliveryMode::AtLeastOnce,
        )
        .expect("valid"),
    );
    if attach_listeners {
        step = attach_lookup_listeners(step, &trace);
    }
    let report = block_on(step.execute(&correlation(), &StopSource::new().1));
    LookupScenarioResult {
        report,
        trace,
        sleeper,
        store,
    }
}

#[test]
fn retry_lookup_error_fails_closed_without_extra_attempt_or_forged_ordinal() {
    for phase in [FaultPhase::Read, FaultPhase::Process, FaultPhase::Write] {
        let run = run_lookup_error_scenario(
            phase,
            FailureCategory::Timeout,
            1,
            2,
            Some(0),
            oxide_batch::FaultStateError::Unavailable,
            true,
        );
        assert_eq!(
            run.report.outcome(),
            ChunkExecutionOutcome::Failed(ChunkFailure::FaultState),
            "phase {phase:?}"
        );
        assert_eq!(run.report.rollback_count(), 1);
        assert_eq!(run.store.reserves.load(Ordering::SeqCst), 0);
        assert_eq!(run.sleeper.recorded(), [] as [std::time::Duration; 0]);
        assert_eq!(
            run.trace.count("on_read_error:0")
                + run.trace.count("on_process_error:0")
                + run.trace.count("on_write_error:0"),
            0
        );
        assert_eq!(run.trace.count("rollback"), 1);
    }

    let retry_run = run_lookup_error_scenario(
        FaultPhase::Write,
        FailureCategory::Timeout,
        3,
        2,
        Some(1),
        oxide_batch::FaultStateError::Unavailable,
        true,
    );
    assert_eq!(
        retry_run.report.outcome(),
        ChunkExecutionOutcome::Failed(ChunkFailure::FaultState)
    );
    assert_eq!(retry_run.trace.count("writer"), 2);
    assert_eq!(retry_run.store.reserves.load(Ordering::SeqCst), 1);
    assert_eq!(retry_run.report.retry_counts().write(), 1);
    assert_eq!(retry_run.report.rollback_count(), 2);
    assert_eq!(retry_run.trace.count("on_write_error:0"), 1);
    assert_eq!(retry_run.trace.count("before_retry:0"), 1);
    assert_eq!(retry_run.trace.count("after_retry:0:Failed"), 1);
    assert_eq!(
        retry_run.trace.count("retry_exhausted:0") + retry_run.trace.count("retry_exhausted:1"),
        0
    );
    let events = retry_run.trace.entries();
    assert!(
        events
            .iter()
            .rposition(|entry| entry == "rollback")
            .expect("rb")
            < events
                .iter()
                .position(|entry| entry == "after_retry:0:Failed")
                .expect("ar")
    );

    let unknown_run = run_lookup_error_scenario(
        FaultPhase::Write,
        FailureCategory::Timeout,
        1,
        1,
        Some(0),
        oxide_batch::FaultStateError::ReservationCommitUnknown,
        false,
    );
    assert_eq!(unknown_run.report.outcome(), ChunkExecutionOutcome::Unknown);
    assert_eq!(unknown_run.trace.count("writer"), 1);
    assert_eq!(unknown_run.trace.count("rollback"), 0);
}

#[test]
fn retry_lookup_error_never_downgrades_unknown_commit_outcome() {
    for phase in [FaultPhase::Read, FaultPhase::Process, FaultPhase::Write] {
        let run = run_lookup_error_scenario(
            phase,
            FailureCategory::UnknownCommit,
            1,
            1,
            Some(0),
            oxide_batch::FaultStateError::Unavailable,
            false,
        );
        assert_eq!(
            run.report.outcome(),
            ChunkExecutionOutcome::Unknown,
            "phase {phase:?}"
        );
        assert_eq!(run.trace.count("rollback"), 0);
        assert_eq!(run.store.reserves.load(Ordering::SeqCst), 0);
    }
}

// ----------------------------------------- bounded pending read-skip (#757) --

struct ReadSkipOrderRecorder {
    read_errors: Arc<Mutex<Vec<(u64, u64)>>>,
    read_skips: Arc<Mutex<Vec<(u64, u64)>>>,
    trace: Option<Trace>,
}

impl ReadListener<i32> for ReadSkipOrderRecorder {
    fn on_read_error<'a>(
        &'a self,
        fault: FaultDescriptor,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        let entry = (
            fault.summary().failure_id().get(),
            fault.committed_skips().read(),
        );
        self.read_errors
            .lock()
            .expect("read_errors lock poisoned")
            .push(entry);
        if let Some(trace) = &self.trace {
            trace.record(format!("on_read_error:{}:{}", entry.0, entry.1));
        }
        Box::pin(async { Ok(()) })
    }
}

impl SkipListener<i32, i32> for ReadSkipOrderRecorder {
    fn on_skip_in_read<'a>(
        &'a self,
        fault: FaultDescriptor,
        _context: ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        let entry = (
            fault.summary().failure_id().get(),
            fault.committed_skips().read(),
        );
        self.read_skips
            .lock()
            .expect("read_skips lock poisoned")
            .push(entry);
        if let Some(trace) = &self.trace {
            trace.record(format!("on_skip_in_read:{}:{}", entry.0, entry.1));
        }
        Box::pin(async { Ok(()) })
    }
}

#[test]
fn consecutive_read_skips_bound_chunks_and_preserve_callback_order_across_s_and_2s() {
    for disposition in [
        RollbackDisposition::CommitSafeSkip,
        RollbackDisposition::Rollback,
    ] {
        let delivery = if disposition == RollbackDisposition::CommitSafeSkip {
            ChunkDeliveryMode::AtomicSameResource
        } else {
            ChunkDeliveryMode::AtLeastOnce
        };
        for size in [1_u32, 4_u32] {
            for skips in [256_u32, 512_u32] {
                let trace = Trace::default();
                let (writer, batches) = Writer::new(trace.clone());
                let tx_manager = if disposition == RollbackDisposition::CommitSafeSkip {
                    Transactions::new(trace.clone()).enlisted()
                } else {
                    Transactions::new(trace.clone())
                };
                let accepted = tx_manager.accepted();
                let read_errors = Arc::new(Mutex::new(Vec::new()));
                let read_skips = Arc::new(Mutex::new(Vec::new()));
                let recorder = Arc::new(ReadSkipOrderRecorder {
                    read_errors: Arc::clone(&read_errors),
                    read_skips: Arc::clone(&read_skips),
                    trace: (skips == 256 && size == 4).then(|| trace.clone()),
                });
                let listeners = ItemListenerSet::<i32, i32>::new()
                    .with_read_listener(Arc::clone(&recorder) as Arc<dyn ReadListener<i32>>)
                    .expect("listener registration is bounded")
                    .with_skip_listener(recorder)
                    .expect("listener registration is bounded");
                let mut step = ChunkStep::new(
                    step_name(),
                    chunk_size(size),
                    Reader::new([42], trace.clone()).failing(
                        skips,
                        ReaderError::with_category(FailureCategory::UserComponent)
                            .with_checkpoint_advanced(true),
                    ),
                    Processor::new(trace.clone()),
                    writer,
                    Arc::new(tx_manager),
                    Arc::new(Completion),
                )
                .with_item_listeners(listeners)
                .with_fault_runtime(runtime(
                    policy(
                        [rule(
                            FaultPhase::Read,
                            FailureCategory::UserComponent,
                            FaultAction::skip(disposition),
                        )],
                        0,
                        u64::from(skips) * 2,
                        BackoffPolicy::none(),
                    ),
                    Arc::new(RecordingSleeper::new()),
                    delivery,
                ));

                let report = block_on(step.execute(&correlation(), &StopSource::new().1));

                assert_eq!(
                    report.outcome(),
                    ChunkExecutionOutcome::Completed,
                    "disp={disposition:?} size={size} skips={skips}"
                );
                assert_eq!(report.skip_counts().read(), u64::from(skips));
                assert_eq!(
                    report.committed_chunks().get(),
                    u64::from(skips / size) + 1,
                    "each full ChunkSize read-skip batch commits before the final item chunk"
                );
                assert_eq!(
                    report.rolled_back_chunks().get(),
                    if disposition == RollbackDisposition::Rollback {
                        u64::from(skips)
                    } else {
                        0
                    }
                );
                assert_eq!(
                    report.no_rollback_count(),
                    if disposition == RollbackDisposition::CommitSafeSkip {
                        u64::from(skips)
                    } else {
                        0
                    }
                );
                assert_eq!(
                    batches.lock().expect("batch lock poisoned").as_slice(),
                    [vec![420]],
                    "skip-only chunks must never invoke the writer with an empty batch"
                );

                // Every committed chunk's fault delta stays bounded by ChunkSize.
                let committed_faults = accepted.lock().expect("accepted lock poisoned");
                assert_eq!(committed_faults.len(), (skips / size) as usize + 1);
                for delta in &committed_faults[..committed_faults.len() - 1] {
                    assert_eq!(delta.skips().read(), u64::from(size));
                }
                assert_eq!(
                    committed_faults.last().expect("final item chunk").skips(),
                    SkipCounts::ZERO
                );

                // Callback order and descriptor progression remain strictly monotone.
                let expected: Vec<(u64, u64)> =
                    (1..=u64::from(skips)).map(|id| (id, id - 1)).collect();
                assert_eq!(*read_errors.lock().expect("read_errors lock"), expected);
                assert_eq!(*read_skips.lock().expect("read_skips lock"), expected);

                if skips == 256 && size == 4 {
                    let entries = trace.entries();
                    let first_skip_cb = entries
                        .iter()
                        .position(|entry| entry == "on_skip_in_read:1:0")
                        .expect("first skip callback recorded");
                    let fourth_skip_cb = entries
                        .iter()
                        .position(|entry| entry == "on_skip_in_read:4:3")
                        .expect("fourth skip callback recorded");
                    let first_commit = entries
                        .iter()
                        .position(|entry| entry == "commit")
                        .expect("first commit recorded");
                    let fifth_err_cb = entries
                        .iter()
                        .position(|entry| entry == "on_read_error:5:4")
                        .expect("fifth read error recorded");
                    assert!(first_skip_cb < fourth_skip_cb);
                    assert!(fourth_skip_cb < first_commit);
                    assert!(first_commit < fifth_err_cb);
                }
            }
        }
    }
}

#[test]
fn consecutive_read_skips_respect_skip_limit_and_preserve_prior_committed_skip_chunks() {
    for disposition in [
        RollbackDisposition::CommitSafeSkip,
        RollbackDisposition::Rollback,
    ] {
        let delivery = if disposition == RollbackDisposition::CommitSafeSkip {
            ChunkDeliveryMode::AtomicSameResource
        } else {
            ChunkDeliveryMode::AtLeastOnce
        };
        let trace = Trace::default();
        let (writer, batches) = Writer::new(trace.clone());
        let tx_manager = if disposition == RollbackDisposition::CommitSafeSkip {
            Transactions::new(trace.clone()).enlisted()
        } else {
            Transactions::new(trace.clone())
        };
        let read_errors = Arc::new(Mutex::new(Vec::new()));
        let read_skips = Arc::new(Mutex::new(Vec::new()));
        let recorder = Arc::new(ReadSkipOrderRecorder {
            read_errors: Arc::clone(&read_errors),
            read_skips: Arc::clone(&read_skips),
            trace: None,
        });
        let listeners = ItemListenerSet::<i32, i32>::new()
            .with_read_listener(Arc::clone(&recorder) as Arc<dyn ReadListener<i32>>)
            .expect("listener registration is bounded")
            .with_skip_listener(recorder)
            .expect("listener registration is bounded");
        // ChunkSize = 4, SkipLimit = 6, 7 consecutive read skips:
        // - Skips 1..=4 commit in chunk 1.
        // - Skips 5..=6 buffer in chunk 2.
        // - Skip 7 exhausts SkipLimit(6), rolling back chunk 2 without invoking
        //   on_skip_in_read for skips 5..=7 while preserving chunk 1's 4 skips.
        let mut step = ChunkStep::new(
            step_name(),
            chunk_size(4),
            Reader::new([42], trace.clone()).failing(
                7,
                ReaderError::with_category(FailureCategory::UserComponent)
                    .with_checkpoint_advanced(true),
            ),
            Processor::new(trace.clone()),
            writer,
            Arc::new(tx_manager),
            Arc::new(Completion),
        )
        .with_item_listeners(listeners)
        .with_fault_runtime(runtime(
            policy(
                [rule(
                    FaultPhase::Read,
                    FailureCategory::UserComponent,
                    FaultAction::skip(disposition),
                )],
                0,
                6,
                BackoffPolicy::none(),
            ),
            Arc::new(RecordingSleeper::new()),
            delivery,
        ));

        let report = block_on(step.execute(&correlation(), &StopSource::new().1));

        assert_eq!(
            report.outcome(),
            ChunkExecutionOutcome::Failed(ChunkFailure::Reader),
            "disp={disposition:?}"
        );
        assert_eq!(report.committed_chunks().get(), 1);
        assert_eq!(report.skip_counts().read(), 4);
        assert_eq!(read_errors.lock().expect("read_errors lock").len(), 7);
        assert_eq!(read_skips.lock().expect("read_skips lock").len(), 4);
        assert!(batches.lock().expect("batches lock").is_empty());
        assert_eq!(
            report.rolled_back_chunks().get(),
            if disposition == RollbackDisposition::Rollback {
                7
            } else {
                1
            }
        );
    }
}

#[test]
fn consecutive_read_skips_into_eof_commit_trailing_partial_skip_chunk() {
    let trace = Trace::default();
    let (writer, batches) = Writer::new(trace.clone());
    let tx_manager = Transactions::new(trace.clone()).enlisted();
    let accepted = tx_manager.accepted();
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(4),
        Reader::new([], trace.clone()).failing(
            6,
            ReaderError::with_category(FailureCategory::UserComponent)
                .with_checkpoint_advanced(true),
        ),
        Processor::new(trace.clone()),
        writer,
        Arc::new(tx_manager),
        Arc::new(Completion),
    )
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Read,
                FailureCategory::UserComponent,
                FaultAction::skip(RollbackDisposition::CommitSafeSkip),
            )],
            0,
            10,
            BackoffPolicy::none(),
        ),
        Arc::new(RecordingSleeper::new()),
        ChunkDeliveryMode::AtomicSameResource,
    ));

    let report = block_on(step.execute(&correlation(), &StopSource::new().1));

    assert_eq!(report.outcome(), ChunkExecutionOutcome::Completed);
    assert_eq!(report.committed_chunks().get(), 2);
    assert_eq!(report.committed_counts().read().get(), 0);
    assert_eq!(report.skip_counts().read(), 6);
    assert_eq!(report.no_rollback_count(), 6);
    assert!(batches.lock().expect("batches lock").is_empty());
    let deltas: Vec<u64> = accepted
        .lock()
        .expect("accepted lock")
        .iter()
        .map(|delta| delta.skips().read())
        .collect();
    assert_eq!(deltas, vec![4, 2]);
}

#[test]
fn read_skip_only_commit_failure_rolls_back_without_claiming_skipped_count() {
    for (commit_error, expected_outcome, expected_rollbacks) in [
        (
            ChunkTransactionError::NotCommitted,
            ChunkExecutionOutcome::Failed(ChunkFailure::TransactionCommit),
            1,
        ),
        (
            ChunkTransactionError::CommitOutcomeUnknown,
            ChunkExecutionOutcome::Unknown,
            0,
        ),
    ] {
        let trace = Trace::default();
        let (writer, _batches) = Writer::new(trace.clone());
        let mut step = ChunkStep::new(
            step_name(),
            chunk_size(1),
            Reader::new([1], trace.clone()).failing(
                1,
                ReaderError::with_category(FailureCategory::UserComponent)
                    .with_checkpoint_advanced(true),
            ),
            Processor::new(trace.clone()),
            writer,
            Arc::new(
                Transactions::new(trace.clone())
                    .enlisted()
                    .failing_commit(commit_error),
            ),
            Arc::new(Completion),
        )
        .with_fault_runtime(runtime(
            policy(
                [rule(
                    FaultPhase::Read,
                    FailureCategory::UserComponent,
                    FaultAction::skip(RollbackDisposition::CommitSafeSkip),
                )],
                0,
                4,
                BackoffPolicy::none(),
            ),
            Arc::new(RecordingSleeper::new()),
            ChunkDeliveryMode::AtomicSameResource,
        ));

        let report = block_on(step.execute(&correlation(), &StopSource::new().1));

        assert_eq!(report.outcome(), expected_outcome);
        assert_eq!(report.committed_chunks().get(), 0);
        assert_eq!(report.skip_counts().read(), 0);
        assert_eq!(trace.count("rollback"), expected_rollbacks);
    }
}

struct StateRecordingTransactions {
    enlisted: bool,
    commits: Arc<
        Mutex<
            Vec<(
                ChunkCounts,
                ChunkFaultProgress,
                Vec<oxide_batch::ComponentStateEnvelope>,
            )>,
        >,
    >,
}

impl ChunkTransactionManager for StateRecordingTransactions {
    fn begin(
        &self,
    ) -> BoxFuture<'_, Result<Box<dyn ChunkTransaction + '_>, ChunkTransactionError>> {
        let tx = StateRecordingTx {
            business: self.enlisted.then_some(NoopBusiness),
            commits: Arc::clone(&self.commits),
        };
        Box::pin(async move { Ok(Box::new(tx) as Box<dyn ChunkTransaction>) })
    }
}

struct StateRecordingTx {
    business: Option<NoopBusiness>,
    commits: Arc<
        Mutex<
            Vec<(
                ChunkCounts,
                ChunkFaultProgress,
                Vec<oxide_batch::ComponentStateEnvelope>,
            )>,
        >,
    >,
}

impl ChunkTransaction for StateRecordingTx {
    fn business_transaction(&mut self) -> Option<&mut dyn BusinessTransaction> {
        self.business
            .as_mut()
            .map(|biz| biz as &mut dyn BusinessTransaction)
    }

    fn commit(
        &mut self,
        counts: ChunkCounts,
        fault: ChunkFaultProgress,
    ) -> BoxFuture<'_, Result<ChunkCommitReceipt, ChunkTransactionError>> {
        self.commits
            .lock()
            .expect("commits lock")
            .push((counts, fault, Vec::new()));
        Box::pin(async { Ok(receipt()) })
    }

    fn commit_with_component_state<'a>(
        &'a mut self,
        counts: ChunkCounts,
        fault: ChunkFaultProgress,
        component_state: &'a [oxide_batch::ComponentStateEnvelope],
    ) -> BoxFuture<'a, Result<ChunkCommitReceipt, ChunkTransactionError>> {
        self.commits
            .lock()
            .expect("commits lock")
            .push((counts, fault, component_state.to_vec()));
        Box::pin(async { Ok(receipt()) })
    }

    fn rollback(&mut self) -> BoxFuture<'_, Result<(), ChunkTransactionError>> {
        Box::pin(async { Ok(()) })
    }
}

#[test]
fn adaptive_completion_policy_ignores_zero_item_read_skip_chunks() {
    use oxide_batch::{
        AdaptiveBounds, AdaptiveCompletionPolicy, ChunkTimeThreshold, CompletionPolicy,
        ComponentStreamIdentity, CompositeCompletionPolicy, CompositeMode,
    };

    for nested_in_composite in [false, true] {
        for disposition in [
            RollbackDisposition::CommitSafeSkip,
            RollbackDisposition::Rollback,
        ] {
            let clock: Arc<dyn oxide_batch::Clock> = Arc::new(ManualClock::new(UNIX_EPOCH));
            let identity =
                ComponentStreamIdentity::new("fault_test.adaptive_skip_guard").expect("identity");
            let bounds = AdaptiveBounds::new(chunk_size(1), chunk_size(100)).expect("valid bounds");
            let target_duration =
                ChunkTimeThreshold::new(Duration::from_secs(1)).expect("valid threshold");
            let adaptive = AdaptiveCompletionPolicy::new(identity, bounds, target_duration, clock);
            let installed_policy: Arc<dyn CompletionPolicy> = if nested_in_composite {
                Arc::new(
                    CompositeCompletionPolicy::new(
                        CompositeMode::Any,
                        vec![Arc::clone(&adaptive) as Arc<dyn CompletionPolicy>],
                    )
                    .expect("valid composite"),
                )
            } else {
                Arc::clone(&adaptive) as Arc<dyn CompletionPolicy>
            };

            let trace = Trace::default();
            let (writer, batches) = Writer::new(trace.clone());
            let commits = Arc::new(Mutex::new(Vec::new()));
            let delivery = if disposition == RollbackDisposition::CommitSafeSkip {
                ChunkDeliveryMode::AtomicSameResource
            } else {
                ChunkDeliveryMode::AtLeastOnce
            };
            // 10 consecutive read skips with ChunkSize(2) produce 5 skip-only commits
            // at 0ms elapsed before 3 valid items arrive.
            let mut step = ChunkStep::new(
                step_name(),
                chunk_size(2),
                Reader::new([1, 2, 3], trace.clone()).failing(
                    10,
                    ReaderError::with_category(FailureCategory::UserComponent)
                        .with_checkpoint_advanced(true),
                ),
                Processor::new(trace.clone()),
                writer,
                Arc::new(StateRecordingTransactions {
                    enlisted: disposition == RollbackDisposition::CommitSafeSkip,
                    commits: Arc::clone(&commits),
                }),
                Arc::new(Completion),
            )
            .with_completion_policy(installed_policy)
            .with_fault_runtime(runtime(
                policy(
                    [rule(
                        FaultPhase::Read,
                        FailureCategory::UserComponent,
                        FaultAction::skip(disposition),
                    )],
                    0,
                    20,
                    BackoffPolicy::none(),
                ),
                Arc::new(RecordingSleeper::new()),
                delivery,
            ));

            let report = block_on(step.execute(&correlation(), &StopSource::new().1));

            assert_eq!(report.outcome(), ChunkExecutionOutcome::Completed);
            assert_eq!(report.skip_counts().read(), 10);
            // Because the 5 skip-only chunks did NOT inflate target from 1 -> 2..6,
            // the first valid item commits as a 1-item chunk [10] (growing target 1 -> 2),
            // and the remaining two valid items commit together as [20, 30] (growing 2 -> 3).
            assert_eq!(
                batches.lock().expect("batches lock").as_slice(),
                [vec![10], vec![20, 30]],
                "nested={nested_in_composite} disp={disposition:?}"
            );
            assert_eq!(adaptive.current_target().get(), 3);

            // Inspect the persisted envelopes for the 5 skip-only commits:
            // every single one must persist target_items = 1, unchanged.
            let recorded = commits.lock().expect("commits lock");
            assert_eq!(recorded.len(), 7);
            for (index, (counts, fault, envelopes)) in recorded[..5].iter().enumerate() {
                assert_eq!(counts.read().get(), 0, "skip-only commit {index}");
                assert_eq!(fault.skips().read(), 2, "skip-only commit {index}");
                assert_eq!(envelopes.len(), 1);
                let oxide_batch::ComponentStatePayload::Inline(payload) =
                    envelopes[0].payload().expect("valid adaptive payload")
                else {
                    panic!("expected inline adaptive payload");
                };
                let json: serde_json::Value =
                    serde_json::from_slice(&payload).expect("valid adaptive json");
                assert_eq!(
                    json["target_items"], 1,
                    "skip-only commit {index} must preserve persisted target_items=1"
                );
            }
        }
    }
}

#[tokio::test]
async fn item_stream_reader_restart_after_skip_only_commits_preserves_progress_without_rereading() {
    use std::io::Cursor;

    use oxide_batch::item_components::{IdentityProcessor, JsonLinesFormat, jsonl_reader};
    use oxide_batch::{ComponentStateEnvelope, ComponentStreamIdentity};

    #[derive(Default)]
    struct RestartStore {
        committed_read: u64,
        committed_skips: SkipCounts,
        committed_no_rollbacks: u64,
        envelopes: Vec<ComponentStateEnvelope>,
        commit_attempts: usize,
        fail_on_commit: Option<usize>,
    }

    struct RestartableStreamTransactions {
        store: Arc<Mutex<RestartStore>>,
    }

    impl ChunkTransactionManager for RestartableStreamTransactions {
        fn begin(
            &self,
        ) -> BoxFuture<'_, Result<Box<dyn ChunkTransaction + '_>, ChunkTransactionError>> {
            let tx = RestartableStreamTx {
                biz: NoopBusiness,
                store: Arc::clone(&self.store),
            };
            Box::pin(async move { Ok(Box::new(tx) as Box<dyn ChunkTransaction>) })
        }

        fn inherited_progress(
            &self,
            _context: ChunkTransactionContext,
        ) -> BoxFuture<'_, Result<InheritedStepProgress, ChunkTransactionError>> {
            let store = self.store.lock().expect("restart store lock");
            let progress = InheritedStepProgress::new(
                store.committed_read,
                receipt().checkpoint().generation_digest(),
                FaultProgress::new(
                    RetryCounts::ZERO,
                    store.committed_skips,
                    0,
                    store.committed_no_rollbacks,
                ),
            );
            Box::pin(async move { Ok(progress) })
        }

        fn inherited_component_state(
            &self,
            _context: ChunkTransactionContext,
        ) -> BoxFuture<'_, Result<Vec<ComponentStateEnvelope>, ChunkTransactionError>> {
            let envelopes = self
                .store
                .lock()
                .expect("restart store lock")
                .envelopes
                .clone();
            Box::pin(async move { Ok(envelopes) })
        }
    }

    struct RestartableStreamTx {
        biz: NoopBusiness,
        store: Arc<Mutex<RestartStore>>,
    }

    impl ChunkTransaction for RestartableStreamTx {
        fn business_transaction(&mut self) -> Option<&mut dyn BusinessTransaction> {
            Some(&mut self.biz)
        }

        fn commit(
            &mut self,
            counts: ChunkCounts,
            fault: ChunkFaultProgress,
        ) -> BoxFuture<'_, Result<ChunkCommitReceipt, ChunkTransactionError>> {
            self.commit_with_component_state(counts, fault, &[])
        }

        fn commit_with_component_state<'a>(
            &'a mut self,
            counts: ChunkCounts,
            fault: ChunkFaultProgress,
            component_state: &'a [ComponentStateEnvelope],
        ) -> BoxFuture<'a, Result<ChunkCommitReceipt, ChunkTransactionError>> {
            let mut store = self.store.lock().expect("restart store lock");
            store.commit_attempts += 1;
            if store.fail_on_commit == Some(store.commit_attempts) {
                return Box::pin(async { Err(ChunkTransactionError::NotCommitted) });
            }
            store.committed_read += counts.read().get();
            store.committed_skips = store
                .committed_skips
                .checked_add(fault.skips())
                .expect("skip counts do not overflow");
            store.committed_no_rollbacks += fault.no_rollbacks();
            store.envelopes = component_state.to_vec();
            Box::pin(async { Ok(receipt()) })
        }

        fn rollback(&mut self) -> BoxFuture<'_, Result<(), ChunkTransactionError>> {
            Box::pin(async { Ok(()) })
        }
    }

    struct JsonSinkWriter(Arc<Mutex<Vec<serde_json::Value>>>);

    impl ItemWriter<serde_json::Value> for JsonSinkWriter {
        async fn write(
            &self,
            items: &[serde_json::Value],
            _context: WriteContext<'_>,
        ) -> Result<WriteOutcome, WriterError> {
            std::future::ready(()).await;
            self.0
                .lock()
                .expect("json sink lock")
                .extend(items.iter().cloned());
            Ok(WriteOutcome::Written)
        }
    }

    let raw_input = b"bad1\nbad2\nbad3\nbad4\n10\n20\n".to_vec();
    let stream_id = ComponentStreamIdentity::new("fault_test.jsonl_skip_restart")
        .expect("static stream id is valid");
    let store = Arc::new(Mutex::new(RestartStore {
        fail_on_commit: Some(3),
        ..RestartStore::default()
    }));
    let clock = ManualClock::new(UNIX_EPOCH + Duration::from_secs(100));
    let generator = DeterministicIds::new(NonZeroU64::MIN);
    let repository =
        InMemoryJobRepository::new(Arc::new(clock.clone()), Arc::new(generator.clone()));
    let launcher = JobLauncher::new(&repository, &clock, &generator);

    let build_job = |written: Arc<Mutex<Vec<serde_json::Value>>>| {
        let (reader, stream, contract) = jsonl_reader::<serde_json::Value, _>(
            Cursor::new(raw_input.clone()),
            JsonLinesFormat::new(),
            stream_id.clone(),
        );
        let step = ChunkStep::new(
            step_name(),
            chunk_size(2),
            reader,
            IdentityProcessor,
            JsonSinkWriter(written),
            Arc::new(RestartableStreamTransactions {
                store: Arc::clone(&store),
            }),
            Arc::new(Completion),
        )
        .with_item_stream(stream_id.clone(), stream, contract)
        .with_fault_runtime(runtime(
            policy(
                [rule(
                    FaultPhase::Read,
                    FailureCategory::UserComponent,
                    FaultAction::skip(RollbackDisposition::CommitSafeSkip),
                )],
                0,
                4,
                BackoffPolicy::none(),
            ),
            Arc::new(RecordingSleeper::new()),
            ChunkDeliveryMode::AtomicSameResource,
        ));
        let revisions = chunk_revisions(ChunkDeliveryMode::AtomicSameResource)
            .with_stream_revision(
                stream_id.clone(),
                ComponentRevision::new("jsonl-stream-v1").expect("valid stream revision"),
            );
        ChunkJob::new(
            JobName::new("jsonl_skip_restart_job").expect("static job name"),
            step,
            DefinitionRevision::new("test-v1").expect("static revision"),
            &revisions,
        )
        .expect("valid chunk job")
    };

    // Attempt 1: two 0-item skip-only chunks commit (bad1..bad4 -> 4 skips, read=0),
    // advancing the ItemStream byte offset; chunk 3 (10, 20) fails commit.
    let attempt1_written = Arc::new(Mutex::new(Vec::new()));
    let mut job1 = build_job(Arc::clone(&attempt1_written));
    let (_src1, stop1) = StopSource::new();
    let launch1 = launcher
        .launch_chunk(&mut job1, &JobParameters::new(), &stop1)
        .await
        .expect("attempt 1 launch");
    let report1 = launch1.chunk().expect("attempt 1 chunk report");
    assert_eq!(
        report1.outcome(),
        ChunkExecutionOutcome::Failed(ChunkFailure::TransactionCommit)
    );
    assert_eq!(report1.committed_chunks().get(), 2);
    assert_eq!(report1.committed_counts().read().get(), 0);
    assert_eq!(report1.skip_counts().read(), 4);

    // Clear the commit fault and restart with a fresh reader over the same input
    // while inheriting read_ordinal == 0, skip_counts.read == 4 (at SkipLimit(4)),
    // and the committed ItemStream envelope.
    {
        let mut guard = store.lock().expect("restart store lock");
        assert_eq!(guard.committed_read, 0);
        assert_eq!(guard.committed_skips.read(), 4);
        assert_eq!(guard.envelopes.len(), 1);
        guard.fail_on_commit = None;
    }

    let attempt2_written = Arc::new(Mutex::new(Vec::new()));
    let mut job2 = build_job(Arc::clone(&attempt2_written));
    let (_src2, stop2) = StopSource::new();
    let launch2 = launcher
        .launch_chunk(&mut job2, &JobParameters::new(), &stop2)
        .await
        .expect("attempt 2 restart launch");
    let report2 = launch2.chunk().expect("attempt 2 chunk report");
    assert_eq!(
        report2.outcome(),
        ChunkExecutionOutcome::Completed,
        "restart must resume past committed skip-only chunks without re-spending SkipLimit(4)"
    );
    assert_eq!(report2.committed_chunks().get(), 1);
    assert_eq!(report2.committed_counts().read().get(), 2);
    assert_eq!(report2.skip_counts().read(), 4);
    assert_eq!(
        *attempt2_written.lock().expect("attempt2 sink lock"),
        vec![serde_json::json!(10), serde_json::json!(20)]
    );
}

#[test]
fn completion_policy_panic_during_read_skip_chunk_is_contained() {
    use oxide_batch::{ChunkAttemptOutcome, ChunkCount, CompletionPolicy};

    #[derive(Clone, Copy)]
    enum PanicAt {
        Begin,
        IsComplete,
        EndOnCommit,
    }

    struct PanickingPolicy(PanicAt);

    impl CompletionPolicy for PanickingPolicy {
        fn begin_chunk(&self) {
            assert!(
                !matches!(self.0, PanicAt::Begin),
                "synthetic begin_chunk panic"
            );
        }

        fn is_complete(&self, _items_read: ChunkCount) -> bool {
            assert!(
                !matches!(self.0, PanicAt::IsComplete),
                "synthetic is_complete panic"
            );
            false
        }

        fn end_chunk(&self, outcome: ChunkAttemptOutcome) {
            assert!(
                !(matches!(self.0, PanicAt::EndOnCommit)
                    && outcome == ChunkAttemptOutcome::Committed),
                "synthetic end_chunk panic"
            );
        }
    }

    // 1. Panic in `end_chunk(Committed)` after a 0-item read-skip-only commit
    //    is contained and preserves the already-committed skip chunk.
    let trace = Trace::default();
    let (writer, batches) = Writer::new(trace.clone());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(2),
        Reader::new([1], trace.clone()).failing(
            2,
            ReaderError::with_category(FailureCategory::UserComponent)
                .with_checkpoint_advanced(true),
        ),
        Processor::new(trace.clone()),
        writer,
        Arc::new(Transactions::new(trace.clone()).enlisted()),
        Arc::new(Completion),
    )
    .with_completion_policy(Arc::new(PanickingPolicy(PanicAt::EndOnCommit)))
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Read,
                FailureCategory::UserComponent,
                FaultAction::skip(RollbackDisposition::CommitSafeSkip),
            )],
            0,
            4,
            BackoffPolicy::none(),
        ),
        Arc::new(RecordingSleeper::new()),
        ChunkDeliveryMode::AtomicSameResource,
    ));
    let report = block_on(step.execute(&correlation(), &StopSource::new().1));
    assert_eq!(
        report.outcome(),
        ChunkExecutionOutcome::Failed(ChunkFailure::CompletionPolicyPanic)
    );
    assert_eq!(report.committed_chunks().get(), 1);
    assert_eq!(report.skip_counts().read(), 2);
    assert!(batches.lock().expect("batches lock").is_empty());

    // 2. Panic in `is_complete` on a mixed read-skip + item chunk rolls back
    //    the uncommitted skip cleanly without advancing counts.
    let trace = Trace::default();
    let (writer, batches) = Writer::new(trace.clone());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(3),
        Reader::new([1, 2], trace.clone()).failing(
            1,
            ReaderError::with_category(FailureCategory::UserComponent)
                .with_checkpoint_advanced(true),
        ),
        Processor::new(trace.clone()),
        writer,
        Arc::new(Transactions::new(trace.clone()).enlisted()),
        Arc::new(Completion),
    )
    .with_completion_policy(Arc::new(PanickingPolicy(PanicAt::IsComplete)))
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Read,
                FailureCategory::UserComponent,
                FaultAction::skip(RollbackDisposition::CommitSafeSkip),
            )],
            0,
            4,
            BackoffPolicy::none(),
        ),
        Arc::new(RecordingSleeper::new()),
        ChunkDeliveryMode::AtomicSameResource,
    ));
    let report = block_on(step.execute(&correlation(), &StopSource::new().1));
    assert_eq!(
        report.outcome(),
        ChunkExecutionOutcome::Failed(ChunkFailure::CompletionPolicyPanic)
    );
    assert_eq!(report.committed_chunks().get(), 0);
    assert_eq!(report.skip_counts().read(), 0);
    assert!(batches.lock().expect("batches lock").is_empty());

    // 3. Panic in `begin_chunk` is contained before any read or skip runs.
    let trace = Trace::default();
    let (writer, _batches) = Writer::new(trace.clone());
    let mut step = ChunkStep::new(
        step_name(),
        chunk_size(2),
        Reader::new([1], trace.clone()).failing(
            2,
            ReaderError::with_category(FailureCategory::UserComponent)
                .with_checkpoint_advanced(true),
        ),
        Processor::new(trace.clone()),
        writer,
        Arc::new(Transactions::new(trace.clone()).enlisted()),
        Arc::new(Completion),
    )
    .with_completion_policy(Arc::new(PanickingPolicy(PanicAt::Begin)))
    .with_fault_runtime(runtime(
        policy(
            [rule(
                FaultPhase::Read,
                FailureCategory::UserComponent,
                FaultAction::skip(RollbackDisposition::CommitSafeSkip),
            )],
            0,
            4,
            BackoffPolicy::none(),
        ),
        Arc::new(RecordingSleeper::new()),
        ChunkDeliveryMode::AtomicSameResource,
    ));
    let report = block_on(step.execute(&correlation(), &StopSource::new().1));
    assert_eq!(
        report.outcome(),
        ChunkExecutionOutcome::Failed(ChunkFailure::CompletionPolicyPanic)
    );
    assert_eq!(report.committed_chunks().get(), 0);
    assert_eq!(report.skip_counts().read(), 0);
}
