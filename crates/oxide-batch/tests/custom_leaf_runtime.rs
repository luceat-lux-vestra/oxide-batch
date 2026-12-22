//! Runtime evidence for registered custom leaves.

#![allow(clippy::expect_used, clippy::panic)]

#[path = "support/failure_ids.rs"]
mod failure_ids;

use std::error::Error;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use oxide_batch::FaultStateStore as _;

use oxide_batch::{
    BackoffOutcome, BackoffPolicy, BackoffSleeper, BatchStatus, BoxFuture, ChunkDeliveryMode,
    ClassifierRevision, Clock, ComponentRevision, CustomLeafContext, CustomLeafHandler,
    CustomLeafKind, CustomLeafNode, CustomLeafRegistration, CustomLeafResult, DefinitionRevision,
    ExecutionContext, FailureCategory, FaultAction, FaultClassifier, FaultPhase, FaultPolicy,
    FaultRule, FaultRuntime, FlowExecutionOutcome, FlowFailure, FlowGraph, FlowJob, FlowLauncher,
    FlowNode, FlowTarget, InMemoryFaultState, InMemoryJobRepository, JobName, JobParameters,
    JobRepository, ListenerContext, ListenerError, RetryLimit, RetryOrdinal, RetryStateLimit,
    SequentialIdGenerator, SkipLimit, StartControls, StartLimit, StateLimits, StateSchemaId,
    StateSchemaVersion, StepExecutionListener, StepName, StopSource, StopToken, TaskletError,
    TaskletExecutionOutcome, TaskletFailure, TaskletOutcome, TerminalKind,
};

#[derive(Debug)]
struct FixedClock(SystemTime);

impl Clock for FixedClock {
    fn now(&self) -> SystemTime {
        self.0
    }
}

fn infrastructure() -> (
    Arc<FixedClock>,
    Arc<SequentialIdGenerator>,
    InMemoryJobRepository,
) {
    let clock = Arc::new(FixedClock(SystemTime::UNIX_EPOCH + Duration::from_secs(30)));
    let ids = Arc::new(SequentialIdGenerator::new(NonZeroU64::MIN));
    let repository = InMemoryJobRepository::new(clock.clone(), ids.clone());
    (clock, ids, repository)
}

fn context(schema: &str, version: u32, value: u64) -> Result<ExecutionContext, Box<dyn Error>> {
    let bytes = format!(
        r#"{{"format":"oxide-batch.execution-context","format_version":1,"schema":"{schema}","schema_version":{version},"payload":{{"value":{value}}}}}"#
    );
    Ok(ExecutionContext::from_json(
        bytes.as_bytes(),
        StateLimits::default(),
    )?)
}

fn context_value(state: &ExecutionContext) -> Option<u64> {
    serde_json::from_slice::<serde_json::Value>(&state.payload_json().ok()?)
        .ok()?
        .get("value")?
        .as_u64()
}

fn node(
    job_name: &str,
    listener_revision: Option<ComponentRevision>,
    fault: Option<FaultPolicy>,
) -> Result<
    (
        JobName,
        oxide_batch::NodeId,
        oxide_batch::CompiledExecutionPlan,
    ),
    Box<dyn Error>,
> {
    let name = JobName::new(job_name)?;
    let id = oxide_batch::NodeId::new("custom")?;
    let mut custom = CustomLeafNode::new(
        id.clone(),
        StepName::new("custom-step")?,
        CustomLeafKind::new("example.handler")?,
        ComponentRevision::new("handler-v1")?,
        StateSchemaId::new("example.state")?,
        StateSchemaVersion::new(1)?,
    );
    if let Some(revision) = listener_revision {
        custom = custom.with_listener_revision(revision);
    }
    if let Some(policy) = fault {
        custom = custom.with_fault_policy(policy);
    }
    let plan = FlowGraph::new(id.clone())
        .with_node(FlowNode::custom_leaf(custom))
        .with_sequence(id.clone(), FlowTarget::Terminal(TerminalKind::Complete))?
        .compile(&name, DefinitionRevision::new("v1")?)?;
    Ok((name, id, plan))
}

struct StatefulHandler {
    seen: Arc<Mutex<Vec<Option<u64>>>>,
    next: Arc<AtomicUsize>,
}

impl CustomLeafHandler for StatefulHandler {
    fn execute<'a>(
        &'a self,
        context: CustomLeafContext<'a>,
    ) -> BoxFuture<'a, Result<CustomLeafResult, TaskletError>> {
        Box::pin(async move {
            let previous = context.previous_state().and_then(context_value);
            self.seen
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(previous);
            let next = self.next.fetch_add(1, Ordering::SeqCst) as u64 + 1;
            Ok(CustomLeafResult::new(TaskletOutcome::Completed)
                .with_state(crate_context(next).map_err(TaskletError::from_error)?))
        })
    }
}

fn crate_context(value: u64) -> Result<ExecutionContext, std::io::Error> {
    context("example.state", 1, value).map_err(|error| std::io::Error::other(error.to_string()))
}

struct FailFirstAfter {
    calls: AtomicUsize,
}

impl StepExecutionListener for FailFirstAfter {
    fn before_step<'a>(
        &'a self,
        _context: ListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        Box::pin(async { Ok(()) })
    }

    fn after_step<'a>(
        &'a self,
        _context: ListenerContext<'a>,
        _outcome: TaskletExecutionOutcome,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        Box::pin(async move {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(ListenerError::new())
            } else {
                Ok(())
            }
        })
    }
}

#[tokio::test]
async fn committed_custom_state_is_reused_on_restart() -> Result<(), Box<dyn Error>> {
    let listener_revision = ComponentRevision::new("listener-v1")?;
    let (name, id, plan) = node("custom-leaf-restart", Some(listener_revision.clone()), None)?;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let handler = Arc::new(StatefulHandler {
        seen: seen.clone(),
        next: Arc::new(AtomicUsize::new(0)),
    });
    let registration = CustomLeafRegistration::new(
        CustomLeafKind::new("example.handler")?,
        ComponentRevision::new("handler-v1")?,
        StateSchemaId::new("example.state")?,
        StateSchemaVersion::new(1)?,
        handler,
    )
    .with_listener(
        listener_revision,
        Arc::new(FailFirstAfter {
            calls: AtomicUsize::new(0),
        }),
    );
    let job = FlowJob::new(name, plan)?.with_custom_leaf_registration(id.clone(), registration)?;
    let (clock, ids, repository) = infrastructure();
    let launcher = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref());
    let (_, stop) = StopSource::new();

    let first = launcher.launch(&job, &JobParameters::new(), &stop).await?;
    assert!(matches!(
        first.outcome(),
        FlowExecutionOutcome::Failed(FlowFailure::Listener(_))
    ));

    let second = launcher.launch(&job, &JobParameters::new(), &stop).await?;
    assert_eq!(second.outcome(), &FlowExecutionOutcome::Completed);

    assert_eq!(
        *seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![None, Some(1)]
    );

    let mut unit = repository.begin().await?;
    let durable = unit
        .latest_flow_step(second.instance().id(), &id)
        .await?
        .expect("custom leaf state");
    assert_eq!(
        durable.context().and_then(context_value),
        Some(2),
        "the second committed custom state must remain authoritative"
    );
    unit.rollback().await?;
    Ok(())
}

#[tokio::test]
async fn custom_leaf_required_reentry_obeys_start_limit_before_handler()
-> Result<(), Box<dyn Error>> {
    let name = JobName::new("custom-leaf-start-limit")?;
    let id = oxide_batch::NodeId::new("custom")?;
    let limit = StartLimit::new(1)?;
    let custom = CustomLeafNode::new(
        id.clone(),
        StepName::new("custom-step")?,
        CustomLeafKind::new("example.handler")?,
        ComponentRevision::new("handler-v1")?,
        StateSchemaId::new("example.state")?,
        StateSchemaVersion::new(1)?,
    )
    .with_start_controls(StartControls::new(limit, true));
    let plan = FlowGraph::new(id.clone())
        .with_node(FlowNode::custom_leaf(custom))
        .with_sequence(id.clone(), FlowTarget::Terminal(TerminalKind::Fail))?
        .compile(&name, DefinitionRevision::new("v1")?)?;

    let seen = Arc::new(Mutex::new(Vec::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    let registration = CustomLeafRegistration::new(
        CustomLeafKind::new("example.handler")?,
        ComponentRevision::new("handler-v1")?,
        StateSchemaId::new("example.state")?,
        StateSchemaVersion::new(1)?,
        Arc::new(StatefulHandler {
            seen: Arc::clone(&seen),
            next: Arc::clone(&calls),
        }),
    );
    let job = FlowJob::new(name, plan)?.with_custom_leaf_registration(id.clone(), registration)?;
    let (clock, ids, repository) = infrastructure();
    let launcher = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref());
    let (_, stop) = StopSource::new();

    let first = launcher.launch(&job, &JobParameters::new(), &stop).await?;
    assert!(matches!(first.outcome(), FlowExecutionOutcome::Failed(_)));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let second = launcher.launch(&job, &JobParameters::new(), &stop).await?;
    assert_eq!(
        second.outcome(),
        &FlowExecutionOutcome::Failed(FlowFailure::StartLimitExceeded { node: id, limit })
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        *seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![None]
    );
    Ok(())
}

struct CooperativeStopHandler {
    entered: Arc<AtomicUsize>,
    observed_stop: Arc<AtomicUsize>,
}

impl CustomLeafHandler for CooperativeStopHandler {
    fn execute<'a>(
        &'a self,
        context: CustomLeafContext<'a>,
    ) -> BoxFuture<'a, Result<CustomLeafResult, TaskletError>> {
        let stop = context.stop_token().clone();
        let entered = self.entered.clone();
        let observed_stop = self.observed_stop.clone();
        Box::pin(async move {
            entered.store(1, Ordering::SeqCst);
            while !stop.is_stop_requested() {
                tokio::task::yield_now().await;
            }
            observed_stop.store(1, Ordering::SeqCst);
            Ok(CustomLeafResult::new(TaskletOutcome::Stopped))
        })
    }
}

#[tokio::test]
async fn custom_leaf_observes_framework_owned_cancellation_and_is_joined()
-> Result<(), Box<dyn Error>> {
    let (name, id, plan) = node("custom-leaf-cancellation", None, None)?;
    let entered = Arc::new(AtomicUsize::new(0));
    let observed_stop = Arc::new(AtomicUsize::new(0));
    let handler = Arc::new(CooperativeStopHandler {
        entered: entered.clone(),
        observed_stop: observed_stop.clone(),
    });
    let registration = CustomLeafRegistration::new(
        CustomLeafKind::new("example.handler")?,
        ComponentRevision::new("handler-v1")?,
        StateSchemaId::new("example.state")?,
        StateSchemaVersion::new(1)?,
        handler,
    );
    let job = FlowJob::new(name, plan)?.with_custom_leaf_registration(id, registration)?;
    let (clock, ids, repository) = infrastructure();
    let launcher = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref());
    let (source, stop) = StopSource::new();
    let parameters = JobParameters::new();

    let launch = launcher.launch(&job, &parameters, &stop);
    let request_stop = async {
        while entered.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        source.request_stop();
    };
    let (report, ()) = tokio::join!(launch, request_stop);
    let report = report?;

    assert_eq!(observed_stop.load(Ordering::SeqCst), 1);
    assert_eq!(report.outcome(), &FlowExecutionOutcome::Stopped);
    assert_eq!(report.step_executions().len(), 1);
    assert_eq!(
        report.step_executions()[0].metadata().status(),
        BatchStatus::Stopped
    );
    Ok(())
}

#[derive(Clone, Copy)]
enum Mode {
    Error,
    Panic,
    Stop,
    Unknown,
    WrongState,
}

struct OutcomeHandler(Mode);

impl CustomLeafHandler for OutcomeHandler {
    fn execute<'a>(
        &'a self,
        _context: CustomLeafContext<'a>,
    ) -> BoxFuture<'a, Result<CustomLeafResult, TaskletError>> {
        Box::pin(async move {
            match self.0 {
                Mode::Error => Err(TaskletError::new()),
                Mode::Panic => panic!("contained custom-leaf panic"),
                Mode::Stop => Ok(CustomLeafResult::new(TaskletOutcome::Stopped)),
                Mode::Unknown => Ok(CustomLeafResult::new(TaskletOutcome::CommitOutcomeUnknown)),
                Mode::WrongState => Ok(CustomLeafResult::new(TaskletOutcome::Completed)
                    .with_state(
                        context("example.state", 2, 1).expect("valid wrong-state fixture"),
                    )),
            }
        })
    }
}

async fn launch_mode(mode: Mode, name: &str) -> Result<FlowExecutionOutcome, Box<dyn Error>> {
    let (name, id, plan) = node(name, None, None)?;
    let registration = CustomLeafRegistration::new(
        CustomLeafKind::new("example.handler")?,
        ComponentRevision::new("handler-v1")?,
        StateSchemaId::new("example.state")?,
        StateSchemaVersion::new(1)?,
        Arc::new(OutcomeHandler(mode)),
    );
    let job = FlowJob::new(name, plan)?.with_custom_leaf_registration(id, registration)?;
    let (clock, ids, repository) = infrastructure();
    let (_, stop) = StopSource::new();
    Ok(FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref())
        .launch(&job, &JobParameters::new(), &stop)
        .await?
        .outcome()
        .clone())
}

#[tokio::test]
async fn custom_leaf_error_panic_stop_unknown_and_state_mismatch_fail_closed()
-> Result<(), Box<dyn Error>> {
    assert!(matches!(
        launch_mode(Mode::Error, "custom-leaf-error").await?,
        FlowExecutionOutcome::Failed(FlowFailure::Tasklet(TaskletFailure::Error))
    ));
    assert!(matches!(
        launch_mode(Mode::Panic, "custom-leaf-panic").await?,
        FlowExecutionOutcome::Failed(FlowFailure::Tasklet(TaskletFailure::Panic))
    ));
    assert_eq!(
        launch_mode(Mode::Stop, "custom-leaf-stop").await?,
        FlowExecutionOutcome::Stopped
    );
    assert_eq!(
        launch_mode(Mode::Unknown, "custom-leaf-unknown").await?,
        FlowExecutionOutcome::Unknown
    );
    assert!(matches!(
        launch_mode(Mode::WrongState, "custom-leaf-wrong-state").await?,
        FlowExecutionOutcome::Failed(FlowFailure::CustomLeafState { .. })
    ));
    Ok(())
}

struct UncertainLeaf {
    wrong_state: bool,
    calls: Arc<AtomicUsize>,
}

impl CustomLeafHandler for UncertainLeaf {
    fn execute<'a>(
        &'a self,
        _context: CustomLeafContext<'a>,
    ) -> BoxFuture<'a, Result<CustomLeafResult, TaskletError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let version = if self.wrong_state { 2 } else { 1 };
            Ok(
                CustomLeafResult::new(TaskletOutcome::CommitOutcomeUnknown).with_state(
                    context("example.state", version, 7).expect("valid checkpoint fixture"),
                ),
            )
        })
    }
}

#[derive(Default)]
struct UnknownDiagnosticSink(std::sync::Mutex<Vec<oxide_batch::FlowEvent>>);

impl oxide_batch::FlowEventSink for UnknownDiagnosticSink {
    fn emit(&self, event: &oxide_batch::FlowEvent) {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(event.clone());
    }
}

impl UnknownDiagnosticSink {
    fn committed_events(&self) -> Vec<oxide_batch::FlowEvent> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|event| event.kind() == oxide_batch::FlowEventKind::StepResultCommitted)
            .cloned()
            .collect()
    }

    fn missing_diagnostic_events(&self) -> Vec<oxide_batch::FlowEvent> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|event| event.kind() == oxide_batch::FlowEventKind::StepAfterListenerFailed)
            .cloned()
            .collect()
    }
}

#[tokio::test]
async fn custom_leaf_unknown_survives_invalid_state_and_listener_failure()
-> Result<(), Box<dyn Error>> {
    for wrong_state in [false, true] {
        for (listener_fails, diagnostic_ids_available) in
            [(false, true), (true, true), (true, false)]
        {
            let revision = ComponentRevision::new("listener-v1")?;
            let (name, id, plan) = node(
                "custom-leaf-uncertain",
                listener_fails.then(|| revision.clone()),
                None,
            )?;
            let calls = Arc::new(AtomicUsize::new(0));
            let mut registration = CustomLeafRegistration::new(
                CustomLeafKind::new("example.handler")?,
                ComponentRevision::new("handler-v1")?,
                StateSchemaId::new("example.state")?,
                StateSchemaVersion::new(1)?,
                Arc::new(UncertainLeaf {
                    wrong_state,
                    calls: Arc::clone(&calls),
                }),
            );
            if listener_fails {
                registration = registration.with_listener(
                    revision,
                    Arc::new(FailFirstAfter {
                        calls: AtomicUsize::new(0),
                    }),
                );
            }
            let job = FlowJob::new(name, plan)?
                .with_custom_leaf_registration(id.clone(), registration)?;
            let (clock, ids, repository) = infrastructure();
            let unavailable = failure_ids::WithoutFailureIds(ids.as_ref());
            let launch_ids: &dyn oxide_batch::IdGenerator = if diagnostic_ids_available {
                ids.as_ref()
            } else {
                &unavailable
            };
            let events = UnknownDiagnosticSink::default();
            let launcher =
                FlowLauncher::new(&repository, clock.as_ref(), launch_ids).with_event_sink(&events);
            let (_, stop) = StopSource::new();
            let parameters = JobParameters::new();
            let report = launcher.launch(&job, &parameters, &stop).await?;
            assert_eq!(report.outcome(), &FlowExecutionOutcome::Unknown);
            assert_eq!(
                report.job_execution().metadata().status(),
                BatchStatus::Unknown
            );
            assert_eq!(
                report.step_executions()[0].metadata().status(),
                BatchStatus::Unknown
            );
            assert_eq!(
                report.listener_failures().len(),
                usize::from(listener_fails && diagnostic_ids_available)
            );
            for failure in report.listener_failures() {
                assert_eq!(failure.phase(), oxide_batch::ListenerPhase::AfterStep);
                assert_eq!(failure.kind(), oxide_batch::ListenerFailureKind::Error);
                assert_eq!(failure.registration_index(), 0);
                assert_eq!(failure.summary().category(), FailureCategory::UserComponent);
            }
            let fallback = events.missing_diagnostic_events();
            assert_eq!(
                fallback.len(),
                usize::from(listener_fails && !diagnostic_ids_available)
            );
            for event in fallback {
                assert_eq!(event.job_execution_id(), report.job_execution().id());
                assert_eq!(event.source_node_id(), &id);
                assert_eq!(
                    event.source_step_execution_id(),
                    Some(report.step_executions()[0].id())
                );
            }
            assert_eq!(report.decisions(), []);
            if wrong_state {
                assert!(matches!(
                    report.unknown_failure(),
                    Some(FlowFailure::CustomLeafState { .. })
                ));
            }
            let mut unit = repository.begin().await?;
            let durable = unit
                .latest_flow_step(report.instance().id(), &id)
                .await?
                .ok_or("custom-leaf step missing")?;
            assert_eq!(durable.execution(), &report.step_executions()[0]);
            assert_eq!(
                durable.execution().metadata().status(),
                BatchStatus::Unknown
            );
            let parent = unit
                .get_job_execution(report.job_execution().id())
                .await?
                .ok_or("job missing")?;
            assert_eq!(&parent, report.job_execution());
            assert_eq!(parent.metadata().status(), BatchStatus::Unknown);
            assert_eq!(
                durable.context().and_then(context_value),
                if wrong_state { None } else { Some(7) }
            );
            unit.rollback().await?;
            assert!(matches!(
                launcher.launch(&job, &parameters, &stop).await,
                Err(oxide_batch::FlowRuntimeError::Repository(
                    oxide_batch::RepositoryError::ExecutionAlreadyActive {
                        status: BatchStatus::Unknown,
                        ..
                    }
                ))
            ));
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }
    Ok(())
}

#[tokio::test]
async fn custom_leaf_reported_unknown_terminal_rejection_and_lost_ack() -> Result<(), Box<dyn Error>>
{
    use oxide_batch::{FlowRuntimeError, RepositoryError};

    for reject in [true, false] {
        let (name, id, plan) = node("custom-leaf-unknown-persistence", None, None)?;
        let calls = Arc::new(AtomicUsize::new(0));
        let registration = CustomLeafRegistration::new(
            CustomLeafKind::new("example.handler")?,
            ComponentRevision::new("handler-v1")?,
            StateSchemaId::new("example.state")?,
            StateSchemaVersion::new(1)?,
            Arc::new(UncertainLeaf {
                wrong_state: false,
                calls: Arc::clone(&calls),
            }),
        );
        let job = FlowJob::new(name.clone(), plan)?
            .with_custom_leaf_registration(id.clone(), registration)?;
        let (clock, ids, repository) = infrastructure();
        if reject {
            repository.inject_next_step_terminal_commit_failure();
        } else {
            repository.inject_next_step_terminal_commit_unknown();
        }
        let launcher = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref());
        let (_, stop) = StopSource::new();
        let parameters = JobParameters::new();
        let result = launcher.launch(&job, &parameters, &stop).await;
        let step_id = if reject {
            let Err(FlowRuntimeError::UnknownStepPersistence {
                step_execution_id,
                diagnostic: None,
                cause,
            }) = result
            else {
                return Err("terminal rejection discarded custom-leaf uncertainty".into());
            };
            assert_eq!(
                *cause,
                FlowRuntimeError::Repository(RepositoryError::Unavailable)
            );
            step_execution_id
        } else {
            let report = result?;
            assert_eq!(report.outcome(), &FlowExecutionOutcome::Unknown);
            report.step_executions()[0].id()
        };
        assert_eq!(repository.terminal_ack_loss_observed(), !reject);
        let mut unit = repository.begin().await?;
        let instance = unit
            .find_job_instance(&oxide_batch::JobInstanceKey::new(name, &parameters))
            .await?
            .ok_or("instance missing")?;
        let durable = unit
            .latest_flow_step(instance.id(), &id)
            .await?
            .ok_or("step missing")?;
        assert_eq!(durable.execution().id(), step_id);
        let expected = if reject {
            BatchStatus::Started
        } else {
            BatchStatus::Unknown
        };
        assert_eq!(durable.execution().metadata().status(), expected);
        assert_eq!(durable.context().and_then(context_value), Some(7));
        let parent = unit
            .get_job_execution(durable.execution().job_execution_id())
            .await?
            .ok_or("job missing")?;
        assert_eq!(parent.metadata().status(), BatchStatus::Unknown);
        unit.rollback().await?;
        assert!(matches!(
            launcher.launch(&job, &parameters, &stop).await,
            Err(FlowRuntimeError::Repository(
                RepositoryError::ExecutionAlreadyActive {
                    status: BatchStatus::Unknown,
                    ..
                }
            ))
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

struct FailOnceHandler(AtomicUsize);

impl CustomLeafHandler for FailOnceHandler {
    fn execute<'a>(
        &'a self,
        _context: CustomLeafContext<'a>,
    ) -> BoxFuture<'a, Result<CustomLeafResult, TaskletError>> {
        Box::pin(async move {
            if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(TaskletError::new())
            } else {
                Ok(CustomLeafResult::new(TaskletOutcome::Completed))
            }
        })
    }
}

struct ImmediateSleeper;

impl BackoffSleeper for ImmediateSleeper {
    fn sleep<'a>(&'a self, _delay: Duration, stop: &'a StopToken) -> BoxFuture<'a, BackoffOutcome> {
        Box::pin(async move {
            if stop.is_stop_requested() {
                BackoffOutcome::Stopped
            } else {
                BackoffOutcome::Elapsed
            }
        })
    }
}

fn retry_policy() -> Result<FaultPolicy, Box<dyn Error>> {
    Ok(FaultPolicy::new(
        FaultClassifier::new(
            ClassifierRevision::new("custom-leaf-v1")?,
            [FaultRule::new(
                FaultPhase::Process,
                FailureCategory::UserComponent,
                FaultAction::retry(),
            )?],
        )?,
        RetryLimit::new(1)?,
        RetryStateLimit::new(1)?,
        SkipLimit::NONE,
        BackoffPolicy::fixed(Duration::from_millis(1))?,
    )?)
}

#[tokio::test]
async fn custom_leaf_uses_the_framework_fault_port_for_retry() -> Result<(), Box<dyn Error>> {
    let policy = retry_policy()?;
    let (name, id, plan) = node("custom-leaf-fault", None, Some(policy.clone()))?;
    let handler = Arc::new(FailOnceHandler(AtomicUsize::new(0)));
    let runtime = FaultRuntime::new(
        policy.clone(),
        Arc::new(ImmediateSleeper),
        Arc::new(InMemoryFaultState::new_custom_leaf(
            policy.retry_state_limit(),
            RetryStateLimit::new(8)?,
        )),
        ChunkDeliveryMode::AtLeastOnce,
    )?;
    let registration = CustomLeafRegistration::new(
        CustomLeafKind::new("example.handler")?,
        ComponentRevision::new("handler-v1")?,
        StateSchemaId::new("example.state")?,
        StateSchemaVersion::new(1)?,
        handler.clone(),
    )
    .with_fault_runtime(runtime);
    let job = FlowJob::new(name, plan)?.with_custom_leaf_registration(id, registration)?;
    let (clock, ids, repository) = infrastructure();
    let (_, stop) = StopSource::new();

    let report = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref())
        .launch(&job, &JobParameters::new(), &stop)
        .await?;
    assert_eq!(report.outcome(), &FlowExecutionOutcome::Completed);
    assert_eq!(handler.0.load(Ordering::SeqCst), 2);
    assert_eq!(
        report.step_executions()[0].metadata().status(),
        BatchStatus::Completed
    );
    Ok(())
}

struct RetryThenUncertainLeaf(AtomicUsize);

impl CustomLeafHandler for RetryThenUncertainLeaf {
    fn execute<'a>(
        &'a self,
        _context: CustomLeafContext<'a>,
    ) -> BoxFuture<'a, Result<CustomLeafResult, TaskletError>> {
        Box::pin(async move {
            match self.0.fetch_add(1, Ordering::SeqCst) {
                0 | 2 => Err(TaskletError::new()),
                1 => Ok(CustomLeafResult::new(TaskletOutcome::CommitOutcomeUnknown)
                    .with_state(context("example.state", 1, 7).expect("valid checkpoint fixture"))),
                _ => Ok(CustomLeafResult::new(TaskletOutcome::Completed)),
            }
        })
    }
}

#[tokio::test]
async fn custom_leaf_unknown_retry_reservation_isolated_by_instance() -> Result<(), Box<dyn Error>>
{
    exercise_custom_leaf_retry_capacity(false, false).await
}

#[tokio::test]
async fn custom_leaf_capacity_rejection_finalizes_known_failure() -> Result<(), Box<dyn Error>> {
    exercise_custom_leaf_retry_capacity(true, false).await
}

#[tokio::test]
async fn custom_leaf_capacity_rejection_survives_listener_id_exhaustion()
-> Result<(), Box<dyn Error>> {
    exercise_custom_leaf_retry_capacity(true, true).await
}

struct FailOnFailedAfter;

impl StepExecutionListener for FailOnFailedAfter {
    fn before_step<'a>(
        &'a self,
        _context: ListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        Box::pin(async { Ok(()) })
    }

    fn after_step<'a>(
        &'a self,
        _context: ListenerContext<'a>,
        outcome: TaskletExecutionOutcome,
    ) -> BoxFuture<'a, Result<(), ListenerError>> {
        Box::pin(async move {
            if matches!(outcome, TaskletExecutionOutcome::Failed(_)) {
                Err(ListenerError::new())
            } else {
                Ok(())
            }
        })
    }
}

#[tokio::test]
async fn custom_leaf_retry_exhaustion_reuses_classified_failure() -> Result<(), Box<dyn Error>> {
    for listener_fails in [false, true] {
        let policy = retry_policy()?;
        let revision = ComponentRevision::new("listener-v1")?;
        let (name, id, plan) = node(
            "custom-leaf-retry-exhaustion",
            listener_fails.then(|| revision.clone()),
            Some(policy.clone()),
        )?;
        let state = Arc::new(InMemoryFaultState::new_custom_leaf(
            policy.retry_state_limit(),
            RetryStateLimit::new(1)?,
        ));
        let runtime = FaultRuntime::new(
            policy,
            Arc::new(ImmediateSleeper),
            state,
            ChunkDeliveryMode::AtLeastOnce,
        )?;
        let mut registration = CustomLeafRegistration::new(
            CustomLeafKind::new("example.handler")?,
            ComponentRevision::new("handler-v1")?,
            StateSchemaId::new("example.state")?,
            StateSchemaVersion::new(1)?,
            Arc::new(OutcomeHandler(Mode::Error)),
        )
        .with_fault_runtime(runtime);
        if listener_fails {
            registration = registration.with_listener(revision, Arc::new(FailOnFailedAfter));
        }
        let job =
            FlowJob::new(name, plan)?.with_custom_leaf_registration(id.clone(), registration)?;
        let (clock, ids, repository) = infrastructure();
        // One admission ID, then one per failed invocation (initial + retry).
        let limited = LimitedFailureIds {
            delegate: ids.as_ref(),
            remaining: AtomicUsize::new(3),
        };
        let events = UnknownDiagnosticSink::default();
        let (_, stop) = StopSource::new();
        let report = FlowLauncher::new(&repository, clock.as_ref(), &limited)
            .with_event_sink(&events)
            .launch(&job, &JobParameters::new(), &stop)
            .await?;
        assert_eq!(limited.remaining.load(Ordering::SeqCst), 0);
        assert!(matches!(report.outcome(), FlowExecutionOutcome::Failed(_)));
        assert_eq!(
            report.job_execution().metadata().status(),
            BatchStatus::Failed
        );
        assert_eq!(
            report.step_executions()[0].metadata().status(),
            BatchStatus::Failed
        );
        assert_eq!(
            report.step_executions()[0]
                .metadata()
                .failure()
                .map(oxide_batch::FailureSummary::category),
            Some(FailureCategory::UserComponent)
        );
        assert_eq!(report.listener_failures(), []);
        let fallback = events.missing_diagnostic_events();
        assert_eq!(fallback.len(), usize::from(listener_fails));
        for event in fallback {
            assert_eq!(event.job_execution_id(), report.job_execution().id());
            assert_eq!(event.source_node_id(), &id);
            assert_eq!(
                event.source_step_execution_id(),
                Some(report.step_executions()[0].id())
            );
        }
        let mut unit = repository.begin().await?;
        assert_eq!(
            unit.get_job_execution(report.job_execution().id()).await?,
            Some(report.job_execution().clone())
        );
        assert_eq!(
            unit.get_step_execution(report.step_executions()[0].id())
                .await?,
            Some(report.step_executions()[0].clone())
        );
        unit.rollback().await?;
    }
    Ok(())
}

#[tokio::test]
async fn custom_leaf_invalid_state_survives_listener_id_exhaustion() -> Result<(), Box<dyn Error>> {
    let policy = retry_policy()?;
    let revision = ComponentRevision::new("listener-v1")?;
    let (name, id, plan) = node(
        "custom-leaf-invalid-state-id-exhaustion",
        Some(revision.clone()),
        Some(policy.clone()),
    )?;
    let state = Arc::new(InMemoryFaultState::new_custom_leaf(
        policy.retry_state_limit(),
        RetryStateLimit::new(1)?,
    ));
    let runtime = FaultRuntime::new(
        policy,
        Arc::new(ImmediateSleeper),
        state,
        ChunkDeliveryMode::AtLeastOnce,
    )?;
    let registration = CustomLeafRegistration::new(
        CustomLeafKind::new("example.handler")?,
        ComponentRevision::new("handler-v1")?,
        StateSchemaId::new("example.state")?,
        StateSchemaVersion::new(1)?,
        Arc::new(OutcomeHandler(Mode::WrongState)),
    )
    .with_fault_runtime(runtime)
    .with_listener(revision, Arc::new(FailOnFailedAfter));
    let job = FlowJob::new(name, plan)?.with_custom_leaf_registration(id.clone(), registration)?;
    let (clock, ids, repository) = infrastructure();
    // One job boundary ID and one for invalid-state validation. The handler
    // returned Ok, so no fault classification summary was allocated.
    let limited = LimitedFailureIds {
        delegate: ids.as_ref(),
        remaining: AtomicUsize::new(2),
    };
    let events = UnknownDiagnosticSink::default();
    let (_, stop) = StopSource::new();
    let report = FlowLauncher::new(&repository, clock.as_ref(), &limited)
        .with_event_sink(&events)
        .launch(&job, &JobParameters::new(), &stop)
        .await?;
    assert_eq!(limited.remaining.load(Ordering::SeqCst), 0);
    assert_eq!(
        report.outcome(),
        &FlowExecutionOutcome::Failed(FlowFailure::CustomLeafState { node: id.clone() })
    );
    assert_eq!(
        report.job_execution().metadata().status(),
        BatchStatus::Failed
    );
    assert_eq!(
        report.step_executions()[0].metadata().status(),
        BatchStatus::Failed
    );
    assert_eq!(report.listener_failures(), []);
    let fallback = events.missing_diagnostic_events();
    assert_eq!(fallback.len(), 1);
    assert_eq!(fallback[0].job_execution_id(), report.job_execution().id());
    assert_eq!(fallback[0].source_node_id(), &id);
    assert_eq!(
        fallback[0].source_step_execution_id(),
        Some(report.step_executions()[0].id())
    );
    let mut unit = repository.begin().await?;
    assert_eq!(
        unit.get_job_execution(report.job_execution().id()).await?,
        Some(report.job_execution().clone())
    );
    let durable = unit
        .latest_flow_step(report.instance().id(), &id)
        .await?
        .ok_or("custom-leaf step missing")?;
    assert_eq!(durable.execution(), &report.step_executions()[0]);
    assert!(durable.context().is_none());
    unit.rollback().await?;
    Ok(())
}

// Reject the secondary listener ID, but allow the independently allocated
// job failure ID after the step commits. No fault policy reserves it early.
struct RejectSecondFailureId<'a> {
    delegate: &'a dyn oxide_batch::IdGenerator,
    calls: AtomicUsize,
}

impl oxide_batch::IdGenerator for RejectSecondFailureId<'_> {
    fn next_job_instance_id(
        &self,
    ) -> Result<oxide_batch::JobInstanceId, oxide_batch::IdGenerationError> {
        self.delegate.next_job_instance_id()
    }

    fn next_job_execution_id(
        &self,
    ) -> Result<oxide_batch::JobExecutionId, oxide_batch::IdGenerationError> {
        self.delegate.next_job_execution_id()
    }

    fn next_step_execution_id(
        &self,
    ) -> Result<oxide_batch::StepExecutionId, oxide_batch::IdGenerationError> {
        self.delegate.next_step_execution_id()
    }

    fn next_failure_id(&self) -> Result<oxide_batch::FailureId, oxide_batch::IdGenerationError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 1 {
            return Err(oxide_batch::IdGenerationError::Exhausted {
                kind: oxide_batch::IdentifierKind::Failure,
            });
        }
        self.delegate.next_failure_id()
    }
}

#[tokio::test]
async fn unclassified_leaf_failure_survives_missing_listener_id() -> Result<(), Box<dyn Error>> {
    for mode in [Mode::Error, Mode::WrongState] {
        let revision = ComponentRevision::new("listener-v1")?;
        let (name, id, plan) = node("unclassified-leaf-failure", Some(revision.clone()), None)?;
        let registration = CustomLeafRegistration::new(
            CustomLeafKind::new("example.handler")?,
            ComponentRevision::new("handler-v1")?,
            StateSchemaId::new("example.state")?,
            StateSchemaVersion::new(1)?,
            Arc::new(OutcomeHandler(mode)),
        )
        .with_listener(revision, Arc::new(FailOnFailedAfter));
        let job =
            FlowJob::new(name, plan)?.with_custom_leaf_registration(id.clone(), registration)?;
        let (clock, ids, repository) = infrastructure();
        let injected = RejectSecondFailureId {
            delegate: ids.as_ref(),
            calls: AtomicUsize::new(0),
        };
        let events = UnknownDiagnosticSink::default();
        let (_, stop) = StopSource::new();
        let report = FlowLauncher::new(&repository, clock.as_ref(), &injected)
            .with_event_sink(&events)
            .launch(&job, &JobParameters::new(), &stop)
            .await?;
        assert_eq!(injected.calls.load(Ordering::SeqCst), 3);
        let expected = match mode {
            Mode::Error => FlowFailure::Tasklet(TaskletFailure::Error),
            Mode::WrongState => FlowFailure::CustomLeafState { node: id.clone() },
            _ => unreachable!("only known-failure modes are tested"),
        };
        assert_eq!(report.outcome(), &FlowExecutionOutcome::Failed(expected));
        assert_eq!(
            report.job_execution().metadata().status(),
            BatchStatus::Failed
        );
        assert_eq!(
            report.step_executions()[0].metadata().status(),
            BatchStatus::Failed
        );
        assert_eq!(report.listener_failures(), []);
        let fallback = events.missing_diagnostic_events();
        assert_eq!(fallback.len(), 1);
        assert_eq!(fallback[0].job_execution_id(), report.job_execution().id());
        assert_eq!(fallback[0].source_node_id(), &id);
        assert_eq!(
            fallback[0].source_step_execution_id(),
            Some(report.step_executions()[0].id())
        );
        let mut unit = repository.begin().await?;
        assert_eq!(
            unit.get_job_execution(report.job_execution().id()).await?,
            Some(report.job_execution().clone())
        );
        let durable = unit
            .latest_flow_step(report.instance().id(), &id)
            .await?
            .ok_or("custom-leaf step missing")?;
        assert_eq!(durable.execution(), &report.step_executions()[0]);
        assert!(durable.context().is_none());
        unit.rollback().await?;
    }
    Ok(())
}

struct DiagnosticTasklet(bool);

impl oxide_batch::Tasklet for DiagnosticTasklet {
    fn execute<'a>(
        &'a self,
        _context: oxide_batch::TaskletContext<'a>,
    ) -> BoxFuture<'a, Result<TaskletOutcome, TaskletError>> {
        Box::pin(async move {
            if self.0 {
                Err(TaskletError::new())
            } else {
                Ok(TaskletOutcome::Completed)
            }
        })
    }
}

fn diagnostic_exhaustion_job(
    custom: bool,
    handler_fails: bool,
) -> Result<(FlowJob, oxide_batch::NodeId), Box<dyn Error>> {
    let name = JobName::new("secondary-listener-id-exhaustion")?;
    let id = oxide_batch::NodeId::new("work")?;
    let step_name = StepName::new("work")?;
    let first = ComponentRevision::new("listener-first")?;
    let second = ComponentRevision::new("listener-second")?;
    if custom {
        let leaf = CustomLeafNode::new(
            id.clone(),
            step_name,
            CustomLeafKind::new("example.handler")?,
            ComponentRevision::new("handler-v1")?,
            StateSchemaId::new("example.state")?,
            StateSchemaVersion::new(1)?,
        )
        .with_listener_revision(first.clone())
        .with_listener_revision(second.clone());
        let plan = FlowGraph::new(id.clone())
            .with_node(FlowNode::custom_leaf(leaf))
            .with_sequence(id.clone(), FlowTarget::Terminal(TerminalKind::Complete))?
            .compile(&name, DefinitionRevision::new("v1")?)?;
        let registration = CustomLeafRegistration::new(
            CustomLeafKind::new("example.handler")?,
            ComponentRevision::new("handler-v1")?,
            StateSchemaId::new("example.state")?,
            StateSchemaVersion::new(1)?,
            Arc::new(FailOnceHandler(AtomicUsize::new(1))),
        )
        .with_listener(
            first,
            Arc::new(FailFirstAfter {
                calls: AtomicUsize::new(0),
            }),
        )
        .with_listener(
            second,
            Arc::new(FailFirstAfter {
                calls: AtomicUsize::new(0),
            }),
        );
        let job =
            FlowJob::new(name, plan)?.with_custom_leaf_registration(id.clone(), registration)?;
        return Ok((job, id));
    }
    let tasklet_node = oxide_batch::StepNode::new(
        id.clone(),
        step_name.clone(),
        oxide_batch::StepComponents::Tasklet(ComponentRevision::new("handler-v1")?),
    );
    let plan = FlowGraph::new(id.clone())
        .with_node(FlowNode::step(tasklet_node))
        .with_sequence(id.clone(), FlowTarget::Terminal(TerminalKind::Complete))?
        .compile(&name, DefinitionRevision::new("v1")?)?;
    let mut bound_tasklet =
        oxide_batch::TaskletStep::new(step_name, Arc::new(DiagnosticTasklet(handler_fails)))
            .with_listener(Arc::new(FailFirstAfter {
                calls: AtomicUsize::new(0),
            }));
    if !handler_fails {
        bound_tasklet = bound_tasklet.with_listener(Arc::new(FailFirstAfter {
            calls: AtomicUsize::new(0),
        }));
    }
    let job = FlowJob::new(name, plan)?.with_tasklet_step(id.clone(), bound_tasklet)?;
    Ok((job, id))
}

#[tokio::test]
async fn secondary_listener_id_exhaustion_preserves_known_failure() -> Result<(), Box<dyn Error>> {
    // Ordinary handler failure, ordinary listener failure, custom-leaf listener failure.
    for (custom, handler_fails) in [(false, true), (false, false), (true, false)] {
        let (job, id) = diagnostic_exhaustion_job(custom, handler_fails)?;
        let (clock, ids, repository) = infrastructure();
        let injected = RejectSecondFailureId {
            delegate: ids.as_ref(),
            calls: AtomicUsize::new(0),
        };
        let events = UnknownDiagnosticSink::default();
        let (_, stop) = StopSource::new();
        let report = FlowLauncher::new(&repository, clock.as_ref(), &injected)
            .with_event_sink(&events)
            .launch(&job, &JobParameters::new(), &stop)
            .await?;
        assert_eq!(injected.calls.load(Ordering::SeqCst), 3);
        let expected = if handler_fails {
            FlowFailure::Tasklet(TaskletFailure::Error)
        } else {
            FlowFailure::Listener(TaskletFailure::ListenerError)
        };
        assert_eq!(report.outcome(), &FlowExecutionOutcome::Failed(expected));
        assert_eq!(
            report.job_execution().metadata().status(),
            BatchStatus::Failed
        );
        assert_eq!(
            report.step_executions()[0].metadata().status(),
            BatchStatus::Failed
        );
        assert!(report.step_executions()[0].metadata().failure().is_some());
        assert_eq!(
            report.listener_failures().len(),
            usize::from(!handler_fails)
        );
        if !handler_fails {
            let first = &report.listener_failures()[0];
            assert_eq!(first.phase(), oxide_batch::ListenerPhase::AfterStep);
            assert_eq!(first.registration_index(), 1);
            assert_eq!(first.kind(), oxide_batch::ListenerFailureKind::Error);
            assert_eq!(first.summary().category(), FailureCategory::UserComponent);
        }
        let fallback = events.missing_diagnostic_events();
        assert_eq!(fallback.len(), 1);
        assert_eq!(fallback[0].job_execution_id(), report.job_execution().id());
        assert_eq!(fallback[0].source_node_id(), &id);
        assert_eq!(
            fallback[0].source_step_execution_id(),
            Some(report.step_executions()[0].id())
        );
        let mut unit = repository.begin().await?;
        assert_eq!(
            unit.get_job_execution(report.job_execution().id()).await?,
            Some(report.job_execution().clone())
        );
        assert_eq!(
            unit.get_step_execution(report.step_executions()[0].id())
                .await?,
            Some(report.step_executions()[0].clone())
        );
        unit.rollback().await?;
    }
    Ok(())
}

// Derive the independent fixture owner and original no-checkpoint key
// without using the runtime's private retry-key helper.
fn initial_retry_identity(
    fingerprint: &[u8; 32],
    instance: oxide_batch::JobInstanceId,
    node: &oxide_batch::NodeId,
) -> (
    oxide_batch::RetryKey,
    oxide_batch::RetryKey,
    oxide_batch::RetryKey,
) {
    use oxide_batch::RetryKey;
    use sha2::{Digest, Sha256};
    let mut scope = Sha256::new();
    scope.update(b"oxide-batch.custom-leaf-retry-scope.v1\0");
    scope.update(32_u64.to_be_bytes());
    scope.update(fingerprint);
    scope.update(instance.get().to_be_bytes());
    scope.update((node.as_str().len() as u64).to_be_bytes());
    scope.update(node.as_str().as_bytes());
    let owner: [u8; 32] = scope.finalize().into();
    let derive = |digest: &[u8; 32]| {
        let mut hash = Sha256::new();
        hash.update(b"oxide-batch/retry-key/1");
        hash.update(digest);
        hash.update(11_u64.to_be_bytes());
        hash.update(b"custom-step");
        hash.update(FaultPhase::Process.as_str().as_bytes());
        hash.update([0]);
        hash.update([0_u8; 32]);
        hash.update(0_u64.to_be_bytes());
        RetryKey::from_bytes(hash.finalize().into())
    };
    (
        RetryKey::from_bytes(owner),
        derive(&owner),
        derive(fingerprint),
    )
}

async fn exercise_custom_leaf_retry_capacity(
    exhausted: bool,
    listener_fails: bool,
) -> Result<(), Box<dyn Error>> {
    let policy = retry_policy()?;
    let revision = ComponentRevision::new("listener-v1")?;
    let (name, id, plan) = node(
        "custom-leaf-uncertain-retry",
        listener_fails.then(|| revision.clone()),
        Some(policy.clone()),
    )?;
    let handler = Arc::new(RetryThenUncertainLeaf(AtomicUsize::new(0)));
    let fingerprint = *plan.fingerprint();
    let state = Arc::new(RetirementFailureStore::new(
        InMemoryFaultState::new_custom_leaf(
            policy.retry_state_limit(),
            RetryStateLimit::new(if exhausted { 1 } else { 8 })?,
        ),
        false,
        false,
    ));
    let runtime = FaultRuntime::new(
        policy,
        Arc::new(ImmediateSleeper),
        state.clone(),
        ChunkDeliveryMode::AtLeastOnce,
    )?;
    let mut registration = CustomLeafRegistration::new(
        CustomLeafKind::new("example.handler")?,
        ComponentRevision::new("handler-v1")?,
        StateSchemaId::new("example.state")?,
        StateSchemaVersion::new(1)?,
        handler.clone(),
    )
    .with_fault_runtime(runtime);
    if listener_fails {
        registration = registration.with_listener(revision, Arc::new(FailOnFailedAfter));
    }
    let job = FlowJob::new(name, plan)?.with_custom_leaf_registration(id.clone(), registration)?;
    let (clock, ids, repository) = infrastructure();
    let launcher = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref());
    let (_, stop) = StopSource::new();
    let first_params = JobParameters::new();
    let first = launcher.launch(&job, &first_params, &stop).await?;
    assert_eq!(first.outcome(), &FlowExecutionOutcome::Unknown);
    assert_eq!(
        first.job_execution().metadata().status(),
        BatchStatus::Unknown
    );
    assert_eq!(
        first.step_executions()[0].metadata().status(),
        BatchStatus::Unknown
    );
    assert_eq!(first.decisions(), []);
    assert_eq!(handler.0.load(Ordering::SeqCst), 2);
    assert_eq!(state.unresolved().await?, 1);
    let (a_owner, a_key, a_legacy) =
        initial_retry_identity(&fingerprint, first.instance().id(), &id);
    let mut unit = repository.begin().await?;
    let a = unit
        .latest_flow_step(first.instance().id(), &id)
        .await?
        .ok_or("A missing")?;
    assert_eq!(a.execution(), &first.step_executions()[0]);
    assert_eq!(a.execution().metadata().status(), BatchStatus::Unknown);
    assert_eq!(a.context().and_then(context_value), Some(7));
    unit.rollback().await?;
    assert_eq!(
        state
            .inner
            .custom_leaf_ordinal(a_owner, a_key, a_legacy)
            .await?,
        Some(RetryOrdinal::new(1)?)
    );
    assert_eq!(
        state.inner.pending_custom_leaf_retirement(a_owner).await?,
        None
    );
    assert_eq!(state.preparation_calls(), [] as [RetirementCall; 0]);
    assert_eq!(state.retirement_calls(), [] as [RetirementCall; 0]);
    assert!(matches!(
        launcher.launch(&job, &first_params, &stop).await,
        Err(oxide_batch::FlowRuntimeError::Repository(
            oxide_batch::RepositoryError::ExecutionAlreadyActive {
                status: BatchStatus::Unknown,
                ..
            }
        ))
    ));
    assert_eq!(handler.0.load(Ordering::SeqCst), 2);
    let mut second_params = JobParameters::new();
    second_params.insert(
        oxide_batch::ParameterName::new("instance")?,
        oxide_batch::JobParameter::new(
            oxide_batch::ParameterValue::from(2_u64),
            oxide_batch::ParameterRole::Identifying,
        ),
    )?;
    let events = UnknownDiagnosticSink::default();
    let second = if exhausted {
        // One ID for the job admission boundary and one for the handler fault.
        // Capacity rejection must not allocate a second handler diagnostic.
        let limited = LimitedFailureIds {
            delegate: ids.as_ref(),
            remaining: AtomicUsize::new(2),
        };
        let report = FlowLauncher::new(&repository, clock.as_ref(), &limited)
            .with_event_sink(&events)
            .launch(&job, &second_params, &stop)
            .await?;
        assert_eq!(limited.remaining.load(Ordering::SeqCst), 0);
        report
    } else {
        launcher.launch(&job, &second_params, &stop).await?
    };
    assert_ne!(first.instance().id(), second.instance().id());
    let (b_owner, b_key, b_legacy) =
        initial_retry_identity(&fingerprint, second.instance().id(), &id);
    assert_ne!(a_key, b_key);
    if exhausted {
        assert!(matches!(
            second.outcome(),
            FlowExecutionOutcome::Failed(FlowFailure::CustomLeafRetryAdmission {
                node,
                error: oxide_batch::FaultStateError::CapacityExhausted { max: 1 },
            }) if node == &id
        ));
        assert_eq!(
            second.job_execution().metadata().status(),
            BatchStatus::Failed
        );
        assert_eq!(
            second.step_executions()[0].metadata().status(),
            BatchStatus::Failed
        );
        assert_eq!(
            second
                .job_execution()
                .metadata()
                .failure()
                .map(oxide_batch::FailureSummary::category),
            Some(FailureCategory::TransientInfrastructure)
        );
        assert_eq!(second.decisions(), []);
        assert_eq!(second.listener_failures(), []);
        let fallback = events.missing_diagnostic_events();
        assert_eq!(fallback.len(), usize::from(listener_fails));
        for event in fallback {
            assert_eq!(event.job_execution_id(), second.job_execution().id());
            assert_eq!(event.source_node_id(), &id);
            assert_eq!(
                event.source_step_execution_id(),
                Some(second.step_executions()[0].id())
            );
        }
        let mut unit = repository.begin().await?;
        assert_eq!(
            unit.get_job_execution(second.job_execution().id()).await?,
            Some(second.job_execution().clone())
        );
        assert_eq!(
            unit.get_step_execution(second.step_executions()[0].id())
                .await?,
            Some(second.step_executions()[0].clone())
        );
        unit.rollback().await?;
        assert_eq!(handler.0.load(Ordering::SeqCst), 3);
        assert_eq!(state.unresolved().await?, 1);
        // The known failure is terminal; a subsequent admissible attempt
        // can complete without a retry reservation while A stays unresolved.
        let restarted = launcher.launch(&job, &second_params, &stop).await?;
        assert_eq!(restarted.outcome(), &FlowExecutionOutcome::Completed);
    } else {
        assert_eq!(second.outcome(), &FlowExecutionOutcome::Completed);
    }
    assert_eq!(handler.0.load(Ordering::SeqCst), 4);
    assert_eq!(
        state
            .inner
            .custom_leaf_ordinal(a_owner, a_key, a_legacy)
            .await?,
        Some(RetryOrdinal::new(1)?)
    );
    assert_eq!(
        state.inner.pending_custom_leaf_retirement(a_owner).await?,
        None
    );
    assert_eq!(
        state
            .inner
            .custom_leaf_ordinal(b_owner, b_key, b_legacy)
            .await?,
        None
    );
    assert_eq!(
        state.inner.pending_custom_leaf_retirement(b_owner).await?,
        None
    );
    assert!(
        state
            .preparation_calls()
            .iter()
            .all(|(owner, _)| *owner != a_owner)
    );
    let retired = state.retirement_calls();
    if exhausted {
        assert_eq!(retired, [] as [RetirementCall; 0]);
    } else {
        assert_eq!(retired.len(), 1);
        let (owner, proof) = retired[0];
        assert_eq!(owner, b_owner);
        assert_eq!(proof.key, b_key);
        assert_eq!(proof.job_execution_id, second.job_execution().id());
        assert_eq!(proof.step_execution_id, second.step_executions()[0].id());
        assert_eq!(
            proof.terminal_version,
            second.step_executions()[0].version()
        );
        assert_eq!(proof.terminal_status, Some(BatchStatus::Completed));
    }
    assert_eq!(state.bypass_calls.load(Ordering::SeqCst), 0);
    assert_eq!(state.unresolved().await?, 1);
    Ok(())
}

struct RetryAfterCapacityRelease(AtomicUsize);

impl CustomLeafHandler for RetryAfterCapacityRelease {
    fn execute<'a>(
        &'a self,
        _context: CustomLeafContext<'a>,
    ) -> BoxFuture<'a, Result<CustomLeafResult, TaskletError>> {
        Box::pin(async move {
            match self.0.fetch_add(1, Ordering::SeqCst) {
                0 | 2 | 3 => Err(TaskletError::new()),
                _ => Ok(CustomLeafResult::new(TaskletOutcome::Completed)
                    .with_state(crate_context(1).map_err(TaskletError::from_error)?)),
            }
        })
    }
}

#[tokio::test]
async fn capacity_rejected_instance_retries_after_proof_gated_release() -> Result<(), Box<dyn Error>>
{
    let policy = retry_policy()?;
    let (name, id, plan) = node("custom-leaf-capacity-release", None, Some(policy.clone()))?;
    let fingerprint = *plan.fingerprint();
    let store = Arc::new(RetirementFailureStore::new(
        InMemoryFaultState::new_custom_leaf(policy.retry_state_limit(), RetryStateLimit::new(1)?),
        true,
        false,
    ));
    let handler = Arc::new(RetryAfterCapacityRelease(AtomicUsize::new(0)));
    let runtime = FaultRuntime::new(
        policy,
        Arc::new(ImmediateSleeper),
        store.clone(),
        ChunkDeliveryMode::AtLeastOnce,
    )?;
    let job = FlowJob::new(name, plan)?.with_custom_leaf_registration(
        id.clone(),
        CustomLeafRegistration::new(
            CustomLeafKind::new("example.handler")?,
            ComponentRevision::new("handler-v1")?,
            StateSchemaId::new("example.state")?,
            StateSchemaVersion::new(1)?,
            handler.clone(),
        )
        .with_fault_runtime(runtime),
    )?;
    let (clock, ids, repository) = infrastructure();
    let launcher = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref());
    let (_, stop) = StopSource::new();
    let a_params = JobParameters::new();
    let a = launcher.launch(&job, &a_params, &stop).await?;
    assert!(matches!(
        a.outcome(),
        FlowExecutionOutcome::Failed(FlowFailure::CustomLeafRetryRetirement { .. })
    ));
    let (a_owner, a_key, a_legacy) = initial_retry_identity(&fingerprint, a.instance().id(), &id);
    let a_proof = store
        .inner
        .pending_custom_leaf_retirement(a_owner)
        .await?
        .ok_or("A intent missing")?;
    assert_eq!(a_proof.key, a_key);
    assert_eq!(handler.0.load(Ordering::SeqCst), 2);
    let mut b_params = JobParameters::new();
    b_params.insert(
        oxide_batch::ParameterName::new("instance")?,
        oxide_batch::JobParameter::new(
            oxide_batch::ParameterValue::from(2_u64),
            oxide_batch::ParameterRole::Identifying,
        ),
    )?;
    let b = launcher.launch(&job, &b_params, &stop).await?;
    assert!(matches!(
        b.outcome(),
        FlowExecutionOutcome::Failed(FlowFailure::CustomLeafRetryAdmission {
            error: oxide_batch::FaultStateError::CapacityExhausted { max: 1 },
            ..
        })
    ));
    assert_eq!(b.decisions(), []);
    assert_eq!(handler.0.load(Ordering::SeqCst), 3);
    let (b_owner, b_key, b_legacy) = initial_retry_identity(&fingerprint, b.instance().id(), &id);
    assert_eq!(
        store.inner.pending_custom_leaf_retirement(a_owner).await?,
        Some(a_proof)
    );
    assert_eq!(
        store
            .inner
            .custom_leaf_ordinal(b_owner, b_key, b_legacy)
            .await?,
        None
    );
    let mut unit = repository.begin().await?;
    let b_job = unit
        .get_job_execution(b.job_execution().id())
        .await?
        .ok_or("B job missing")?;
    let b_step = unit
        .get_step_execution(b.step_executions()[0].id())
        .await?
        .ok_or("B step missing")?;
    assert_eq!(b_job.metadata().status(), BatchStatus::Failed);
    assert_eq!(b_step.metadata().status(), BatchStatus::Failed);
    unit.rollback().await?;
    // Normal admission of A proves its known committed step and clears its
    // exact sealed intent. No UNKNOWN reservation or operator bypass is used.
    let recovered_a = launcher.launch(&job, &a_params, &stop).await?;
    assert_eq!(recovered_a.outcome(), &FlowExecutionOutcome::Completed);
    assert_eq!(handler.0.load(Ordering::SeqCst), 3);
    assert_eq!(store.retirement_calls(), vec![(a_owner, a_proof); 2]);
    assert_eq!(store.reservations.lock().expect("reservation log").len(), 1);
    assert_eq!(
        store
            .inner
            .custom_leaf_ordinal(a_owner, a_key, a_legacy)
            .await?,
        None
    );
    assert_eq!(store.unresolved().await?, 0);
    let restarted_b = launcher.launch(&job, &b_params, &stop).await?;
    assert_eq!(restarted_b.outcome(), &FlowExecutionOutcome::Completed);
    assert_eq!(restarted_b.instance().id(), b.instance().id());
    assert_eq!(handler.0.load(Ordering::SeqCst), 5);
    let retired = store.retirement_calls();
    assert_eq!(retired.len(), 3);
    assert_eq!(retired[2].0, b_owner);
    assert_eq!(retired[2].1.key, b_key);
    assert_eq!(
        retired[2].1.step_execution_id,
        restarted_b.step_executions()[0].id()
    );
    let reserved = store.reservations.lock().expect("reservation log").clone();
    assert_eq!(reserved.len(), 2);
    assert_eq!(reserved[1].0, b_owner);
    assert_eq!(reserved[1].1.key(), b_key);
    assert_eq!(reserved[1].1.ordinal(), RetryOrdinal::new(1)?);
    assert_eq!(
        store
            .inner
            .custom_leaf_ordinal(b_owner, b_key, b_legacy)
            .await?,
        None
    );
    assert_eq!(store.unresolved().await?, 0);
    assert_eq!(store.bypass_calls.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn custom_leaf_store_enforces_scope_and_total_limits() -> Result<(), Box<dyn Error>> {
    use oxide_batch::{FaultStateError, FaultStateStore, RetryKey, RetryOrdinal, RetryReservation};

    let store =
        InMemoryFaultState::new_custom_leaf(RetryStateLimit::new(1)?, RetryStateLimit::new(2)?);
    let owner_a = RetryKey::from_bytes([1; 32]);
    let owner_b = RetryKey::from_bytes([2; 32]);
    let owner_c = RetryKey::from_bytes([3; 32]);
    let key_a = RetryKey::from_bytes([4; 32]);
    let key_b = RetryKey::from_bytes([5; 32]);
    let key_c = RetryKey::from_bytes([6; 32]);
    let legacy = RetryKey::from_bytes([7; 32]);

    let ordinal = RetryOrdinal::new(1)?;
    let reservation = |key| {
        RetryReservation::new(
            key,
            FaultPhase::Process,
            FailureCategory::UserComponent,
            ordinal,
        )
    };

    store
        .reserve_custom_leaf(owner_a, reservation(key_a))
        .await?;
    assert_eq!(
        store.reserve_custom_leaf(owner_a, reservation(key_b)).await,
        Err(FaultStateError::CapacityExhausted { max: 1 }),
    );

    store
        .reserve_custom_leaf(owner_b, reservation(key_b))
        .await?;
    assert_eq!(store.unresolved().await?, 2);

    assert_eq!(
        store.reserve_custom_leaf(owner_c, reservation(key_c)).await,
        Err(FaultStateError::CapacityExhausted { max: 2 }),
    );
    assert_eq!(
        store.reserve_custom_leaf(owner_a, reservation(key_a)).await,
        Err(FaultStateError::StaleReservation),
    );
    let identity_a = store
        .custom_leaf_reservation_identity(owner_a, key_a)
        .await?
        .ok_or("reservation A missing")?;
    assert_eq!(
        store.complete_custom_leaf(owner_b, key_a, identity_a).await,
        Err(FaultStateError::StaleReservation),
    );
    assert_eq!(
        store.custom_leaf_ordinal(owner_a, key_a, legacy).await?,
        Some(ordinal),
    );
    assert_eq!(
        store.custom_leaf_ordinal(owner_b, key_b, key_a).await,
        Err(FaultStateError::Unavailable),
    );

    let identity_b = store
        .custom_leaf_reservation_identity(owner_b, key_b)
        .await?
        .ok_or("reservation B missing")?;
    store
        .complete_custom_leaf(owner_b, key_b, identity_b)
        .await?;
    store
        .reserve_custom_leaf(owner_c, reservation(key_c))
        .await?;

    assert_eq!(store.unresolved().await?, 2);
    assert_eq!(
        store.custom_leaf_ordinal(owner_a, key_a, legacy).await?,
        Some(ordinal),
    );
    assert_eq!(
        store.reserve(reservation(key_b)).await,
        Err(FaultStateError::Unavailable),
    );

    Ok(())
}

#[tokio::test]
async fn custom_leaf_rejects_unscoped_store_before_handler() -> Result<(), Box<dyn Error>> {
    let policy = retry_policy()?;
    let (name, id, plan) = node("custom-leaf-legacy-store", None, Some(policy.clone()))?;
    let handler = Arc::new(FailOnceHandler(AtomicUsize::new(0)));
    let runtime = FaultRuntime::new(
        policy.clone(),
        Arc::new(ImmediateSleeper),
        Arc::new(InMemoryFaultState::new(policy.retry_state_limit())),
        ChunkDeliveryMode::AtLeastOnce,
    )?;
    let registration = CustomLeafRegistration::new(
        CustomLeafKind::new("example.handler")?,
        ComponentRevision::new("handler-v1")?,
        StateSchemaId::new("example.state")?,
        StateSchemaVersion::new(1)?,
        handler.clone(),
    )
    .with_fault_runtime(runtime);

    let job = FlowJob::new(name, plan)?.with_custom_leaf_registration(id, registration)?;
    let (clock, ids, repository) = infrastructure();
    let launcher = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref());
    let (_, stop) = StopSource::new();

    assert!(matches!(
        launcher.launch(&job, &JobParameters::new(), &stop).await,
        Err(oxide_batch::FlowRuntimeError::Repository(
            oxide_batch::RepositoryError::Unavailable
        ))
    ));
    assert_eq!(handler.0.load(Ordering::SeqCst), 0);

    Ok(())
}

struct StopAndFailLeaf {
    calls: AtomicUsize,
    stop_after_retry: bool,
}

impl CustomLeafHandler for StopAndFailLeaf {
    fn execute<'a>(
        &'a self,
        _context: CustomLeafContext<'a>,
    ) -> BoxFuture<'a, Result<CustomLeafResult, TaskletError>> {
        Box::pin(async move {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if self.stop_after_retry && call == 1 {
                Ok(CustomLeafResult::new(TaskletOutcome::Stopped))
            } else {
                Err(TaskletError::new())
            }
        })
    }
}

struct StopOnceSleeper(AtomicUsize);

impl BackoffSleeper for StopOnceSleeper {
    fn sleep<'a>(&'a self, _delay: Duration, stop: &'a StopToken) -> BoxFuture<'a, BackoffOutcome> {
        Box::pin(async move {
            if self.0.fetch_add(1, Ordering::SeqCst) == 0 || stop.is_stop_requested() {
                BackoffOutcome::Stopped
            } else {
                BackoffOutcome::Elapsed
            }
        })
    }
}

#[tokio::test]
async fn custom_leaf_stop_restart_preserves_reserved_retry_budget() -> Result<(), Box<dyn Error>> {
    for stop_after_retry in [false, true] {
        let policy = retry_policy()?;
        let (name, id, plan) = node(
            "custom-leaf-stop-restart-budget",
            None,
            Some(policy.clone()),
        )?;
        let handler = Arc::new(StopAndFailLeaf {
            calls: AtomicUsize::new(0),
            stop_after_retry,
        });
        let sleeper: Arc<dyn BackoffSleeper> = if stop_after_retry {
            Arc::new(ImmediateSleeper)
        } else {
            Arc::new(StopOnceSleeper(AtomicUsize::new(0)))
        };
        let state: Arc<dyn oxide_batch::FaultStateStore> =
            Arc::new(InMemoryFaultState::new_custom_leaf(
                policy.retry_state_limit(),
                RetryStateLimit::new(8)?,
            ));
        let runtime = FaultRuntime::new(
            policy,
            sleeper,
            Arc::clone(&state),
            ChunkDeliveryMode::AtLeastOnce,
        )?;
        let registration = CustomLeafRegistration::new(
            CustomLeafKind::new("example.handler")?,
            ComponentRevision::new("handler-v1")?,
            StateSchemaId::new("example.state")?,
            StateSchemaVersion::new(1)?,
            handler.clone(),
        )
        .with_fault_runtime(runtime);

        let job = FlowJob::new(name, plan)?.with_custom_leaf_registration(id, registration)?;
        let (clock, ids, repository) = infrastructure();
        let launcher = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref());
        let parameters = JobParameters::new();
        let (_, first_stop) = StopSource::new();

        let first = launcher.launch(&job, &parameters, &first_stop).await?;
        assert_eq!(first.outcome(), &FlowExecutionOutcome::Stopped);
        let first_calls = if stop_after_retry { 2 } else { 1 };
        assert_eq!(handler.calls.load(Ordering::SeqCst), first_calls);
        assert_eq!(state.unresolved().await?, 1);

        let (_, restart_stop) = StopSource::new();
        let second = launcher.launch(&job, &parameters, &restart_stop).await?;

        assert_eq!(first.instance().id(), second.instance().id());
        assert!(matches!(second.outcome(), FlowExecutionOutcome::Failed(_)));
        assert_eq!(
            handler.calls.load(Ordering::SeqCst),
            first_calls + 1,
            "the consumed retry budget must not be reset"
        );
        assert_eq!(state.unresolved().await?, 1);
    }

    Ok(())
}

#[tokio::test]
async fn custom_leaf_legacy_admission_finalizes_job_before_reconciliation()
-> Result<(), Box<dyn Error>> {
    use oxide_batch::{FaultStateStore, RetryKey, RetryOrdinal, RetryReservation};
    use sha2::{Digest, Sha256};

    let policy = retry_policy()?;
    let (name, id, plan) = node("custom-leaf-legacy-admission", None, Some(policy.clone()))?;
    // Reproduce the exact legacy key format with no prior checkpoint. The
    // explicit fixture owner is not an inferred owner of legacy production data.
    let step_name = StepName::new("custom-step")?;
    let mut hash = Sha256::new();
    hash.update(b"oxide-batch/retry-key/1");
    hash.update(plan.fingerprint());
    hash.update((step_name.as_str().len() as u64).to_be_bytes());
    hash.update(step_name.as_str().as_bytes());
    hash.update(FaultPhase::Process.as_str().as_bytes());
    hash.update([0]);
    hash.update([0_u8; 32]);
    hash.update(0_u64.to_be_bytes());
    let legacy = RetryKey::from_bytes(hash.finalize().into());
    let fixture_owner = RetryKey::from_bytes([91; 32]);
    let store = Arc::new(InMemoryFaultState::new_custom_leaf(
        policy.retry_state_limit(),
        RetryStateLimit::new(8)?,
    ));
    let reservation = RetryReservation::new(
        legacy,
        FaultPhase::Process,
        FailureCategory::UserComponent,
        RetryOrdinal::new(1)?,
    );
    store
        .reserve_custom_leaf(fixture_owner, reservation)
        .await?;
    let handler = Arc::new(FailOnceHandler(AtomicUsize::new(0)));
    let runtime = FaultRuntime::new(
        policy.clone(),
        Arc::new(ImmediateSleeper),
        store.clone(),
        ChunkDeliveryMode::AtLeastOnce,
    )?;
    let registration = CustomLeafRegistration::new(
        CustomLeafKind::new("example.handler")?,
        ComponentRevision::new("handler-v1")?,
        StateSchemaId::new("example.state")?,
        StateSchemaVersion::new(1)?,
        handler.clone(),
    )
    .with_fault_runtime(runtime);
    let source_definition = plan.definition_identity().clone();
    let job = FlowJob::new(name.clone(), plan)?
        .with_custom_leaf_registration(id.clone(), registration)?;
    let (clock, ids, repository) = infrastructure();
    let launcher = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref());
    let parameters = JobParameters::new();
    let (_, stop) = StopSource::new();

    let first = launcher.launch(&job, &parameters, &stop).await;
    assert!(
        first.is_ok(),
        "admission rejection must finalize job: {:?}",
        first.as_ref().err()
    );
    let first = first?;
    assert!(matches!(
        first.outcome(),
        FlowExecutionOutcome::Failed(FlowFailure::CustomLeafRetryAdmission {
            node,
            error: oxide_batch::FaultStateError::Unavailable,
        }) if node == &id
    ));
    assert_eq!(
        first.job_execution().metadata().status(),
        BatchStatus::Failed
    );
    assert_eq!(first.step_executions(), []);
    assert_eq!(first.decisions(), []);
    assert_eq!(handler.0.load(Ordering::SeqCst), 0);
    assert_eq!(store.unresolved().await?, 1);
    let mut unit = repository.begin().await?;
    let persisted = unit
        .get_job_execution(first.job_execution().id())
        .await?
        .ok_or("missing rejected job execution")?;
    assert_eq!(persisted.metadata().status(), BatchStatus::Failed);
    unit.rollback().await?;

    // A second rejection must not leave an active job or retire the key.
    let second = launcher.launch(&job, &parameters, &stop).await?;
    assert_eq!(second.instance().id(), first.instance().id());
    assert_eq!(
        second.job_execution().metadata().status(),
        BatchStatus::Failed
    );
    assert_eq!(second.step_executions(), []);
    assert_eq!(handler.0.load(Ordering::SeqCst), 0);
    assert_eq!(store.unresolved().await?, 1);

    // A new fingerprint and step name must not evade a source legacy key.
    let target_plan = FlowGraph::new(id.clone())
        .with_node(FlowNode::custom_leaf(
            CustomLeafNode::new(
                id.clone(),
                StepName::new("renamed-custom-step")?,
                CustomLeafKind::new("example.handler")?,
                ComponentRevision::new("handler-v1")?,
                StateSchemaId::new("example.state")?,
                StateSchemaVersion::new(1)?,
            )
            .with_fault_policy(policy.clone()),
        ))
        .with_sequence(id.clone(), FlowTarget::Terminal(TerminalKind::Complete))?
        .compile(&name, DefinitionRevision::new("v2")?)?;
    let edge = oxide_batch::DefinitionUpgrade::transformed(
        oxide_batch::DefinitionUpgradeKey::new("legacy-upgrade")?,
        oxide_batch::DefinitionUpgradeRevision::new("edge-v1")?,
        source_definition,
        target_plan.definition_identity().clone(),
        [oxide_batch::DefinitionNodeUpgrade::new(
            id.clone(),
            id.clone(),
        )],
        [],
    )?;
    let selected = oxide_batch::DefinitionUpgradeExecution::new(edge.clone(), [])?;
    let target = FlowJob::new(name.clone(), target_plan)?.with_custom_leaf_registration(
        id.clone(),
        CustomLeafRegistration::new(
            CustomLeafKind::new("example.handler")?,
            ComponentRevision::new("handler-v1")?,
            StateSchemaId::new("example.state")?,
            StateSchemaVersion::new(1)?,
            handler.clone(),
        )
        .with_fault_runtime(FaultRuntime::new(
            policy,
            Arc::new(ImmediateSleeper),
            store.clone(),
            ChunkDeliveryMode::AtLeastOnce,
        )?),
    )?;
    let mut unit = repository.begin().await?;
    unit.register_definition_upgrade(&name, &edge).await?;
    unit.commit().await?;
    let result = launcher
        .launch_compatible(&target, &selected, &parameters, &stop)
        .await;
    assert!(matches!(
        result,
        Err(oxide_batch::FlowRuntimeError::DefinitionUpgradeRetirementBlocked {
            node,
            error: oxide_batch::FaultStateError::Unavailable,
        }) if node == id
    ));
    assert_eq!(handler.0.load(Ordering::SeqCst), 0);
    assert_eq!(store.unresolved().await?, 1);
    let mut unit = repository.begin().await?;
    assert_eq!(
        unit.latest_job_execution(first.instance().id())
            .await?
            .as_ref(),
        Some(second.job_execution())
    );
    assert!(
        unit.latest_flow_step(first.instance().id(), &id)
            .await?
            .is_none()
    );
    unit.rollback().await?;

    // Only the test fixture knows this explicit owner and resolved disposition.
    // The runtime does not migrate, clear, or infer ownership of legacy keys.
    let identity = store
        .custom_leaf_reservation_identity(fixture_owner, legacy)
        .await?
        .ok_or("legacy reservation missing")?;
    store
        .complete_custom_leaf(fixture_owner, legacy, identity)
        .await?;
    let recovered = launcher.launch(&job, &parameters, &stop).await?;
    assert_eq!(recovered.instance().id(), first.instance().id());
    assert_eq!(recovered.outcome(), &FlowExecutionOutcome::Completed);
    assert_eq!(handler.0.load(Ordering::SeqCst), 2);
    assert_eq!(store.unresolved().await?, 0);
    Ok(())
}

type RetirementCall = (oxide_batch::RetryKey, oxide_batch::CustomLeafRetirement);

struct RetirementFailureStore {
    inner: InMemoryFaultState,
    completion_calls: AtomicUsize,
    bypass_calls: AtomicUsize,
    prepared: Mutex<Vec<RetirementCall>>,
    retired: Mutex<Vec<RetirementCall>>,
    reservations: Mutex<Vec<(oxide_batch::RetryKey, oxide_batch::RetryReservation)>>,
    reload_at_retirement: Mutex<Vec<Option<oxide_batch::StepExecution>>>,
    observed_repository: Mutex<Option<InMemoryJobRepository>>,
    fail_first_removal: bool,
    lose_ack: bool,
    tamper_recovery: AtomicBool,
}

impl RetirementFailureStore {
    fn new(inner: InMemoryFaultState, fail_first_removal: bool, lose_ack: bool) -> Self {
        Self {
            inner,
            completion_calls: AtomicUsize::new(0),
            bypass_calls: AtomicUsize::new(0),
            prepared: Mutex::new(Vec::new()),
            retired: Mutex::new(Vec::new()),
            reservations: Mutex::new(Vec::new()),
            reload_at_retirement: Mutex::new(Vec::new()),
            observed_repository: Mutex::new(None),
            fail_first_removal,
            lose_ack,
            tamper_recovery: AtomicBool::new(false),
        }
    }

    fn retirement_calls(&self) -> Vec<RetirementCall> {
        self.retired.lock().expect("retirement log").clone()
    }

    fn preparation_calls(&self) -> Vec<RetirementCall> {
        self.prepared.lock().expect("preparation log").clone()
    }
}

impl oxide_batch::FaultStateStore for RetirementFailureStore {
    fn reserved_ordinal(
        &self,
        key: oxide_batch::RetryKey,
    ) -> BoxFuture<'_, Result<Option<oxide_batch::RetryOrdinal>, oxide_batch::FaultStateError>>
    {
        self.inner.reserved_ordinal(key)
    }

    fn reserve(
        &self,
        reservation: oxide_batch::RetryReservation,
    ) -> BoxFuture<'_, Result<(), oxide_batch::FaultStateError>> {
        self.inner.reserve(reservation)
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

    fn validate_custom_leaf(
        &self,
        limit: RetryStateLimit,
    ) -> Result<(), oxide_batch::FaultStateError> {
        self.inner.validate_custom_leaf(limit)
    }

    fn custom_leaf_ordinal(
        &self,
        scope: oxide_batch::RetryKey,
        key: oxide_batch::RetryKey,
        legacy_key: oxide_batch::RetryKey,
    ) -> BoxFuture<'_, Result<Option<oxide_batch::RetryOrdinal>, oxide_batch::FaultStateError>>
    {
        self.inner.custom_leaf_ordinal(scope, key, legacy_key)
    }

    fn reserve_custom_leaf(
        &self,
        scope: oxide_batch::RetryKey,
        reservation: oxide_batch::RetryReservation,
    ) -> BoxFuture<'_, Result<(), oxide_batch::FaultStateError>> {
        Box::pin(async move {
            self.inner.reserve_custom_leaf(scope, reservation).await?;
            self.reservations
                .lock()
                .expect("reservation log")
                .push((scope, reservation));
            Ok(())
        })
    }

    fn has_custom_leaf_reservations(
        &self,
        scope: oxide_batch::RetryKey,
    ) -> BoxFuture<'_, Result<bool, oxide_batch::FaultStateError>> {
        self.inner.has_custom_leaf_reservations(scope)
    }

    fn pending_custom_leaf_retirement(
        &self,
        scope: oxide_batch::RetryKey,
    ) -> BoxFuture<
        '_,
        Result<Option<oxide_batch::CustomLeafRetirement>, oxide_batch::FaultStateError>,
    > {
        Box::pin(async move {
            let pending = self.inner.pending_custom_leaf_retirement(scope).await?;
            Ok(pending.map(|mut proof| {
                if self.tamper_recovery.load(Ordering::SeqCst) {
                    proof.checkpoint_key = oxide_batch::RetryKey::from_bytes([99; 32]);
                }
                proof
            }))
        })
    }

    fn prepare_custom_leaf_retirement(
        &self,
        scope: oxide_batch::RetryKey,
        proof: oxide_batch::CustomLeafRetirement,
    ) -> BoxFuture<'_, Result<bool, oxide_batch::FaultStateError>> {
        self.prepared
            .lock()
            .expect("preparation log")
            .push((scope, proof));
        self.inner.prepare_custom_leaf_retirement(scope, proof)
    }

    fn retire_custom_leaf(
        &self,
        scope: oxide_batch::RetryKey,
        proof: oxide_batch::CustomLeafRetirement,
    ) -> BoxFuture<'_, Result<(), oxide_batch::FaultStateError>> {
        Box::pin(async move {
            self.retired
                .lock()
                .expect("retirement log")
                .push((scope, proof));
            let reload = self
                .observed_repository
                .lock()
                .expect("repository observer")
                .as_ref()
                .and_then(InMemoryJobRepository::observed_terminal_step_reload);
            self.reload_at_retirement
                .lock()
                .expect("reload log")
                .push(reload);
            if self.completion_calls.fetch_add(1, Ordering::SeqCst) == 0 && self.fail_first_removal
            {
                if self.lose_ack {
                    self.inner.retire_custom_leaf(scope, proof).await?;
                }
                return Err(oxide_batch::FaultStateError::Unavailable);
            }
            self.inner.retire_custom_leaf(scope, proof).await
        })
    }

    fn custom_leaf_reservation_identity(
        &self,
        scope: oxide_batch::RetryKey,
        key: oxide_batch::RetryKey,
    ) -> BoxFuture<
        '_,
        Result<Option<oxide_batch::CustomLeafReservationIdentity>, oxide_batch::FaultStateError>,
    > {
        self.inner.custom_leaf_reservation_identity(scope, key)
    }

    fn complete_custom_leaf(
        &self,
        _scope: oxide_batch::RetryKey,
        _key: oxide_batch::RetryKey,
        _identity: oxide_batch::CustomLeafReservationIdentity,
    ) -> BoxFuture<'_, Result<(), oxide_batch::FaultStateError>> {
        self.bypass_calls.fetch_add(1, Ordering::SeqCst);
        panic!("runtime bypassed proof-gated retirement")
    }
}

struct RetryThenCheckpointLeaf(AtomicUsize);

impl CustomLeafHandler for RetryThenCheckpointLeaf {
    fn execute<'a>(
        &'a self,
        _context: CustomLeafContext<'a>,
    ) -> BoxFuture<'a, Result<CustomLeafResult, TaskletError>> {
        Box::pin(async move {
            if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(TaskletError::new())
            } else {
                Ok(CustomLeafResult::new(TaskletOutcome::Completed)
                    .with_state(crate_context(1).map_err(TaskletError::from_error)?))
            }
        })
    }
}

#[tokio::test]
async fn compatible_upgrade_checks_all_charged_source_reservations_before_publication()
-> Result<(), Box<dyn Error>> {
    use oxide_batch::{
        DefinitionNodeUpgrade, DefinitionUpgrade, DefinitionUpgradeExecution, DefinitionUpgradeKey,
        DefinitionUpgradeRevision, FaultStateError, FlowRuntimeError, NodeId, RetryKey,
    };
    use sha2::{Digest, Sha256};

    for (lose_ack, stopped) in [(false, false), (true, false), (false, true)] {
        let policy = retry_policy()?;
        let (name, id, source_plan) =
            node("custom-leaf-upgrade-retirement", None, Some(policy.clone()))?;
        let store = Arc::new(RetirementFailureStore::new(
            InMemoryFaultState::new_custom_leaf(
                policy.retry_state_limit(),
                RetryStateLimit::new(1)?,
            ),
            true,
            lose_ack,
        ));
        let handler = Arc::new(RetryThenCheckpointLeaf(AtomicUsize::new(0)));
        let registration =
            |sleeper: Arc<dyn BackoffSleeper>| -> Result<CustomLeafRegistration, Box<dyn Error>> {
                Ok(CustomLeafRegistration::new(
                    CustomLeafKind::new("example.handler")?,
                    ComponentRevision::new("handler-v1")?,
                    StateSchemaId::new("example.state")?,
                    StateSchemaVersion::new(1)?,
                    handler.clone(),
                )
                .with_fault_runtime(FaultRuntime::new(
                    policy.clone(),
                    sleeper,
                    store.clone(),
                    ChunkDeliveryMode::AtLeastOnce,
                )?))
            };
        let source_definition = source_plan.definition_identity().clone();
        let source = FlowJob::new(name.clone(), source_plan)?.with_custom_leaf_registration(
            id.clone(),
            registration(if stopped {
                Arc::new(StopOnceSleeper(AtomicUsize::new(0)))
            } else {
                Arc::new(ImmediateSleeper)
            })?,
        )?;
        let downstream = NodeId::new("downstream")?;
        let target_plan = FlowGraph::new(id.clone())
            .with_node(FlowNode::custom_leaf(
                CustomLeafNode::new(
                    id.clone(),
                    StepName::new("custom-step")?,
                    CustomLeafKind::new("example.handler")?,
                    ComponentRevision::new("handler-v1")?,
                    StateSchemaId::new("example.state")?,
                    StateSchemaVersion::new(1)?,
                )
                .with_fault_policy(policy.clone()),
            ))
            .with_node(FlowNode::custom_leaf(CustomLeafNode::new(
                downstream.clone(),
                StepName::new("downstream-step")?,
                CustomLeafKind::new("example.handler")?,
                ComponentRevision::new("handler-v1")?,
                StateSchemaId::new("example.state")?,
                StateSchemaVersion::new(1)?,
            )))
            .with_sequence(id.clone(), FlowTarget::Node(downstream.clone()))?
            .with_sequence(
                downstream.clone(),
                FlowTarget::Terminal(TerminalKind::Complete),
            )?
            .compile(&name, DefinitionRevision::new("v2")?)?;
        let edge = DefinitionUpgrade::transformed(
            DefinitionUpgradeKey::new("retirement-upgrade")?,
            DefinitionUpgradeRevision::new("edge-v1")?,
            source_definition.clone(),
            target_plan.definition_identity().clone(),
            [DefinitionNodeUpgrade::new(id.clone(), id.clone())],
            [],
        )?;
        let selected = DefinitionUpgradeExecution::new(edge.clone(), [])?;
        let downstream_calls = Arc::new(AtomicUsize::new(0));
        let target = FlowJob::new(name.clone(), target_plan)?
            .with_custom_leaf_registration(id.clone(), registration(Arc::new(ImmediateSleeper))?)?
            .with_custom_leaf_registration(
                downstream,
                CustomLeafRegistration::new(
                    CustomLeafKind::new("example.handler")?,
                    ComponentRevision::new("handler-v1")?,
                    StateSchemaId::new("example.state")?,
                    StateSchemaVersion::new(1)?,
                    Arc::new(StatefulHandler {
                        seen: Arc::new(Mutex::new(Vec::new())),
                        next: Arc::clone(&downstream_calls),
                    }),
                ),
            )?;
        let (clock, ids, repository) = infrastructure();
        let launcher = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref());
        let parameters = JobParameters::new();
        let (_, stop) = StopSource::new();
        let first = launcher.launch(&source, &parameters, &stop).await?;
        if stopped {
            assert_eq!(first.outcome(), &FlowExecutionOutcome::Stopped);
            assert_eq!(
                first.job_execution().metadata().status(),
                BatchStatus::Stopped
            );
        } else {
            assert!(matches!(
                first.outcome(),
                FlowExecutionOutcome::Failed(FlowFailure::CustomLeafRetryRetirement { .. })
            ));
            assert_eq!(
                first.job_execution().metadata().status(),
                BatchStatus::Failed
            );
        }
        let source_calls = if stopped { 1 } else { 2 };
        assert_eq!(handler.0.load(Ordering::SeqCst), source_calls);
        let instance_id = first.instance().id();
        let mut hash = Sha256::new();
        hash.update(b"oxide-batch.custom-leaf-retry-scope.v1\0");
        hash.update(32_u64.to_be_bytes());
        hash.update(source_definition.manifest_digest());
        hash.update(instance_id.get().to_be_bytes());
        hash.update((id.as_str().len() as u64).to_be_bytes());
        hash.update(id.as_str().as_bytes());
        let owner = RetryKey::from_bytes(hash.finalize().into());
        let pending = store.inner.pending_custom_leaf_retirement(owner).await?;
        assert_eq!(pending.is_some(), !lose_ack && !stopped);
        assert_eq!(
            store.inner.has_custom_leaf_reservations(owner).await?,
            !lose_ack
        );
        let (_, original, legacy) =
            initial_retry_identity(source_definition.manifest_digest(), instance_id, &id);
        if stopped {
            assert_eq!(
                store
                    .inner
                    .custom_leaf_ordinal(owner, original, legacy)
                    .await?,
                Some(RetryOrdinal::new(1)?)
            );
        }
        if let Some(proof) = pending {
            assert_eq!(proof.job_execution_id, first.job_execution().id());
            assert_eq!(proof.step_execution_id, first.step_executions()[0].id());
            assert_eq!(proof.terminal_status, Some(BatchStatus::Completed));
        }
        let mut unit = repository.begin().await?;
        unit.register_definition_upgrade(&name, &edge).await?;
        unit.commit().await?;
        if lose_ack {
            // Scoped retirement completed, but a foreign owner retains a
            // legacy key from the committed source checkpoint.
            let mut inspect = repository.begin().await?;
            let source_state = inspect
                .latest_flow_step(instance_id, &id)
                .await?
                .ok_or("source checkpoint missing")?;
            inspect.rollback().await?;
            let source_context = source_state.context().ok_or("source context missing")?;
            let digest: [u8; 32] = Sha256::digest(source_context.to_json()?).into();
            let mut hash = Sha256::new();
            hash.update(b"oxide-batch/retry-key/1");
            hash.update(source_definition.manifest_digest());
            hash.update(11_u64.to_be_bytes());
            hash.update(b"custom-step");
            hash.update(FaultPhase::Process.as_str().as_bytes());
            hash.update([0]);
            hash.update(digest);
            hash.update(0_u64.to_be_bytes());
            let legacy = RetryKey::from_bytes(hash.finalize().into());
            let fixture_owner = RetryKey::from_bytes([92; 32]);
            store
                .inner
                .reserve_custom_leaf(
                    fixture_owner,
                    oxide_batch::RetryReservation::new(
                        legacy,
                        FaultPhase::Process,
                        FailureCategory::UserComponent,
                        RetryOrdinal::new(1)?,
                    ),
                )
                .await?;
            let rejected = launcher
                .launch_compatible(&target, &selected, &parameters, &stop)
                .await;
            assert!(matches!(
                rejected,
                Err(FlowRuntimeError::DefinitionUpgradeRetirementBlocked {
                    node, error: FaultStateError::Unavailable,
                }) if node == id
            ));
            assert_eq!(handler.0.load(Ordering::SeqCst), source_calls);
            assert_eq!(downstream_calls.load(Ordering::SeqCst), 0);
            assert_eq!(store.unresolved().await?, 1);
            let mut inspect = repository.begin().await?;
            assert_eq!(
                inspect.latest_job_execution(instance_id).await?.as_ref(),
                Some(first.job_execution())
            );
            let current = inspect
                .latest_flow_step(instance_id, &id)
                .await?
                .ok_or("source checkpoint missing after rejection")?;
            assert_eq!(current.execution(), source_state.execution());
            assert_eq!(current.context(), source_state.context());
            inspect.rollback().await?;
            let identity = store
                .inner
                .custom_leaf_reservation_identity(fixture_owner, legacy)
                .await?
                .ok_or("source legacy reservation missing")?;
            store
                .inner
                .complete_custom_leaf(fixture_owner, legacy, identity)
                .await?;
        }
        let result = launcher
            .launch_compatible(&target, &selected, &parameters, &stop)
            .await;
        if lose_ack {
            let upgraded = result?;
            assert_eq!(upgraded.outcome(), &FlowExecutionOutcome::Completed);
            assert_eq!(upgraded.instance().id(), instance_id);
            assert_eq!(downstream_calls.load(Ordering::SeqCst), 1);
        } else {
            assert!(
                matches!(result, Err(FlowRuntimeError::DefinitionUpgradeRetirementBlocked {
                node, error: FaultStateError::StaleReservation,
            }) if node == id)
            );
            assert_eq!(downstream_calls.load(Ordering::SeqCst), 0);
            let mut unit = repository.begin().await?;
            let latest = unit
                .latest_job_execution(instance_id)
                .await?
                .ok_or("source job missing")?;
            assert_eq!(&latest, first.job_execution());
            let state = unit
                .latest_flow_step(instance_id, &id)
                .await?
                .ok_or("source step missing")?;
            assert_eq!(state.execution(), &first.step_executions()[0]);
            assert_eq!(
                state.context().and_then(context_value),
                if stopped { None } else { Some(1) }
            );
            unit.rollback().await?;
            assert_eq!(
                store.inner.pending_custom_leaf_retirement(owner).await?,
                pending
            );
        }
        assert_eq!(handler.0.load(Ordering::SeqCst), source_calls);
        assert_eq!(
            store.completion_calls.load(Ordering::SeqCst),
            usize::from(!stopped)
        );
        assert_eq!(
            store.inner.has_custom_leaf_reservations(owner).await?,
            !lose_ack
        );
        assert_eq!(store.unresolved().await?, u32::from(!lose_ack));
    }
    Ok(())
}

#[tokio::test]
async fn custom_leaf_retirement_failure_preserves_checkpoint_and_allows_recovery()
-> Result<(), Box<dyn Error>> {
    exercise_retirement_recovery(RetirementFault::Removal).await
}

#[tokio::test]
async fn custom_leaf_retirement_lost_ack_does_not_replay_handler() -> Result<(), Box<dyn Error>> {
    exercise_retirement_recovery(RetirementFault::RemovalAck).await
}

#[tokio::test]
async fn custom_leaf_retirement_terminal_commit_lost_ack_is_inspected() -> Result<(), Box<dyn Error>>
{
    exercise_retirement_recovery(RetirementFault::TerminalAck).await
}

#[tokio::test]
async fn custom_leaf_retirement_terminal_commit_failure_retains_reservation()
-> Result<(), Box<dyn Error>> {
    exercise_retirement_recovery(RetirementFault::TerminalCommit).await
}

#[derive(Clone, Copy)]
enum RetirementFault {
    Removal,
    RemovalAck,
    TerminalAck,
    TerminalCommit,
    DiagnosticExhaustion,
}

struct LimitedFailureIds<'a> {
    delegate: &'a dyn oxide_batch::IdGenerator,
    remaining: AtomicUsize,
}

impl oxide_batch::IdGenerator for LimitedFailureIds<'_> {
    fn next_job_instance_id(
        &self,
    ) -> Result<oxide_batch::JobInstanceId, oxide_batch::IdGenerationError> {
        self.delegate.next_job_instance_id()
    }

    fn next_job_execution_id(
        &self,
    ) -> Result<oxide_batch::JobExecutionId, oxide_batch::IdGenerationError> {
        self.delegate.next_job_execution_id()
    }

    fn next_step_execution_id(
        &self,
    ) -> Result<oxide_batch::StepExecutionId, oxide_batch::IdGenerationError> {
        self.delegate.next_step_execution_id()
    }

    fn next_failure_id(&self) -> Result<oxide_batch::FailureId, oxide_batch::IdGenerationError> {
        self.remaining
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |count| {
                count.checked_sub(1)
            })
            .map_err(|_| oxide_batch::IdGenerationError::Exhausted {
                kind: oxide_batch::IdentifierKind::Failure,
            })?;
        self.delegate.next_failure_id()
    }
}

#[tokio::test]
async fn custom_leaf_retry_boundary_has_preallocated_failure_id() -> Result<(), Box<dyn Error>> {
    exercise_retirement_recovery(RetirementFault::DiagnosticExhaustion).await
}

async fn exercise_retirement_recovery(fault: RetirementFault) -> Result<(), Box<dyn Error>> {
    let lose_ack = matches!(fault, RetirementFault::RemovalAck);
    let policy = retry_policy()?;
    let (name, id, plan) = node(
        "custom-leaf-retirement-recovery",
        None,
        Some(policy.clone()),
    )?;
    let store = Arc::new(RetirementFailureStore::new(
        InMemoryFaultState::new_custom_leaf(policy.retry_state_limit(), RetryStateLimit::new(1)?),
        true,
        lose_ack,
    ));
    let handler = Arc::new(RetryThenCheckpointLeaf(AtomicUsize::new(0)));
    let runtime = FaultRuntime::new(
        policy,
        Arc::new(ImmediateSleeper),
        store.clone(),
        ChunkDeliveryMode::AtLeastOnce,
    )?;
    let registration = CustomLeafRegistration::new(
        CustomLeafKind::new("example.handler")?,
        ComponentRevision::new("handler-v1")?,
        StateSchemaId::new("example.state")?,
        StateSchemaVersion::new(1)?,
        handler.clone(),
    )
    .with_fault_runtime(runtime);
    let fingerprint = *plan.fingerprint();
    let job = FlowJob::new(name.clone(), plan)?
        .with_custom_leaf_registration(id.clone(), registration)?;
    let (clock, ids, repository) = infrastructure();
    repository.observe_terminal_step_reloads();
    *store
        .observed_repository
        .lock()
        .expect("repository observer") = Some(repository.clone());
    let launcher = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref());
    let parameters = JobParameters::new();
    let (_, stop) = StopSource::new();

    let limited = LimitedFailureIds {
        delegate: ids.as_ref(),
        remaining: AtomicUsize::new(2),
    };
    let launch_ids: &dyn oxide_batch::IdGenerator =
        if matches!(fault, RetirementFault::DiagnosticExhaustion) {
            // The job-summary identifier must exist before the attempt.
            let unavailable = failure_ids::WithoutFailureIds(ids.as_ref());
            assert!(matches!(
                FlowLauncher::new(&repository, clock.as_ref(), &unavailable)
                    .launch(&job, &parameters, &stop)
                    .await,
                Err(oxide_batch::FlowRuntimeError::Repository(
                    oxide_batch::RepositoryError::Identifier(_)
                ))
            ));
            assert_eq!(handler.0.load(Ordering::SeqCst), 0);
            &limited
        } else {
            ids.as_ref()
        };
    if matches!(fault, RetirementFault::TerminalCommit) {
        repository.inject_next_step_terminal_commit_failure();
    }
    if matches!(fault, RetirementFault::TerminalAck) {
        repository.inject_next_step_terminal_commit_unknown();
    }
    let events = UnknownDiagnosticSink::default();
    let first = FlowLauncher::new(&repository, clock.as_ref(), launch_ids)
        .with_event_sink(&events)
        .launch(&job, &parameters, &stop)
        .await;
    if matches!(fault, RetirementFault::DiagnosticExhaustion) {
        assert_eq!(limited.remaining.load(Ordering::SeqCst), 0);
    }
    assert_eq!(
        repository.terminal_ack_loss_observed(),
        matches!(fault, RetirementFault::TerminalAck)
    );
    if matches!(fault, RetirementFault::TerminalCommit) {
        assert!(matches!(
            first,
            Err(oxide_batch::FlowRuntimeError::Repository(
                oxide_batch::RepositoryError::Unavailable
            ))
        ));
        assert_eq!(store.unresolved().await?, 1);
        assert_eq!(store.completion_calls.load(Ordering::SeqCst), 0);
        assert_eq!(store.bypass_calls.load(Ordering::SeqCst), 0);
        assert_eq!(store.retirement_calls(), [] as [RetirementCall; 0]);
        assert_eq!(events.committed_events(), [] as [oxide_batch::FlowEvent; 0]);
        let mut unit = repository.begin().await?;
        let instance = unit
            .find_job_instance(&oxide_batch::JobInstanceKey::new(name, &parameters))
            .await?
            .ok_or("instance missing")?;
        let persisted_leaf = unit
            .latest_flow_step(instance.id(), &id)
            .await?
            .ok_or("step missing")?;
        assert_eq!(
            persisted_leaf.execution().metadata().status(),
            BatchStatus::Started
        );
        assert_eq!(persisted_leaf.context().and_then(context_value), Some(1));
        let parent = unit
            .get_job_execution(persisted_leaf.execution().job_execution_id())
            .await?
            .ok_or("job missing")?;
        assert_eq!(parent.metadata().status(), BatchStatus::Started);
        unit.rollback().await?;
        let (owner, key, _) = initial_retry_identity(&fingerprint, instance.id(), &id);
        let proof = store
            .inner
            .pending_custom_leaf_retirement(owner)
            .await?
            .ok_or("intent missing")?;
        assert_eq!(proof.key, key);
        assert_eq!(proof.step_execution_id, persisted_leaf.execution().id());
        assert_ne!(proof.terminal_version, persisted_leaf.execution().version());
        assert_eq!(handler.0.load(Ordering::SeqCst), 2);
        assert!(matches!(
            launcher.launch(&job, &parameters, &stop).await,
            Err(oxide_batch::FlowRuntimeError::Repository(
                oxide_batch::RepositoryError::ExecutionAlreadyActive { .. }
            ))
        ));
        assert_eq!(handler.0.load(Ordering::SeqCst), 2);
        return Ok(());
    }
    assert!(
        first.is_ok(),
        "known committed step must not leave an active parent: {:?}",
        first.as_ref().err()
    );
    let first = first?;
    assert!(matches!(
        first.outcome(),
        FlowExecutionOutcome::Failed(FlowFailure::CustomLeafRetryRetirement {
            error: oxide_batch::FaultStateError::Unavailable,
            ..
        })
    ));
    assert_eq!(
        first.job_execution().metadata().status(),
        BatchStatus::Failed
    );
    assert_eq!(first.decisions(), []);
    assert_eq!(store.unresolved().await?, u32::from(!lose_ack));
    assert_eq!(handler.0.load(Ordering::SeqCst), 2);

    let mut unit = repository.begin().await?;
    let committed = unit
        .latest_flow_step(first.instance().id(), &id)
        .await?
        .ok_or("missing committed step")?;
    assert_eq!(
        committed.execution().metadata().status(),
        BatchStatus::Completed
    );
    assert_eq!(committed.context().and_then(context_value), Some(1));
    unit.rollback().await?;
    let (owner, key, _) = initial_retry_identity(&fingerprint, first.instance().id(), &id);
    let committed_events = events.committed_events();
    assert_eq!(committed_events.len(), 1);
    assert_eq!(
        committed_events[0].job_execution_id(),
        first.job_execution().id()
    );
    assert_eq!(committed_events[0].source_node_id(), &id);
    assert_eq!(
        committed_events[0].source_step_execution_id(),
        Some(committed.execution().id())
    );
    let original_calls = store.retirement_calls();
    assert_eq!(original_calls.len(), 1);
    let (called_owner, original_proof) = original_calls[0];
    assert_eq!(called_owner, owner);
    assert_eq!(original_proof.key, key);
    assert_eq!(original_proof.job_execution_id, first.job_execution().id());
    assert_eq!(original_proof.step_execution_id, committed.execution().id());
    assert_eq!(
        original_proof.terminal_version,
        committed.execution().version()
    );
    assert_eq!(original_proof.terminal_status, Some(BatchStatus::Completed));
    let observed = store
        .reload_at_retirement
        .lock()
        .expect("reload log")
        .clone();
    assert_eq!(
        observed,
        vec![if matches!(fault, RetirementFault::TerminalAck) {
            Some(committed.execution().clone())
        } else {
            None
        }]
    );
    assert_eq!(
        store.inner.pending_custom_leaf_retirement(owner).await?,
        (!lose_ack).then_some(original_proof)
    );

    if !lose_ack {
        // A mismatched context proof must not release capacity or re-run
        // the handler, even though the previously committed step is complete.
        store.tamper_recovery.store(true, Ordering::SeqCst);
        let blocked = launcher.launch(&job, &parameters, &stop).await?;
        assert!(matches!(
            blocked.outcome(),
            FlowExecutionOutcome::Failed(FlowFailure::CustomLeafRetryAdmission { .. })
        ));
        assert_eq!(blocked.decisions(), []);
        assert_eq!(blocked.step_executions(), []);
        assert_eq!(store.unresolved().await?, 1);
        assert_eq!(store.retirement_calls(), original_calls);
        assert_eq!(store.bypass_calls.load(Ordering::SeqCst), 0);
        assert_eq!(handler.0.load(Ordering::SeqCst), 2);
        store.tamper_recovery.store(false, Ordering::SeqCst);
    }

    // A fresh launcher must retire only the original known-complete key,
    // before reusing the completed step; no component replay is authorized.
    let recovered = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref())
        .launch(&job, &parameters, &stop)
        .await?;
    assert_eq!(recovered.instance().id(), first.instance().id());
    assert_eq!(recovered.outcome(), &FlowExecutionOutcome::Completed);
    assert_eq!(handler.0.load(Ordering::SeqCst), 2);
    assert_eq!(store.unresolved().await?, 0);
    assert_eq!(
        store.completion_calls.load(Ordering::SeqCst),
        if lose_ack { 1 } else { 2 }
    );
    assert_eq!(store.bypass_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        store.retirement_calls(),
        vec![(owner, original_proof); if lose_ack { 1 } else { 2 }]
    );
    assert_eq!(
        store.inner.pending_custom_leaf_retirement(owner).await?,
        None
    );
    Ok(())
}

#[tokio::test]
async fn split_join_cannot_route_custom_leaf_retirement_failure() -> Result<(), Box<dyn Error>> {
    use oxide_batch::{
        ExitPattern, FlowTransition, JoinNode, LocalFailurePolicy, NodeId, SplitBranch,
        SplitBudget, SplitNode,
    };

    let policy = retry_policy()?;
    let name = JobName::new("split-retirement-block")?;
    let prepare = NodeId::new("prepare")?;
    let leaf = NodeId::new("custom")?;
    let sibling = NodeId::new("sibling")?;
    let split = NodeId::new("parallel")?;
    let join = NodeId::new("joined")?;
    let branch = FlowGraph::new(leaf.clone())
        .with_node(FlowNode::custom_leaf(
            CustomLeafNode::new(
                leaf.clone(),
                StepName::new("custom-step")?,
                CustomLeafKind::new("example.handler")?,
                ComponentRevision::new("handler-v1")?,
                StateSchemaId::new("example.state")?,
                StateSchemaVersion::new(1)?,
            )
            .with_fault_policy(policy.clone()),
        ))
        .with_sequence(leaf.clone(), FlowTarget::Terminal(TerminalKind::Complete))?;
    let other = FlowGraph::new(sibling.clone())
        .with_node(FlowNode::custom_leaf(CustomLeafNode::new(
            sibling.clone(),
            StepName::new("sibling-step")?,
            CustomLeafKind::new("example.handler")?,
            ComponentRevision::new("handler-v1")?,
            StateSchemaId::new("example.state")?,
            StateSchemaVersion::new(1)?,
        )))
        .with_sequence(
            sibling.clone(),
            FlowTarget::Terminal(TerminalKind::Complete),
        )?;
    let plan = FlowGraph::new(prepare.clone())
        .with_node(FlowNode::custom_leaf(CustomLeafNode::new(
            prepare.clone(),
            StepName::new("prepare-step")?,
            CustomLeafKind::new("example.handler")?,
            ComponentRevision::new("handler-v1")?,
            StateSchemaId::new("example.state")?,
            StateSchemaVersion::new(1)?,
        )))
        .with_node(FlowNode::split(
            SplitNode::new(
                split.clone(),
                vec![SplitBranch::flow(other), SplitBranch::flow(branch)],
                join.clone(),
                SplitBudget::new(1, 2)?,
            )
            .with_failure_policy(LocalFailurePolicy::DrainSiblings),
        ))
        .with_node(FlowNode::join(JoinNode::new(join.clone())))
        .with_sequence(prepare.clone(), FlowTarget::Node(split))?
        .with_transition(FlowTransition::new(
            join.clone(),
            ExitPattern::new("*")?,
            FlowTarget::Terminal(TerminalKind::Complete),
        ))
        .compile(&name, DefinitionRevision::new("v1")?)?;
    let store = Arc::new(RetirementFailureStore::new(
        InMemoryFaultState::new_custom_leaf(policy.retry_state_limit(), RetryStateLimit::new(1)?),
        true,
        false,
    ));
    let handler = Arc::new(RetryThenCheckpointLeaf(AtomicUsize::new(0)));
    let other_handler = Arc::new(FailOnceHandler(AtomicUsize::new(0)));
    let runtime = FaultRuntime::new(
        policy,
        Arc::new(ImmediateSleeper),
        store.clone(),
        ChunkDeliveryMode::AtLeastOnce,
    )?;
    let job = FlowJob::new(name, plan)?
        .with_custom_leaf_registration(
            prepare,
            CustomLeafRegistration::new(
                CustomLeafKind::new("example.handler")?,
                ComponentRevision::new("handler-v1")?,
                StateSchemaId::new("example.state")?,
                StateSchemaVersion::new(1)?,
                Arc::new(StatefulHandler {
                    seen: Arc::new(Mutex::new(Vec::new())),
                    next: Arc::new(AtomicUsize::new(0)),
                }),
            ),
        )?
        .with_custom_leaf_registration(
            leaf.clone(),
            CustomLeafRegistration::new(
                CustomLeafKind::new("example.handler")?,
                ComponentRevision::new("handler-v1")?,
                StateSchemaId::new("example.state")?,
                StateSchemaVersion::new(1)?,
                handler.clone(),
            )
            .with_fault_runtime(runtime),
        )?
        .with_custom_leaf_registration(
            sibling,
            CustomLeafRegistration::new(
                CustomLeafKind::new("example.handler")?,
                ComponentRevision::new("handler-v1")?,
                StateSchemaId::new("example.state")?,
                StateSchemaVersion::new(1)?,
                other_handler.clone(),
            ),
        )?;
    let (clock, ids, repository) = infrastructure();
    let launcher = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref());
    let parameters = JobParameters::new();
    let (_, stop) = StopSource::new();
    let report = launcher.launch(&job, &parameters, &stop).await?;
    assert!(matches!(
        report.outcome(),
        FlowExecutionOutcome::Failed(FlowFailure::CustomLeafRetryRetirement { node, .. })
            if node == &leaf
    ));
    assert_eq!(
        report.job_execution().metadata().status(),
        BatchStatus::Failed
    );
    assert!(
        report
            .decisions()
            .iter()
            .all(|decision| decision.source_node_id() != &join)
    );
    assert_eq!(handler.0.load(Ordering::SeqCst), 2);
    assert_eq!(other_handler.0.load(Ordering::SeqCst), 1);
    assert_eq!(store.unresolved().await?, 1);

    let recovered = launcher.launch(&job, &parameters, &stop).await?;
    assert_eq!(recovered.outcome(), &FlowExecutionOutcome::Completed);
    assert_eq!(handler.0.load(Ordering::SeqCst), 2);
    assert_eq!(other_handler.0.load(Ordering::SeqCst), 2);
    assert_eq!(store.unresolved().await?, 0);
    Ok(())
}

#[tokio::test]
async fn ordinary_terminal_failure_uses_reserved_job_id_with_untaken_fault_leaf()
-> Result<(), Box<dyn Error>> {
    use oxide_batch::{ExitPattern, FlowTransition, NodeId};

    let name = JobName::new("ordinary-terminal-with-fault-leaf")?;
    let prepare = NodeId::new("prepare")?;
    let leaf = NodeId::new("custom")?;
    let policy = retry_policy()?;
    let make_node = |id: NodeId, name: &str| -> Result<CustomLeafNode, Box<dyn Error>> {
        Ok(CustomLeafNode::new(
            id,
            StepName::new(name)?,
            CustomLeafKind::new("example.handler")?,
            ComponentRevision::new("handler-v1")?,
            StateSchemaId::new("example.state")?,
            StateSchemaVersion::new(1)?,
        ))
    };
    let plan = FlowGraph::new(prepare.clone())
        .with_node(FlowNode::custom_leaf(make_node(
            prepare.clone(),
            "prepare-step",
        )?))
        .with_node(FlowNode::custom_leaf(
            make_node(leaf.clone(), "custom-step")?.with_fault_policy(policy.clone()),
        ))
        .with_transition(FlowTransition::new(
            prepare.clone(),
            ExitPattern::new("COMPLETED")?,
            FlowTarget::Terminal(TerminalKind::Fail),
        ))
        .with_transition(FlowTransition::new(
            prepare.clone(),
            ExitPattern::new("FAILED")?,
            FlowTarget::Node(leaf.clone()),
        ))
        .with_sequence(leaf.clone(), FlowTarget::Terminal(TerminalKind::Complete))?
        .compile(&name, DefinitionRevision::new("v1")?)?;
    let handler = Arc::new(RetryThenCheckpointLeaf(AtomicUsize::new(0)));
    let store = Arc::new(InMemoryFaultState::new_custom_leaf(
        policy.retry_state_limit(),
        RetryStateLimit::new(1)?,
    ));
    let runtime = FaultRuntime::new(
        policy,
        Arc::new(ImmediateSleeper),
        store,
        ChunkDeliveryMode::AtLeastOnce,
    )?;
    let job = FlowJob::new(name, plan)?
        .with_custom_leaf_registration(
            prepare,
            CustomLeafRegistration::new(
                CustomLeafKind::new("example.handler")?,
                ComponentRevision::new("handler-v1")?,
                StateSchemaId::new("example.state")?,
                StateSchemaVersion::new(1)?,
                Arc::new(StatefulHandler {
                    seen: Arc::new(Mutex::new(Vec::new())),
                    next: Arc::new(AtomicUsize::new(0)),
                }),
            ),
        )?
        .with_custom_leaf_registration(
            leaf,
            CustomLeafRegistration::new(
                CustomLeafKind::new("example.handler")?,
                ComponentRevision::new("handler-v1")?,
                StateSchemaId::new("example.state")?,
                StateSchemaVersion::new(1)?,
                handler.clone(),
            )
            .with_fault_runtime(runtime),
        )?;
    let (clock, ids, repository) = infrastructure();
    let limited = LimitedFailureIds {
        delegate: ids.as_ref(),
        remaining: AtomicUsize::new(1),
    };
    let (_, stop) = StopSource::new();
    let report = FlowLauncher::new(&repository, clock.as_ref(), &limited)
        .launch(&job, &JobParameters::new(), &stop)
        .await?;
    assert!(matches!(
        report.outcome(),
        FlowExecutionOutcome::Failed(FlowFailure::FailTerminal)
    ));
    assert_eq!(
        report.job_execution().metadata().status(),
        BatchStatus::Failed
    );
    assert!(report.job_execution().metadata().failure().is_some());
    assert_eq!(handler.0.load(Ordering::SeqCst), 0);
    assert_eq!(limited.remaining.load(Ordering::SeqCst), 0);
    Ok(())
}

struct RejectFirstSplitStart<'a>(&'a InMemoryJobRepository);

impl oxide_batch::FlowEventSink for RejectFirstSplitStart<'_> {
    fn emit(&self, event: &oxide_batch::FlowEvent) {
        if event.kind() == oxide_batch::FlowEventKind::StepResultCommitted
            && event.source_node_id().as_str() == "prepare"
        {
            self.0.inject_next_flow_step_start_limit();
        }
    }
}

struct CompleteSplitTasklet(Arc<AtomicUsize>);

impl oxide_batch::Tasklet for CompleteSplitTasklet {
    fn execute<'a>(
        &'a self,
        _context: oxide_batch::TaskletContext<'a>,
    ) -> BoxFuture<'a, Result<TaskletOutcome, TaskletError>> {
        Box::pin(async move {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(TaskletOutcome::Completed)
        })
    }
}

#[tokio::test]
async fn step_list_split_start_limit_uses_reserved_job_failure_id() -> Result<(), Box<dyn Error>> {
    use oxide_batch::{
        ExitPattern, FlowTransition, JoinNode, LocalFailurePolicy, NodeId, SplitBranch,
        SplitBudget, SplitNode, StepComponents, StepNode, TaskletStep, TaskletStepFactory,
    };

    let name = JobName::new("split-start-limit-reserved-id")?;
    let prepare = NodeId::new("prepare")?;
    let leaf = NodeId::new("custom")?;
    let split = NodeId::new("parallel")?;
    let join = NodeId::new("joined")?;
    let policy = retry_policy()?;
    let custom = |id, name: &str| -> Result<CustomLeafNode, Box<dyn Error>> {
        Ok(CustomLeafNode::new(
            id,
            StepName::new(name)?,
            CustomLeafKind::new("example.handler")?,
            ComponentRevision::new("handler-v1")?,
            StateSchemaId::new("example.state")?,
            StateSchemaVersion::new(1)?,
        ))
    };
    let branches = ["first", "second"]
        .into_iter()
        .map(|name| {
            Ok(SplitBranch::new(vec![StepNode::new(
                NodeId::new(name)?,
                StepName::new(name)?,
                StepComponents::Tasklet(ComponentRevision::new("worker-v1")?),
            )]))
        })
        .collect::<Result<Vec<_>, Box<dyn Error>>>()?;
    let plan = FlowGraph::new(prepare.clone())
        .with_node(FlowNode::custom_leaf(custom(
            prepare.clone(),
            "prepare-step",
        )?))
        .with_node(FlowNode::custom_leaf(
            custom(leaf.clone(), "custom-step")?.with_fault_policy(policy.clone()),
        ))
        .with_node(FlowNode::split(
            SplitNode::new(
                split.clone(),
                branches,
                join.clone(),
                SplitBudget::new(1, 2)?,
            )
            .with_failure_policy(LocalFailurePolicy::DrainSiblings),
        ))
        .with_node(FlowNode::join(JoinNode::new(join.clone())))
        .with_transition(FlowTransition::new(
            prepare.clone(),
            ExitPattern::new("COMPLETED")?,
            FlowTarget::Node(split),
        ))
        .with_transition(FlowTransition::new(
            prepare.clone(),
            ExitPattern::new("FAILED")?,
            FlowTarget::Node(leaf.clone()),
        ))
        .with_transition(FlowTransition::new(
            join,
            ExitPattern::new("*")?,
            FlowTarget::Terminal(TerminalKind::Fail),
        ))
        .with_sequence(leaf.clone(), FlowTarget::Terminal(TerminalKind::Complete))?
        .compile(&name, DefinitionRevision::new("v1")?)?;
    let handler = Arc::new(RetryThenCheckpointLeaf(AtomicUsize::new(0)));
    let store = Arc::new(InMemoryFaultState::new_custom_leaf(
        policy.retry_state_limit(),
        RetryStateLimit::new(1)?,
    ));
    let runtime = FaultRuntime::new(
        policy,
        Arc::new(ImmediateSleeper),
        store,
        ChunkDeliveryMode::AtLeastOnce,
    )?;
    let mut job = FlowJob::new(name, plan)?
        .with_custom_leaf_registration(
            prepare,
            CustomLeafRegistration::new(
                CustomLeafKind::new("example.handler")?,
                ComponentRevision::new("handler-v1")?,
                StateSchemaId::new("example.state")?,
                StateSchemaVersion::new(1)?,
                Arc::new(StatefulHandler {
                    seen: Arc::new(Mutex::new(Vec::new())),
                    next: Arc::new(AtomicUsize::new(0)),
                }),
            ),
        )?
        .with_custom_leaf_registration(
            leaf,
            CustomLeafRegistration::new(
                CustomLeafKind::new("example.handler")?,
                ComponentRevision::new("handler-v1")?,
                StateSchemaId::new("example.state")?,
                StateSchemaVersion::new(1)?,
                handler.clone(),
            )
            .with_fault_runtime(runtime),
        )?;
    let calls = Arc::new(AtomicUsize::new(0));
    for name in ["first", "second"] {
        let step_name = StepName::new(name)?;
        let factory_name = step_name.clone();
        let calls = Arc::clone(&calls);
        job = job.with_split_tasklet_factory(
            NodeId::new(name)?,
            TaskletStepFactory::new(step_name, move || {
                TaskletStep::new(
                    factory_name.clone(),
                    Arc::new(CompleteSplitTasklet(Arc::clone(&calls))),
                )
            }),
        )?;
    }

    let (clock, ids, repository) = infrastructure();
    let limited = LimitedFailureIds {
        delegate: ids.as_ref(),
        remaining: AtomicUsize::new(1),
    };
    let sink = RejectFirstSplitStart(&repository);
    let (_, stop) = StopSource::new();
    let report = FlowLauncher::new(&repository, clock.as_ref(), &limited)
        .with_event_sink(&sink)
        .launch(&job, &JobParameters::new(), &stop)
        .await?;
    assert!(matches!(
        report.outcome(),
        FlowExecutionOutcome::Failed(FlowFailure::StartLimitExceeded { node, .. })
            if node.as_str() == "first"
    ));
    assert_eq!(
        report.job_execution().metadata().status(),
        BatchStatus::Failed
    );
    assert_eq!(
        report
            .job_execution()
            .metadata()
            .failure()
            .map(oxide_batch::FailureSummary::category),
        Some(FailureCategory::IllegalTransition)
    );
    assert_eq!(handler.0.load(Ordering::SeqCst), 0);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(limited.remaining.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn split_join_completion_needs_no_failure_id() -> Result<(), Box<dyn Error>> {
    exercise_split_join_failure_budget(TerminalKind::Complete, 0).await
}

#[tokio::test]
async fn split_join_failure_needs_only_one_failure_id() -> Result<(), Box<dyn Error>> {
    exercise_split_join_failure_budget(TerminalKind::Fail, 1).await
}

async fn exercise_split_join_failure_budget(
    terminal: TerminalKind,
    budget: usize,
) -> Result<(), Box<dyn Error>> {
    use oxide_batch::{
        ExitPattern, FlowTransition, JoinNode, LocalFailurePolicy, NodeId, SplitBranch,
        SplitBudget, SplitNode, StepComponents, StepNode, TaskletStep, TaskletStepFactory,
    };

    for graph_backed in [false, true] {
        let name = JobName::new("split-join-failure-budget")?;
        let prepare = NodeId::new("prepare")?;
        let split = NodeId::new("parallel")?;
        let join = NodeId::new("joined")?;
        let step_node = |name: &str| -> Result<StepNode, Box<dyn Error>> {
            Ok(StepNode::new(
                NodeId::new(name)?,
                StepName::new(name)?,
                StepComponents::Tasklet(ComponentRevision::new("worker-v1")?),
            ))
        };
        let branches = ["first", "second"]
            .into_iter()
            .map(|name| {
                let node = step_node(name)?;
                if graph_backed {
                    let id = NodeId::new(name)?;
                    Ok(SplitBranch::flow(
                        FlowGraph::new(id.clone())
                            .with_node(FlowNode::step(node))
                            .with_sequence(id, FlowTarget::Terminal(TerminalKind::Complete))?,
                    ))
                } else {
                    Ok(SplitBranch::new(vec![node]))
                }
            })
            .collect::<Result<Vec<_>, Box<dyn Error>>>()?;
        let plan = FlowGraph::new(prepare.clone())
            .with_node(FlowNode::step(step_node("prepare")?))
            .with_node(FlowNode::split(
                SplitNode::new(
                    split.clone(),
                    branches,
                    join.clone(),
                    SplitBudget::new(1, 2)?,
                )
                .with_failure_policy(LocalFailurePolicy::DrainSiblings),
            ))
            .with_node(FlowNode::join(JoinNode::new(join.clone())))
            .with_sequence(prepare.clone(), FlowTarget::Node(split))?
            .with_transition(FlowTransition::new(
                join.clone(),
                ExitPattern::new("*")?,
                FlowTarget::Terminal(terminal),
            ))
            .compile(&name, DefinitionRevision::new("v1")?)?;
        let mut job = FlowJob::new(name, plan)?.with_tasklet_step(
            prepare,
            TaskletStep::new(
                StepName::new("prepare")?,
                Arc::new(CompleteSplitTasklet(Arc::new(AtomicUsize::new(0)))),
            ),
        )?;
        let calls = Arc::new(AtomicUsize::new(0));
        for name in ["first", "second"] {
            let step_name = StepName::new(name)?;
            if graph_backed {
                job = job.with_tasklet_step(
                    NodeId::new(name)?,
                    TaskletStep::new(
                        step_name,
                        Arc::new(CompleteSplitTasklet(Arc::clone(&calls))),
                    ),
                )?;
            } else {
                let factory_name = step_name.clone();
                let calls = Arc::clone(&calls);
                job = job.with_split_tasklet_factory(
                    NodeId::new(name)?,
                    TaskletStepFactory::new(step_name, move || {
                        TaskletStep::new(
                            factory_name.clone(),
                            Arc::new(CompleteSplitTasklet(Arc::clone(&calls))),
                        )
                    }),
                )?;
            }
        }

        let (clock, ids, repository) = infrastructure();
        let limited = LimitedFailureIds {
            delegate: ids.as_ref(),
            remaining: AtomicUsize::new(budget),
        };
        let sink = RejectFirstSplitStart(&repository);
        let (_, stop) = StopSource::new();
        let report = FlowLauncher::new(&repository, clock.as_ref(), &limited)
            .with_event_sink(&sink)
            .launch(&job, &JobParameters::new(), &stop)
            .await?;
        if terminal == TerminalKind::Complete {
            assert_eq!(report.outcome(), &FlowExecutionOutcome::Completed);
            assert_eq!(
                report.job_execution().metadata().status(),
                BatchStatus::Completed
            );
            assert!(report.job_execution().metadata().failure().is_none());
        } else {
            assert!(matches!(
                report.outcome(),
                FlowExecutionOutcome::Failed(FlowFailure::StartLimitExceeded { node, .. })
                    if node.as_str() == "first"
            ));
            assert_eq!(
                report.job_execution().metadata().status(),
                BatchStatus::Failed
            );
            assert_eq!(
                report
                    .job_execution()
                    .metadata()
                    .failure()
                    .map(oxide_batch::FailureSummary::category),
                Some(FailureCategory::IllegalTransition)
            );
        }
        assert!(
            report
                .decisions()
                .iter()
                .any(|decision| decision.source_node_id() == &join)
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(limited.remaining.load(Ordering::SeqCst), 0);
    }
    Ok(())
}

struct ArmBeginFailureOnRetirement {
    inner: RetirementFailureStore,
    fail_next_begin: Arc<AtomicBool>,
}

impl oxide_batch::FaultStateStore for ArmBeginFailureOnRetirement {
    fn reserved_ordinal(
        &self,
        key: oxide_batch::RetryKey,
    ) -> BoxFuture<'_, Result<Option<RetryOrdinal>, oxide_batch::FaultStateError>> {
        self.inner.reserved_ordinal(key)
    }

    fn custom_leaf_ordinal(
        &self,
        scope: oxide_batch::RetryKey,
        key: oxide_batch::RetryKey,
        legacy_key: oxide_batch::RetryKey,
    ) -> BoxFuture<'_, Result<Option<RetryOrdinal>, oxide_batch::FaultStateError>> {
        self.inner.custom_leaf_ordinal(scope, key, legacy_key)
    }

    fn reserve(
        &self,
        reservation: oxide_batch::RetryReservation,
    ) -> BoxFuture<'_, Result<(), oxide_batch::FaultStateError>> {
        self.inner.reserve(reservation)
    }

    fn reserve_custom_leaf(
        &self,
        scope: oxide_batch::RetryKey,
        reservation: oxide_batch::RetryReservation,
    ) -> BoxFuture<'_, Result<(), oxide_batch::FaultStateError>> {
        self.inner.reserve_custom_leaf(scope, reservation)
    }

    fn resolve(
        &self,
        key: oxide_batch::RetryKey,
    ) -> BoxFuture<'_, Result<(), oxide_batch::FaultStateError>> {
        self.inner.resolve(key)
    }

    fn validate_custom_leaf(
        &self,
        limit: RetryStateLimit,
    ) -> Result<(), oxide_batch::FaultStateError> {
        self.inner.validate_custom_leaf(limit)
    }

    fn pending_custom_leaf_retirement(
        &self,
        scope: oxide_batch::RetryKey,
    ) -> BoxFuture<
        '_,
        Result<Option<oxide_batch::CustomLeafRetirement>, oxide_batch::FaultStateError>,
    > {
        self.inner.pending_custom_leaf_retirement(scope)
    }

    fn prepare_custom_leaf_retirement(
        &self,
        scope: oxide_batch::RetryKey,
        retirement: oxide_batch::CustomLeafRetirement,
    ) -> BoxFuture<'_, Result<bool, oxide_batch::FaultStateError>> {
        self.inner.prepare_custom_leaf_retirement(scope, retirement)
    }

    fn retire_custom_leaf(
        &self,
        scope: oxide_batch::RetryKey,
        retirement: oxide_batch::CustomLeafRetirement,
    ) -> BoxFuture<'_, Result<(), oxide_batch::FaultStateError>> {
        let fail_next_begin = Arc::clone(&self.fail_next_begin);
        Box::pin(async move {
            let result = self.inner.retire_custom_leaf(scope, retirement).await;
            if result.is_err() {
                fail_next_begin.store(true, Ordering::SeqCst);
            }
            result
        })
    }

    fn has_custom_leaf_reservations(
        &self,
        scope: oxide_batch::RetryKey,
    ) -> BoxFuture<'_, Result<bool, oxide_batch::FaultStateError>> {
        self.inner.has_custom_leaf_reservations(scope)
    }

    fn custom_leaf_reservation_identity(
        &self,
        scope: oxide_batch::RetryKey,
        key: oxide_batch::RetryKey,
    ) -> BoxFuture<
        '_,
        Result<Option<oxide_batch::CustomLeafReservationIdentity>, oxide_batch::FaultStateError>,
    > {
        self.inner.custom_leaf_reservation_identity(scope, key)
    }

    fn clear_resolved(&self) -> BoxFuture<'_, Result<(), oxide_batch::FaultStateError>> {
        self.inner.clear_resolved()
    }

    fn unresolved(&self) -> BoxFuture<'_, Result<u32, oxide_batch::FaultStateError>> {
        self.inner.unresolved()
    }
}

struct ArmedBeginFailureRepository {
    inner: InMemoryJobRepository,
    fail_next_begin: Arc<AtomicBool>,
}

impl JobRepository for ArmedBeginFailureRepository {
    fn connection_capacity(&self) -> u32 {
        self.inner.connection_capacity()
    }

    fn descriptor(&self) -> oxide_batch::RepositoryDescriptor {
        self.inner.descriptor()
    }

    fn begin<'a>(
        &'a self,
    ) -> BoxFuture<
        'a,
        Result<Box<dyn oxide_batch::RepositoryUnitOfWork + 'a>, oxide_batch::RepositoryError>,
    > {
        if self.fail_next_begin.swap(false, Ordering::SeqCst) {
            return Box::pin(async { Err(oxide_batch::RepositoryError::Unavailable) });
        }
        self.inner.begin()
    }
}

struct SucceedCustomLeafHandler;

impl CustomLeafHandler for SucceedCustomLeafHandler {
    fn execute<'a>(
        &'a self,
        _context: oxide_batch::CustomLeafContext<'a>,
    ) -> BoxFuture<'a, Result<CustomLeafResult, TaskletError>> {
        Box::pin(async { Ok(CustomLeafResult::new(TaskletOutcome::Completed)) })
    }
}

struct InjectStepTerminalFailureHandler {
    repository: InMemoryJobRepository,
    outcome: TaskletOutcome,
}

impl CustomLeafHandler for InjectStepTerminalFailureHandler {
    fn execute<'a>(
        &'a self,
        _context: oxide_batch::CustomLeafContext<'a>,
    ) -> BoxFuture<'a, Result<CustomLeafResult, TaskletError>> {
        let repository = self.repository.clone();
        let outcome = self.outcome.clone();
        Box::pin(async move {
            repository.inject_next_step_terminal_commit_failure();
            Ok(CustomLeafResult::new(outcome))
        })
    }
}

struct RecordCommittedDecisions(Mutex<Vec<oxide_batch::NodeId>>);

impl oxide_batch::FlowEventSink for RecordCommittedDecisions {
    fn emit(&self, event: &oxide_batch::FlowEvent) {
        if event.kind() == oxide_batch::FlowEventKind::DecisionCommitted {
            self.0
                .lock()
                .expect("decisions lock poisoned")
                .push(event.source_node_id().clone());
        }
    }
}

struct RejectSplitSiblingScope {
    armed: Arc<AtomicBool>,
    terminal_write_failure: Option<InMemoryJobRepository>,
}

impl oxide_batch::ScopedComponentFactory for RejectSplitSiblingScope {
    fn create<'a>(
        &'a self,
        _context: oxide_batch::ScopedFactoryContext<'a>,
    ) -> BoxFuture<'a, Result<oxide_batch::ScopedComponentHandle, oxide_batch::ScopedFactoryError>>
    {
        Box::pin(async move {
            if self.armed.swap(false, Ordering::SeqCst) {
                if let Some(repository) = self.terminal_write_failure.as_ref() {
                    repository.inject_next_step_terminal_commit_failure();
                }
                return Err(oxide_batch::ScopedFactoryError);
            }
            Ok(oxide_batch::ScopedComponentHandle::new(()))
        })
    }

    fn cleanup(
        &self,
        _component: oxide_batch::ScopedComponentHandle,
    ) -> BoxFuture<'_, Result<(), oxide_batch::ScopedCleanupError>> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn split_drain_siblings_preserves_retirement_failure_alongside_sibling_error()
-> Result<(), Box<dyn Error>> {
    use oxide_batch::{
        ExitPattern, FaultStateError, FlowRuntimeError, FlowTransition, JobInstanceKey, JoinNode,
        LocalFailurePolicy, NodeId, RepositoryError, ScopeBuildFailureKind, ScopeFactoryKind,
        ScopeKind, ScopeResolverKind, ScopedComponentDefinition, ScopedComponentId,
        ScopedComponentRegistration, SplitBranch, SplitBudget, SplitNode, StepComponents, StepNode,
        TaskletStep,
    };

    #[derive(Clone, Copy)]
    enum SiblingMode {
        BeforeWork,
        InFlightTerminal,
        InFlightUnknownTerminal,
        RejectScope {
            tasklet: bool,
            fail_terminal_write: bool,
        },
    }

    for mode in [
        SiblingMode::BeforeWork,
        SiblingMode::InFlightTerminal,
        SiblingMode::InFlightUnknownTerminal,
        SiblingMode::RejectScope {
            tasklet: false,
            fail_terminal_write: false,
        },
        SiblingMode::RejectScope {
            tasklet: false,
            fail_terminal_write: true,
        },
        SiblingMode::RejectScope {
            tasklet: true,
            fail_terminal_write: false,
        },
        SiblingMode::RejectScope {
            tasklet: true,
            fail_terminal_write: true,
        },
    ] {
        let policy = retry_policy()?;
        let name = JobName::new("split-retirement-sibling-error")?;
        let prepare = NodeId::new("prepare")?;
        let leaf = NodeId::new("custom")?;
        let sibling = NodeId::new("sibling")?;
        let split = NodeId::new("parallel")?;
        let join = NodeId::new("joined")?;
        let leaf_branch = FlowGraph::new(leaf.clone())
            .with_node(FlowNode::custom_leaf(
                CustomLeafNode::new(
                    leaf.clone(),
                    StepName::new("custom-step")?,
                    CustomLeafKind::new("example.handler")?,
                    ComponentRevision::new("handler-v1")?,
                    StateSchemaId::new("example.state")?,
                    StateSchemaVersion::new(1)?,
                )
                .with_fault_policy(policy.clone()),
            ))
            .with_sequence(leaf.clone(), FlowTarget::Terminal(TerminalKind::Complete))?;
        let sibling_is_tasklet = matches!(mode, SiblingMode::RejectScope { tasklet: true, .. });
        let sibling_step_name = StepName::new("sibling-step")?;
        let sibling_node = if sibling_is_tasklet {
            FlowNode::step(StepNode::new(
                sibling.clone(),
                sibling_step_name.clone(),
                StepComponents::Tasklet(ComponentRevision::new("tasklet-v1")?),
            ))
        } else {
            FlowNode::custom_leaf(CustomLeafNode::new(
                sibling.clone(),
                sibling_step_name.clone(),
                CustomLeafKind::new("example.handler")?,
                ComponentRevision::new("handler-v1")?,
                StateSchemaId::new("example.state")?,
                StateSchemaVersion::new(1)?,
            ))
        };
        let sibling_branch = FlowGraph::new(sibling.clone())
            .with_node(sibling_node)
            .with_sequence(
                sibling.clone(),
                FlowTarget::Terminal(TerminalKind::Complete),
            )?;
        let scoped_component = ScopedComponentId::new("sibling-scope")?;
        let scoped_factory_kind = ScopeFactoryKind::new("test-factory")?;
        let scoped_factory_revision = ComponentRevision::new("factory-v1")?;
        let plan = FlowGraph::new(prepare.clone())
            .with_node(FlowNode::custom_leaf(CustomLeafNode::new(
                prepare.clone(),
                StepName::new("prepare-step")?,
                CustomLeafKind::new("example.handler")?,
                ComponentRevision::new("handler-v1")?,
                StateSchemaId::new("example.state")?,
                StateSchemaVersion::new(1)?,
            )))
            .with_node(FlowNode::split(
                SplitNode::new(
                    split.clone(),
                    vec![
                        SplitBranch::flow(leaf_branch),
                        SplitBranch::flow(sibling_branch),
                    ],
                    join.clone(),
                    SplitBudget::new(1, 2)?,
                )
                .with_failure_policy(LocalFailurePolicy::DrainSiblings),
            ))
            .with_node(FlowNode::join(JoinNode::new(join.clone())))
            .with_sequence(prepare.clone(), FlowTarget::Node(split))?
            .with_transition(FlowTransition::new(
                join.clone(),
                ExitPattern::new("*")?,
                FlowTarget::Terminal(TerminalKind::Complete),
            ))
            .with_scoped_component(ScopedComponentDefinition::new(
                ScopeKind::Step,
                scoped_component.clone(),
                scoped_factory_kind.clone(),
                scoped_factory_revision.clone(),
                ScopeResolverKind::new("structured-selector")?,
                ComponentRevision::new("resolver-v1")?,
                Vec::new(),
            )?)
            .compile(&name, DefinitionRevision::new("v1")?)?;

        let (clock, ids, inner_repo) = infrastructure();
        let fail_next_begin = Arc::new(AtomicBool::new(false));
        let reject_scope = Arc::new(AtomicBool::new(false));
        let store = Arc::new(ArmBeginFailureOnRetirement {
            inner: RetirementFailureStore::new(
                InMemoryFaultState::new_custom_leaf(
                    policy.retry_state_limit(),
                    RetryStateLimit::new(1)?,
                ),
                true,
                false,
            ),
            fail_next_begin: match mode {
                SiblingMode::BeforeWork => Arc::clone(&fail_next_begin),
                SiblingMode::RejectScope { .. } => Arc::clone(&reject_scope),
                _ => Arc::new(AtomicBool::new(false)),
            },
        });
        let runtime = FaultRuntime::new(
            policy,
            Arc::new(ImmediateSleeper),
            store,
            ChunkDeliveryMode::AtLeastOnce,
        )?;
        let sibling_handler: Arc<dyn CustomLeafHandler> = match mode {
            SiblingMode::BeforeWork | SiblingMode::RejectScope { .. } => {
                Arc::new(SucceedCustomLeafHandler)
            }
            SiblingMode::InFlightTerminal => Arc::new(InjectStepTerminalFailureHandler {
                repository: inner_repo.clone(),
                outcome: TaskletOutcome::Completed,
            }),
            SiblingMode::InFlightUnknownTerminal => Arc::new(InjectStepTerminalFailureHandler {
                repository: inner_repo.clone(),
                outcome: TaskletOutcome::CommitOutcomeUnknown,
            }),
        };
        let job = FlowJob::new(name.clone(), plan)?
            .with_custom_leaf_registration(
                prepare,
                CustomLeafRegistration::new(
                    CustomLeafKind::new("example.handler")?,
                    ComponentRevision::new("handler-v1")?,
                    StateSchemaId::new("example.state")?,
                    StateSchemaVersion::new(1)?,
                    Arc::new(SucceedCustomLeafHandler),
                ),
            )?
            .with_custom_leaf_registration(
                leaf.clone(),
                CustomLeafRegistration::new(
                    CustomLeafKind::new("example.handler")?,
                    ComponentRevision::new("handler-v1")?,
                    StateSchemaId::new("example.state")?,
                    StateSchemaVersion::new(1)?,
                    Arc::new(RetryThenCheckpointLeaf(AtomicUsize::new(0))),
                )
                .with_fault_runtime(runtime),
            )?;
        let job = if sibling_is_tasklet {
            job.with_tasklet_step(
                sibling.clone(),
                TaskletStep::new(sibling_step_name, Arc::new(CompleteTasklet)),
            )?
        } else {
            job.with_custom_leaf_registration(
                sibling.clone(),
                CustomLeafRegistration::new(
                    CustomLeafKind::new("example.handler")?,
                    ComponentRevision::new("handler-v1")?,
                    StateSchemaId::new("example.state")?,
                    StateSchemaVersion::new(1)?,
                    sibling_handler,
                ),
            )?
        };
        let job = job.with_scoped_component_registration(ScopedComponentRegistration::new(
            ScopeKind::Step,
            scoped_component,
            scoped_factory_kind,
            scoped_factory_revision,
            Vec::new(),
            Arc::new(RejectSplitSiblingScope {
                armed: reject_scope,
                terminal_write_failure: matches!(
                    mode,
                    SiblingMode::RejectScope {
                        fail_terminal_write: true,
                        ..
                    }
                )
                .then(|| inner_repo.clone()),
            }),
        )?)?;
        let wrapped = ArmedBeginFailureRepository {
            inner: inner_repo.clone(),
            fail_next_begin,
        };
        let decisions = RecordCommittedDecisions(Mutex::new(Vec::new()));
        let parameters = JobParameters::new();
        let (_, stop) = StopSource::new();
        let error = FlowLauncher::new(&wrapped, clock.as_ref(), ids.as_ref())
            .with_event_sink(&decisions)
            .launch(&job, &parameters, &stop)
            .await
            .expect_err("split with retirement + sibling error must fail");

        match mode {
            SiblingMode::BeforeWork => {
                assert!(
                    matches!(
                        error,
                        FlowRuntimeError::SplitSiblingRetirementFailure {
                            node: ref failed_node,
                            error: FaultStateError::Unavailable,
                            ref sibling,
                        } if failed_node == &leaf
                            && matches!(sibling.as_ref(), FlowRuntimeError::Repository(RepositoryError::Unavailable))
                    ),
                    "unexpected error for BeforeWork: {error:?}"
                );
            }
            SiblingMode::InFlightTerminal => {
                assert!(
                    matches!(
                        error,
                        FlowRuntimeError::SplitSiblingRetirementFailure {
                            node: ref failed_node,
                            error: FaultStateError::Unavailable,
                            ref sibling,
                        } if failed_node == &leaf
                            && matches!(sibling.as_ref(), FlowRuntimeError::Repository(RepositoryError::Unavailable))
                    ),
                    "unexpected error for InFlightTerminal: {error:?}"
                );
            }
            SiblingMode::InFlightUnknownTerminal => {
                assert!(
                    matches!(
                        error,
                        FlowRuntimeError::SplitSiblingRetirementFailure {
                            node: ref failed_node,
                            error: FaultStateError::Unavailable,
                            ref sibling,
                        } if failed_node == &leaf
                            && matches!(sibling.as_ref(), FlowRuntimeError::UnknownStepPersistence { .. })
                    ),
                    "unexpected error for InFlightUnknownTerminal: {error:?}"
                );
            }
            SiblingMode::RejectScope {
                fail_terminal_write,
                ..
            } => {
                let FlowRuntimeError::SplitSiblingRetirementFailure {
                    node,
                    error: FaultStateError::Unavailable,
                    sibling,
                } = &error
                else {
                    return Err(format!("expected both split errors, got {error:?}").into());
                };
                assert_eq!(node, &leaf);
                if fail_terminal_write {
                    assert!(matches!(
                        sibling.as_ref(),
                        FlowRuntimeError::Repository(RepositoryError::Unavailable)
                    ));
                } else {
                    assert!(matches!(
                        sibling.as_ref(),
                        FlowRuntimeError::ScopeConstruction {
                            scope: ScopeKind::Step,
                            failure: ScopeBuildFailureKind::FactoryRejected,
                            ..
                        }
                    ));
                }
            }
        }

        let mut unit = inner_repo.begin().await?;
        let instance = unit
            .find_job_instance(&JobInstanceKey::new(name, &parameters))
            .await?
            .ok_or("instance missing")?;
        let job_exec = unit
            .latest_job_execution(instance.id())
            .await?
            .ok_or("job execution missing")?;
        assert!(
            decisions
                .0
                .lock()
                .expect("decisions lock poisoned")
                .iter()
                .all(|source| source != &join),
            "split join transition must not be selected"
        );
        match mode {
            SiblingMode::BeforeWork => {
                assert_eq!(job_exec.metadata().status(), BatchStatus::Failed);
            }
            SiblingMode::InFlightTerminal => {
                assert_eq!(job_exec.metadata().status(), BatchStatus::Started);
            }
            SiblingMode::InFlightUnknownTerminal => {
                assert_eq!(job_exec.metadata().status(), BatchStatus::Unknown);
            }
            SiblingMode::RejectScope {
                fail_terminal_write,
                ..
            } => {
                let expected = if fail_terminal_write {
                    BatchStatus::Started
                } else {
                    BatchStatus::Failed
                };
                assert_eq!(job_exec.metadata().status(), expected);
                let durable = unit
                    .latest_flow_step(instance.id(), &sibling)
                    .await?
                    .ok_or("sibling step missing")?;
                let step_status = durable.execution().metadata().status();
                if fail_terminal_write {
                    assert_ne!(step_status, BatchStatus::Failed);
                } else {
                    assert_eq!(step_status, BatchStatus::Failed);
                }
            }
        }
        unit.rollback().await?;
    }
    Ok(())
}

struct UnknownWithInvalidStateHandler;

impl CustomLeafHandler for UnknownWithInvalidStateHandler {
    fn execute<'a>(
        &'a self,
        _context: CustomLeafContext<'a>,
    ) -> BoxFuture<'a, Result<CustomLeafResult, TaskletError>> {
        Box::pin(async move {
            let wrong_schema =
                context("example.wrong_schema", 1, 9).map_err(|_| TaskletError::new())?;
            Ok(
                CustomLeafResult::new(TaskletOutcome::CommitOutcomeUnknown)
                    .with_state(wrong_schema),
            )
        })
    }
}

#[tokio::test]
async fn custom_leaf_unknown_invalid_state_preserves_diagnostic_on_terminal_failure()
-> Result<(), Box<dyn Error>> {
    use oxide_batch::{FlowFailure, FlowRuntimeError, RepositoryError};

    let (name, id, plan) = node("custom-leaf-unknown-invalid-state-persist", None, None)?;
    let registration = CustomLeafRegistration::new(
        CustomLeafKind::new("example.handler")?,
        ComponentRevision::new("handler-v1")?,
        StateSchemaId::new("example.state")?,
        StateSchemaVersion::new(1)?,
        Arc::new(UnknownWithInvalidStateHandler),
    );
    let job = FlowJob::new(name, plan)?.with_custom_leaf_registration(id.clone(), registration)?;
    let (clock, ids, repository) = infrastructure();
    repository.inject_next_step_terminal_commit_failure();
    let (_, stop) = StopSource::new();
    let result = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref())
        .launch(&job, &JobParameters::new(), &stop)
        .await;
    let Err(FlowRuntimeError::UnknownStepPersistence {
        diagnostic, cause, ..
    }) = result
    else {
        return Err(format!("expected UnknownStepPersistence, got {result:?}").into());
    };
    assert_eq!(
        diagnostic.as_deref(),
        Some(&FlowFailure::CustomLeafState { node: id })
    );
    assert_eq!(
        *cause,
        FlowRuntimeError::Repository(RepositoryError::Unavailable)
    );
    Ok(())
}

struct UnknownChildTasklet(InMemoryJobRepository);

impl oxide_batch::Tasklet for UnknownChildTasklet {
    fn execute<'a>(
        &'a self,
        _context: oxide_batch::TaskletContext<'a>,
    ) -> BoxFuture<'a, Result<TaskletOutcome, TaskletError>> {
        self.0.inject_next_job_terminal_commit_failure();
        Box::pin(async { Ok(TaskletOutcome::CommitOutcomeUnknown) })
    }
}

struct CompleteTasklet;

impl oxide_batch::Tasklet for CompleteTasklet {
    fn execute<'a>(
        &'a self,
        _context: oxide_batch::TaskletContext<'a>,
    ) -> BoxFuture<'a, Result<TaskletOutcome, TaskletError>> {
        Box::pin(async { Ok(TaskletOutcome::Completed) })
    }
}

#[tokio::test(flavor = "current_thread")]
async fn split_retirement_failure_preserved_when_nested_sibling_confirms_unknown()
-> Result<(), Box<dyn Error>> {
    use oxide_batch::{
        ExitPattern, FaultStateError, FlowGraph, FlowNode, FlowRuntimeError, FlowTarget,
        FlowTransition, JobInstanceKey, JoinNode, LocalFailurePolicy, NestedJobNode, NodeId,
        SplitBranch, SplitBudget, SplitNode, StepComponents, StepNode, TaskletJob, TaskletStep,
        TerminalKind,
    };

    let (clock, ids, repository) = infrastructure();
    let child_job = Arc::new(TaskletJob::new(
        JobName::new("nested-unknown-child")?,
        TaskletStep::new(
            StepName::new("child-step")?,
            Arc::new(UnknownChildTasklet(repository.clone())),
        ),
        DefinitionRevision::new("v1")?,
        &ComponentRevision::new("child-v1")?,
    )?);

    let policy = retry_policy()?;
    let name = JobName::new("split-retirement-confirmed-unknown-sibling")?;
    let prepare = NodeId::new("prepare")?;
    let split = NodeId::new("split")?;
    let join = NodeId::new("join")?;
    let leaf = NodeId::new("leaf")?;
    let nested = NodeId::new("nested-sibling")?;

    let leaf_branch = FlowGraph::new(leaf.clone())
        .with_node(FlowNode::custom_leaf(
            CustomLeafNode::new(
                leaf.clone(),
                StepName::new("leaf")?,
                CustomLeafKind::new("example.handler")?,
                ComponentRevision::new("handler-v1")?,
                StateSchemaId::new("example.state")?,
                StateSchemaVersion::new(1)?,
            )
            .with_fault_policy(policy.clone()),
        ))
        .with_sequence(leaf.clone(), FlowTarget::Terminal(TerminalKind::Complete))?;
    let sibling_branch = FlowGraph::new(nested.clone())
        .with_node(FlowNode::nested_job(NestedJobNode::new(
            nested.clone(),
            child_job.definition_identity().clone(),
            ComponentRevision::new("mapping-v1")?,
            Vec::new(),
        )?))
        .with_sequence(nested.clone(), FlowTarget::Terminal(TerminalKind::Complete))?;
    let plan = FlowGraph::new(prepare.clone())
        .with_node(FlowNode::step(StepNode::new(
            prepare.clone(),
            StepName::new("prepare")?,
            StepComponents::Tasklet(ComponentRevision::new("prepare-v1")?),
        )))
        .with_node(FlowNode::split(
            SplitNode::new(
                split.clone(),
                vec![
                    SplitBranch::flow(leaf_branch),
                    SplitBranch::flow(sibling_branch),
                ],
                join.clone(),
                SplitBudget::new(1, 2)?,
            )
            .with_failure_policy(LocalFailurePolicy::DrainSiblings),
        ))
        .with_node(FlowNode::join(JoinNode::new(join.clone())))
        .with_sequence(prepare.clone(), FlowTarget::Node(split))?
        .with_transition(FlowTransition::new(
            join.clone(),
            ExitPattern::new("*")?,
            FlowTarget::Terminal(TerminalKind::Complete),
        ))
        .compile(&name, DefinitionRevision::new("v1")?)?;

    let store = Arc::new(RetirementFailureStore::new(
        InMemoryFaultState::new_custom_leaf(policy.retry_state_limit(), RetryStateLimit::new(1)?),
        true,
        false,
    ));
    let runtime = FaultRuntime::new(
        policy,
        Arc::new(ImmediateSleeper),
        store,
        ChunkDeliveryMode::AtLeastOnce,
    )?;

    let job = FlowJob::new(name.clone(), plan)?
        .with_tasklet_step(
            prepare,
            TaskletStep::new(StepName::new("prepare")?, Arc::new(CompleteTasklet)),
        )?
        .with_custom_leaf_registration(
            leaf.clone(),
            CustomLeafRegistration::new(
                CustomLeafKind::new("example.handler")?,
                ComponentRevision::new("handler-v1")?,
                StateSchemaId::new("example.state")?,
                StateSchemaVersion::new(1)?,
                Arc::new(RetryThenCheckpointLeaf(AtomicUsize::new(0))),
            )
            .with_fault_runtime(runtime),
        )?
        .with_nested_tasklet_job(nested, child_job)?;

    let decisions = RecordCommittedDecisions(Mutex::new(Vec::new()));
    let parameters = JobParameters::new();
    let (_, stop) = StopSource::new();
    let error = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref())
        .with_event_sink(&decisions)
        .launch(&job, &parameters, &stop)
        .await
        .expect_err("split with retirement failure + confirmed UNKNOWN sibling must fail");

    assert!(
        matches!(
            error,
            FlowRuntimeError::SplitSiblingRetirementFailure {
                node: ref failed_node,
                error: FaultStateError::Unavailable,
                ref sibling,
            } if failed_node == &leaf
                && matches!(
                    sibling.as_ref(),
                    FlowRuntimeError::NestedLaunchUncertainty { cause }
                        if matches!(cause.as_ref(), oxide_batch::LaunchError::UnknownJobFinalization { .. })
                )
        ),
        "expected retirement failure wrapping confirmed UNKNOWN nested sibling error, got {error:?}"
    );
    assert!(
        decisions
            .0
            .lock()
            .expect("decisions lock poisoned")
            .iter()
            .all(|source| source != &join),
        "split join transition must not be selected"
    );

    let mut unit = repository.begin().await?;
    let instance = unit
        .find_job_instance(&JobInstanceKey::new(name, &parameters))
        .await?
        .ok_or("instance missing")?;
    let job_exec = unit
        .latest_job_execution(instance.id())
        .await?
        .ok_or("job execution missing")?;
    assert_eq!(job_exec.metadata().status(), BatchStatus::Unknown);
    unit.rollback().await?;
    Ok(())
}

#[tokio::test]
async fn same_definition_lifecycle_recovery_requires_reconciliation_for_prior_checkpoint_reservation()
-> Result<(), Box<dyn Error>> {
    use oxide_batch::{FailureCategory, FailureId, FaultStateError, FlowFailure, RecoveryRequest};

    let policy = retry_policy()?;
    let (name, id, plan) = node(
        "custom-leaf-same-def-recovery-gate",
        None,
        Some(policy.clone()),
    )?;
    let fingerprint = *plan.fingerprint();
    let handler = Arc::new(RetryThenUncertainLeaf(AtomicUsize::new(0)));
    let store = Arc::new(InMemoryFaultState::new_custom_leaf(
        policy.retry_state_limit(),
        RetryStateLimit::new(2)?,
    ));
    let runtime = FaultRuntime::new(
        policy,
        Arc::new(ImmediateSleeper),
        store.clone(),
        ChunkDeliveryMode::AtLeastOnce,
    )?;
    let registration = CustomLeafRegistration::new(
        CustomLeafKind::new("example.handler")?,
        ComponentRevision::new("handler-v1")?,
        StateSchemaId::new("example.state")?,
        StateSchemaVersion::new(1)?,
        handler.clone(),
    )
    .with_fault_runtime(runtime);
    let job = FlowJob::new(name, plan)?.with_custom_leaf_registration(id.clone(), registration)?;
    let (clock, ids, repository) = infrastructure();
    let launcher = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref());
    let (_, stop) = StopSource::new();
    let parameters = JobParameters::new();

    // First launch reserves a retry at initial checkpoint C0, then returns UNKNOWN
    // while committing advanced checkpoint C1 (value = 7).
    let first = launcher.launch(&job, &parameters, &stop).await?;
    assert_eq!(first.outcome(), &FlowExecutionOutcome::Unknown);
    assert_eq!(handler.0.load(Ordering::SeqCst), 2);
    assert_eq!(store.unresolved().await?, 1);

    // Operator performs lifecycle recovery (UNKNOWN -> FAILED) without reconciling
    // the retained C0 reservation in the fault store.
    {
        let mut unit = repository.begin().await?;
        let request = RecoveryRequest::mark_failed(
            first.job_execution().version(),
            "operator lifecycle recovery without reservation reconciliation",
            "test-operator",
            [7; 32],
            FailureCategory::PermanentInfrastructure,
            FailureId::new(9001)?,
        )?;
        unit.recover_job_execution(first.job_execution().id(), &request)
            .await?;
        unit.commit().await?;
    }

    // Same-definition relaunch at advanced checkpoint C1 must fail closed at
    // admission rather than invoking the handler at RetryOrdinal::INITIAL.
    let blocked = launcher.launch(&job, &parameters, &stop).await?;
    assert_eq!(
        blocked.outcome(),
        &FlowExecutionOutcome::Failed(FlowFailure::CustomLeafRetryAdmission {
            node: id.clone(),
            error: FaultStateError::Unavailable,
        })
    );
    assert_eq!(
        handler.0.load(Ordering::SeqCst),
        2,
        "handler must not run before prior checkpoint reservation is explicitly reconciled"
    );

    // Explicit reconciliation of the retained C0 reservation unblocks relaunch.
    let (owner, key_c0, _) = initial_retry_identity(&fingerprint, first.instance().id(), &id);
    let identity = store
        .custom_leaf_reservation_identity(owner, key_c0)
        .await?
        .ok_or("retained C0 reservation missing")?;
    store.complete_custom_leaf(owner, key_c0, identity).await?;
    assert_eq!(store.unresolved().await?, 0);

    // Succeed on the recovered attempt (skipping RetryThenUncertainLeaf's call 2 error).
    handler.0.store(3, Ordering::SeqCst);
    let recovered = launcher.launch(&job, &parameters, &stop).await?;
    assert_eq!(recovered.outcome(), &FlowExecutionOutcome::Completed);
    assert_eq!(handler.0.load(Ordering::SeqCst), 4);
    Ok(())
}
