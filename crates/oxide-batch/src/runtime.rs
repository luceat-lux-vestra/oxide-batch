//! Async tasklet execution and cooperative stopping.

use std::any::Any;
use std::error::Error;
use std::fmt;
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_util::FutureExt;
use tokio::sync::{Notify, Semaphore};

use crate::{
    BatchStatus, BoxFuture, Clock, CompiledExecutionPlan, ComponentRevision, DefinitionError,
    DefinitionIdentity, DefinitionRevision, ExecutionAttempt, ExecutionCorrelation, ExitStatus,
    FailureCategory, FailureSummary, FlowSelectionError, FlowTarget, IdGenerator, JobExecution,
    JobExecutionId, JobExecutionListener, JobInstance, JobInstanceId, JobInstanceKey, JobName,
    JobParameters, JobRepository, LifecycleEvent, LifecycleEventKind, LifecycleEventSink,
    LifecycleTransition, ListenerContext, ListenerFailure, ListenerFailureKind, ListenerPhase,
    NodeId, RepositoryError, StepComponents, StepExecution, StepExecutionId, StepExecutionListener,
    StepName, StepNode, TerminalKind,
};

/// A dynamically dispatched, single-invocation asynchronous step body.
///
/// Implementations may borrow both themselves and the call-scoped
/// [`TaskletContext`] for the entire returned future. They must observe the
/// supplied [`StopToken`] when performing cancellable or repeated work.
///
/// ```
/// use oxide_batch::{
///     BoxFuture, Tasklet, TaskletContext, TaskletError, TaskletOutcome,
/// };
///
/// struct ImportTasklet;
///
/// impl Tasklet for ImportTasklet {
///     fn execute<'a>(
///         &'a self,
///         context: TaskletContext<'a>,
///     ) -> BoxFuture<'a, Result<TaskletOutcome, TaskletError>> {
///         Box::pin(async move {
///             if context.stop_token().is_stop_requested() {
///                 return Ok(TaskletOutcome::Stopped);
///             }
///             let _parameters = context.parameters();
///             Ok(TaskletOutcome::Completed)
///         })
///     }
/// }
/// ```
pub trait Tasklet: Send + Sync {
    /// Executes the step body once.
    fn execute<'a>(
        &'a self,
        context: TaskletContext<'a>,
    ) -> BoxFuture<'a, Result<TaskletOutcome, TaskletError>>;
}

/// A synchronous tasklet isolated by [`BlockingTaskletAdapter`].
///
/// Once this method starts it runs to completion even when stop is requested.
/// The adapter reports that request as a late stop after the method returns.
pub trait BlockingTasklet: Send + Sync + 'static {
    /// Executes owned call context on a blocking worker.
    ///
    /// # Errors
    ///
    /// Returns [`TaskletError`] when user work cannot complete.
    fn execute(&self, context: BlockingTaskletContext) -> Result<TaskletOutcome, TaskletError>;
}

/// A validated one-step tasklet definition.
pub struct TaskletStep {
    name: StepName,
    tasklet: Arc<dyn Tasklet>,
    listeners: Vec<Arc<dyn StepExecutionListener>>,
}

impl TaskletStep {
    /// Constructs a step from its validated name and async body.
    #[must_use]
    pub fn new(name: StepName, tasklet: Arc<dyn Tasklet>) -> Self {
        Self {
            name,
            tasklet,
            listeners: Vec::new(),
        }
    }

    /// Registers a step listener in deterministic before-order.
    #[must_use]
    pub fn with_listener(mut self, listener: Arc<dyn StepExecutionListener>) -> Self {
        self.listeners.push(listener);
        self
    }

    /// Borrows the step name.
    #[must_use]
    pub const fn name(&self) -> &StepName {
        &self.name
    }

    pub(crate) fn tasklet(&self) -> &dyn Tasklet {
        self.tasklet.as_ref()
    }

    pub(crate) fn listeners(&self) -> &[Arc<dyn StepExecutionListener>] {
        &self.listeners
    }
}

impl fmt::Debug for TaskletStep {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TaskletStep")
            .field("name", &self.name)
            .field("listener_count", &self.listeners.len())
            .finish_non_exhaustive()
    }
}

/// A validated single-step job definition.
pub struct TaskletJob {
    name: JobName,
    step: TaskletStep,
    plan: CompiledExecutionPlan,
    listeners: Vec<Arc<dyn JobExecutionListener>>,
}

impl fmt::Debug for TaskletJob {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TaskletJob")
            .field("name", &self.name)
            .field("step", &self.step)
            .field("definition", self.plan.definition_identity())
            .field("listener_count", &self.listeners.len())
            .finish()
    }
}

impl TaskletJob {
    /// Constructs a tasklet job with explicit restart-relevant revisions.
    ///
    /// Applications that may durably restart a job should use this constructor
    /// and change the component revision whenever the tasklet's durable
    /// behavior changes.
    ///
    /// # Errors
    ///
    /// Returns [`DefinitionError`] if the bounded canonical manifest cannot be
    /// encoded.
    pub fn new(
        name: JobName,
        step: TaskletStep,
        revision: DefinitionRevision,
        component_revision: &ComponentRevision,
    ) -> Result<Self, DefinitionError> {
        let definition =
            DefinitionIdentity::tasklet(&name, step.name(), revision, component_revision)?;
        let plan = lower_one_step(
            definition,
            one_step_node(
                step.name(),
                StepComponents::Tasklet(component_revision.clone()),
            )?,
        )?;
        Ok(Self {
            name,
            step,
            plan,
            listeners: Vec::new(),
        })
    }

    pub(crate) fn from_lowered_plan(
        name: JobName,
        step: TaskletStep,
        plan: CompiledExecutionPlan,
    ) -> Self {
        Self {
            name,
            step,
            plan,
            listeners: Vec::new(),
        }
    }

    /// Registers a job listener in deterministic before-order.
    #[must_use]
    pub fn with_listener(mut self, listener: Arc<dyn JobExecutionListener>) -> Self {
        self.listeners.push(listener);
        self
    }

    /// Borrows the job name.
    #[must_use]
    pub const fn name(&self) -> &JobName {
        &self.name
    }

    /// Borrows the sole step.
    #[must_use]
    pub const fn step(&self) -> &TaskletStep {
        &self.step
    }

    /// Borrows the exact restart-relevant definition identity.
    #[must_use]
    pub const fn definition_identity(&self) -> &DefinitionIdentity {
        self.plan.definition_identity()
    }

    /// Borrows the in-memory compatibility plan this wrapper lowers into.
    ///
    /// The plan retains the wrapper's original manifest bytes, format, and
    /// fingerprint. Its synthetic graph routes the framework's own exit codes
    /// to terminals and records no durable flow decision.
    #[must_use]
    pub const fn compiled_plan(&self) -> &CompiledExecutionPlan {
        &self.plan
    }
}

/// Derives the synthetic step node of a one-step compatibility plan.
///
/// The node identifier is the validated step name, which already satisfies the
/// logical-identifier rules, so lowering never invents an identity.
pub(crate) fn one_step_node(
    step_name: &StepName,
    components: StepComponents,
) -> Result<StepNode, DefinitionError> {
    Ok(StepNode::new(
        NodeId::new(step_name.as_str())?,
        step_name.clone(),
        components,
    ))
}

/// Lowers one validated wrapper step into its compatibility plan.
///
/// The framework derives every value from inputs it has already validated, so
/// a rejected graph reports [`DefinitionError::CompatibilityLowering`] rather
/// than an application mistake.
pub(crate) fn lower_one_step(
    definition: DefinitionIdentity,
    node: StepNode,
) -> Result<CompiledExecutionPlan, DefinitionError> {
    CompiledExecutionPlan::compatibility_one_step(definition, node)
        .map_err(|_| DefinitionError::CompatibilityLowering)
}

/// Borrowed execution data supplied to an asynchronous tasklet.
///
/// Its references are call-scoped and cannot be retained as static framework
/// or application state:
///
/// ```compile_fail
/// use oxide_batch::{JobParameters, TaskletContext};
///
/// fn escape(context: TaskletContext<'_>) -> &'static JobParameters {
///     context.parameters()
/// }
/// ```
#[derive(Clone, Copy)]
pub struct TaskletContext<'a> {
    parameters: &'a JobParameters,
    job_execution_id: JobExecutionId,
    step_execution_id: StepExecutionId,
    stop: &'a StopToken,
    correlation: &'a ExecutionCorrelation,
    event_sink: Option<&'a dyn LifecycleEventSink>,
    terminal_rollback: &'a AtomicBool,
    job_scope: Option<&'a crate::scope_live::LiveScope>,
    step_scope: Option<&'a crate::scope_live::LiveScope>,
}

impl<'a> TaskletContext<'a> {
    pub(crate) const fn new_for_flow(
        parameters: &'a JobParameters,
        job_execution_id: JobExecutionId,
        step_execution_id: StepExecutionId,
        stop: &'a StopToken,
        correlation: &'a ExecutionCorrelation,
        terminal_rollback: &'a AtomicBool,
        job_scope: Option<&'a crate::scope_live::LiveScope>,
        step_scope: Option<&'a crate::scope_live::LiveScope>,
    ) -> Self {
        Self {
            parameters,
            job_execution_id,
            step_execution_id,
            stop,
            correlation,
            event_sink: None,
            terminal_rollback,
            job_scope,
            step_scope,
        }
    }

    /// Borrows the launch parameters.
    #[must_use]
    pub const fn parameters(&self) -> &'a JobParameters {
        self.parameters
    }

    /// Returns the enclosing job-attempt identifier.
    #[must_use]
    pub const fn job_execution_id(self) -> JobExecutionId {
        self.job_execution_id
    }

    /// Returns this step-attempt identifier.
    #[must_use]
    pub const fn step_execution_id(self) -> StepExecutionId {
        self.step_execution_id
    }

    /// Borrows the cooperative stop token.
    #[must_use]
    pub const fn stop_token(&self) -> &'a StopToken {
        self.stop
    }

    /// Borrows the validated execution correlation.
    #[must_use]
    pub const fn correlation(&self) -> &'a ExecutionCorrelation {
        self.correlation
    }

    /// Borrows one process-local scoped component visible to this tasklet.
    ///
    /// Job and step scopes are separate namespaces even when they reuse the
    /// same logical component identifier.
    #[must_use]
    pub fn scoped_component(
        &self,
        scope: crate::ScopeKind,
        id: &crate::ScopedComponentId,
    ) -> Option<&crate::ScopedComponentHandle> {
        match scope {
            crate::ScopeKind::Job => self.job_scope.and_then(|live| live.component(id)),
            crate::ScopeKind::Step => self.step_scope.and_then(|live| live.component(id)),
            _ => None,
        }
    }

    /// Borrows one scoped component as its concrete application type.
    #[must_use]
    pub fn scoped_component_as<T>(
        &self,
        scope: crate::ScopeKind,
        id: &crate::ScopedComponentId,
    ) -> Option<&T>
    where
        T: Any + Send + Sync,
    {
        self.scoped_component(scope, id)
            .and_then(crate::ScopedComponentHandle::downcast_ref::<T>)
    }

    pub(crate) fn emit_chunk_event(&self, kind: LifecycleEventKind, sequence: crate::ChunkCount) {
        let Some(sink) = self.event_sink else {
            return;
        };
        let event = LifecycleEvent::chunk(kind, self.correlation.clone(), sequence);
        let _ = catch_unwind(AssertUnwindSafe(|| sink.emit(&event)));
    }

    pub(crate) fn emit_fault_event(&self, fault: &crate::chunk_runtime::FaultRuntimeEvent) {
        let Some(sink) = self.event_sink else {
            return;
        };
        let mut event = LifecycleEvent::fault(
            fault.kind,
            self.correlation.clone(),
            fault.sequence,
            fault.phase,
        );
        if let Some(summary) = fault.summary {
            event = event.with_failure(summary);
        }
        if let Some(ordinal) = fault.ordinal {
            event = event.with_retry_ordinal(ordinal);
        }
        if let Some(backoff) = fault.backoff {
            event = event.with_backoff(backoff);
        }
        let _ = catch_unwind(AssertUnwindSafe(|| sink.emit(&event)));
    }

    pub(crate) fn acknowledge_terminal_rollback(&self) {
        self.terminal_rollback.store(true, Ordering::Release);
    }

    fn into_blocking(self) -> BlockingTaskletContext {
        BlockingTaskletContext {
            parameters: self.parameters.clone(),
            job_execution_id: self.job_execution_id,
            step_execution_id: self.step_execution_id,
            stop: self.stop.clone(),
        }
    }
}

impl fmt::Debug for TaskletContext<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TaskletContext")
            .field("job_execution_id", &self.job_execution_id)
            .field("step_execution_id", &self.step_execution_id)
            .field("stop_requested", &self.stop.is_stop_requested())
            .field("correlation", &self.correlation)
            .field("event_sink", &self.event_sink.map(|_| "<attached>"))
            .field(
                "terminal_rollback",
                &self.terminal_rollback.load(Ordering::Acquire),
            )
            .finish_non_exhaustive()
    }
}

/// Owned execution data supplied to an isolated blocking tasklet.
#[derive(Clone, Debug)]
pub struct BlockingTaskletContext {
    parameters: JobParameters,
    job_execution_id: JobExecutionId,
    step_execution_id: StepExecutionId,
    stop: StopToken,
}

impl BlockingTaskletContext {
    /// Borrows the launch parameters.
    #[must_use]
    pub const fn parameters(&self) -> &JobParameters {
        &self.parameters
    }

    /// Returns the enclosing job-attempt identifier.
    #[must_use]
    pub const fn job_execution_id(&self) -> JobExecutionId {
        self.job_execution_id
    }

    /// Returns this step-attempt identifier.
    #[must_use]
    pub const fn step_execution_id(&self) -> StepExecutionId {
        self.step_execution_id
    }

    /// Borrows the cooperative stop token.
    ///
    /// Blocking code cannot be interrupted after it starts. This token is
    /// useful only for application-specific polling inside the synchronous
    /// body; the adapter still awaits the body before returning.
    #[must_use]
    pub const fn stop_token(&self) -> &StopToken {
        &self.stop
    }
}

/// The user-controlled result of one tasklet invocation.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum TaskletOutcome {
    /// User work finished successfully.
    Completed,
    /// User work completed with a custom bounded flow-facing exit status.
    ///
    /// The lifecycle status remains `COMPLETED`; only transition selection and
    /// the persisted exit status observe this value.
    CompletedWith(ExitStatus),
    /// User work observed a cooperative stop.
    Stopped,
    /// A blocking adapter completed already-running synchronous work and then
    /// observed stop.
    ///
    /// Application tasklets should return [`Self::Stopped`]. This variant is
    /// emitted by [`BlockingTaskletAdapter`] to preserve the late-stop
    /// limitation in the launch report.
    StoppedAfterBlockingWork,
    /// An adapter-owned commit returned without a knowable durable outcome.
    ///
    /// Application tasklets should not return this variant. It exists so
    /// framework adapters can persist `UNKNOWN` without guessing.
    CommitOutcomeUnknown,
}

/// A value-redacted typed user-component failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TaskletError {
    kind: TaskletErrorKind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TaskletErrorKind {
    Component,
    Panic,
}

impl TaskletError {
    /// Constructs a classified tasklet failure.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            kind: TaskletErrorKind::Component,
        }
    }

    /// Classifies an arbitrary user error without retaining its payload.
    #[must_use]
    pub fn from_error(error: impl Error + Send + Sync + 'static) -> Self {
        drop(error);
        Self::new()
    }

    const fn panic() -> Self {
        Self {
            kind: TaskletErrorKind::Panic,
        }
    }
}

impl Default for TaskletError {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for TaskletError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("the tasklet failed")
    }
}

impl Error for TaskletError {}

#[derive(Debug)]
struct StopState {
    requested: AtomicBool,
    notify: Notify,
}

/// The owner used by application code or an operator adapter to request stop.
#[derive(Clone, Debug)]
pub struct StopSource {
    state: Arc<StopState>,
}

/// A cloneable cooperative stop token passed to user work.
#[derive(Clone, Debug)]
pub struct StopToken {
    state: Arc<StopState>,
}

impl StopSource {
    /// Creates a stop source and its corresponding tasklet token.
    #[must_use]
    pub fn new() -> (Self, StopToken) {
        let state = Arc::new(StopState {
            requested: AtomicBool::new(false),
            notify: Notify::new(),
        });
        (
            Self {
                state: Arc::clone(&state),
            },
            StopToken { state },
        )
    }

    /// Requests a cooperative stop and wakes current waiters.
    pub fn request_stop(&self) {
        self.state.requested.store(true, Ordering::Release);
        self.state.notify.notify_waiters();
    }
}

impl StopToken {
    /// Returns whether stop has been requested.
    #[must_use]
    pub fn is_stop_requested(&self) -> bool {
        self.state.requested.load(Ordering::Acquire)
    }

    /// Waits for a stop request without exposing an executor-specific type.
    pub async fn cancelled(&self) {
        loop {
            let notified = self.state.notify.notified();
            if self.is_stop_requested() {
                return;
            }
            notified.await;
        }
    }

    pub(crate) fn request_stop(&self) {
        self.state.requested.store(true, Ordering::Release);
        self.state.notify.notify_waiters();
    }
}

/// The maximum interval between durable operator-stop observations.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct StopPollInterval(Duration);

impl StopPollInterval {
    /// The accepted default of one second.
    pub const DEFAULT: Self = Self(Duration::from_secs(1));

    /// Validates `100 ms..=60 s`.
    ///
    /// # Errors
    ///
    /// Returns [`LaunchError::InvalidStopPollInterval`] outside the bound.
    pub fn new(value: Duration) -> Result<Self, LaunchError> {
        if !(Duration::from_millis(100)..=Duration::from_mins(1)).contains(&value) {
            return Err(LaunchError::InvalidStopPollInterval);
        }
        Ok(Self(value))
    }

    /// Returns the validated duration.
    #[must_use]
    pub const fn get(self) -> Duration {
        self.0
    }
}

impl Default for StopPollInterval {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Classifies when a cooperative stop was observed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum StopTiming {
    /// Stop was requested before user work started.
    BeforeStart,
    /// An asynchronous tasklet observed stop while it was running.
    DuringExecution,
    /// Stop arrived after synchronous work started and was reported after it
    /// completed.
    AfterBlockingWork,
}

/// Classifies a tasklet failure without exposing an error or panic payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum TaskletFailure {
    /// The tasklet returned [`TaskletError`].
    Error,
    /// The tasklet panicked before or while its future was polled.
    Panic,
    /// A listener returned a classified error.
    ListenerError,
    /// A listener panicked at its framework boundary.
    ListenerPanic,
}

/// The stable execution result captured by a launch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum TaskletExecutionOutcome {
    /// The job and step completed.
    Completed,
    /// The job and step failed at the tasklet boundary.
    Failed(TaskletFailure),
    /// The job and step stopped cooperatively.
    Stopped(StopTiming),
    /// A resource commit may or may not have reached durable storage.
    Unknown,
}

/// Final persisted execution snapshots returned by [`JobLauncher`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LaunchReport {
    instance: JobInstance,
    job_execution: JobExecution,
    step_execution: StepExecution,
    outcome: TaskletExecutionOutcome,
    original_outcome: Option<TaskletExecutionOutcome>,
    original_failure: Option<FailureSummary>,
    listener_failures: Vec<ListenerFailure>,
}

impl LaunchReport {
    /// Borrows the selected logical job instance.
    #[must_use]
    pub const fn instance(&self) -> &JobInstance {
        &self.instance
    }

    /// Borrows the final job-execution snapshot.
    #[must_use]
    pub const fn job_execution(&self) -> &JobExecution {
        &self.job_execution
    }

    /// Borrows the final step-execution snapshot.
    #[must_use]
    pub const fn step_execution(&self) -> &StepExecution {
        &self.step_execution
    }

    /// Returns the classified user-work outcome.
    #[must_use]
    pub const fn outcome(&self) -> TaskletExecutionOutcome {
        self.outcome
    }

    /// Returns the provisional tasklet or nested-listener outcome retained
    /// when an after-listener changed the enclosing result.
    #[must_use]
    pub const fn original_outcome(&self) -> Option<TaskletExecutionOutcome> {
        self.original_outcome
    }

    /// Returns the original redacted tasklet failure retained when a listener
    /// changed the final outcome.
    #[must_use]
    pub const fn original_failure(&self) -> Option<FailureSummary> {
        self.original_failure
    }

    /// Borrows listener failures in callback execution order.
    #[must_use]
    pub fn listener_failures(&self) -> &[ListenerFailure] {
        &self.listener_failures
    }
}

/// A launch failure that prevented a final execution report.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum LaunchError {
    /// Metadata creation, transition, or commit failed.
    Repository(RepositoryError),
    /// A commit acknowledgement was lost and fresh inspection also failed.
    CommitReconciliation {
        /// Failure encountered while inspecting the ambiguous commit.
        cause: Box<LaunchError>,
    },
    /// The step reported UNKNOWN but its terminal persistence is unconfirmed.
    UnknownStepPersistence {
        /// Step whose handler reported an uncertain outcome.
        step_execution_id: StepExecutionId,
        /// Error preventing terminal confirmation.
        cause: Box<LaunchError>,
    },
    /// Both the reported UNKNOWN step write and its job fence are unconfirmed.
    UnknownStepJobFinalization {
        /// Job whose UNKNOWN fence could not be confirmed.
        job_execution_id: JobExecutionId,
        /// Original typed UNKNOWN step persistence error.
        prior: Box<LaunchError>,
        /// Error preventing the job fence from being confirmed.
        cause: Box<LaunchError>,
    },
    /// The step is durably UNKNOWN but job finalization is unconfirmed.
    UnknownJobFinalization {
        /// Job whose terminal persistence could not be confirmed.
        job_execution_id: JobExecutionId,
        /// Durably UNKNOWN step.
        step_execution_id: StepExecutionId,
        /// Error preventing terminal confirmation.
        cause: Box<LaunchError>,
    },
    /// The compiled plan could not route a produced exit outcome.
    Flow(FlowSelectionError),
    /// The launcher was given a plan it cannot execute.
    ///
    /// This launcher executes the one-step compatibility plan that
    /// [`TaskletJob`] and [`ChunkJob`](crate::ChunkJob) lower into. Multi-node
    /// graphs are executed by the durable-flow runtime.
    UnsupportedPlan,
    /// The durable stop-poll interval was outside `100 ms..=60 s`.
    InvalidStopPollInterval,
    /// Process shutdown stopped intake before this launch was accepted.
    ShuttingDown,
}

impl fmt::Display for LaunchError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Repository(error) => {
                write!(formatter, "job repository operation failed: {error}")
            }
            Self::CommitReconciliation { cause } => write!(
                formatter,
                "repository commit outcome is unknown and reconciliation failed: {cause}"
            ),
            Self::UnknownStepPersistence {
                step_execution_id,
                cause,
            } => write!(
                formatter,
                "step {step_execution_id} reported UNKNOWN but terminal persistence was not confirmed: {cause}"
            ),
            Self::UnknownStepJobFinalization {
                job_execution_id,
                prior,
                cause,
            } => write!(
                formatter,
                "job {job_execution_id} UNKNOWN fence was not confirmed after {prior}: {cause}"
            ),
            Self::UnknownJobFinalization {
                job_execution_id,
                step_execution_id,
                cause,
            } => write!(
                formatter,
                "job {job_execution_id} finalization was not confirmed after durable UNKNOWN step {step_execution_id}: {cause}"
            ),
            Self::Flow(error) => write!(formatter, "compiled plan could not route: {error}"),
            Self::UnsupportedPlan => {
                formatter.write_str("this launcher executes one-step compatibility plans only")
            }
            Self::InvalidStopPollInterval => {
                formatter.write_str("stop poll interval must be between 100 ms and 60 seconds")
            }
            Self::ShuttingDown => formatter.write_str("runtime intake is shutting down"),
        }
    }
}

impl Error for LaunchError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Repository(error) => Some(error),
            Self::CommitReconciliation { cause }
            | Self::UnknownStepPersistence { cause, .. }
            | Self::UnknownJobFinalization { cause, .. }
            | Self::UnknownStepJobFinalization { cause, .. } => Some(cause.as_ref()),
            Self::Flow(error) => Some(error),
            Self::UnsupportedPlan | Self::InvalidStopPollInterval | Self::ShuttingDown => None,
        }
    }
}

impl LaunchError {
    fn reconciliation(self) -> Self {
        Self::CommitReconciliation {
            cause: Box::new(self),
        }
    }

    fn step_persistence(
        self,
        step_execution_id: StepExecutionId,
        outcome: TaskletExecutionOutcome,
    ) -> Self {
        if outcome == TaskletExecutionOutcome::Unknown {
            Self::UnknownStepPersistence {
                step_execution_id,
                cause: Box::new(self),
            }
        } else {
            self
        }
    }

    fn job_finalization(
        self,
        job_execution_id: JobExecutionId,
        step_execution_id: StepExecutionId,
        outcome: TaskletExecutionOutcome,
    ) -> Self {
        if outcome == TaskletExecutionOutcome::Unknown {
            Self::UnknownJobFinalization {
                job_execution_id,
                step_execution_id,
                cause: Box::new(self),
            }
        } else {
            self
        }
    }
}

impl From<RepositoryError> for LaunchError {
    fn from(error: RepositoryError) -> Self {
        Self::Repository(error)
    }
}

impl From<FlowSelectionError> for LaunchError {
    fn from(error: FlowSelectionError) -> Self {
        Self::Flow(error)
    }
}

/// Async-first launcher for one-step tasklet jobs.
///
/// The launcher borrows its repository, clock, and identifier source and never
/// creates or owns an async runtime.
pub struct JobLauncher<'a> {
    repository: &'a dyn JobRepository,
    clock: &'a dyn Clock,
    ids: &'a dyn IdGenerator,
    event_sink: Option<&'a dyn LifecycleEventSink>,
    execution_control: Option<(crate::OwnerToken, StopPollInterval)>,
    shutdown_signal: Option<&'a crate::ShutdownSignal>,
}

impl<'a> JobLauncher<'a> {
    /// Constructs a launcher from explicitly owned infrastructure ports.
    #[must_use]
    pub const fn new(
        repository: &'a dyn JobRepository,
        clock: &'a dyn Clock,
        ids: &'a dyn IdGenerator,
    ) -> Self {
        Self {
            repository,
            clock,
            ids,
            event_sink: None,
            execution_control: None,
            shutdown_signal: None,
        }
    }

    /// Attaches a non-authoritative lifecycle-event sink.
    #[must_use]
    pub const fn with_event_sink(mut self, event_sink: &'a dyn LifecycleEventSink) -> Self {
        self.event_sink = Some(event_sink);
        self
    }

    /// Enables durable ownership evidence and operator-stop polling.
    #[must_use]
    pub const fn with_execution_control(
        mut self,
        owner: crate::OwnerToken,
        interval: StopPollInterval,
    ) -> Self {
        self.execution_control = Some((owner, interval));
        self
    }

    /// Attaches the application-owned process-shutdown intake and cancellation signal.
    #[must_use]
    pub const fn with_shutdown_signal(mut self, signal: &'a crate::ShutdownSignal) -> Self {
        self.shutdown_signal = Some(signal);
        self
    }

    /// Creates and executes one registry-proven launch or restart attempt.
    ///
    /// The exact live definition fingerprint and application-owned executable artifact
    /// identity are verified against the immutable registry before any lifecycle unit
    /// of work is opened for the attempt.
    ///
    /// # Errors
    ///
    /// Returns [`LaunchError`] before lifecycle creation when the exact definition is
    /// unregistered, drifted, or bound to another artifact; otherwise returns the same
    /// failures as [`Self::launch`].
    pub async fn launch_registered(
        &self,
        job: &TaskletJob,
        artifact: &crate::DefinitionArtifactId,
        parameters: &JobParameters,
        stop: &StopToken,
    ) -> Result<LaunchReport, LaunchError> {
        self.ensure_accepting()?;
        crate::service::verify_registered_definition(
            self.repository,
            job.definition_identity(),
            artifact,
        )
        .await?;
        self.launch(job, parameters, stop).await
    }

    /// Creates and executes one launch or restart attempt.
    ///
    /// Creation is committed before the `STARTED` transition, and `STARTED` is
    /// committed before user work. A final status is committed after the
    /// tasklet boundary returns. Dropping this future can therefore leave an
    /// accepted execution in `STARTING` or `STARTED`; recovery must inspect the
    /// repository rather than infer an outcome.
    ///
    /// # Errors
    ///
    /// Returns [`LaunchError`] when a repository operation, lifecycle update,
    /// or commit fails. A tasklet error or panic is instead persisted as a
    /// failed execution and returned in [`LaunchReport`].
    #[allow(
        clippy::too_many_lines,
        reason = "the launch method keeps the listener nesting and commit order visible"
    )]
    pub async fn launch(
        &self,
        job: &TaskletJob,
        parameters: &JobParameters,
        stop: &StopToken,
    ) -> Result<LaunchReport, LaunchError> {
        self.ensure_accepting()?;
        let key = JobInstanceKey::new(job.name.clone(), parameters);
        let graph = self
            .create_execution_graph(&key, job.step.name(), job.definition_identity(), None)
            .await?;
        self.launch_created(job, parameters, stop, graph).await
    }

    /// Creates and executes one explicitly selected compatible restart.
    ///
    /// This path never infers a transitive or unnamed edge. The supplied live
    /// execution contract must target the exact definition being launched and
    /// the repository must already contain the byte-exact durable edge.
    ///
    /// # Errors
    ///
    /// Returns [`LaunchError`] before lifecycle commit when the selected edge
    /// does not target the job, is not the registered direct edge, or any
    /// restart-state transformation fails.
    pub async fn launch_compatible(
        &self,
        job: &TaskletJob,
        upgrade: &crate::DefinitionUpgradeExecution,
        parameters: &JobParameters,
        stop: &StopToken,
    ) -> Result<LaunchReport, LaunchError> {
        self.ensure_accepting()?;
        if upgrade.upgrade().to() != job.definition_identity() {
            return Err(RepositoryError::DefinitionUpgradeFailed.into());
        }
        let key = JobInstanceKey::new(job.name.clone(), parameters);
        let graph = self
            .create_execution_graph(
                &key,
                job.step.name(),
                job.definition_identity(),
                Some(upgrade),
            )
            .await?;
        self.launch_created(job, parameters, stop, graph).await
    }

    /// Executes an already-linked `STARTING` child attempt through the same
    /// lifecycle/listener/tasklet engine as an ordinary launch.
    pub(crate) async fn launch_precreated(
        &self,
        job: &TaskletJob,
        parameters: &JobParameters,
        stop: &StopToken,
        instance_id: JobInstanceId,
        execution_id: JobExecutionId,
    ) -> Result<LaunchReport, LaunchError> {
        self.ensure_accepting()?;
        let graph = self
            .prepare_precreated_execution_graph(job, parameters, instance_id, execution_id)
            .await?;
        self.launch_created(job, parameters, stop, graph).await
    }

    #[allow(
        clippy::too_many_lines,
        reason = "the launch method keeps the listener nesting and commit order visible"
    )]
    async fn launch_created(
        &self,
        job: &TaskletJob,
        parameters: &JobParameters,
        stop: &StopToken,
        graph: CreatedExecutionGraph,
    ) -> Result<LaunchReport, LaunchError> {
        let plan = job.compiled_plan();
        self.emit_event(LifecycleEventKind::LaunchAccepted, &graph.correlation, None);
        self.emit_event(LifecycleEventKind::JobStarting, &graph.correlation, None);
        self.emit_event(LifecycleEventKind::StepStarting, &graph.correlation, None);

        self.poll_execution_control(graph.job_execution.id(), stop)
            .await?;
        self.observe_process_shutdown(stop);

        if stop.is_stop_requested() {
            let (job_execution, step_execution) = self
                .stop_graph(
                    plan,
                    &graph.job_execution,
                    &graph.step_execution,
                    &graph.correlation,
                )
                .await?;
            return Ok(LaunchReport {
                instance: graph.instance,
                job_execution,
                step_execution,
                outcome: TaskletExecutionOutcome::Stopped(StopTiming::BeforeStart),
                original_outcome: None,
                original_failure: None,
                listener_failures: Vec::new(),
            });
        }

        let context = ListenerContext::new(&graph.correlation, parameters, stop);
        if let Some(failure) = self.run_before_job(&job.listeners, context).await? {
            let outcome = listener_failure_outcome(failure.kind());
            let step_execution = self
                .finish_step(
                    &graph.step_execution,
                    outcome,
                    Some(failure.summary()),
                    None,
                    false,
                    &graph.correlation,
                )
                .await?;
            let job_execution = self
                .finish_job(
                    &graph.job_execution,
                    Self::terminal_status(plan, outcome)?,
                    Some(failure.summary()),
                    &graph.correlation,
                )
                .await?;
            return Ok(LaunchReport {
                instance: graph.instance,
                job_execution,
                step_execution,
                outcome,
                original_outcome: None,
                original_failure: None,
                listener_failures: vec![failure],
            });
        }

        let started_job = self
            .start_job(&graph.job_execution, &graph.correlation)
            .await?;
        self.poll_execution_control(started_job.id(), stop).await?;
        self.observe_process_shutdown(stop);
        if stop.is_stop_requested() {
            let (job_execution, step_execution) = self
                .stop_graph(
                    plan,
                    &started_job,
                    &graph.step_execution,
                    &graph.correlation,
                )
                .await?;
            return Ok(LaunchReport {
                instance: graph.instance,
                job_execution,
                step_execution,
                outcome: TaskletExecutionOutcome::Stopped(StopTiming::BeforeStart),
                original_outcome: None,
                original_failure: None,
                listener_failures: Vec::new(),
            });
        }

        if let Some(failure) = self.run_before_step(&job.step.listeners, context).await? {
            let outcome = listener_failure_outcome(failure.kind());
            let step_execution = self
                .finish_step(
                    &graph.step_execution,
                    outcome,
                    Some(failure.summary()),
                    None,
                    false,
                    &graph.correlation,
                )
                .await?;
            let mut listener_failures = vec![failure];
            let mut original_outcome = None;
            let after_job_failures = self
                .run_after_job(&job.listeners, context, outcome, true)
                .await?;
            if !after_job_failures.is_empty() {
                original_outcome = Some(outcome);
                listener_failures.extend(after_job_failures);
            }
            let final_outcome = listener_failure_outcome(listener_failures[0].kind());
            let job_execution = self
                .finish_job(
                    &started_job,
                    Self::terminal_status(plan, final_outcome)?,
                    Some(listener_failures[0].summary()),
                    &graph.correlation,
                )
                .await?;
            return Ok(LaunchReport {
                instance: graph.instance,
                job_execution,
                step_execution,
                outcome: final_outcome,
                original_outcome,
                original_failure: None,
                listener_failures,
            });
        }

        let started_step = self
            .start_step(&graph.step_execution, &graph.correlation)
            .await?;
        let terminal_rollback = AtomicBool::new(false);
        let tasklet_context = TaskletContext {
            parameters,
            job_execution_id: started_job.id(),
            step_execution_id: started_step.id(),
            stop,
            correlation: &graph.correlation,
            event_sink: self.event_sink,
            terminal_rollback: &terminal_rollback,
            job_scope: None,
            step_scope: None,
        };
        let invocation = self
            .invoke_with_execution_control(
                started_job.id(),
                job.step.tasklet.as_ref(),
                tasklet_context,
                stop,
            )
            .await?;
        let mut custom_exit = None;
        let provisional_outcome = match invocation {
            Ok(TaskletOutcome::Completed) if !stop.is_stop_requested() => {
                TaskletExecutionOutcome::Completed
            }
            Ok(TaskletOutcome::CompletedWith(exit_status)) if !stop.is_stop_requested() => {
                custom_exit = Some(exit_status);
                TaskletExecutionOutcome::Completed
            }
            Ok(
                TaskletOutcome::Completed
                | TaskletOutcome::CompletedWith(_)
                | TaskletOutcome::Stopped,
            ) => TaskletExecutionOutcome::Stopped(StopTiming::DuringExecution),
            Ok(TaskletOutcome::StoppedAfterBlockingWork) => {
                TaskletExecutionOutcome::Stopped(StopTiming::AfterBlockingWork)
            }
            Ok(TaskletOutcome::CommitOutcomeUnknown) => TaskletExecutionOutcome::Unknown,
            Err(failure) => TaskletExecutionOutcome::Failed(failure),
        };
        let tasklet_failure = if matches!(
            provisional_outcome,
            TaskletExecutionOutcome::Failed(TaskletFailure::Error | TaskletFailure::Panic)
        ) {
            Some(self.next_failure_summary()?)
        } else {
            None
        };

        let mut outcome = provisional_outcome;
        let mut original_outcome = None;
        let mut listener_failures = self
            .run_after_step(
                &job.step.listeners,
                context,
                outcome,
                tasklet_failure.is_some(),
            )
            .await?;
        if let Some(failure) = listener_failures.first()
            && outcome != TaskletExecutionOutcome::Unknown
        {
            original_outcome = Some(outcome);
            outcome = listener_failure_outcome(failure.kind());
            custom_exit = None;
        }
        let step_failure = listener_failures
            .first()
            .map(|failure| failure.summary())
            .or(tasklet_failure);
        let step_result = async {
            let durable_step = self
                .reload_step(started_step.id())
                .await
                .map_err(|error| error.step_persistence(started_step.id(), outcome))?;
            self.finish_step(
                &durable_step,
                outcome,
                step_failure,
                custom_exit.as_ref(),
                terminal_rollback.load(Ordering::Acquire),
                &graph.correlation,
            )
            .await
            .map_err(|error| error.step_persistence(durable_step.id(), outcome))
        }
        .await;
        let step_execution = match step_result {
            Ok(execution) => execution,
            Err(prior) if outcome == TaskletExecutionOutcome::Unknown => {
                // Do not claim the step write succeeded. Fence the job using
                // the handler's reported uncertainty, keeping both errors if
                // the independent job write is also unconfirmed.
                return match self
                    .finish_job(&started_job, BatchStatus::Unknown, None, &graph.correlation)
                    .await
                {
                    Ok(_) => Err(prior),
                    Err(cause) => Err(LaunchError::UnknownStepJobFinalization {
                        job_execution_id: started_job.id(),
                        prior: Box::new(prior),
                        cause: Box::new(cause),
                    }),
                };
            }
            Err(error) => return Err(error),
        };

        let after_job_failures = self
            .run_after_job(&job.listeners, context, outcome, step_failure.is_some())
            .await
            .map_err(|error| {
                error.job_finalization(started_job.id(), step_execution.id(), outcome)
            })?;
        let job_listener_supersedes_step = !after_job_failures.is_empty()
            && listener_failures.is_empty()
            && outcome != TaskletExecutionOutcome::Unknown;
        if !after_job_failures.is_empty() {
            if original_outcome.is_none() && outcome != TaskletExecutionOutcome::Unknown {
                original_outcome = Some(outcome);
            }
            if job_listener_supersedes_step {
                outcome = listener_failure_outcome(after_job_failures[0].kind());
            }
            listener_failures.extend(after_job_failures);
        }
        let job_failure = listener_failures
            .first()
            .map(|failure| failure.summary())
            .or(tasklet_failure);
        // An after-job failure can supersede the outcome of an already
        // committed step. Do not route that new outcome by the old step exit.
        let job_status = if job_listener_supersedes_step {
            Self::terminal_status(plan, outcome)?
        } else {
            Self::terminal_status_for_exit(plan, outcome, step_execution.metadata().exit_status())?
        };
        let job_execution = self
            .finish_job(&started_job, job_status, job_failure, &graph.correlation)
            .await
            .map_err(|error| {
                error.job_finalization(started_job.id(), step_execution.id(), outcome)
            })?;

        Ok(LaunchReport {
            instance: graph.instance,
            job_execution,
            step_execution,
            outcome,
            original_outcome,
            original_failure: original_outcome.and(tasklet_failure),
            listener_failures,
        })
    }

    async fn reload_step(&self, id: StepExecutionId) -> Result<StepExecution, LaunchError> {
        let mut unit = self.repository.begin().await?;
        let step = unit
            .get_step_execution(id)
            .await?
            .ok_or(RepositoryError::StepExecutionNotFound { id })?;
        unit.rollback().await?;
        Ok(step)
    }

    async fn poll_execution_control(
        &self,
        execution_id: JobExecutionId,
        stop: &StopToken,
    ) -> Result<(), LaunchError> {
        let Some((owner, _)) = self.execution_control else {
            return Ok(());
        };
        let mut unit = self.repository.begin().await?;
        let control = unit
            .observe_execution_control(execution_id, &owner, self.clock.now())
            .await?;
        unit.commit().await?;
        if !control.owner_matches() {
            return Err(RepositoryError::ExecutionOwned { id: execution_id }.into());
        }
        if control.stop_requested() {
            stop.request_stop();
        }
        Ok(())
    }

    async fn invoke_with_execution_control(
        &self,
        execution_id: JobExecutionId,
        tasklet: &dyn Tasklet,
        context: TaskletContext<'_>,
        stop: &StopToken,
    ) -> Result<Result<TaskletOutcome, TaskletFailure>, LaunchError> {
        if self.execution_control.is_none() && self.shutdown_signal.is_none() {
            return Ok(invoke_tasklet(tasklet, context).await);
        }
        let invocation = invoke_tasklet(tasklet, context);
        tokio::pin!(invocation);
        let mut shutdown_observed = false;
        loop {
            tokio::select! {
                result = &mut invocation => return Ok(result),
                () = async {
                    match self.execution_control {
                        Some((_, interval)) => tokio::time::sleep(interval.get()).await,
                        None => std::future::pending().await,
                    }
                } => {
                    self.poll_execution_control(execution_id, stop).await?;
                }
                () = async {
                    match self.shutdown_signal {
                        Some(signal) => signal.cancelled().await,
                        None => std::future::pending().await,
                    }
                }, if !shutdown_observed => {
                    shutdown_observed = true;
                    stop.request_stop();
                }
            }
        }
    }

    fn ensure_accepting(&self) -> Result<(), LaunchError> {
        self.shutdown_signal.map_or(Ok(()), |signal| {
            signal
                .ensure_accepting()
                .map_err(|_| LaunchError::ShuttingDown)
        })
    }

    fn observe_process_shutdown(&self, stop: &StopToken) {
        if self
            .shutdown_signal
            .is_some_and(crate::ShutdownSignal::is_shutdown_requested)
        {
            stop.request_stop();
        }
    }

    async fn prepare_precreated_execution_graph(
        &self,
        job: &TaskletJob,
        parameters: &JobParameters,
        instance_id: JobInstanceId,
        execution_id: JobExecutionId,
    ) -> Result<CreatedExecutionGraph, LaunchError> {
        let key = JobInstanceKey::new(job.name.clone(), parameters);
        let mut unit = self.repository.begin().await?;
        let instance = unit
            .get_job_instance(instance_id)
            .await?
            .ok_or(RepositoryError::JobInstanceNotFound { id: instance_id })?;
        if instance.key() != &key {
            unit.rollback().await?;
            return Err(RepositoryError::FlowStateCorrupt.into());
        }
        let mut job_execution = unit
            .get_job_execution(execution_id)
            .await?
            .ok_or(RepositoryError::JobExecutionNotFound { id: execution_id })?;
        if job_execution.job_instance_id() != instance_id
            || job_execution.metadata().status() != BatchStatus::Starting
        {
            unit.rollback().await?;
            return Err(RepositoryError::FlowStateCorrupt.into());
        }
        if let Some((owner, _)) = self.execution_control {
            job_execution = unit
                .claim_execution_owner(
                    job_execution.id(),
                    job_execution.version(),
                    &owner,
                    self.clock.now(),
                )
                .await?;
        }
        let node_id =
            NodeId::new(job.step.name().as_str()).map_err(|_| RepositoryError::FlowStateCorrupt)?;
        let existing_step = unit.flow_step_execution(execution_id, &node_id).await?;
        let step_execution = match existing_step {
            None => {
                unit.create_step_execution(execution_id, job.step.name())
                    .await?
            }
            Some(step)
                if step.step_name() == job.step.name()
                    && step.metadata().status() == BatchStatus::Starting =>
            {
                step
            }
            Some(_) => {
                unit.rollback().await?;
                return Err(RepositoryError::FlowStateCorrupt.into());
            }
        };
        let attempt = ExecutionAttempt::new(unit.job_execution_attempt(execution_id).await?);
        unit.commit().await?;
        let correlation = ExecutionCorrelation::new(
            key.job_name().clone(),
            instance_id,
            execution_id,
            attempt,
            job.step.name().clone(),
            step_execution.id(),
            attempt,
        );
        Ok(CreatedExecutionGraph {
            instance,
            job_execution,
            step_execution,
            correlation,
        })
    }

    async fn create_execution_graph(
        &self,
        key: &JobInstanceKey,
        step_name: &StepName,
        definition: &DefinitionIdentity,
        upgrade: Option<&crate::DefinitionUpgradeExecution>,
    ) -> Result<CreatedExecutionGraph, LaunchError> {
        let mut unit = self.repository.begin().await?;
        let instance = unit
            .select_or_create_job_instance(key)
            .await?
            .instance()
            .clone();
        let job_execution = match upgrade {
            Some(upgrade) => {
                unit.create_job_execution_with_upgrade(instance.id(), upgrade)
                    .await?
            }
            None => {
                unit.create_job_execution_with_definition(instance.id(), definition)
                    .await?
            }
        };
        let job_execution = if let Some((owner, _)) = self.execution_control {
            unit.claim_execution_owner(
                job_execution.id(),
                job_execution.version(),
                &owner,
                self.clock.now(),
            )
            .await?
        } else {
            job_execution
        };
        let step_execution = unit
            .create_step_execution(job_execution.id(), step_name)
            .await?;
        let attempt = ExecutionAttempt::new(unit.job_execution_attempt(job_execution.id()).await?);
        match unit.commit().await {
            Ok(()) => {}
            Err(RepositoryError::CommitOutcomeUnknown) if upgrade.is_some() => {
                let mut recovery = self.repository.begin().await?;
                let durable_job = recovery.get_job_execution(job_execution.id()).await?;
                let durable_step = recovery.get_step_execution(step_execution.id()).await?;
                let durable_latest = recovery.latest_job_execution(instance.id()).await?;
                recovery.rollback().await?;
                let exact = durable_job.as_ref() == Some(&job_execution)
                    && durable_step.as_ref() == Some(&step_execution)
                    && durable_latest.as_ref().map(JobExecution::id) == Some(job_execution.id());
                if !exact {
                    return Err(RepositoryError::CommitOutcomeUnknown.into());
                }
            }
            Err(error) => return Err(error.into()),
        }
        let correlation = ExecutionCorrelation::new(
            key.job_name().clone(),
            instance.id(),
            job_execution.id(),
            attempt,
            step_name.clone(),
            step_execution.id(),
            attempt,
        );
        Ok(CreatedExecutionGraph {
            instance,
            job_execution,
            step_execution,
            correlation,
        })
    }

    async fn start_job(
        &self,
        job: &JobExecution,
        correlation: &ExecutionCorrelation,
    ) -> Result<JobExecution, LaunchError> {
        let now = self.clock.now();
        let mut unit = self.repository.begin().await?;
        let started_job = unit
            .transition_job_execution(
                job.id(),
                job.version(),
                LifecycleTransition::new(BatchStatus::Started, now),
            )
            .await?;
        unit.commit().await?;
        self.emit_event(LifecycleEventKind::JobStarted, correlation, None);
        Ok(started_job)
    }

    async fn start_step(
        &self,
        step: &StepExecution,
        correlation: &ExecutionCorrelation,
    ) -> Result<StepExecution, LaunchError> {
        let now = self.clock.now();
        let mut unit = self.repository.begin().await?;
        let started_step = unit
            .transition_step_execution(
                step.id(),
                step.version(),
                LifecycleTransition::new(BatchStatus::Started, now),
            )
            .await?;
        unit.commit().await?;
        self.emit_event(LifecycleEventKind::StepStarted, correlation, None);
        Ok(started_step)
    }

    async fn finish_job(
        &self,
        job: &JobExecution,
        status: BatchStatus,
        failure: Option<FailureSummary>,
        correlation: &ExecutionCorrelation,
    ) -> Result<JobExecution, LaunchError> {
        let exit_status = status_exit_status(status);
        let now = self.clock.now();
        let mut unit = self.repository.begin().await?;
        let current = if self.execution_control.is_some() {
            unit.get_job_execution(job.id())
                .await?
                .ok_or(RepositoryError::JobExecutionNotFound { id: job.id() })?
        } else {
            job.clone()
        };
        let job = unit
            .enrich_job_exit_status(current.id(), current.version(), &exit_status)
            .await?;
        let transition = transition_for_outcome(status, now, failure)?;
        let job = unit
            .transition_job_execution(job.id(), job.version(), transition)
            .await?;
        match unit.commit().await {
            Ok(()) => {}
            Err(RepositoryError::CommitOutcomeUnknown) => {
                let mut inspection = self
                    .repository
                    .begin()
                    .await
                    .map_err(|error| LaunchError::from(error).reconciliation())?;
                let durable = inspection
                    .get_job_execution(job.id())
                    .await
                    .map_err(|error| LaunchError::from(error).reconciliation())?;
                inspection
                    .rollback()
                    .await
                    .map_err(|error| LaunchError::from(error).reconciliation())?;
                if durable.as_ref() != Some(&job) {
                    return Err(RepositoryError::CommitOutcomeUnknown.into());
                }
            }
            Err(error) => return Err(error.into()),
        }
        self.emit_event(job_event_kind(status), correlation, failure);
        Ok(job)
    }

    async fn finish_step(
        &self,
        step: &StepExecution,
        outcome: TaskletExecutionOutcome,
        failure: Option<FailureSummary>,
        custom_exit: Option<&ExitStatus>,
        terminal_rollback: bool,
        correlation: &ExecutionCorrelation,
    ) -> Result<StepExecution, LaunchError> {
        let (status, default_exit) = final_status(outcome);
        let exit_status = custom_exit.unwrap_or(&default_exit);
        let now = self.clock.now();
        let mut unit = self.repository.begin().await?;
        let step = unit
            .enrich_step_exit_status(step.id(), step.version(), exit_status)
            .await?;
        let mut transition = transition_for_outcome(status, now, failure)?;
        if terminal_rollback {
            transition = transition.with_terminal_rollback();
        }
        let step = unit
            .transition_step_execution(step.id(), step.version(), transition)
            .await?;
        match unit.commit().await {
            Ok(()) => {}
            Err(RepositoryError::CommitOutcomeUnknown) => {
                if self
                    .reload_step(step.id())
                    .await
                    .map_err(LaunchError::reconciliation)?
                    != step
                {
                    return Err(RepositoryError::CommitOutcomeUnknown.into());
                }
            }
            Err(error) => return Err(error.into()),
        }
        self.emit_final_event(outcome, correlation, failure);
        Ok(step)
    }

    async fn stop_graph(
        &self,
        plan: &CompiledExecutionPlan,
        job: &JobExecution,
        step: &StepExecution,
        correlation: &ExecutionCorrelation,
    ) -> Result<(JobExecution, StepExecution), LaunchError> {
        let stopping_job = self.mark_job_stopping(job, correlation).await?;
        let stopping_step = self.mark_step_stopping(step, correlation).await?;
        let outcome = TaskletExecutionOutcome::Stopped(StopTiming::BeforeStart);
        let step = self
            .finish_step(&stopping_step, outcome, None, None, false, correlation)
            .await?;
        let status = Self::terminal_status(plan, outcome)?;
        let job = self
            .finish_job(&stopping_job, status, None, correlation)
            .await?;
        Ok((job, step))
    }

    async fn mark_job_stopping(
        &self,
        job: &JobExecution,
        correlation: &ExecutionCorrelation,
    ) -> Result<JobExecution, LaunchError> {
        let mut unit = self.repository.begin().await?;
        let current = if self.execution_control.is_some() {
            unit.get_job_execution(job.id())
                .await?
                .ok_or(RepositoryError::JobExecutionNotFound { id: job.id() })?
        } else {
            job.clone()
        };
        if current.metadata().status() == BatchStatus::Stopping {
            unit.rollback().await?;
            self.emit_event(LifecycleEventKind::JobStopping, correlation, None);
            return Ok(current);
        }
        let job = unit
            .transition_job_execution(
                current.id(),
                current.version(),
                LifecycleTransition::new(BatchStatus::Stopping, self.clock.now()),
            )
            .await?;
        unit.commit().await?;
        self.emit_event(LifecycleEventKind::JobStopping, correlation, None);
        Ok(job)
    }

    async fn mark_step_stopping(
        &self,
        step: &StepExecution,
        correlation: &ExecutionCorrelation,
    ) -> Result<StepExecution, LaunchError> {
        let mut unit = self.repository.begin().await?;
        let step = unit
            .transition_step_execution(
                step.id(),
                step.version(),
                LifecycleTransition::new(BatchStatus::Stopping, self.clock.now()),
            )
            .await?;
        unit.commit().await?;
        self.emit_event(LifecycleEventKind::StepStopping, correlation, None);
        Ok(step)
    }

    async fn run_before_job(
        &self,
        listeners: &[Arc<dyn JobExecutionListener>],
        context: ListenerContext<'_>,
    ) -> Result<Option<ListenerFailure>, LaunchError> {
        for (index, listener) in listeners.iter().enumerate() {
            if let Err(kind) = invoke_before_job(listener.as_ref(), context).await {
                return self
                    .listener_failure(ListenerPhase::BeforeJob, index, kind, context)
                    .map(Some);
            }
        }
        Ok(None)
    }

    async fn run_before_step(
        &self,
        listeners: &[Arc<dyn StepExecutionListener>],
        context: ListenerContext<'_>,
    ) -> Result<Option<ListenerFailure>, LaunchError> {
        for (index, listener) in listeners.iter().enumerate() {
            if let Err(kind) = invoke_before_step(listener.as_ref(), context).await {
                return self
                    .listener_failure(ListenerPhase::BeforeStep, index, kind, context)
                    .map(Some);
            }
        }
        Ok(None)
    }

    async fn run_after_job(
        &self,
        listeners: &[Arc<dyn JobExecutionListener>],
        context: ListenerContext<'_>,
        outcome: TaskletExecutionOutcome,
        existing_failure: bool,
    ) -> Result<Vec<ListenerFailure>, LaunchError> {
        let mut failures = Vec::new();
        for (index, listener) in listeners.iter().enumerate().rev() {
            if let Err(kind) = invoke_after_job(listener.as_ref(), context, outcome).await {
                match self.listener_failure(ListenerPhase::AfterJob, index, kind, context) {
                    Ok(failure) => failures.push(failure),
                    // Keep authoritative uncertainty or an allocated failure.
                    Err(_)
                        if outcome == TaskletExecutionOutcome::Unknown
                            || existing_failure
                            || !failures.is_empty() =>
                    {
                        self.emit_event(
                            LifecycleEventKind::JobAfterListenerFailed,
                            context.correlation(),
                            None,
                        );
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(failures)
    }

    async fn run_after_step(
        &self,
        listeners: &[Arc<dyn StepExecutionListener>],
        context: ListenerContext<'_>,
        outcome: TaskletExecutionOutcome,
        existing_failure: bool,
    ) -> Result<Vec<ListenerFailure>, LaunchError> {
        let mut failures = Vec::new();
        for (index, listener) in listeners.iter().enumerate().rev() {
            if let Err(kind) = invoke_after_step(listener.as_ref(), context, outcome).await {
                match self.listener_failure(ListenerPhase::AfterStep, index, kind, context) {
                    Ok(failure) => failures.push(failure),
                    // Keep authoritative uncertainty or an allocated failure.
                    Err(_)
                        if outcome == TaskletExecutionOutcome::Unknown
                            || existing_failure
                            || !failures.is_empty() =>
                    {
                        self.emit_event(
                            LifecycleEventKind::StepAfterListenerFailed,
                            context.correlation(),
                            None,
                        );
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(failures)
    }

    fn listener_failure(
        &self,
        phase: ListenerPhase,
        registration_index: usize,
        kind: ListenerFailureKind,
        context: ListenerContext<'_>,
    ) -> Result<ListenerFailure, LaunchError> {
        let summary = self.next_failure_summary()?;
        let event_kind = match phase {
            ListenerPhase::BeforeJob => LifecycleEventKind::JobBeforeListenerFailed,
            ListenerPhase::BeforeStep => LifecycleEventKind::StepBeforeListenerFailed,
            ListenerPhase::AfterStep => LifecycleEventKind::StepAfterListenerFailed,
            ListenerPhase::AfterJob => LifecycleEventKind::JobAfterListenerFailed,
        };
        self.emit_event(event_kind, context.correlation(), Some(summary));
        Ok(ListenerFailure::new(
            phase,
            registration_index,
            kind,
            summary,
        ))
    }

    fn next_failure_summary(&self) -> Result<FailureSummary, LaunchError> {
        Ok(FailureSummary::new(
            FailureCategory::UserComponent,
            self.ids
                .next_failure_id()
                .map_err(RepositoryError::Identifier)?,
        ))
    }

    fn emit_final_event(
        &self,
        outcome: TaskletExecutionOutcome,
        correlation: &ExecutionCorrelation,
        failure: Option<FailureSummary>,
    ) {
        let kind = match outcome {
            TaskletExecutionOutcome::Completed => LifecycleEventKind::StepCompleted,
            TaskletExecutionOutcome::Stopped(_) => LifecycleEventKind::StepStopped,
            TaskletExecutionOutcome::Failed(_) => LifecycleEventKind::StepFailed,
            TaskletExecutionOutcome::Unknown => LifecycleEventKind::StepUnknown,
        };
        self.emit_event(kind, correlation, failure);
    }

    /// Routes one step outcome through the compiled plan.
    ///
    /// An unknown commit never reaches the graph. The runtime cannot know what
    /// happened, and the accepted M3 terminal set deliberately has no unknown
    /// terminal, so routing it would downgrade an unknown outcome to a decided
    /// one. It fails closed as `UNKNOWN` instead.
    fn terminal_status(
        plan: &CompiledExecutionPlan,
        outcome: TaskletExecutionOutcome,
    ) -> Result<BatchStatus, LaunchError> {
        let (_, exit_status) = final_status(outcome);
        Self::terminal_status_for_exit(plan, outcome, &exit_status)
    }

    fn terminal_status_for_exit(
        plan: &CompiledExecutionPlan,
        outcome: TaskletExecutionOutcome,
        exit_status: &ExitStatus,
    ) -> Result<BatchStatus, LaunchError> {
        if matches!(outcome, TaskletExecutionOutcome::Unknown) {
            return Ok(BatchStatus::Unknown);
        }
        if plan.manifest_format() == oxide_batch_core::MANIFEST_FORMAT_ONE_STEP
            && outcome == TaskletExecutionOutcome::Completed
            && exit_status.code().as_str() != "COMPLETED"
        {
            return Ok(BatchStatus::Completed);
        }
        match plan.select_target(plan.entry(), exit_status.code())? {
            FlowTarget::Terminal(TerminalKind::Complete) => Ok(BatchStatus::Completed),
            FlowTarget::Terminal(TerminalKind::Fail) => Ok(BatchStatus::Failed),
            FlowTarget::Terminal(TerminalKind::Stop) => Ok(BatchStatus::Stopped),
            // A node target, and any terminal this build does not know:
            // `TerminalKind` is `#[non_exhaustive]`, and an unrecognized
            // terminal is an unsupported plan, never a guessed status.
            _ => Err(LaunchError::UnsupportedPlan),
        }
    }

    fn emit_event(
        &self,
        kind: LifecycleEventKind,
        correlation: &ExecutionCorrelation,
        failure: Option<FailureSummary>,
    ) {
        let Some(sink) = self.event_sink else {
            return;
        };
        let event = failure.map_or_else(
            || LifecycleEvent::new(kind, correlation.clone()),
            |summary| LifecycleEvent::failed(kind, correlation.clone(), summary),
        );
        let _ = catch_unwind(AssertUnwindSafe(|| sink.emit(&event)));
    }
}

struct CreatedExecutionGraph {
    instance: JobInstance,
    job_execution: JobExecution,
    step_execution: StepExecution,
    correlation: ExecutionCorrelation,
}

const fn job_event_kind(status: BatchStatus) -> LifecycleEventKind {
    match status {
        BatchStatus::Completed => LifecycleEventKind::JobCompleted,
        BatchStatus::Stopped => LifecycleEventKind::JobStopped,
        BatchStatus::Unknown => LifecycleEventKind::JobUnknown,
        _ => LifecycleEventKind::JobFailed,
    }
}

fn status_exit_status(status: BatchStatus) -> ExitStatus {
    match status {
        BatchStatus::Completed => ExitStatus::completed(),
        BatchStatus::Stopped => ExitStatus::stopped(),
        BatchStatus::Unknown => ExitStatus::unknown(),
        _ => ExitStatus::failed(),
    }
}

fn final_status(outcome: TaskletExecutionOutcome) -> (BatchStatus, ExitStatus) {
    match outcome {
        TaskletExecutionOutcome::Completed => (BatchStatus::Completed, ExitStatus::completed()),
        TaskletExecutionOutcome::Stopped(_) => (BatchStatus::Stopped, ExitStatus::stopped()),
        TaskletExecutionOutcome::Failed(_) => (BatchStatus::Failed, ExitStatus::failed()),
        TaskletExecutionOutcome::Unknown => (BatchStatus::Unknown, ExitStatus::unknown()),
    }
}

fn transition_for_outcome(
    status: BatchStatus,
    transitioned_at: std::time::SystemTime,
    failure: Option<FailureSummary>,
) -> Result<LifecycleTransition, LaunchError> {
    if matches!(status, BatchStatus::Failed) {
        let summary = failure.ok_or(RepositoryError::Unavailable)?;
        Ok(LifecycleTransition::failed(transitioned_at, summary))
    } else {
        Ok(LifecycleTransition::new(status, transitioned_at))
    }
}

const fn listener_failure_outcome(kind: ListenerFailureKind) -> TaskletExecutionOutcome {
    match kind {
        ListenerFailureKind::Error => {
            TaskletExecutionOutcome::Failed(TaskletFailure::ListenerError)
        }
        ListenerFailureKind::Panic => {
            TaskletExecutionOutcome::Failed(TaskletFailure::ListenerPanic)
        }
    }
}

async fn invoke_before_job(
    listener: &dyn JobExecutionListener,
    context: ListenerContext<'_>,
) -> Result<(), ListenerFailureKind> {
    let future = catch_unwind(AssertUnwindSafe(|| listener.before_job(context)))
        .map_err(|_| ListenerFailureKind::Panic)?;
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(_)) => Err(ListenerFailureKind::Error),
        Err(_) => Err(ListenerFailureKind::Panic),
    }
}

async fn invoke_after_job(
    listener: &dyn JobExecutionListener,
    context: ListenerContext<'_>,
    outcome: TaskletExecutionOutcome,
) -> Result<(), ListenerFailureKind> {
    let future = catch_unwind(AssertUnwindSafe(|| listener.after_job(context, outcome)))
        .map_err(|_| ListenerFailureKind::Panic)?;
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(_)) => Err(ListenerFailureKind::Error),
        Err(_) => Err(ListenerFailureKind::Panic),
    }
}

pub(crate) async fn invoke_before_step(
    listener: &dyn StepExecutionListener,
    context: ListenerContext<'_>,
) -> Result<(), ListenerFailureKind> {
    let future = catch_unwind(AssertUnwindSafe(|| listener.before_step(context)))
        .map_err(|_| ListenerFailureKind::Panic)?;
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(_)) => Err(ListenerFailureKind::Error),
        Err(_) => Err(ListenerFailureKind::Panic),
    }
}

pub(crate) async fn invoke_after_step(
    listener: &dyn StepExecutionListener,
    context: ListenerContext<'_>,
    outcome: TaskletExecutionOutcome,
) -> Result<(), ListenerFailureKind> {
    let future = catch_unwind(AssertUnwindSafe(|| listener.after_step(context, outcome)))
        .map_err(|_| ListenerFailureKind::Panic)?;
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(_)) => Err(ListenerFailureKind::Error),
        Err(_) => Err(ListenerFailureKind::Panic),
    }
}

pub(crate) async fn invoke_tasklet(
    tasklet: &dyn Tasklet,
    context: TaskletContext<'_>,
) -> Result<TaskletOutcome, TaskletFailure> {
    let future = catch_unwind(AssertUnwindSafe(|| tasklet.execute(context)))
        .map_err(|_| TaskletFailure::Panic)?;
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(Ok(outcome)) => Ok(outcome),
        Ok(Err(error)) => match error.kind {
            TaskletErrorKind::Component => Err(TaskletFailure::Error),
            TaskletErrorKind::Panic => Err(TaskletFailure::Panic),
        },
        Err(_) => Err(TaskletFailure::Panic),
    }
}

/// Isolates synchronous tasklet work behind a bounded Tokio blocking pool.
///
/// The semaphore limits submitted blocking calls independently of Tokio's
/// process-wide blocking-thread limit. This adapter requires the launch future
/// to be polled inside a Tokio runtime, but does not create or own one.
pub struct BlockingTaskletAdapter<T> {
    tasklet: Arc<T>,
    permits: Arc<Semaphore>,
}

impl<T> BlockingTaskletAdapter<T>
where
    T: BlockingTasklet,
{
    /// Constructs an adapter with an explicit nonzero concurrency bound.
    #[must_use]
    pub fn new(tasklet: T, maximum_concurrency: NonZeroUsize) -> Self {
        Self {
            tasklet: Arc::new(tasklet),
            permits: Arc::new(Semaphore::new(maximum_concurrency.get())),
        }
    }
}

impl<T> fmt::Debug for BlockingTaskletAdapter<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BlockingTaskletAdapter")
            .field("available_permits", &self.permits.available_permits())
            .finish_non_exhaustive()
    }
}

impl<T> Tasklet for BlockingTaskletAdapter<T>
where
    T: BlockingTasklet,
{
    fn execute<'a>(
        &'a self,
        context: TaskletContext<'a>,
    ) -> BoxFuture<'a, Result<TaskletOutcome, TaskletError>> {
        Box::pin(async move {
            if context.stop.is_stop_requested() {
                return Ok(TaskletOutcome::Stopped);
            }

            let permit = tokio::select! {
                result = Arc::clone(&self.permits).acquire_owned() => {
                    match result {
                        Ok(permit) => permit,
                        Err(_) => return Err(TaskletError::new()),
                    }
                }
                () = context.stop.cancelled() => return Ok(TaskletOutcome::Stopped),
            };
            if context.stop.is_stop_requested() {
                return Ok(TaskletOutcome::Stopped);
            }

            let stop = context.stop.clone();
            let tasklet = Arc::clone(&self.tasklet);
            let owned_context = context.into_blocking();
            let joined = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                if owned_context.stop_token().is_stop_requested() {
                    (false, Ok(TaskletOutcome::Stopped))
                } else {
                    (true, tasklet.execute(owned_context))
                }
            })
            .await;

            let (started, result) = match joined {
                Ok(result) => result,
                Err(error) if error.is_panic() => return Err(TaskletError::panic()),
                Err(_) => return Err(TaskletError::new()),
            };
            let outcome = result?;
            if started && stop.is_stop_requested() {
                Ok(TaskletOutcome::StoppedAfterBlockingWork)
            } else {
                Ok(outcome)
            }
        })
    }
}
