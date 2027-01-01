//! Deterministic single-threaded chunk-step orchestration.

use std::collections::BTreeSet;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::FutureExt;
use sha2::{Digest, Sha256};
use tokio::sync::Mutex as AsyncMutex;

use crate::runtime::{lower_one_step, one_step_node};
use crate::{
    AdaptiveCompletionPolicy, BackoffOutcome, BoxFuture, BoxedStream, ChunkCommitReceipt,
    ChunkCompletion, ChunkCompletionContext, ChunkCompletionOutcome, ChunkComponentRevisions,
    ChunkCount, ChunkCounts, ChunkFaultProgress, ChunkSize, ChunkTransaction,
    ChunkTransactionContext, ChunkTransactionError, ChunkTransactionManager, CompiledExecutionPlan,
    CompletionPolicy, ComponentRevision, ComponentStateEnvelope, ComponentStreamIdentity,
    DefinitionError, DefinitionIdentity, DefinitionRevision, ExecutionCorrelation, FailureCategory,
    FailureId, FailureSummary, FaultDecision, FaultDescriptor, FaultEvidence, FaultPhase,
    FaultProgress, FaultRuntime, InFlightPolicy, InheritedStepProgress, ItemListenerContext,
    ItemListenerFailure, ItemListenerSet, ItemProcessor, ItemReader, ItemStream, ItemWriter,
    JobExecutionListener, JobLauncher, JobName, JobParameters, LaunchError, LaunchReport,
    LifecycleEventKind, ListenerFailureKind, ProcessContext, ProcessOutcome, ProcessorError,
    ReadContext, ReadOutcome, ReaderError, RestartabilityDeclaration, RetryCounts, RetryKey,
    RetryOrdinal, RetryOutcome, RetryReservation, RollbackDisposition, SkipCounts, StepComponents,
    StepExecutionListener, StepName, StopToken, StreamCloseContext, StreamOpenContext,
    StreamRuntimeOutcome, StreamStateContract, StreamUpdateContext, Tasklet, TaskletContext,
    TaskletError, TaskletJob, TaskletOutcome, TaskletStep, WriteContext, WriteOutcome, WriterError,
};

/// Distinguishes who registered one runtime [`ItemStream`] entry, so a
/// completion-policy replacement can remove exactly the registrations it
/// itself installed and never one a caller registered directly.
///
/// Ownership is tracked explicitly per entry rather than inferred from
/// [`ComponentStreamIdentity`] equality: two entries can legitimately share
/// one identity for a moment while a `ChunkStep` is still being built (a
/// manual registration and a policy's own registration, installed in either
/// order), and removing "whatever this policy reports" must never remove
/// the wrong one just because the values match.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StreamOwner {
    /// Registered directly via [`ChunkStep::with_item_stream`].
    Manual,
    /// Registered by [`ChunkStep::with_completion_policy`] on behalf of the
    /// installed [`CompletionPolicy`]'s own [`CompletionPolicy::stream_registrations`].
    Policy,
}

/// One runtime [`ItemStream`] registration and its explicit provenance.
type StreamRegistration = (
    ComponentStreamIdentity,
    Arc<BoxedStream>,
    StreamStateContract,
    StreamOwner,
);

/// A validated one-step chunk definition.
pub struct ChunkStep<I, O, R, P, W> {
    name: StepName,
    size: ChunkSize,
    reader: R,
    processor: P,
    writer: W,
    transactions: Arc<dyn ChunkTransactionManager>,
    completion: Arc<dyn ChunkCompletion>,
    completion_policy: Option<Arc<dyn CompletionPolicy>>,
    listeners: Vec<Arc<dyn ChunkListener>>,
    step_listeners: Vec<Arc<dyn StepExecutionListener>>,
    item_listeners: ItemListenerSet<I, O>,
    fault: Option<FaultRuntime>,
    streams: Vec<StreamRegistration>,
    in_flight_policy: InFlightPolicy,
    definition_digest: [u8; 32],
    direct_unknown: AtomicBool,
}

impl<I, O, R, P, W> ChunkStep<I, O, R, P, W>
where
    R: ItemReader<I>,
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
{
    /// Constructs a chunk step from facade-owned component and transaction
    /// ports.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        name: StepName,
        size: ChunkSize,
        reader: R,
        processor: P,
        writer: W,
        transactions: Arc<dyn ChunkTransactionManager>,
        completion: Arc<dyn ChunkCompletion>,
    ) -> Self {
        Self {
            name,
            size,
            reader,
            processor,
            writer,
            transactions,
            completion,
            completion_policy: None,
            listeners: Vec::new(),
            step_listeners: Vec::new(),
            item_listeners: ItemListenerSet::new(),
            fault: None,
            streams: Vec::new(),
            in_flight_policy: InFlightPolicy::FinishChunk,
            definition_digest: [0; 32],
            direct_unknown: AtomicBool::new(false),
        }
    }

    /// Replaces the post-commit completion observer installed by [`Self::new`].
    ///
    /// Additive parity with the other post-construction `with_*` methods:
    /// [`Self::new`] requires a [`ChunkCompletion`] up front because it is a
    /// required construction port, not because every caller has an opinion
    /// about it. [`crate::ChunkPipelineBuilder`] installs a no-op default and
    /// uses this method to let a caller override it without hand-rolling a
    /// [`ChunkCompletion`] implementation for the common case that does not
    /// need one.
    #[must_use]
    pub fn with_completion(mut self, completion: Arc<dyn ChunkCompletion>) -> Self {
        self.completion = completion;
        self
    }

    /// Installs an additional early-completion policy.
    ///
    /// The configured [`ChunkSize`] passed to [`Self::new`] always remains
    /// the hard resource-safety ceiling for buffered items; installing a
    /// policy here only allows a chunk to stop *earlier* than that ceiling,
    /// per `REPEAT-POLICY-001`. Without a policy, completion is exactly the
    /// pre-#151 `ChunkSize`-only behavior.
    ///
    /// Also registers every [`ItemStream`] that `policy` (or, for a
    /// [`crate::CompositeCompletionPolicy`], any of its members at any
    /// nesting depth) reports through
    /// [`CompletionPolicy::stream_registrations`], bound to that exact
    /// instance. This is the only place that registration happens, so an
    /// [`AdaptiveCompletionPolicy`] gets its persisted decision wired
    /// correctly whether it is installed directly here or nested anywhere
    /// inside a composite -- there is no second, composite-blind path that
    /// could silently drop it.
    ///
    /// Calling this again to replace a previously installed policy first
    /// removes exactly the previous policy's own registered streams --
    /// every entry this method itself tagged as policy-owned, never a
    /// manually registered [`Self::with_item_stream`] entry that happens
    /// to coexist, even under the identical [`ComponentStreamIdentity`]: a
    /// policy replacement is a full replacement of what *this method*
    /// installed, not an accumulation of every policy this step ever
    /// installed, and ownership is tracked per entry rather than inferred
    /// from identity equality, so a coincidental identity collision with a
    /// manual registration can never cause that manual entry to be removed.
    #[must_use]
    pub fn with_completion_policy(mut self, policy: Arc<dyn CompletionPolicy>) -> Self {
        if self.completion_policy.is_some() {
            self.streams
                .retain(|(_, _, _, owner)| *owner != StreamOwner::Policy);
        }
        for (identity, stream, contract) in policy.stream_registrations() {
            self.streams
                .push((identity, stream, contract, StreamOwner::Policy));
        }
        self.completion_policy = Some(policy);
        self
    }

    /// Registers one [`AdaptiveCompletionPolicy`] instance as this step's
    /// completion policy.
    ///
    /// A thin, discoverable alias for [`Self::with_completion_policy`]:
    /// [`CompletionPolicy::stream_registrations`] already binds this exact
    /// instance's persisted decision to the step, so there is exactly one
    /// registration mechanism regardless of which method installs it --
    /// never a second path that could drift onto a different instance.
    #[must_use]
    pub fn with_adaptive_completion_policy(self, policy: Arc<AdaptiveCompletionPolicy>) -> Self {
        self.with_completion_policy(policy)
    }

    /// Registers a chunk listener in deterministic before-order.
    #[must_use]
    pub fn with_chunk_listener(mut self, listener: Arc<dyn ChunkListener>) -> Self {
        self.listeners.push(listener);
        self
    }

    /// Installs the authoritative item, retry, and skip listener families.
    ///
    /// The set replaces any previously installed families.
    #[must_use]
    pub fn with_item_listeners(mut self, listeners: ItemListenerSet<I, O>) -> Self {
        self.item_listeners = listeners;
        self
    }

    /// Installs bounded retry, backoff, skip, and rollback behavior.
    ///
    /// Without a fault runtime known component failures fail the step after a
    /// known rollback. A reported `UnknownCommit` remains `UNKNOWN`.
    #[must_use]
    pub fn with_fault_runtime(mut self, fault: FaultRuntime) -> Self {
        self.fault = Some(fault);
        self
    }

    /// Registers a step listener in deterministic before-order.
    #[must_use]
    pub fn with_listener(mut self, listener: Arc<dyn StepExecutionListener>) -> Self {
        self.step_listeners.push(listener);
        self
    }

    /// Registers one namespaced `ItemStream` in deterministic registration
    /// order.
    ///
    /// `identity` must match the namespace registered for this stream in the
    /// [`ChunkComponentRevisions`] this step's definition declares (see
    /// [`ChunkComponentRevisions::with_stream_revision`]): it is both the
    /// restart-relevant fingerprint token and the runtime key used to
    /// associate this stream with its committed durable state.
    /// [`ChunkJob::new`]/[`FlowJob::with_chunk_step`](crate::FlowJob::with_chunk_step)
    /// reject a definition where the runtime registrations and declared
    /// revisions are not the same set.
    ///
    /// `contract` binds this stream's expected schema/codec identity,
    /// version, and restartability declaration so the runtime can validate
    /// and migrate an inherited envelope -- and enforce restartability at
    /// binding time -- before `open` ever runs, without introspecting this
    /// stream's opaque internal state.
    #[must_use]
    pub fn with_item_stream(
        mut self,
        identity: ComponentStreamIdentity,
        stream: impl ItemStream + 'static,
        contract: StreamStateContract,
    ) -> Self {
        self.streams.push((
            identity,
            Arc::new(BoxedStream::new(stream)),
            contract,
            StreamOwner::Manual,
        ));
        self
    }

    /// Borrows the step name.
    #[must_use]
    pub const fn name(&self) -> &StepName {
        &self.name
    }

    /// Returns the configured chunk size.
    #[must_use]
    pub const fn size(&self) -> ChunkSize {
        self.size
    }

    /// Executes this step deterministically on the caller's async runtime.
    ///
    /// The reader is stateful, so the definition is mutably borrowed for the
    /// duration of the run. Only counts returned by successful transaction
    /// commits appear in the report. `correlation` identifies the execution for
    /// item, retry, and skip listeners; it never reaches a component.
    ///
    /// Direct execution has no repository-backed admission or recovery.
    /// Once UNKNOWN is observed, this step instance is blocked, even if the
    /// caller drops the execution future during subsequent async cleanup.
    /// Further calls return UNKNOWN with zero new work and invoke no components.
    /// After independently reconciling the uncertain effects, construct a
    /// fresh step with components positioned at the reconciled checkpoint.
    /// Moving the blocked step into a job does not clear this guard.
    /// Known outcomes do not latch the guard.
    pub async fn execute(
        &mut self,
        correlation: &ExecutionCorrelation,
        stop: &StopToken,
    ) -> ChunkExecutionReport
    where
        I: Send + Sync,
        O: Send + Sync,
    {
        execute_chunk_step(self, correlation, stop, None, |_| {}).await
    }
}

/// Validates the bijection between a step's runtime `ItemStream`
/// registrations and its definition's declared stream revisions, and
/// enforces that no registered stream's contract blocks the plan from
/// claiming restartability.
///
/// Restart-relevant stream revisions are declared through
/// [`ChunkComponentRevisions::with_stream_revision`] independently of the
/// runtime registrations a step assembles through
/// [`ChunkStep::with_item_stream`]. Nothing else in the framework proves
/// these two sets describe the same streams, so a mismatch here would
/// otherwise surface only as an opaque runtime `open`/`update` failure (or,
/// worse, silent misbinding) instead of failing before execution begins.
///
/// A chunk definition always carries a checkpoint/restart contract (Gate C),
/// so it implicitly claims restartability; a registered stream whose
/// contract declares [`RestartabilityDeclaration::NotRestartable`] must
/// therefore prevent binding unconditionally -- independent of whether the
/// step's own reader checkpoint exists or is itself restartable.
fn validate_stream_registrations<I, O, R, P, W>(
    step: &ChunkStep<I, O, R, P, W>,
    components: &ChunkComponentRevisions,
) -> Result<(), DefinitionError> {
    let mut seen: BTreeSet<&ComponentStreamIdentity> = BTreeSet::new();
    for (identity, _, contract, _owner) in &step.streams {
        if !seen.insert(identity) {
            return Err(DefinitionError::DuplicateRuntimeStream {
                namespace: identity.clone(),
            });
        }
        if components
            .stream_revisions()
            .all(|(declared, _)| declared != identity)
        {
            return Err(DefinitionError::RuntimeStreamNotDeclared {
                namespace: identity.clone(),
            });
        }
        if contract.restartability() == RestartabilityDeclaration::NotRestartable {
            return Err(DefinitionError::NonRestartableStream {
                namespace: identity.clone(),
            });
        }
    }
    for (declared, _) in components.stream_revisions() {
        if !step
            .streams
            .iter()
            .any(|(identity, _, _, _)| identity == declared)
        {
            return Err(DefinitionError::DeclaredStreamMissingRuntime {
                namespace: declared.clone(),
            });
        }
    }
    Ok(())
}

/// Computes the [`ChunkComponentRevisions`] completion-policy revision token
/// for `policy`: the restart-relevant hash of its live
/// [`CompletionPolicy::fingerprint`], the same one [`ChunkJob::new`] folds
/// in automatically.
///
/// [`ChunkJob::new`] builds its compiled plan and its runtime step from the
/// same call, so it can call this for you. [`FlowJob::with_chunk_step`](crate::FlowJob::with_chunk_step)
/// cannot: a flow node is compiled from bare [`ChunkComponentRevisions`]
/// before any concrete [`ChunkStep`] (or the completion policy it installs)
/// exists, so nothing at compile time can fold a not-yet-installed policy's
/// fingerprint in. Call this explicitly instead, fold the result into the
/// [`ChunkComponentRevisions`] used for *both*
/// [`crate::FlowGraph`](crate::FlowGraph) compilation and the later
/// [`FlowJob::with_chunk_step`](crate::FlowJob::with_chunk_step) call (via
/// [`ChunkComponentRevisions::with_completion_policy_revision`]) -- the same
/// pattern already used to declare a stream revision up front, rather than
/// relying on the automatic folding only a single-call constructor can do.
///
/// The configuration is hashed (rather than embedded verbatim) so an
/// arbitrarily large composite tree still yields a bounded-length revision
/// token.
///
/// # Errors
///
/// Returns [`DefinitionError::CompletionPolicyFingerprintPanic`] if the
/// application-supplied [`CompletionPolicy::fingerprint`] panics,
/// [`DefinitionError::CompletionPolicyFingerprintMissing`] if a custom policy
/// kept the fail-closed empty default, and [`DefinitionError`] if the computed digest somehow failed
/// [`ComponentRevision`]'s token validation, which cannot happen for a fixed
/// hex-digest shape.
pub fn completion_policy_revision(
    policy: &dyn CompletionPolicy,
) -> Result<ComponentRevision, DefinitionError> {
    let fingerprint = catch_unwind(AssertUnwindSafe(|| policy.fingerprint()))
        .map_err(|_| DefinitionError::CompletionPolicyFingerprintPanic)?;
    if fingerprint.is_empty() {
        return Err(DefinitionError::CompletionPolicyFingerprintMissing);
    }
    let digest: [u8; 32] = Sha256::digest(fingerprint.as_bytes()).into();
    let hex = digest.iter().fold(String::new(), |mut hex, byte| {
        use std::fmt::Write as _;
        let _ = write!(hex, "{byte:02x}");
        hex
    });
    ComponentRevision::new(format!("completion:{hex}"))
}

/// Folds an installed completion policy's configuration into the
/// restart-relevant component revisions used to compute a standalone
/// [`ChunkJob`]'s definition fingerprint.
///
/// Computed automatically from the live [`CompletionPolicy::fingerprint`] of
/// whatever policy [`ChunkStep::with_completion_policy`] (or
/// [`ChunkStep::with_adaptive_completion_policy`]) installed, never from an
/// application-supplied token: an application cannot forget to bump a
/// revision it never has to declare, and a configuration change that alters
/// completion semantics always changes the resulting definition fingerprint.
/// A step with no completion policy installed folds in nothing, so its
/// fingerprint stays byte-for-byte identical to one built before this
/// function existed.
///
/// This automatic folding is only sound for [`ChunkJob::new`], which builds
/// the compiled plan and the runtime step together in one call; see
/// [`completion_policy_revision`] for why [`FlowJob::with_chunk_step`](crate::FlowJob::with_chunk_step)
/// cannot do the same and must validate a declared revision instead.
///
/// # Errors
///
/// Returns [`DefinitionError::CompletionPolicyFingerprintPanic`] if the
/// installed policy's application-supplied [`CompletionPolicy::fingerprint`]
/// panics, and [`DefinitionError`] if the computed digest somehow failed
/// [`ComponentRevision`]'s token validation, which cannot happen for a fixed
/// hex-digest shape.
pub(crate) fn completion_policy_component_revisions<I, O, R, P, W>(
    step: &ChunkStep<I, O, R, P, W>,
    components: &ChunkComponentRevisions,
) -> Result<ChunkComponentRevisions, DefinitionError> {
    let Some(policy) = step.completion_policy.as_ref() else {
        return Ok(components.clone());
    };
    let revision = completion_policy_revision(policy.as_ref())?;
    Ok(components.clone().with_completion_policy_revision(revision))
}

/// Validates that a step's live completion-policy fingerprint (if any)
/// matches the completion-policy revision already declared in `revisions`.
///
/// Unlike [`ChunkJob::new`], [`FlowJob::with_chunk_step`](crate::FlowJob::with_chunk_step) binds a runtime
/// step to a plan compiled earlier from bare [`ChunkComponentRevisions`], so
/// it cannot compute this fingerprint for the caller -- it can only check
/// that whatever the caller declared (via [`completion_policy_revision`],
/// folded in before compiling the graph) still matches the step's actual,
/// live policy. A step with no completion policy installed must declare
/// none either.
///
/// # Errors
///
/// Returns [`DefinitionError::CompletionPolicyFingerprintPanic`] if the
/// installed policy's [`CompletionPolicy::fingerprint`] panics, and
/// [`DefinitionError::CompletionPolicyRevisionMismatch`] if the declared and
/// live revisions disagree.
fn validate_completion_policy_revision<I, O, R, P, W>(
    step: &ChunkStep<I, O, R, P, W>,
    revisions: &ChunkComponentRevisions,
) -> Result<(), DefinitionError> {
    let expected = step
        .completion_policy
        .as_ref()
        .map(|policy| completion_policy_revision(policy.as_ref()))
        .transpose()?;
    if expected.as_ref() == revisions.completion_policy_revision() {
        Ok(())
    } else {
        Err(DefinitionError::CompletionPolicyRevisionMismatch)
    }
}

impl<I, O, R, P, W> fmt::Debug for ChunkStep<I, O, R, P, W> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ChunkStep")
            .field("name", &self.name)
            .field("size", &self.size)
            .field("chunk_listener_count", &self.listeners.len())
            .field("step_listener_count", &self.step_listeners.len())
            .field("stream_count", &self.streams.len())
            .finish_non_exhaustive()
    }
}

/// A validated single-step chunk job definition.
pub struct ChunkJob<I, O, R, P, W> {
    name: JobName,
    step_name: StepName,
    plan: CompiledExecutionPlan,
    tasklet: Arc<ChunkTasklet<I, O, R, P, W>>,
    step_listeners: Vec<Arc<dyn StepExecutionListener>>,
    listeners: Vec<Arc<dyn JobExecutionListener>>,
}

impl<I, O, R, P, W> ChunkJob<I, O, R, P, W> {
    /// Constructs a chunk job with explicit restart-relevant revisions.
    ///
    /// # Errors
    ///
    /// Returns [`DefinitionError::ManifestEncoding`] if the bounded canonical
    /// manifest cannot be encoded, and
    /// [`DefinitionError::DeliveryModeMismatch`] when an installed fault
    /// runtime declares a different delivery mode than the restart contract.
    pub fn new(
        name: JobName,
        mut step: ChunkStep<I, O, R, P, W>,
        revision: DefinitionRevision,
        components: &ChunkComponentRevisions,
    ) -> Result<Self, DefinitionError>
    where
        R: ItemReader<I> + Send + 'static,
        P: ItemProcessor<I, O> + Send + 'static,
        W: ItemWriter<O> + Send + 'static,
    {
        if let Some(fault) = step.fault.as_ref()
            && fault.delivery_mode() != components.delivery_mode()
        {
            return Err(DefinitionError::DeliveryModeMismatch);
        }
        validate_stream_registrations(&step, components)?;
        let components = completion_policy_component_revisions(&step, components)?;
        let components = &components;
        let step_name = step.name.clone();
        let definition =
            DefinitionIdentity::chunk(&name, &step_name, step.size, revision, components)?;
        step.in_flight_policy = components.in_flight_policy();
        step.definition_digest = *definition.manifest_digest();
        let mut node = one_step_node(
            &step_name,
            StepComponents::Chunk {
                size: step.size,
                revisions: Box::new(components.clone()),
            },
        )?;
        if let Some(fault) = step.fault.as_ref() {
            node = node.with_fault_policy(fault.policy().clone());
        }
        let plan = lower_one_step(definition, node)?;
        let step_listeners = step.step_listeners.clone();
        Ok(Self {
            name,
            step_name,
            plan,
            tasklet: Arc::new(ChunkTasklet::new(step)),
            step_listeners,
            listeners: Vec::new(),
        })
    }

    /// Borrows the in-memory compatibility plan this wrapper lowers into.
    ///
    /// The plan retains the wrapper's original manifest bytes, format, and
    /// fingerprint and records no durable flow decision.
    #[must_use]
    pub const fn compiled_plan(&self) -> &CompiledExecutionPlan {
        &self.plan
    }

    /// Borrows the exact restart-relevant definition identity.
    #[must_use]
    pub const fn definition_identity(&self) -> &DefinitionIdentity {
        self.plan.definition_identity()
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

    /// Borrows the chunk-step name.
    #[must_use]
    pub const fn step_name(&self) -> &StepName {
        &self.step_name
    }
}

impl<I, O, R, P, W> fmt::Debug for ChunkJob<I, O, R, P, W> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ChunkJob")
            .field("name", &self.name)
            .field("step_name", &self.step_name)
            .field("definition", self.plan.definition_identity())
            .field("listener_count", &self.listeners.len())
            .field("step_listener_count", &self.step_listeners.len())
            .finish_non_exhaustive()
    }
}

impl crate::FlowJob {
    /// Binds a stateful chunk step to one compiled flow node.
    ///
    /// The chunk's size, component revisions, delivery mode, and fault policy
    /// must exactly match the immutable plan. The component is erased only at
    /// the existing tasklet composition boundary; the reader, processor, and
    /// writer keep their concrete types (ADR-0008) all the way through, with
    /// [`BoxedReader`](crate::BoxedReader), [`BoxedProcessor`](crate::BoxedProcessor),
    /// and [`BoxedWriter`](crate::BoxedWriter) available if a caller wants
    /// item-level erasure too.
    ///
    /// If `step` installs a [`CompletionPolicy`], `revisions` must already
    /// declare the matching completion-policy revision -- computed via
    /// [`completion_policy_revision`] and folded in with
    /// [`ChunkComponentRevisions::with_completion_policy_revision`] *before*
    /// the enclosing [`crate::FlowGraph`] was compiled, the same way a
    /// stream revision is declared up front rather than derived here.
    /// Unlike [`ChunkJob::new`], this method cannot compute it for you: the
    /// plan was already compiled from bare `ChunkComponentRevisions` before
    /// this step (or the policy it installs) existed.
    ///
    /// # Errors
    ///
    /// Returns [`crate::FlowJobError::ComponentMismatch`] when executable and
    /// manifest declarations differ (including a missing or stale declared
    /// completion-policy revision), or the ordinary binding errors for an
    /// unknown, wrong-kind, duplicate, or differently named node.
    pub fn with_chunk_step<I, O, R, P, W>(
        mut self,
        node_id: crate::NodeId,
        mut step: ChunkStep<I, O, R, P, W>,
        revisions: &ChunkComponentRevisions,
    ) -> Result<Self, crate::FlowJobError>
    where
        I: Send + Sync + 'static,
        O: Send + Sync + 'static,
        R: ItemReader<I> + Send + 'static,
        P: ItemProcessor<I, O> + Send + 'static,
        W: ItemWriter<O> + Send + 'static,
    {
        let Some(crate::FlowNode::Step(compiled)) = self.compiled_plan().node(&node_id) else {
            return Err(crate::FlowJobError::WrongNodeKind { node: node_id });
        };
        if validate_completion_policy_revision(&step, revisions).is_err() {
            return Err(crate::FlowJobError::ComponentMismatch { node: node_id });
        }
        let expected = StepComponents::Chunk {
            size: step.size,
            revisions: Box::new(revisions.clone()),
        };
        if compiled.step_name() != step.name()
            || compiled.components() != &expected
            || compiled.fault_policy() != step.fault.as_ref().map(FaultRuntime::policy)
        {
            return Err(crate::FlowJobError::ComponentMismatch { node: node_id });
        }
        if validate_stream_registrations(&step, revisions).is_err() {
            return Err(crate::FlowJobError::ComponentMismatch { node: node_id });
        }
        step.definition_digest = *self.compiled_plan().fingerprint();
        step.in_flight_policy = revisions.in_flight_policy();
        let listeners = step.step_listeners.clone();
        let tasklet: Arc<dyn Tasklet> = Arc::new(ChunkTasklet::new(step));
        let mut tasklet_step = TaskletStep::new(compiled.step_name().clone(), tasklet);
        for listener in listeners {
            tasklet_step = tasklet_step.with_listener(listener);
        }
        self.bind_chunk_tasklet(node_id, tasklet_step)?;
        Ok(self)
    }
}

struct ChunkTasklet<I, O, R, P, W> {
    step: AsyncMutex<ChunkStep<I, O, R, P, W>>,
    last_report: Mutex<Option<ChunkExecutionReport>>,
}

impl<I, O, R, P, W> ChunkTasklet<I, O, R, P, W>
where
    R: ItemReader<I>,
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
{
    fn new(step: ChunkStep<I, O, R, P, W>) -> Self {
        Self {
            step: AsyncMutex::new(step),
            last_report: Mutex::new(None),
        }
    }

    fn take_last_report(&self) -> Option<ChunkExecutionReport> {
        self.last_report
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    fn clear_last_report(&self) {
        *self
            .last_report
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }
}

impl<I, O, R, P, W> Tasklet for ChunkTasklet<I, O, R, P, W>
where
    I: Send + Sync + 'static,
    O: Send + Sync + 'static,
    R: ItemReader<I> + Send + 'static,
    P: ItemProcessor<I, O> + Send + 'static,
    W: ItemWriter<O> + Send + 'static,
{
    fn execute<'a>(
        &'a self,
        context: TaskletContext<'a>,
    ) -> BoxFuture<'a, Result<TaskletOutcome, TaskletError>> {
        Box::pin(async move {
            let mut step = self.step.lock().await;
            let transaction_context = ChunkTransactionContext::new(
                context.job_execution_id(),
                context.step_execution_id(),
            );
            let report = execute_chunk_step(
                &mut step,
                context.correlation(),
                context.stop_token(),
                Some(transaction_context),
                |event| match event {
                    ChunkRuntimeEvent::Started(sequence) => {
                        context.emit_chunk_event(LifecycleEventKind::ChunkStarted, sequence);
                    }
                    ChunkRuntimeEvent::Committed(sequence) => {
                        context.emit_chunk_event(LifecycleEventKind::ChunkCommitted, sequence);
                    }
                    ChunkRuntimeEvent::RolledBack(sequence) => {
                        context.emit_chunk_event(LifecycleEventKind::ChunkRolledBack, sequence);
                    }
                    ChunkRuntimeEvent::Unknown(sequence) => {
                        context.emit_chunk_event(LifecycleEventKind::ChunkUnknown, sequence);
                    }
                    ChunkRuntimeEvent::Fault(fault) => context.emit_fault_event(&fault),
                },
            )
            .await;
            let outcome = match report.outcome() {
                ChunkExecutionOutcome::Completed => Ok(TaskletOutcome::Completed),
                ChunkExecutionOutcome::Stopped => Ok(TaskletOutcome::Stopped),
                ChunkExecutionOutcome::Failed(_) => Err(TaskletError::new()),
                ChunkExecutionOutcome::Unknown => Ok(TaskletOutcome::CommitOutcomeUnknown),
            };
            if report.terminal_rollback {
                context.acknowledge_terminal_rollback();
            }
            *self
                .last_report
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(report);
            outcome
        })
    }
}

/// Combined repository lifecycle and chunk-orchestration result.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChunkLaunchReport {
    launch: LaunchReport,
    chunk: Option<ChunkExecutionReport>,
}

impl ChunkLaunchReport {
    /// Borrows the persisted job/step lifecycle result.
    #[must_use]
    pub const fn launch(&self) -> &LaunchReport {
        &self.launch
    }

    /// Borrows chunk evidence when user work reached the chunk step.
    ///
    /// A stop or before-listener failure can finish the launch without
    /// invoking the chunk body.
    #[must_use]
    pub const fn chunk(&self) -> Option<&ChunkExecutionReport> {
        self.chunk.as_ref()
    }
}

impl JobLauncher<'_> {
    /// Launches a stateful one-step chunk job through the existing repository,
    /// lifecycle-listener, and event contracts.
    ///
    /// The mutable job borrow prevents concurrent use of one stateful reader.
    ///
    /// # Errors
    ///
    /// Returns [`LaunchError`] when repository metadata cannot reach a final
    /// state. Component failures are persisted and returned in the reports.
    pub async fn launch_chunk<I, O, R, P, W>(
        &self,
        job: &mut ChunkJob<I, O, R, P, W>,
        parameters: &JobParameters,
        stop: &StopToken,
    ) -> Result<ChunkLaunchReport, LaunchError>
    where
        I: Send + Sync + 'static,
        O: Send + Sync + 'static,
        R: ItemReader<I> + Send + 'static,
        P: ItemProcessor<I, O> + Send + 'static,
        W: ItemWriter<O> + Send + 'static,
    {
        self.launch_chunk_selected(job, None, parameters, stop)
            .await
    }

    /// Launches one explicitly selected compatible restart of a stateful chunk job.
    ///
    /// The selected direct edge is validated and every required durable restart
    /// state is transformed before the lowered tasklet reaches user work.
    ///
    /// # Errors
    ///
    /// Returns `LaunchError` when the selected edge is incompatible, state
    /// transformation fails, or repository metadata cannot reach a trustworthy
    /// state.
    pub async fn launch_chunk_compatible<I, O, R, P, W>(
        &self,
        job: &mut ChunkJob<I, O, R, P, W>,
        upgrade: &crate::DefinitionUpgradeExecution,
        parameters: &JobParameters,
        stop: &StopToken,
    ) -> Result<ChunkLaunchReport, LaunchError>
    where
        I: Send + Sync + 'static,
        O: Send + Sync + 'static,
        R: ItemReader<I> + Send + 'static,
        P: ItemProcessor<I, O> + Send + 'static,
        W: ItemWriter<O> + Send + 'static,
    {
        self.launch_chunk_selected(job, Some(upgrade), parameters, stop)
            .await
    }

    async fn launch_chunk_selected<I, O, R, P, W>(
        &self,
        job: &mut ChunkJob<I, O, R, P, W>,
        upgrade: Option<&crate::DefinitionUpgradeExecution>,
        parameters: &JobParameters,
        stop: &StopToken,
    ) -> Result<ChunkLaunchReport, LaunchError>
    where
        I: Send + Sync + 'static,
        O: Send + Sync + 'static,
        R: ItemReader<I> + Send + 'static,
        P: ItemProcessor<I, O> + Send + 'static,
        W: ItemWriter<O> + Send + 'static,
    {
        job.tasklet.clear_last_report();
        let tasklet: Arc<dyn Tasklet> = job.tasklet.clone();
        let mut tasklet_step = TaskletStep::new(job.step_name.clone(), tasklet);
        for listener in &job.step_listeners {
            tasklet_step = tasklet_step.with_listener(Arc::clone(listener));
        }
        let mut tasklet_job =
            TaskletJob::from_lowered_plan(job.name.clone(), tasklet_step, job.plan.clone());
        for listener in &job.listeners {
            tasklet_job = tasklet_job.with_listener(Arc::clone(listener));
        }

        let launch = match upgrade {
            Some(upgrade) => {
                self.launch_compatible(&tasklet_job, upgrade, parameters, stop)
                    .await?
            }
            None => self.launch(&tasklet_job, parameters, stop).await?,
        };
        let chunk = job.tasklet.take_last_report();
        Ok(ChunkLaunchReport { launch, chunk })
    }
}

/// Read-only state supplied at a chunk-listener boundary.
#[derive(Clone, Copy, Debug)]
pub struct ChunkListenerContext<'a> {
    sequence: ChunkCount,
    committed_counts: ChunkCounts,
    stop: &'a StopToken,
}

impl<'a> ChunkListenerContext<'a> {
    const fn new(sequence: ChunkCount, committed_counts: ChunkCounts, stop: &'a StopToken) -> Self {
        Self {
            sequence,
            committed_counts,
            stop,
        }
    }

    /// Returns the nonzero chunk-attempt sequence.
    #[must_use]
    pub const fn sequence(self) -> ChunkCount {
        self.sequence
    }

    /// Returns counts from chunks committed before this attempt.
    #[must_use]
    pub const fn committed_counts(self) -> ChunkCounts {
        self.committed_counts
    }

    /// Borrows the cooperative stop token.
    #[must_use]
    pub const fn stop_token(self) -> &'a StopToken {
        self.stop
    }
}

/// The result visible to an after-chunk listener.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ChunkAttemptOutcome {
    /// The chunk transaction committed.
    Committed,
    /// The transaction rolled back after a failure.
    RolledBack,
    /// Cooperative stop rolled back the open attempt.
    Stopped,
    /// The commit result is unknown and must not be guessed.
    Unknown,
}

/// A value-redacted chunk-listener failure.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ChunkListenerError;

impl ChunkListenerError {
    /// Constructs a listener error without retaining application data.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl fmt::Display for ChunkListenerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("chunk listener failed")
    }
}

impl std::error::Error for ChunkListenerError {}

/// Observes a chunk attempt around its transaction body.
pub trait ChunkListener: Send + Sync {
    /// Runs before the transaction begins.
    fn before_chunk<'a>(
        &'a self,
        context: ChunkListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), ChunkListenerError>>;

    /// Runs after commit, rollback, stop, or an unknown commit result.
    fn after_chunk<'a>(
        &'a self,
        context: ChunkListenerContext<'a>,
        outcome: ChunkAttemptOutcome,
    ) -> BoxFuture<'a, Result<(), ChunkListenerError>>;
}

/// Whether a chunk listener returned an error or panicked.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ChunkListenerFailureKind {
    /// The listener returned a classified error.
    Error,
    /// The listener panicked before or while its future was polled.
    Panic,
}

/// The listener callback phase.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ChunkListenerPhase {
    /// Before the transaction body.
    BeforeChunk,
    /// After the transaction outcome.
    AfterChunk,
}

/// One redacted chunk-listener failure in callback execution order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ChunkListenerFailure {
    phase: ChunkListenerPhase,
    registration_index: usize,
    kind: ChunkListenerFailureKind,
}

impl ChunkListenerFailure {
    const fn new(
        phase: ChunkListenerPhase,
        registration_index: usize,
        kind: ChunkListenerFailureKind,
    ) -> Self {
        Self {
            phase,
            registration_index,
            kind,
        }
    }

    /// Returns the callback phase.
    #[must_use]
    pub const fn phase(self) -> ChunkListenerPhase {
        self.phase
    }

    /// Returns the zero-based registration index.
    #[must_use]
    pub const fn registration_index(self) -> usize {
        self.registration_index
    }

    /// Returns whether the listener errored or panicked.
    #[must_use]
    pub const fn kind(self) -> ChunkListenerFailureKind {
        self.kind
    }
}

/// Stable phase classification for a failed chunk step.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ChunkFailure {
    /// Checked count arithmetic rejected the attempted update.
    Count,
    /// The reader returned an error.
    Reader,
    /// The reader panicked.
    ReaderPanic,
    /// The processor returned an error.
    Processor,
    /// The processor panicked.
    ProcessorPanic,
    /// The writer returned an error.
    Writer,
    /// The writer panicked.
    WriterPanic,
    /// A chunk transaction could not begin.
    TransactionBegin,
    /// A chunk transaction was known not to commit.
    TransactionCommit,
    /// Rollback itself failed.
    TransactionRollback,
    /// The post-commit completion callback returned an error.
    Completion,
    /// The post-commit completion callback panicked.
    CompletionPanic,
    /// A chunk listener returned an error.
    Listener,
    /// A chunk listener panicked.
    ListenerPanic,
    /// An item, retry, or skip listener returned an error.
    ItemListener,
    /// An item, retry, or skip listener panicked.
    ItemListenerPanic,
    /// A retry ordinal could not be reserved durably.
    RetryReservation,
    /// Durable fault state was unavailable or unusable.
    FaultState,
    /// The step already retains its maximum unresolved retry keys.
    RetryStateExhausted,
    /// The selected resource cannot honour the declared policy.
    UnsupportedCapability,
    /// Restoring a required `ItemStream` failed before any component work
    /// began.
    StreamOpen,
    /// An `ItemStream` could not prepare its candidate state for the
    /// committing chunk.
    StreamUpdate,
    /// An `ItemStream` failed to close.
    StreamClose,
    /// A completion policy panicked in `begin_chunk`, `is_complete`, or
    /// `end_chunk`.
    CompletionPolicyPanic,
}

/// Final result of deterministic chunk orchestration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ChunkExecutionOutcome {
    /// End of input was reached and every open chunk committed.
    Completed,
    /// Cooperative stop was observed at a safe chunk boundary.
    Stopped,
    /// A typed component, listener, count, or transaction failure occurred.
    Failed(ChunkFailure),
    /// Commit outcome is unknown; replay requires durable recovery evidence.
    Unknown,
}

/// In-memory execution evidence returned by a chunk step.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChunkExecutionReport {
    outcome: ChunkExecutionOutcome,
    original_outcome: Option<ChunkExecutionOutcome>,
    committed_counts: ChunkCounts,
    committed_chunks: ChunkCount,
    rolled_back_chunks: ChunkCount,
    listener_failures: Vec<ChunkListenerFailure>,
    item_listener_failures: Vec<ItemListenerFailure>,
    skip_counts: SkipCounts,
    retry_counts: RetryCounts,
    rollback_count: u64,
    no_rollback_count: u64,
    terminal_rollback: bool,
    stream_close_failed: bool,
}

impl ChunkExecutionReport {
    /// Returns the final chunk-step result.
    #[must_use]
    pub const fn outcome(&self) -> ChunkExecutionOutcome {
        self.outcome
    }

    /// Returns whether closing a registered `ItemStream` failed.
    ///
    /// A close failure never erases an earlier primary failure or
    /// already-committed chunks: when the step would otherwise have
    /// completed cleanly, [`Self::outcome`] becomes
    /// `Failed(ChunkFailure::StreamClose)` and [`Self::original_outcome`]
    /// records the superseded `Completed` result; when the step already had
    /// a failure, stop, or unknown outcome, that outcome is unchanged and
    /// this flag is the only signal of the additional close failure.
    #[must_use]
    pub const fn stream_close_failed(&self) -> bool {
        self.stream_close_failed
    }

    /// Merges a stream-close failure into this report without erasing an
    /// earlier primary failure or already-committed chunks.
    fn with_stream_close_failure(mut self) -> Self {
        if matches!(self.outcome, ChunkExecutionOutcome::Completed) {
            self.original_outcome = Some(self.outcome);
            self.outcome = ChunkExecutionOutcome::Failed(ChunkFailure::StreamClose);
        }
        self.stream_close_failed = true;
        self
    }

    /// Returns the result superseded by an after-listener failure.
    #[must_use]
    pub const fn original_outcome(&self) -> Option<ChunkExecutionOutcome> {
        self.original_outcome
    }

    /// Returns aggregate counts from committed chunks only.
    #[must_use]
    pub const fn committed_counts(&self) -> ChunkCounts {
        self.committed_counts
    }

    /// Returns the number of committed chunk transactions.
    #[must_use]
    pub const fn committed_chunks(&self) -> ChunkCount {
        self.committed_chunks
    }

    /// Returns the number of rolled-back chunk transactions.
    #[must_use]
    pub const fn rolled_back_chunks(&self) -> ChunkCount {
        self.rolled_back_chunks
    }

    /// Borrows listener failures in callback execution order.
    #[must_use]
    pub fn listener_failures(&self) -> &[ChunkListenerFailure] {
        &self.listener_failures
    }

    /// Borrows item, retry, and skip listener failures in execution order.
    #[must_use]
    pub fn item_listener_failures(&self) -> &[ItemListenerFailure] {
        &self.item_listener_failures
    }

    /// Returns committed per-phase skip counts.
    ///
    /// A skip appears here only after the chunk that accepted it committed. On
    /// a repository-backed run the totals include the counts this attempt
    /// inherited, because the aggregate skip limit spans every attempt of one
    /// job instance.
    #[must_use]
    pub const fn skip_counts(&self) -> SkipCounts {
        self.skip_counts
    }

    /// Returns per-phase counts of durably reserved retry ordinals.
    ///
    /// The counts include the ordinals this attempt inherited.
    #[must_use]
    pub const fn retry_counts(&self) -> RetryCounts {
        self.retry_counts
    }

    /// Returns known framework rollback decisions observed in this attempt.
    ///
    /// Each confirmed physical rollback in a retry or terminal attempt adds
    /// one, even when a reservation and terminal disposition refer to the same
    /// rollback. When a retry reservation's commit acknowledgement is unknown,
    /// the known physical rollback is still counted here while the durable
    /// step rollback counter remains unreconciled until inspected. A database
    /// abort caused by process death is not counted. Unlike the skip and retry
    /// counts this value is scoped to the current attempt.
    #[must_use]
    pub const fn rollback_count(&self) -> u64 {
        self.rollback_count
    }

    /// Returns commits that accepted a
    /// [`RollbackDisposition::CommitSafeSkip`], including inherited ones.
    #[must_use]
    pub const fn no_rollback_count(&self) -> u64 {
        self.no_rollback_count
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ChunkRuntimeEvent {
    Started(ChunkCount),
    Committed(ChunkCount),
    RolledBack(ChunkCount),
    Unknown(ChunkCount),
    Fault(FaultRuntimeEvent),
}

/// A post-decision fault observation with only reviewed bounded fields.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct FaultRuntimeEvent {
    pub(crate) kind: LifecycleEventKind,
    pub(crate) sequence: ChunkCount,
    pub(crate) phase: FaultPhase,
    pub(crate) summary: Option<FailureSummary>,
    pub(crate) ordinal: Option<RetryOrdinal>,
    pub(crate) backoff: Option<Duration>,
}

impl FaultRuntimeEvent {
    const fn new(kind: LifecycleEventKind, sequence: ChunkCount, phase: FaultPhase) -> Self {
        Self {
            kind,
            sequence,
            phase,
            summary: None,
            ordinal: None,
            backoff: None,
        }
    }

    const fn with_summary(mut self, summary: FailureSummary) -> Self {
        self.summary = Some(summary);
        self
    }

    const fn with_ordinal(mut self, ordinal: RetryOrdinal) -> Self {
        self.ordinal = Some(ordinal);
        self
    }

    const fn with_backoff(mut self, backoff: Duration) -> Self {
        self.backoff = Some(backoff);
        self
    }
}

struct ExecutionState {
    committed_counts: ChunkCounts,
    committed_chunks: ChunkCount,
    rolled_back_chunks: ChunkCount,
    listener_failures: Vec<ChunkListenerFailure>,
    item_listener_failures: Vec<ItemListenerFailure>,
    skip_counts: SkipCounts,
    retry_counts: RetryCounts,
    rollback_count: u64,
    no_rollback_count: u64,
    terminal_rollback: bool,
    reservation_rollback_accounted: bool,
    attempt_rollback_emitted: bool,
    next_failure_id: u64,
}

impl ExecutionState {
    fn new() -> Self {
        Self::inheriting(FaultProgress::NONE)
    }

    /// Starts an attempt from the totals its durable predecessor committed.
    fn inheriting(inherited: FaultProgress) -> Self {
        Self {
            committed_counts: ChunkCounts::default(),
            committed_chunks: ChunkCount::ZERO,
            rolled_back_chunks: ChunkCount::ZERO,
            listener_failures: Vec::new(),
            item_listener_failures: Vec::new(),
            skip_counts: inherited.skips(),
            retry_counts: inherited.retries(),
            rollback_count: 0,
            no_rollback_count: inherited.no_rollbacks(),
            terminal_rollback: false,
            reservation_rollback_accounted: false,
            attempt_rollback_emitted: false,
            next_failure_id: 0,
        }
    }

    /// Preserves step-scoped fault evidence while resetting per-attempt state.
    fn drain(&mut self) -> Self {
        let mut replacement = Self::new();
        replacement.skip_counts = self.skip_counts;
        replacement.retry_counts = self.retry_counts;
        replacement.rollback_count = self.rollback_count;
        replacement.no_rollback_count = self.no_rollback_count;
        replacement.terminal_rollback = self.terminal_rollback;
        replacement.next_failure_id = self.next_failure_id;
        std::mem::replace(self, replacement)
    }

    fn report(
        self,
        outcome: ChunkExecutionOutcome,
        original_outcome: Option<ChunkExecutionOutcome>,
    ) -> ChunkExecutionReport {
        ChunkExecutionReport {
            outcome,
            original_outcome,
            committed_counts: self.committed_counts,
            committed_chunks: self.committed_chunks,
            rolled_back_chunks: self.rolled_back_chunks,
            listener_failures: self.listener_failures,
            item_listener_failures: self.item_listener_failures,
            skip_counts: self.skip_counts,
            retry_counts: self.retry_counts,
            rollback_count: self.rollback_count,
            no_rollback_count: self.no_rollback_count,
            terminal_rollback: self.terminal_rollback,
            stream_close_failed: false,
        }
    }
}

/// One buffered input retained across the retry replays of a chunk.
struct ItemSlot<I> {
    item: I,
    ordinal: u64,
    skipped: bool,
}

/// One accepted skip awaiting the commit that makes it authoritative.
struct PendingSkip<O> {
    phase: FaultPhase,
    fault: FaultDescriptor,
    disposition: RollbackDisposition,
    slot: Option<usize>,
    output: Option<O>,
}

/// The in-flight retry scope for one key.
struct PendingRetry {
    key: RetryKey,
    fault: FaultDescriptor,
    entered: usize,
    completion: RetryOutcome,
}

fn record_retry_completion(
    retry: &mut Option<PendingRetry>,
    key: RetryKey,
    completion: RetryOutcome,
) {
    if let Some(pending) = retry.as_mut().filter(|pending| pending.key == key) {
        pending.completion = completion;
    }
}

/// Chunk-scoped work that survives a rollback and its replay.
///
/// A retry rolls the open transaction back and replays the chunk. The reader is
/// stateful and cannot rewind in process, so already-read inputs stay buffered
/// and the replay re-invokes only the components that have not yet succeeded.
struct ChunkBuffer<I, O> {
    slots: Vec<ItemSlot<I>>,
    skips: Vec<PendingSkip<O>>,
    pending_skips: SkipCounts,
    pending_no_rollbacks: u64,
    retry: Option<PendingRetry>,
    end_of_input: bool,
    base_ordinal: u64,
    read_ordinal: u64,
    checkpoint_digest: [u8; 32],
}

impl<I, O> ChunkBuffer<I, O> {
    const fn new(base_ordinal: u64, checkpoint_digest: [u8; 32]) -> Self {
        Self {
            slots: Vec::new(),
            skips: Vec::new(),
            pending_skips: SkipCounts::ZERO,
            pending_no_rollbacks: 0,
            retry: None,
            end_of_input: false,
            base_ordinal,
            read_ordinal: base_ordinal,
            checkpoint_digest,
        }
    }

    /// Returns items read into `slots` plus accepted read skips pending commit
    /// in this chunk.
    ///
    /// Counting forward-progress read skips toward the configured [`ChunkSize`]
    /// ceiling enforces `slots.len() + pending_skips.read() <= ChunkSize`.
    /// Because each buffered [`ItemSlot`] can be skipped at most once (either
    /// in `process_phase` or in `write_phase`), `pending_skips.process() +
    /// pending_skips.write() <= slots.len()`, so total retained skip entries
    /// across all three phases stay strictly bounded by
    /// `skips.len() <= pending_skips.read() + slots.len() <= ChunkSize`.
    fn read_progress(&self) -> u64 {
        (self.slots.len() as u64).saturating_add(self.pending_skips.read())
    }

    /// Records one accepted pending skip and updates checked running totals in
    /// `O(1)` time before mutating the buffer.
    fn record_pending_skip(&mut self, skip: PendingSkip<O>) -> Result<(), ChunkFailure> {
        let next_skips = self
            .pending_skips
            .checked_increment(skip.phase)
            .map_err(|_| ChunkFailure::Count)?;
        let next_no_rollbacks = if skip.disposition == RollbackDisposition::CommitSafeSkip {
            self.pending_no_rollbacks
                .checked_add(1)
                .ok_or(ChunkFailure::Count)?
        } else {
            self.pending_no_rollbacks
        };
        self.pending_skips = next_skips;
        self.pending_no_rollbacks = next_no_rollbacks;
        self.skips.push(skip);
        #[cfg(test)]
        tests::record_pending_skip_peak(self.skips.len(), self.skips.capacity());
        Ok(())
    }

    /// Returns the fault-tolerance deltas this chunk commit makes authoritative
    /// in `O(1)` time from the checked running totals.
    const fn accepted_fault_progress(&self) -> ChunkFaultProgress {
        ChunkFaultProgress::new(self.pending_skips, self.pending_no_rollbacks)
    }
}

/// Returns durable skips plus the skips one chunk has not yet committed in
/// `O(1)` time.
fn projected_skips(committed: SkipCounts, pending: SkipCounts) -> Option<SkipCounts> {
    committed.checked_add(pending).ok()
}

/// The verdict of one chunk attempt body, before rollback or commit.
enum Verdict {
    /// Every buffered input is classified; the attempt may commit.
    Commit,
    /// A retryable fault ends the attempt, reserves an ordinal, and replays.
    Retry(RetryRequest),
    /// An accepted rollback skip ends the attempt and replays the chunk.
    Replay,
    /// The attempt is terminal.
    Terminal(ChunkExecutionOutcome),
}

/// One retry, reserved after rollback and before backoff.
struct RetryRequest {
    key: RetryKey,
    phase: FaultPhase,
    fault: FaultDescriptor,
    ordinal: RetryOrdinal,
    delay: Duration,
}

/// The result of one complete chunk attempt.
enum AttemptResult {
    /// The chunk transaction committed.
    Committed {
        counts: ChunkCounts,
        receipt: ChunkCommitReceipt,
    },
    /// The attempt rolled back and the chunk replays.
    Replay,
    /// The attempt rolled back and the step is finished.
    RolledBack(ChunkExecutionOutcome),
    /// Rollback succeeded; retry cleanup failed and requested a stop.
    RolledBackStopped(ChunkExecutionOutcome),
    /// Business rollback succeeded, but its reservation/accounting commit is uncertain.
    RolledBackReservationUnknown,
    /// Rollback itself failed after an earlier outcome.
    RollbackFailed(Option<ChunkExecutionOutcome>),
    /// The commit outcome is unknown and must never be guessed.
    Unknown,
}

/// Borrowed components and policy for one chunk step.
struct Components<'a, I, O, P, W> {
    processor: &'a P,
    writer: &'a W,
    item_listeners: &'a ItemListenerSet<I, O>,
    fault: Option<&'a FaultRuntime>,
    streams: &'a [StreamRegistration],
    step_name: &'a StepName,
    definition_digest: [u8; 32],
    size: ChunkSize,
    completion_policy: Option<&'a dyn CompletionPolicy>,
    direct_unknown: Option<&'a AtomicBool>,
}

impl<I, O, P, W> Components<'_, I, O, P, W> {
    fn latch_direct_unknown(&self) {
        if let Some(latch) = self.direct_unknown {
            latch.store(true, Ordering::Relaxed);
        }
    }
}

/// Borrowed call state for one chunk attempt.
#[derive(Clone, Copy)]
struct AttemptScope<'a> {
    correlation: &'a ExecutionCorrelation,
    stop: &'a StopToken,
    // Unlike the in-transaction token, this remains visible
    // at the known-rollback retry boundary.
    retry_stop: &'a StopToken,
    sequence: ChunkCount,
}

impl<'a> AttemptScope<'a> {
    const fn listener_context(self) -> ItemListenerContext<'a> {
        ItemListenerContext::new(self.correlation, self.sequence, self.stop)
    }
}

/// Provisional writer input for one attempt.
struct AttemptOutputs<O> {
    values: Vec<O>,
    slots: Vec<usize>,
    filtered: u64,
}

impl<O> AttemptOutputs<O> {
    const fn new() -> Self {
        Self {
            values: Vec::new(),
            slots: Vec::new(),
            filtered: 0,
        }
    }

    fn reset(&mut self) {
        self.values.clear();
        self.slots.clear();
        self.filtered = 0;
    }
}

/// One component invocation classified without inspecting its payload.
enum Invoked<T, E> {
    Completed(T),
    Failed(E),
    Panicked,
}

#[allow(
    clippy::similar_names,
    clippy::too_many_lines,
    reason = "the chunk loop keeps the canonical attempt, commit, and stop order visible"
)]
pub(crate) async fn execute_chunk_step<I, O, R, P, W>(
    step: &mut ChunkStep<I, O, R, P, W>,
    correlation: &ExecutionCorrelation,
    stop: &StopToken,
    transaction_context: Option<ChunkTransactionContext>,
    emit: impl FnMut(ChunkRuntimeEvent),
) -> ChunkExecutionReport
where
    I: Send + Sync,
    O: Send + Sync,
    R: ItemReader<I>,
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
{
    // A direct call has no durable execution record to reconcile. This
    // guard also covers a previously direct-executed step moved into a job.
    if step.direct_unknown.load(Ordering::Relaxed) {
        return ExecutionState::new().report(ChunkExecutionOutcome::Unknown, None);
    }
    let ChunkStep {
        name,
        size,
        reader,
        processor,
        writer,
        transactions,
        completion,
        completion_policy,
        listeners,
        item_listeners,
        fault,
        streams,
        in_flight_policy,
        definition_digest,
        direct_unknown,
        ..
    } = step;
    let components = Components {
        processor,
        writer,
        item_listeners,
        fault: fault.as_ref(),
        streams,
        step_name: name,
        definition_digest: *definition_digest,
        size: *size,
        completion_policy: completion_policy.as_deref(),
        direct_unknown: transaction_context.is_none().then_some(&*direct_unknown),
    };

    let (inherited, opened) = match inherited_progress(
        transactions.as_ref(),
        fault.as_ref(),
        transaction_context,
        streams,
        stop,
    )
    .await
    {
        StreamOpenPhaseResult::Opened { progress, streams } => (progress, streams),
        StreamOpenPhaseResult::Failed {
            outcome,
            close_failed,
        } => {
            if outcome == ChunkExecutionOutcome::Unknown {
                components.latch_direct_unknown();
            }
            let report = ExecutionState::new().report(outcome, None);
            return if close_failed {
                report.with_stream_close_failure()
            } else {
                report
            };
        }
    };
    let base_ordinal = inherited.read_ordinal();
    let state = ExecutionState::inheriting(inherited.fault());
    let buffer = ChunkBuffer::new(base_ordinal, inherited.checkpoint_digest());

    let report = run_chunk_loop(
        &components,
        reader,
        correlation,
        stop,
        listeners,
        transactions.as_ref(),
        transaction_context,
        *in_flight_policy,
        completion.as_ref(),
        base_ordinal,
        buffer,
        state,
        emit,
    )
    .await;

    if report.outcome() == ChunkExecutionOutcome::Unknown {
        components.latch_direct_unknown();
    }
    close_opened_streams(&opened, stop, report).await
}

/// Runs [`ItemStream::close`] for every stream that opened successfully, in
/// reverse registration order, and merges any close failure into `report`
/// without erasing an earlier primary failure or already-committed chunks.
async fn close_opened_streams(
    opened: &[Arc<BoxedStream>],
    stop: &StopToken,
    report: ChunkExecutionReport,
) -> ChunkExecutionReport {
    if opened.is_empty() {
        return report;
    }
    let runtime_outcome = match report.outcome() {
        ChunkExecutionOutcome::Completed => StreamRuntimeOutcome::Committed,
        ChunkExecutionOutcome::Stopped => StreamRuntimeOutcome::Stopped,
        ChunkExecutionOutcome::Unknown => StreamRuntimeOutcome::Unknown,
        ChunkExecutionOutcome::Failed(_) => StreamRuntimeOutcome::Failed,
    };
    let context = StreamCloseContext::new(stop, runtime_outcome);
    let close_failed = close_streams(opened, context).await;
    if close_failed {
        report.with_stream_close_failure()
    } else {
        report
    }
}

/// Closes already-opened streams in reverse successful-open order, continuing
/// after an individual close failure so every cleanup call is attempted.
async fn close_streams(streams: &[Arc<BoxedStream>], context: StreamCloseContext<'_>) -> bool {
    let mut close_failed = false;
    for stream in streams.iter().rev() {
        if stream.close(context).await.is_err() {
            close_failed = true;
        }
    }
    close_failed
}

/// Drives one step attempt's per-chunk loop to its terminal
/// [`ChunkExecutionReport`].
///
/// Extracted from [`execute_chunk_step`] as a pure, behavior-preserving
/// refactor so a future "always run before returning" funnel (stream close)
/// can wrap this call without touching the loop's many existing exit points.
#[allow(
    clippy::similar_names,
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "the chunk loop keeps the canonical attempt, commit, and stop order visible"
)]
async fn run_chunk_loop<I, O, E, P, W, R>(
    components: &Components<'_, I, O, P, W>,
    reader: &mut R,
    correlation: &ExecutionCorrelation,
    stop: &StopToken,
    listeners: &[Arc<dyn ChunkListener>],
    transactions: &dyn ChunkTransactionManager,
    transaction_context: Option<ChunkTransactionContext>,
    in_flight_policy: InFlightPolicy,
    completion: &dyn ChunkCompletion,
    base_ordinal: u64,
    mut buffer: ChunkBuffer<I, O>,
    mut state: ExecutionState,
    mut emit: E,
) -> ChunkExecutionReport
where
    I: Send + Sync,
    O: Send + Sync,
    E: FnMut(ChunkRuntimeEvent),
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
    R: ItemReader<I>,
{
    let mut sequence = ChunkCount::ZERO;
    loop {
        if stop.is_stop_requested() {
            return report_pending_retry_exit(
                components,
                ItemListenerContext::new(correlation, sequence, stop),
                &mut buffer.retry,
                state,
                ChunkExecutionOutcome::Stopped,
            )
            .await;
        }
        sequence = match sequence.checked_increment() {
            Ok(value) => value,
            Err(_) => {
                return report_pending_retry_exit(
                    components,
                    ItemListenerContext::new(correlation, sequence, stop),
                    &mut buffer.retry,
                    state,
                    ChunkExecutionOutcome::Failed(ChunkFailure::Count),
                )
                .await;
            }
        };
        let listener_context = ChunkListenerContext::new(sequence, state.committed_counts, stop);

        if let Some(failure) = run_before_listeners(listeners, listener_context).await {
            let outcome = listener_failure_outcome(failure.kind());
            state.listener_failures.push(failure);
            return report_pending_retry_exit(
                components,
                ItemListenerContext::new(correlation, sequence, stop),
                &mut buffer.retry,
                state,
                outcome,
            )
            .await;
        }
        if stop.is_stop_requested() {
            return report_pending_retry_exit(
                components,
                ItemListenerContext::new(correlation, sequence, stop),
                &mut buffer.retry,
                state,
                ChunkExecutionOutcome::Stopped,
            )
            .await;
        }

        let begun = match transaction_context {
            Some(context) => transactions.begin_for(context).await,
            None => transactions.begin().await,
        };
        let mut transaction = match begun {
            Ok(transaction) => transaction,
            Err(
                ChunkTransactionError::NotCommitted
                | ChunkTransactionError::ComponentStateUnsupported,
            ) => {
                let _ = close_pending_retry(
                    components,
                    ItemListenerContext::new(correlation, sequence, stop),
                    &mut buffer.retry,
                    &mut state,
                )
                .await;
                // No transaction ever began this attempt, so its
                // `begin_chunk` never ran either -- `not_begun` reports this
                // truthfully rather than invoking `end_chunk` for a `begin`
                // that never happened.
                return finish_failed_attempt(
                    listeners,
                    CompletionPolicyAttempt::not_begun(components.completion_policy),
                    listener_context,
                    ChunkAttemptOutcome::RolledBack,
                    ChunkExecutionOutcome::Failed(ChunkFailure::TransactionBegin),
                    &mut state,
                )
                .await;
            }
            Err(ChunkTransactionError::CommitOutcomeUnknown) => {
                components.latch_direct_unknown();
                let _ = close_pending_retry(
                    components,
                    ItemListenerContext::new(correlation, sequence, stop),
                    &mut buffer.retry,
                    &mut state,
                )
                .await;
                return finish_failed_attempt(
                    listeners,
                    CompletionPolicyAttempt::not_begun(components.completion_policy),
                    listener_context,
                    ChunkAttemptOutcome::Unknown,
                    ChunkExecutionOutcome::Unknown,
                    &mut state,
                )
                .await;
            }
        };
        emit(ChunkRuntimeEvent::Started(sequence));

        // Once a chunk is open, the definition decides whether a shutdown
        // request remains visible to component calls. The masked token is
        // scoped to this attempt; the real token is consulted immediately
        // after commit so `FinishChunk` never starts another chunk.
        let masked_stop;
        let attempt_stop = match in_flight_policy {
            InFlightPolicy::FinishChunk => {
                let (_, token) = crate::StopSource::new();
                masked_stop = token;
                &masked_stop
            }
            // `InFlightPolicy::RollbackChunk`, and any policy this build does
            // not know: `InFlightPolicy` is `#[non_exhaustive]`, and an
            // unrecognized policy never masks a shutdown request.
            _ => stop,
        };
        let scope = AttemptScope {
            correlation,
            stop: attempt_stop,
            retry_stop: stop,
            sequence,
        };

        let (result, policy_attempt) = run_attempt(
            components,
            reader,
            scope,
            &mut buffer,
            &mut state,
            transaction.as_mut(),
            &mut emit,
        )
        .await;
        if matches!(
            &result,
            AttemptResult::Unknown | AttemptResult::RolledBackReservationUnknown
        ) {
            components.latch_direct_unknown();
        }
        drop(transaction);
        let retry_context = ItemListenerContext::new(correlation, sequence, stop);

        let stopped_failure = match &result {
            AttemptResult::RolledBackStopped(failure) => Some(*failure),
            _ => None,
        };
        match result {
            AttemptResult::Committed { counts, receipt } => {
                let Ok(next_counts) = state.committed_counts.checked_add(counts) else {
                    return finish_failed_attempt(
                        listeners,
                        policy_attempt,
                        listener_context,
                        ChunkAttemptOutcome::Committed,
                        ChunkExecutionOutcome::Failed(ChunkFailure::Count),
                        &mut state,
                    )
                    .await;
                };
                let Ok(next_chunks) = state.committed_chunks.checked_increment() else {
                    return finish_failed_attempt(
                        listeners,
                        policy_attempt,
                        listener_context,
                        ChunkAttemptOutcome::Committed,
                        ChunkExecutionOutcome::Failed(ChunkFailure::Count),
                        &mut state,
                    )
                    .await;
                };
                state.committed_counts = next_counts;
                state.committed_chunks = next_chunks;
                emit(ChunkRuntimeEvent::Committed(sequence));
                emit_committed_skips(&buffer, sequence, &mut emit);

                let end_of_input = buffer.end_of_input;
                let checkpoint_digest = checkpoint_digest(receipt.checkpoint());
                let Some(next_ordinal) =
                    base_ordinal.checked_add(state.committed_counts.read().get())
                else {
                    return finish_failed_attempt(
                        listeners,
                        policy_attempt,
                        listener_context,
                        ChunkAttemptOutcome::Committed,
                        ChunkExecutionOutcome::Failed(ChunkFailure::Count),
                        &mut state,
                    )
                    .await;
                };
                // `commit_attempt` is the sole commit path and closes any
                // pending retry before skip callbacks and commit, so
                // `buffer.retry` is already cleared before resetting `buffer`.
                buffer = ChunkBuffer::new(next_ordinal, checkpoint_digest);

                let completion_context = ChunkCompletionContext::new(
                    receipt.checkpoint(),
                    receipt.execution_context(),
                    counts,
                    stop,
                );
                let terminal_outcome = match invoke_completion(completion, completion_context).await
                {
                    Ok(ChunkCompletionOutcome::Acknowledged) => {
                        if stop.is_stop_requested() {
                            Some(ChunkExecutionOutcome::Stopped)
                        } else if end_of_input {
                            Some(ChunkExecutionOutcome::Completed)
                        } else {
                            None
                        }
                    }
                    Ok(ChunkCompletionOutcome::StoppedAfterCommit) => {
                        Some(ChunkExecutionOutcome::Stopped)
                    }
                    Err(failure) => Some(ChunkExecutionOutcome::Failed(failure)),
                };

                let after_context =
                    ChunkListenerContext::new(sequence, state.committed_counts, stop);
                let after_failures =
                    run_after_listeners(listeners, after_context, ChunkAttemptOutcome::Committed)
                        .await;
                // `end_chunk` observes this attempt's transaction outcome
                // (already committed by this point), never a listener's
                // outcome, so it always runs here -- even when an
                // `after_chunk` listener below fails -- or an
                // AdaptiveCompletionPolicy's pending candidate would never
                // promote to confirmed for a chunk that in fact committed,
                // leaving durable and in-memory state disagreeing about the
                // authoritative target for the rest of this process.
                let completion_policy_panicked = policy_attempt
                    .finish(ChunkAttemptOutcome::Committed)
                    .is_err();
                if let Some(first) = after_failures.first().copied() {
                    state.listener_failures.extend(after_failures);
                    let original = terminal_outcome.or(Some(ChunkExecutionOutcome::Completed));
                    return state.report(listener_failure_outcome(first.kind()), original);
                }
                if completion_policy_panicked {
                    let original = terminal_outcome.or(Some(ChunkExecutionOutcome::Completed));
                    return state.report(
                        ChunkExecutionOutcome::Failed(ChunkFailure::CompletionPolicyPanic),
                        original,
                    );
                }
                if let Some(outcome) = terminal_outcome {
                    return state.report(outcome, None);
                }
            }
            AttemptResult::Replay => {
                if let Err(mut report) = record_rolled_back_attempt(
                    listeners,
                    policy_attempt,
                    listener_context,
                    &mut state,
                    &mut emit,
                )
                .await
                {
                    let _ = close_pending_retry(
                        components,
                        retry_context,
                        &mut buffer.retry,
                        &mut state,
                    )
                    .await;
                    report
                        .item_listener_failures
                        .append(&mut state.item_listener_failures);
                    return *report;
                }
            }
            AttemptResult::RolledBack(ChunkExecutionOutcome::Completed) => {
                // The final chunk read nothing, so its unused transaction rolls
                // back without counting as a rolled-back attempt. Emit the
                // confirmed rollback before awaiting retry cleanup so dropping
                // the future during cleanup cannot suppress the event.
                if !state.attempt_rollback_emitted {
                    state.attempt_rollback_emitted = true;
                    emit(ChunkRuntimeEvent::RolledBack(sequence));
                }
                let retry_failure =
                    close_pending_retry(components, retry_context, &mut buffer.retry, &mut state)
                        .await;
                let failures = run_after_listeners(
                    listeners,
                    listener_context,
                    ChunkAttemptOutcome::RolledBack,
                )
                .await;
                let completion_policy_panicked = policy_attempt
                    .finish(ChunkAttemptOutcome::RolledBack)
                    .is_err();
                if let Some(first) = failures.first().copied() {
                    state.listener_failures.extend(failures);
                    return state
                        .drain()
                        .report(listener_failure_outcome(first.kind()), None);
                }
                if completion_policy_panicked {
                    return state.drain().report(
                        ChunkExecutionOutcome::Failed(ChunkFailure::CompletionPolicyPanic),
                        None,
                    );
                }
                if let Some(failure) = retry_failure {
                    return state.report(failure, Some(ChunkExecutionOutcome::Completed));
                }
                return state.report(ChunkExecutionOutcome::Completed, None);
            }
            AttemptResult::RolledBack(outcome) | AttemptResult::RolledBackStopped(outcome) => {
                let outcome = if stopped_failure.is_some() {
                    ChunkExecutionOutcome::Stopped
                } else {
                    outcome
                };
                // Record and emit the confirmed physical rollback before
                // awaiting retry cleanup so cancellation during cleanup cannot
                // suppress `ChunkRolledBack`.
                state.rollback_count = state.rollback_count.saturating_add(1);
                // The report counts the known rollback once; terminal persistence
                // adds it only if this attempt's reservation did not already do so.
                state.terminal_rollback = !state.reservation_rollback_accounted;
                let Ok(count) = state.rolled_back_chunks.checked_increment() else {
                    let _ = close_pending_retry(
                        components,
                        retry_context,
                        &mut buffer.retry,
                        &mut state,
                    )
                    .await;
                    return state.drain().report(
                        ChunkExecutionOutcome::Failed(ChunkFailure::Count),
                        Some(outcome),
                    );
                };
                state.rolled_back_chunks = count;
                if !state.attempt_rollback_emitted {
                    state.attempt_rollback_emitted = true;
                    emit(ChunkRuntimeEvent::RolledBack(sequence));
                }
                let retry_failure =
                    close_pending_retry(components, retry_context, &mut buffer.retry, &mut state)
                        .await;
                let attempt_outcome = match outcome {
                    ChunkExecutionOutcome::Stopped => ChunkAttemptOutcome::Stopped,
                    _ => ChunkAttemptOutcome::RolledBack,
                };
                let superseding_failure = stopped_failure.or_else(|| {
                    retry_failure.filter(|_| outcome == ChunkExecutionOutcome::Stopped)
                });
                let mut report = finish_failed_attempt(
                    listeners,
                    policy_attempt,
                    listener_context,
                    attempt_outcome,
                    superseding_failure.unwrap_or(outcome),
                    &mut state,
                )
                .await;
                if superseding_failure.is_some() {
                    report.original_outcome = Some(outcome);
                }
                return report;
            }
            AttemptResult::RolledBackReservationUnknown => {
                // The physical transaction is known rolled back. Its durable
                // counter may already have been charged by the unconfirmed
                // reservation. Fence the step, but never guess a second write.
                state.rollback_count = state.rollback_count.saturating_add(1);
                state.terminal_rollback = false;
                if let Ok(count) = state.rolled_back_chunks.checked_increment() {
                    state.rolled_back_chunks = count;
                }
                if !state.attempt_rollback_emitted {
                    state.attempt_rollback_emitted = true;
                    emit(ChunkRuntimeEvent::RolledBack(sequence));
                }
                let _ =
                    close_pending_retry(components, retry_context, &mut buffer.retry, &mut state)
                        .await;
                return finish_failed_attempt(
                    listeners,
                    policy_attempt,
                    listener_context,
                    ChunkAttemptOutcome::RolledBack,
                    ChunkExecutionOutcome::Unknown,
                    &mut state,
                )
                .await;
            }
            AttemptResult::RollbackFailed(original) => {
                let _ =
                    close_pending_retry(components, retry_context, &mut buffer.retry, &mut state)
                        .await;
                // Rollback failure must never suppress a policy lifecycle
                // this attempt already began: the transaction's fate is no
                // longer knowable, so `end_chunk` observes `Unknown` rather
                // than being skipped -- see `CompletionPolicy::end_chunk`.
                let completion_policy_panicked =
                    policy_attempt.finish(ChunkAttemptOutcome::Unknown).is_err();
                if completion_policy_panicked {
                    return state.drain().report(
                        ChunkExecutionOutcome::Failed(ChunkFailure::CompletionPolicyPanic),
                        Some(ChunkExecutionOutcome::Failed(
                            ChunkFailure::TransactionRollback,
                        )),
                    );
                }
                return state.drain().report(
                    ChunkExecutionOutcome::Failed(ChunkFailure::TransactionRollback),
                    original,
                );
            }
            AttemptResult::Unknown => {
                emit(ChunkRuntimeEvent::Unknown(sequence));
                let _ =
                    close_pending_retry(components, retry_context, &mut buffer.retry, &mut state)
                        .await;
                return finish_failed_attempt(
                    listeners,
                    policy_attempt,
                    listener_context,
                    ChunkAttemptOutcome::Unknown,
                    ChunkExecutionOutcome::Unknown,
                    &mut state,
                )
                .await;
            }
        }
    }
}

/// Loads the durable progress this attempt inherits and binds durable state.
///
/// A standalone chunk step has no repository execution and inherits nothing. A
/// repository-backed step fails closed rather than restarting a bounded policy
/// limit from zero or deriving retry keys from the wrong checkpoint.
enum StreamOpenPhaseResult {
    Opened {
        progress: InheritedStepProgress,
        streams: Vec<Arc<BoxedStream>>,
    },
    Failed {
        outcome: ChunkExecutionOutcome,
        close_failed: bool,
    },
}

async fn inherited_progress(
    transactions: &dyn ChunkTransactionManager,
    fault: Option<&FaultRuntime>,
    context: Option<ChunkTransactionContext>,
    streams: &[StreamRegistration],
    stop: &StopToken,
) -> StreamOpenPhaseResult {
    let inherited_state = match context {
        None => Vec::new(),
        Some(_) if streams.is_empty() => Vec::new(),
        Some(context) => match transactions.inherited_component_state(context).await {
            Ok(state) => state,
            Err(_) => {
                return StreamOpenPhaseResult::Failed {
                    outcome: ChunkExecutionOutcome::Failed(ChunkFailure::StreamOpen),
                    close_failed: false,
                };
            }
        },
    };

    let progress = match context {
        None => InheritedStepProgress::NONE,
        Some(context) => {
            if let Some(fault) = fault
                && fault.state().bind(context).await.is_err()
            {
                return StreamOpenPhaseResult::Failed {
                    outcome: ChunkExecutionOutcome::Failed(ChunkFailure::FaultState),
                    close_failed: false,
                };
            }
            match transactions.inherited_progress(context).await {
                Ok(inherited) => inherited,
                Err(ChunkTransactionError::CommitOutcomeUnknown) => {
                    return StreamOpenPhaseResult::Failed {
                        outcome: ChunkExecutionOutcome::Unknown,
                        close_failed: false,
                    };
                }
                Err(
                    ChunkTransactionError::NotCommitted
                    | ChunkTransactionError::ComponentStateUnsupported,
                ) => {
                    return StreamOpenPhaseResult::Failed {
                        outcome: ChunkExecutionOutcome::Failed(ChunkFailure::FaultState),
                        close_failed: false,
                    };
                }
            }
        }
    };

    let mut opened: Vec<Arc<BoxedStream>> = Vec::with_capacity(streams.len());
    for (identity, stream, contract, _owner) in streams {
        let envelope = inherited_state
            .iter()
            .find(|envelope| envelope.namespace() == identity);
        // Gate C: an inherited envelope is validated against this stream's
        // declared schema/codec contract and migrated to its current
        // versions -- rejecting an unknown/newer schema or codec, or a
        // migration failure -- before `open` ever runs. `open` never
        // observes an envelope this contract has not already accepted.
        let validated = match envelope.map(|envelope| contract.validate_for_open(envelope)) {
            None => None,
            Some(Ok(migrated)) => Some(migrated),
            Some(Err(_)) => {
                let close_context = StreamCloseContext::new(stop, StreamRuntimeOutcome::Failed);
                let close_failed = close_streams(&opened, close_context).await;
                return StreamOpenPhaseResult::Failed {
                    outcome: ChunkExecutionOutcome::Failed(ChunkFailure::StreamOpen),
                    close_failed,
                };
            }
        };
        let open_context = StreamOpenContext::new(validated.as_ref(), stop);
        if stream.open(open_context).await.is_ok() {
            opened.push(Arc::clone(stream));
        } else {
            let close_context = StreamCloseContext::new(stop, StreamRuntimeOutcome::Failed);
            let close_failed = close_streams(&opened, close_context).await;
            return StreamOpenPhaseResult::Failed {
                outcome: ChunkExecutionOutcome::Failed(ChunkFailure::StreamOpen),
                close_failed,
            };
        }
    }
    StreamOpenPhaseResult::Opened {
        progress,
        streams: opened,
    }
}

/// Counts one rolled-back attempt and runs its after-chunk listeners.
async fn record_rolled_back_attempt<E>(
    listeners: &[Arc<dyn ChunkListener>],
    policy_attempt: CompletionPolicyAttempt<'_>,
    context: ChunkListenerContext<'_>,
    state: &mut ExecutionState,
    emit: &mut E,
) -> Result<(), Box<ChunkExecutionReport>>
where
    E: FnMut(ChunkRuntimeEvent),
{
    state.rolled_back_chunks = match state.rolled_back_chunks.checked_increment() {
        Ok(count) => count,
        Err(_) => {
            return Err(Box::new(
                state
                    .drain()
                    .report(ChunkExecutionOutcome::Failed(ChunkFailure::Count), None),
            ));
        }
    };
    if !state.attempt_rollback_emitted {
        state.attempt_rollback_emitted = true;
        emit(ChunkRuntimeEvent::RolledBack(context.sequence()));
    }
    let failures = run_after_listeners(listeners, context, ChunkAttemptOutcome::RolledBack).await;
    let completion_policy_panicked = policy_attempt
        .finish(ChunkAttemptOutcome::RolledBack)
        .is_err();
    if let Some(first) = failures.first().copied() {
        state.listener_failures.extend(failures);
        return Err(Box::new(
            state
                .drain()
                .report(listener_failure_outcome(first.kind()), None),
        ));
    }
    if completion_policy_panicked {
        return Err(Box::new(state.drain().report(
            ChunkExecutionOutcome::Failed(ChunkFailure::CompletionPolicyPanic),
            None,
        )));
    }
    Ok(())
}

async fn run_attempt<'c, I, O, E, P, W, R>(
    components: &Components<'c, I, O, P, W>,
    reader: &mut R,
    scope: AttemptScope<'_>,
    buffer: &mut ChunkBuffer<I, O>,
    state: &mut ExecutionState,
    transaction: &mut dyn ChunkTransaction,
    emit: &mut E,
) -> (AttemptResult, CompletionPolicyAttempt<'c>)
where
    I: Send + Sync,
    O: Send + Sync,
    E: FnMut(ChunkRuntimeEvent),
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
    R: ItemReader<I>,
{
    // Evidence belongs to this physical attempt, not to a pending retry from
    // an earlier replay of the same logical chunk.
    state.reservation_rollback_accounted = false;
    state.attempt_rollback_emitted = false;
    let mut outputs = AttemptOutputs::new();
    let mut component_state = Vec::new();
    // Constructed first, before any other phase of this attempt: every
    // attempt whose transaction has already begun (this function only runs
    // once one has) owes exactly one `begin_chunk`/`end_chunk` pair,
    // regardless of what happens afterward in this attempt -- see the
    // lifecycle contract on `CompletionPolicy::begin_chunk`.
    let mut policy_attempt = CompletionPolicyAttempt::begin(components.completion_policy);

    let verdict = 'body: {
        if policy_attempt.begin_panicked() {
            break 'body Verdict::Terminal(ChunkExecutionOutcome::Failed(
                ChunkFailure::CompletionPolicyPanic,
            ));
        }
        if let Some(fault) = components.fault
            && fault.policy().requires_commit_safe_skip()
            && transaction.business_transaction().is_none()
        {
            break 'body Verdict::Terminal(ChunkExecutionOutcome::Failed(
                ChunkFailure::UnsupportedCapability,
            ));
        }

        let mut phase_ctx = PhaseCtx {
            components,
            scope,
            buffer,
            state,
            transaction,
            emit,
        };
        match read_phase(&mut phase_ctx, reader).await {
            Verdict::Commit => {}
            other => break 'body other,
        }

        if phase_ctx.buffer.slots.is_empty()
            && phase_ctx.buffer.end_of_input
            && phase_ctx.buffer.skips.is_empty()
        {
            break 'body Verdict::Terminal(ChunkExecutionOutcome::Completed);
        }

        match process_phase(&mut phase_ctx, &mut outputs).await {
            Verdict::Commit => {}
            other => break 'body other,
        }

        write_phase(
            components,
            scope,
            buffer,
            state,
            &mut outputs,
            transaction,
            &mut component_state,
            emit,
        )
        .await
    };

    let result = match verdict {
        Verdict::Commit => {
            commit_attempt(
                components,
                scope,
                buffer,
                state,
                transaction,
                &outputs,
                &component_state,
            )
            .await
        }
        Verdict::Retry(request) => {
            schedule_retry(
                components,
                scope,
                buffer,
                state,
                transaction,
                request,
                emit,
                &mut policy_attempt,
            )
            .await
        }
        Verdict::Replay => match transaction.rollback().await {
            Ok(()) => AttemptResult::Replay,
            Err(ChunkTransactionError::CommitOutcomeUnknown) => AttemptResult::Unknown,
            Err(_) => AttemptResult::RollbackFailed(None),
        },
        Verdict::Terminal(ChunkExecutionOutcome::Unknown) => AttemptResult::Unknown,
        Verdict::Terminal(outcome) => match transaction.rollback().await {
            Ok(()) => AttemptResult::RolledBack(outcome),
            Err(ChunkTransactionError::CommitOutcomeUnknown) => AttemptResult::Unknown,
            Err(_) => AttemptResult::RollbackFailed(Some(outcome)),
        },
    };
    let disposition = match &result {
        AttemptResult::Committed { .. } => ChunkAttemptOutcome::Committed,
        AttemptResult::RolledBack(ChunkExecutionOutcome::Stopped)
        | AttemptResult::RolledBackStopped(_) => ChunkAttemptOutcome::Stopped,
        AttemptResult::Replay
        | AttemptResult::RolledBack(_)
        | AttemptResult::RolledBackReservationUnknown => ChunkAttemptOutcome::RolledBack,
        AttemptResult::RollbackFailed(_) | AttemptResult::Unknown => ChunkAttemptOutcome::Unknown,
    };
    policy_attempt.record(disposition);
    // The commit already superseded durable retry keys. Record its disposition
    // before pruning process-local bookkeeping, which can suspend.
    if matches!(&result, AttemptResult::Committed { .. })
        && let Some(fault) = components.fault
    {
        let _ = fault.state().clear_resolved().await;
    }
    (result, policy_attempt)
}

/// Shared mutable phase state for one chunk attempt.
struct PhaseCtx<'a, 'c, I, O, P, W, E> {
    components: &'a Components<'c, I, O, P, W>,
    scope: AttemptScope<'a>,
    buffer: &'a mut ChunkBuffer<I, O>,
    state: &'a mut ExecutionState,
    transaction: &'a mut dyn ChunkTransaction,
    emit: &'a mut E,
}

/// Fault classification payload for non-write chunk phases.
struct PhaseDecisionInput {
    key: RetryKey,
    phase: FaultPhase,
    fault: FaultDescriptor,
    evidence: FaultEvidence,
    terminal: ChunkFailure,
    slot: Option<usize>,
}

fn should_stop_reading<I, O, E, P, W>(
    ctx: &PhaseCtx<'_, '_, I, O, P, W, E>,
) -> Result<bool, Verdict> {
    if ctx.buffer.end_of_input || ctx.buffer.read_progress() >= u64::from(ctx.components.size.get())
    {
        return Ok(true);
    }
    // Forward-progress invariant (`REPEAT-POLICY-001` livelock guard):
    // consult the completion policy only once this attempt has actually
    // accepted at least one item. A policy that reports
    // `is_complete(0) == true` can therefore never stop this attempt
    // before it has read (or exhausted) at least one input, so the step
    // can never repeatedly commit an all-empty chunk purely on the
    // policy's say-so -- see `CompletionPolicy::is_complete`.
    if !ctx.buffer.slots.is_empty()
        && let Some(policy) = ctx.components.completion_policy
    {
        match invoke_completion_policy_is_complete(
            policy,
            ChunkCount::new(ctx.buffer.slots.len() as u64),
        ) {
            Ok(true) => return Ok(true),
            Ok(false) => {}
            Err(()) => {
                return Err(Verdict::Terminal(ChunkExecutionOutcome::Failed(
                    ChunkFailure::CompletionPolicyPanic,
                )));
            }
        }
    }
    if ctx.scope.stop.is_stop_requested() {
        return Err(Verdict::Terminal(ChunkExecutionOutcome::Stopped));
    }
    Ok(false)
}

fn invoked_retry_outcome<T, E>(
    invoked: &Invoked<T, E>,
    is_stopped: impl FnOnce(&T) -> bool,
) -> RetryOutcome {
    match invoked {
        Invoked::Completed(outcome) if is_stopped(outcome) => RetryOutcome::Cancelled,
        Invoked::Completed(_) => RetryOutcome::Recovered,
        _ => RetryOutcome::Failed,
    }
}

async fn finish_recovered_item<I, O, E, P, W>(
    ctx: &mut PhaseCtx<'_, '_, I, O, P, W, E>,
    key: RetryKey,
    failures: Vec<ItemListenerFailure>,
) -> Option<Verdict>
where
    I: Send + Sync,
    O: Send + Sync,
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
{
    if let Some(first) = failures.first().copied() {
        ctx.state.item_listener_failures.extend(failures);
        return Some(Verdict::Terminal(item_listener_outcome(first.kind())));
    }
    if let Some(outcome) = complete_retry(
        ctx.components,
        ctx.scope.listener_context(),
        &mut ctx.buffer.retry,
        ctx.state,
        key,
        RetryOutcome::Recovered,
    )
    .await
    {
        return Some(Verdict::Terminal(outcome));
    }
    resolve_key(ctx.components, key).await;
    None
}

fn record_error_listener_outcome(
    state: &mut ExecutionState,
    failures: Vec<ItemListenerFailure>,
    unknown: bool,
) -> Option<Verdict> {
    if unknown {
        state.item_listener_failures.extend(failures);
        return Some(Verdict::Terminal(ChunkExecutionOutcome::Unknown));
    }
    if let Some(first) = failures.first().copied() {
        state.item_listener_failures.extend(failures);
        return Some(Verdict::Terminal(item_listener_outcome(first.kind())));
    }
    None
}

async fn apply_phase_fault_decision<I, O, E, P, W>(
    ctx: &mut PhaseCtx<'_, '_, I, O, P, W, E>,
    input: PhaseDecisionInput,
) -> Option<Verdict>
where
    I: Send + Sync,
    O: Send + Sync,
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
    E: FnMut(ChunkRuntimeEvent),
{
    let decision = match classify(
        ctx.components,
        ctx.scope.listener_context(),
        &mut ctx.buffer.retry,
        ctx.state,
        input.key,
        input.fault,
        input.evidence,
        ctx.scope.sequence,
        ctx.emit,
    )
    .await
    {
        Ok(decision) => decision,
        Err(outcome) => return Some(Verdict::Terminal(outcome)),
    };
    match decision {
        FaultDecision::Retry { ordinal, delay } => Some(Verdict::Retry(RetryRequest {
            key: input.key,
            phase: input.phase,
            fault: input.fault,
            ordinal,
            delay,
        })),
        FaultDecision::Skip { disposition } => {
            if let Err(failure) = ctx.buffer.record_pending_skip(PendingSkip {
                phase: input.phase,
                fault: input.fault,
                disposition,
                slot: input.slot,
                output: None,
            }) {
                return Some(Verdict::Terminal(ChunkExecutionOutcome::Failed(failure)));
            }
            resolve_key(ctx.components, input.key).await;
            if let Some(index) = input.slot {
                ctx.buffer.slots[index].skipped = true;
            } else {
                ctx.buffer.read_ordinal = ctx.buffer.read_ordinal.saturating_add(1);
            }
            (disposition == RollbackDisposition::Rollback).then_some(Verdict::Replay)
        }
        FaultDecision::Unknown => Some(Verdict::Terminal(ChunkExecutionOutcome::Unknown)),
        FaultDecision::Stop => Some(Verdict::Terminal(ChunkExecutionOutcome::Stopped)),
        // `FaultDecision::FailAndRollback`, and any decision this build does
        // not know: `FaultDecision` is `#[non_exhaustive]`, and an
        // unrecognized decision rolls back and fails rather than committing
        // work or claiming an unknown commit.
        _ => Some(Verdict::Terminal(ChunkExecutionOutcome::Failed(
            input.terminal,
        ))),
    }
}

async fn handle_read_failure<I, O, E, P, W>(
    ctx: &mut PhaseCtx<'_, '_, I, O, P, W, E>,
    key: RetryKey,
    entered: usize,
    invoked: Invoked<ReadOutcome<I>, ReaderError>,
) -> Option<Verdict>
where
    I: Send + Sync,
    O: Send + Sync,
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
    E: FnMut(ChunkRuntimeEvent),
{
    let (error, panicked) = match invoked {
        Invoked::Failed(error) => (error, false),
        _ => (ReaderError::new(), true),
    };
    let terminal = if panicked {
        ChunkFailure::ReaderPanic
    } else {
        ChunkFailure::Reader
    };
    let advanced = !panicked && error.has_checkpoint_advanced();
    let unknown = error.category() == FailureCategory::UnknownCommit;
    let fault = match resolve_phase_fault(
        ctx.components,
        ctx.state,
        ctx.buffer.pending_skips,
        ctx.transaction,
        PhaseFault::new(key, FaultPhase::Read, error.category()),
    )
    .await
    {
        Ok(fault) => fault,
        Err(outcome) => return Some(Verdict::Terminal(outcome)),
    };
    let failures = ctx
        .components
        .item_listeners
        .on_read_error(entered, fault, ctx.scope.listener_context())
        .await;
    if let Some(verdict) = record_error_listener_outcome(ctx.state, failures, unknown) {
        return Some(verdict);
    }
    apply_phase_fault_decision(
        ctx,
        PhaseDecisionInput {
            key,
            phase: FaultPhase::Read,
            fault,
            evidence: FaultEvidence::new(advanced, true, advanced),
            terminal,
            slot: None,
        },
    )
    .await
}

async fn handle_process_failure<I, O, E, P, W>(
    ctx: &mut PhaseCtx<'_, '_, I, O, P, W, E>,
    index: usize,
    key: RetryKey,
    entered: usize,
    invoked: Invoked<ProcessOutcome<O>, ProcessorError>,
) -> Option<Verdict>
where
    I: Send + Sync,
    O: Send + Sync,
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
    E: FnMut(ChunkRuntimeEvent),
{
    let (error, panicked) = match invoked {
        Invoked::Failed(error) => (error, false),
        _ => (ProcessorError::new(), true),
    };
    let terminal = if panicked {
        ChunkFailure::ProcessorPanic
    } else {
        ChunkFailure::Processor
    };
    let unknown = error.category() == FailureCategory::UnknownCommit;
    let fault = match resolve_phase_fault(
        ctx.components,
        ctx.state,
        ctx.buffer.pending_skips,
        ctx.transaction,
        PhaseFault::new(key, FaultPhase::Process, error.category()),
    )
    .await
    {
        Ok(fault) => fault,
        Err(outcome) => return Some(Verdict::Terminal(outcome)),
    };
    let failures = ctx
        .components
        .item_listeners
        .on_process_error(
            entered,
            &ctx.buffer.slots[index].item,
            fault,
            ctx.scope.listener_context(),
        )
        .await;
    if let Some(verdict) = record_error_listener_outcome(ctx.state, failures, unknown) {
        return Some(verdict);
    }
    // The input is located and no writer effect has started, so the framework
    // owns every piece of process-skip evidence.
    apply_phase_fault_decision(
        ctx,
        PhaseDecisionInput {
            key,
            phase: FaultPhase::Process,
            fault,
            evidence: FaultEvidence::new(true, true, true),
            terminal,
            slot: Some(index),
        },
    )
    .await
}

/// Reads until the chunk is full or the input ends.
async fn read_phase<I, O, E, P, W, R>(
    ctx: &mut PhaseCtx<'_, '_, I, O, P, W, E>,
    reader: &mut R,
) -> Verdict
where
    I: Send + Sync,
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
    R: ItemReader<I>,
    O: Send + Sync,
    E: FnMut(ChunkRuntimeEvent),
{
    let listener_context = ctx.scope.listener_context();
    loop {
        match should_stop_reading(ctx) {
            Ok(true) => break,
            Ok(false) => {}
            Err(verdict) => return verdict,
        }
        let ordinal = ctx.buffer.read_ordinal;
        let key = retry_key(
            ctx.components,
            ctx.buffer.checkpoint_digest,
            FaultPhase::Read,
            ordinal,
        );

        let before = ctx
            .components
            .item_listeners
            .before_read(listener_context)
            .await;
        if let Some(failure) = before.failure() {
            ctx.state.item_listener_failures.push(failure);
            return Verdict::Terminal(item_listener_outcome(failure.kind()));
        }

        let invoked = invoke_reader(reader, ReadContext::new(ctx.scope.stop)).await;
        record_retry_completion(
            &mut ctx.buffer.retry,
            key,
            invoked_retry_outcome(&invoked, |outcome| matches!(outcome, ReadOutcome::Stopped)),
        );
        match invoked {
            Invoked::Completed(ReadOutcome::Item(item)) => {
                let failures = ctx
                    .components
                    .item_listeners
                    .after_read(before.entered(), &item, listener_context)
                    .await;
                if let Some(verdict) = finish_recovered_item(ctx, key, failures).await {
                    return verdict;
                }
                ctx.buffer.slots.push(ItemSlot {
                    item,
                    ordinal,
                    skipped: false,
                });
                ctx.buffer.read_ordinal = ctx.buffer.read_ordinal.saturating_add(1);
            }
            Invoked::Completed(ReadOutcome::EndOfInput) => {
                if let Some(verdict) = finish_recovered_item(ctx, key, Vec::new()).await {
                    return verdict;
                }
                ctx.buffer.end_of_input = true;
            }
            Invoked::Completed(ReadOutcome::Stopped) => {
                return Verdict::Terminal(ChunkExecutionOutcome::Stopped);
            }
            invoked => {
                if let Some(verdict) =
                    handle_read_failure(ctx, key, before.entered(), invoked).await
                {
                    return verdict;
                }
            }
        }
    }
    Verdict::Commit
}

/// Processes every buffered input that is not already skipped.
async fn process_phase<I, O, E, P, W>(
    ctx: &mut PhaseCtx<'_, '_, I, O, P, W, E>,
    outputs: &mut AttemptOutputs<O>,
) -> Verdict
where
    I: Send + Sync,
    O: Send + Sync,
    E: FnMut(ChunkRuntimeEvent),
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
{
    let listener_context = ctx.scope.listener_context();
    outputs.reset();
    for index in 0..ctx.buffer.slots.len() {
        if ctx.buffer.slots[index].skipped {
            continue;
        }
        if ctx.scope.stop.is_stop_requested() {
            return Verdict::Terminal(ChunkExecutionOutcome::Stopped);
        }
        let ordinal = ctx.buffer.slots[index].ordinal;
        let key = retry_key(
            ctx.components,
            ctx.buffer.checkpoint_digest,
            FaultPhase::Process,
            ordinal,
        );

        let before = ctx
            .components
            .item_listeners
            .before_process(&ctx.buffer.slots[index].item, listener_context)
            .await;
        if let Some(failure) = before.failure() {
            ctx.state.item_listener_failures.push(failure);
            return Verdict::Terminal(item_listener_outcome(failure.kind()));
        }

        let invoked = invoke_processor(
            ctx.components.processor,
            &ctx.buffer.slots[index].item,
            ProcessContext::new(ctx.scope.stop),
        )
        .await;
        record_retry_completion(
            &mut ctx.buffer.retry,
            key,
            invoked_retry_outcome(&invoked, |outcome| {
                matches!(outcome, ProcessOutcome::Stopped)
            }),
        );
        match invoked {
            Invoked::Completed(ProcessOutcome::Item(output)) => {
                let failures = ctx
                    .components
                    .item_listeners
                    .after_process(
                        before.entered(),
                        &ctx.buffer.slots[index].item,
                        Some(&output),
                        listener_context,
                    )
                    .await;
                if let Some(verdict) = finish_recovered_item(ctx, key, failures).await {
                    return verdict;
                }
                outputs.values.push(output);
                outputs.slots.push(index);
            }
            Invoked::Completed(ProcessOutcome::Filtered) => {
                let failures = ctx
                    .components
                    .item_listeners
                    .after_process(
                        before.entered(),
                        &ctx.buffer.slots[index].item,
                        None,
                        listener_context,
                    )
                    .await;
                if let Some(verdict) = finish_recovered_item(ctx, key, failures).await {
                    return verdict;
                }
                outputs.filtered = outputs.filtered.saturating_add(1);
            }
            Invoked::Completed(ProcessOutcome::Stopped) => {
                return Verdict::Terminal(ChunkExecutionOutcome::Stopped);
            }
            invoked => {
                if let Some(verdict) =
                    handle_process_failure(ctx, index, key, before.entered(), invoked).await
                {
                    return verdict;
                }
            }
        }
    }
    Verdict::Commit
}

/// Writes the provisional output batch inside the open transaction.
#[allow(
    clippy::too_many_lines,
    reason = "one phase keeps its listener, classification, and skip order visible"
)]
#[allow(
    clippy::too_many_arguments,
    reason = "the write boundary needs components, scope, buffer, state, outputs, and the transaction"
)]
async fn write_phase<I, O, E, P, W>(
    components: &Components<'_, I, O, P, W>,
    scope: AttemptScope<'_>,
    buffer: &mut ChunkBuffer<I, O>,
    state: &mut ExecutionState,
    outputs: &mut AttemptOutputs<O>,
    transaction: &mut dyn ChunkTransaction,
    component_state: &mut Vec<ComponentStateEnvelope>,
    emit: &mut E,
) -> Verdict
where
    I: Send + Sync,
    O: Send + Sync,
    E: FnMut(ChunkRuntimeEvent),
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
{
    if outputs.values.is_empty() {
        return update_streams(
            components,
            scope,
            ChunkCount::new(buffer.slots.len() as u64),
            component_state,
        )
        .await;
    }
    if scope.stop.is_stop_requested() {
        return Verdict::Terminal(ChunkExecutionOutcome::Stopped);
    }
    let listener_context = scope.listener_context();
    let key = retry_key(
        components,
        buffer.checkpoint_digest,
        FaultPhase::Write,
        buffer.base_ordinal,
    );

    let before = components
        .item_listeners
        .before_write(&outputs.values, listener_context)
        .await;
    if let Some(failure) = before.failure() {
        state.item_listener_failures.push(failure);
        return Verdict::Terminal(item_listener_outcome(failure.kind()));
    }

    let write_context = WriteContext::with_resources(scope.stop, transaction.writer_resources());
    let invoked = invoke_writer(components.writer, &outputs.values, write_context).await;
    record_retry_completion(
        &mut buffer.retry,
        key,
        match &invoked {
            Invoked::Completed(WriteOutcome::Stopped) => RetryOutcome::Cancelled,
            Invoked::Completed(_) => RetryOutcome::Recovered,
            _ => RetryOutcome::Failed,
        },
    );
    match invoked {
        Invoked::Completed(WriteOutcome::Written) => {
            let failures = components
                .item_listeners
                .after_write(before.entered(), &outputs.values, listener_context)
                .await;
            if let Some(first) = failures.first().copied() {
                state.item_listener_failures.extend(failures);
                return Verdict::Terminal(item_listener_outcome(first.kind()));
            }
            if let Some(outcome) = complete_retry(
                components,
                listener_context,
                &mut buffer.retry,
                state,
                key,
                RetryOutcome::Recovered,
            )
            .await
            {
                return Verdict::Terminal(outcome);
            }
            resolve_key(components, key).await;
            update_streams(
                components,
                scope,
                ChunkCount::new(buffer.slots.len() as u64),
                component_state,
            )
            .await
        }
        Invoked::Completed(WriteOutcome::Stopped) => {
            Verdict::Terminal(ChunkExecutionOutcome::Stopped)
        }
        invoked => {
            let (error, panicked) = match invoked {
                Invoked::Failed(error) => (error, false),
                _ => (WriterError::new(), true),
            };
            let terminal = if panicked {
                ChunkFailure::WriterPanic
            } else {
                ChunkFailure::Writer
            };
            let located = if panicked {
                None
            } else {
                error
                    .rolled_back_output()
                    .filter(|index| *index < outputs.values.len())
            };
            let unknown = error.category() == FailureCategory::UnknownCommit;
            let fault = match resolve_phase_fault(
                components,
                state,
                buffer.pending_skips,
                transaction,
                PhaseFault::new(key, FaultPhase::Write, error.category()),
            )
            .await
            {
                Ok(fault) => fault,
                Err(outcome) => return Verdict::Terminal(outcome),
            };

            let failures = components
                .item_listeners
                .on_write_error(before.entered(), &outputs.values, fault, listener_context)
                .await;
            if unknown {
                state.item_listener_failures.extend(failures);
                return Verdict::Terminal(ChunkExecutionOutcome::Unknown);
            }
            if let Some(first) = failures.first().copied() {
                state.item_listener_failures.extend(failures);
                return Verdict::Terminal(item_listener_outcome(first.kind()));
            }

            let evidence = FaultEvidence::new(located.is_some(), located.is_some(), false);
            let decision = match classify(
                components,
                listener_context,
                &mut buffer.retry,
                state,
                key,
                fault,
                evidence,
                scope.sequence,
                emit,
            )
            .await
            {
                Ok(decision) => decision,
                Err(outcome) => return Verdict::Terminal(outcome),
            };
            match decision {
                FaultDecision::Retry { ordinal, delay } => Verdict::Retry(RetryRequest {
                    key,
                    phase: FaultPhase::Write,
                    fault,
                    ordinal,
                    delay,
                }),
                FaultDecision::Skip { disposition } => {
                    let Some(index) = located else {
                        return Verdict::Terminal(ChunkExecutionOutcome::Failed(terminal));
                    };
                    let slot = outputs.slots[index];
                    let output = outputs.values.remove(index);
                    if let Err(failure) = buffer.record_pending_skip(PendingSkip {
                        phase: FaultPhase::Write,
                        fault,
                        disposition,
                        slot: Some(slot),
                        output: Some(output),
                    }) {
                        return Verdict::Terminal(ChunkExecutionOutcome::Failed(failure));
                    }
                    resolve_key(components, key).await;
                    buffer.slots[slot].skipped = true;
                    outputs.slots.remove(index);
                    Verdict::Replay
                }
                FaultDecision::Unknown => Verdict::Terminal(ChunkExecutionOutcome::Unknown),
                FaultDecision::Stop => Verdict::Terminal(ChunkExecutionOutcome::Stopped),
                // `FaultDecision::FailAndRollback`, and any decision this build
                // does not know: `FaultDecision` is `#[non_exhaustive]`, and an
                // unrecognized decision rolls back and fails rather than
                // committing work or claiming an unknown commit.
                _ => Verdict::Terminal(ChunkExecutionOutcome::Failed(terminal)),
            }
        }
    }
}

/// Prepares each registered `ItemStream`'s candidate state for the
/// committing chunk, in registration order.
///
/// Runs once per committing attempt, after the writer has accepted the
/// chunk and before the durable commit -- never per item. A failure here
/// prevents the candidate commit, matching process/write-error handling: no
/// partial commit. A stream that returns an envelope carrying a namespace
/// other than its own registered identity is rejected here, before the
/// candidate ever reaches the durable UPSERT: an unregistered or mismatched
/// namespace on the persisted side would let one stream silently overwrite
/// another's committed state.
async fn update_streams<I, O, P, W>(
    components: &Components<'_, I, O, P, W>,
    scope: AttemptScope<'_>,
    items_read: ChunkCount,
    component_state: &mut Vec<ComponentStateEnvelope>,
) -> Verdict {
    component_state.clear();
    let context = StreamUpdateContext::new(scope.stop).with_items_read(items_read);
    for (identity, stream, _, _owner) in components.streams {
        match stream.update(context).await {
            Ok(envelope) if envelope.namespace() == identity => component_state.push(envelope),
            Ok(_) | Err(_) => {
                component_state.clear();
                return Verdict::Terminal(ChunkExecutionOutcome::Failed(
                    ChunkFailure::StreamUpdate,
                ));
            }
        }
    }
    Verdict::Commit
}

/// Runs skip callbacks, clears resolved keys, and commits the chunk.
async fn commit_attempt<I, O, P, W>(
    components: &Components<'_, I, O, P, W>,
    scope: AttemptScope<'_>,
    buffer: &mut ChunkBuffer<I, O>,
    state: &mut ExecutionState,
    transaction: &mut dyn ChunkTransaction,
    outputs: &AttemptOutputs<O>,
    component_state: &[ComponentStateEnvelope],
) -> AttemptResult
where
    I: Send + Sync,
    O: Send + Sync,
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
{
    let listener_context = scope.listener_context();
    let retry_context =
        ItemListenerContext::new(scope.correlation, scope.sequence, scope.retry_stop);
    // Close any pending retry that replay did not re-invoke before running
    // skip callbacks or committing, so an `after_retry` failure prevents the
    // uncommitted chunk from committing.
    if let Some(outcome) =
        close_pending_retry(components, retry_context, &mut buffer.retry, state).await
    {
        return match transaction.rollback().await {
            Ok(()) => {
                if scope.retry_stop.is_stop_requested() {
                    AttemptResult::RolledBackStopped(outcome)
                } else {
                    AttemptResult::RolledBack(outcome)
                }
            }
            Err(ChunkTransactionError::CommitOutcomeUnknown) => AttemptResult::Unknown,
            Err(_) => AttemptResult::RollbackFailed(Some(outcome)),
        };
    }
    // Under `RollbackChunk`, a successful `after_retry` callback (or concurrent
    // stop) can request stop before commit; `FinishChunk` masks `scope.stop` so
    // open chunks still commit.
    if scope.stop.is_stop_requested() {
        return match transaction.rollback().await {
            Ok(()) => AttemptResult::RolledBack(ChunkExecutionOutcome::Stopped),
            Err(ChunkTransactionError::CommitOutcomeUnknown) => AttemptResult::Unknown,
            Err(_) => AttemptResult::RollbackFailed(Some(ChunkExecutionOutcome::Stopped)),
        };
    }
    for skip in &buffer.skips {
        let failures = match (skip.phase, skip.slot, skip.output.as_ref()) {
            (FaultPhase::Process, Some(index), _) => {
                components
                    .item_listeners
                    .on_skip_in_process(&buffer.slots[index].item, skip.fault, listener_context)
                    .await
            }
            (FaultPhase::Write, _, Some(output)) => {
                components
                    .item_listeners
                    .on_skip_in_write(output, skip.fault, listener_context)
                    .await
            }
            _ => {
                components
                    .item_listeners
                    .on_skip_in_read(skip.fault, listener_context)
                    .await
            }
        };
        if let Some(first) = failures.first().copied() {
            state.item_listener_failures.extend(failures);
            let outcome = item_listener_outcome(first.kind());
            match transaction.rollback().await {
                Ok(()) => {}
                Err(ChunkTransactionError::CommitOutcomeUnknown) => {
                    return AttemptResult::Unknown;
                }
                Err(_) => return AttemptResult::RollbackFailed(Some(outcome)),
            }
            return AttemptResult::RolledBack(outcome);
        }
    }
    // Under `RollbackChunk`, a successful skip callback (or concurrent stop)
    // can request stop before commit; `FinishChunk` masks `scope.stop` so open
    // chunks still commit.
    if scope.stop.is_stop_requested() {
        return match transaction.rollback().await {
            Ok(()) => AttemptResult::RolledBack(ChunkExecutionOutcome::Stopped),
            Err(ChunkTransactionError::CommitOutcomeUnknown) => AttemptResult::Unknown,
            Err(_) => AttemptResult::RollbackFailed(Some(ChunkExecutionOutcome::Stopped)),
        };
    }

    let read = ChunkCount::new(buffer.slots.len() as u64);
    let processed = ChunkCount::new(outputs.values.len() as u64);
    let Ok(counts) = ChunkCounts::new(
        read,
        processed,
        processed,
        ChunkCount::new(outputs.filtered),
    ) else {
        let outcome = ChunkExecutionOutcome::Failed(ChunkFailure::Count);
        match transaction.rollback().await {
            Ok(()) => {}
            Err(ChunkTransactionError::CommitOutcomeUnknown) => {
                return AttemptResult::Unknown;
            }
            Err(_) => return AttemptResult::RollbackFailed(Some(outcome)),
        }
        return AttemptResult::RolledBack(outcome);
    };

    let accepted = buffer.accepted_fault_progress();

    // Validate the local counter before the irreversible commit. An overflow
    // must not fabricate a rollback after a successful commit.
    let Ok(next_skips) = state.skip_counts.checked_add(accepted.skips()) else {
        let outcome = ChunkExecutionOutcome::Failed(ChunkFailure::Count);
        return match transaction.rollback().await {
            Ok(()) => AttemptResult::RolledBack(outcome),
            Err(ChunkTransactionError::CommitOutcomeUnknown) => AttemptResult::Unknown,
            Err(_) => AttemptResult::RollbackFailed(Some(outcome)),
        };
    };
    match transaction
        .commit_with_component_state(counts, accepted, component_state)
        .await
    {
        Ok(receipt) => {
            state.skip_counts = next_skips;
            state.no_rollback_count = state
                .no_rollback_count
                .saturating_add(accepted.no_rollbacks());
            AttemptResult::Committed { counts, receipt }
        }
        Err(
            ChunkTransactionError::NotCommitted | ChunkTransactionError::ComponentStateUnsupported,
        ) => {
            let outcome = ChunkExecutionOutcome::Failed(ChunkFailure::TransactionCommit);
            match transaction.rollback().await {
                Ok(()) => {}
                Err(ChunkTransactionError::CommitOutcomeUnknown) => {
                    return AttemptResult::Unknown;
                }
                Err(_) => return AttemptResult::RollbackFailed(Some(outcome)),
            }
            AttemptResult::RolledBack(outcome)
        }
        Err(ChunkTransactionError::CommitOutcomeUnknown) => AttemptResult::Unknown,
    }
}

/// Rolls back, reserves the retry ordinal durably, then waits for backoff.
#[allow(
    clippy::too_many_arguments,
    reason = "retry needs components, scope, buffer, state, transaction, request, events, and policy lifecycle"
)]
async fn schedule_retry<I, O, E, P, W>(
    components: &Components<'_, I, O, P, W>,
    scope: AttemptScope<'_>,
    buffer: &mut ChunkBuffer<I, O>,
    state: &mut ExecutionState,
    transaction: &mut dyn ChunkTransaction,
    request: RetryRequest,
    emit: &mut E,
    policy_attempt: &mut CompletionPolicyAttempt<'_>,
) -> AttemptResult
where
    I: Send + Sync,
    O: Send + Sync,
    E: FnMut(ChunkRuntimeEvent),
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
{
    let Some(fault_runtime) = components.fault else {
        return AttemptResult::RolledBack(ChunkExecutionOutcome::Failed(
            ChunkFailure::RetryReservation,
        ));
    };
    match transaction.rollback().await {
        Ok(()) => {}
        Err(ChunkTransactionError::CommitOutcomeUnknown) => {
            return AttemptResult::Unknown;
        }
        Err(_) => return AttemptResult::RollbackFailed(None),
    }
    // Rollback is known even if retry cleanup, reservation, callbacks, or
    // backoff are dropped. Publish the confirmed rollback event before awaiting
    // them so future cancellation cannot suppress `ChunkRolledBack`.
    policy_attempt.record(ChunkAttemptOutcome::RolledBack);
    state.attempt_rollback_emitted = true;
    emit(ChunkRuntimeEvent::RolledBack(scope.sequence));
    let listener_context =
        ItemListenerContext::new(scope.correlation, scope.sequence, scope.retry_stop);

    // A replay can fail at a different operation. End its previously
    // entered retry callback scope before opening another one.
    if let Some(outcome) =
        close_pending_retry(components, listener_context, &mut buffer.retry, state).await
    {
        return if scope.retry_stop.is_stop_requested() {
            AttemptResult::RolledBackStopped(outcome)
        } else {
            AttemptResult::RolledBack(outcome)
        };
    }

    if scope.retry_stop.is_stop_requested() {
        return AttemptResult::RolledBack(ChunkExecutionOutcome::Stopped);
    }

    let reservation = RetryReservation::new(
        request.key,
        request.phase,
        request.fault.category(),
        request.ordinal,
    );
    match fault_runtime
        .state()
        .reserve_with_rollback_accounting(reservation)
        .await
    {
        Ok(accounted) => state.reservation_rollback_accounted = accounted,
        Err(crate::FaultStateError::ReservationCommitUnknown) => {
            return AttemptResult::RolledBackReservationUnknown;
        }
        Err(crate::FaultStateError::CapacityExhausted { .. }) => {
            return AttemptResult::RolledBack(ChunkExecutionOutcome::Failed(
                ChunkFailure::RetryStateExhausted,
            ));
        }
        Err(_) => {
            return AttemptResult::RolledBack(ChunkExecutionOutcome::Failed(
                ChunkFailure::RetryReservation,
            ));
        }
    }
    state.retry_counts = state.retry_counts.increment(request.phase);
    emit(ChunkRuntimeEvent::Fault(
        FaultRuntimeEvent::new(
            LifecycleEventKind::RetryReserved,
            scope.sequence,
            request.phase,
        )
        .with_summary(request.fault.summary())
        .with_ordinal(request.ordinal),
    ));
    emit(ChunkRuntimeEvent::Fault(
        FaultRuntimeEvent::new(
            LifecycleEventKind::FaultRollbackCommitted,
            scope.sequence,
            request.phase,
        )
        .with_summary(request.fault.summary()),
    ));

    let before = components
        .item_listeners
        .before_retry(request.fault, listener_context)
        .await;
    buffer.retry = Some(PendingRetry {
        key: request.key,
        fault: request.fault,
        entered: before.entered(),
        completion: RetryOutcome::Cancelled,
    });
    if let Some(failure) = before.failure() {
        state.item_listener_failures.push(failure);
        let outcome = item_listener_outcome(failure.kind());
        return if scope.retry_stop.is_stop_requested() {
            AttemptResult::RolledBackStopped(outcome)
        } else {
            AttemptResult::RolledBack(outcome)
        };
    }

    if scope.retry_stop.is_stop_requested() {
        return AttemptResult::RolledBack(ChunkExecutionOutcome::Stopped);
    }
    emit(ChunkRuntimeEvent::Fault(
        FaultRuntimeEvent::new(
            LifecycleEventKind::RetryBackoffStarted,
            scope.sequence,
            request.phase,
        )
        .with_ordinal(request.ordinal)
        .with_backoff(request.delay),
    ));
    if fault_runtime
        .sleeper()
        .sleep(request.delay, scope.retry_stop)
        .await
        == BackoffOutcome::Stopped
    {
        emit(ChunkRuntimeEvent::Fault(
            FaultRuntimeEvent::new(
                LifecycleEventKind::RetryBackoffCancelled,
                scope.sequence,
                request.phase,
            )
            .with_ordinal(request.ordinal)
            .with_backoff(request.delay),
        ));
        return AttemptResult::RolledBack(ChunkExecutionOutcome::Stopped);
    }
    if scope.retry_stop.is_stop_requested() {
        return AttemptResult::RolledBack(ChunkExecutionOutcome::Stopped);
    }
    // The terminal RolledBack path counts its own rollback. Only a replay
    // accounts for the rollback here, so cancellation cannot count twice.
    state.rollback_count = state.rollback_count.saturating_add(1);
    AttemptResult::Replay
}

/// Runs the retry-completion callback when `key` had a reserved retry.
async fn complete_retry<I, O, P, W>(
    components: &Components<'_, I, O, P, W>,
    listener_context: ItemListenerContext<'_>,
    retry: &mut Option<PendingRetry>,
    state: &mut ExecutionState,
    key: RetryKey,
    outcome: RetryOutcome,
) -> Option<ChunkExecutionOutcome>
where
    I: Send + Sync,
    O: Send + Sync,
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
{
    let pending = retry.take_if(|pending| pending.key == key)?;
    let failures = components
        .item_listeners
        .after_retry(pending.entered, pending.fault, outcome, listener_context)
        .await;
    let first = failures.first().copied()?;
    state.item_listener_failures.extend(failures);
    Some(item_listener_outcome(first.kind()))
}

/// Closes the entered retry scope with its actual re-invocation disposition.
async fn close_pending_retry<I, O, P, W>(
    components: &Components<'_, I, O, P, W>,
    listener_context: ItemListenerContext<'_>,
    retry: &mut Option<PendingRetry>,
    state: &mut ExecutionState,
) -> Option<ChunkExecutionOutcome>
where
    I: Send + Sync,
    O: Send + Sync,
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
{
    let pending = retry.as_ref()?;
    let (key, completion) = (pending.key, pending.completion);
    complete_retry(components, listener_context, retry, state, key, completion).await
}

async fn report_pending_retry_exit<I, O, P, W>(
    components: &Components<'_, I, O, P, W>,
    context: ItemListenerContext<'_>,
    retry: &mut Option<PendingRetry>,
    mut state: ExecutionState,
    outcome: ChunkExecutionOutcome,
) -> ChunkExecutionReport
where
    I: Send + Sync,
    O: Send + Sync,
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
{
    let listener_outcome = close_pending_retry(components, context, retry, &mut state).await;
    if outcome == ChunkExecutionOutcome::Stopped
        && let Some(failure) = listener_outcome
    {
        return state.report(failure, Some(outcome));
    }
    state.report(outcome, None)
}

/// Decides one fault and runs the exhaustion callback when the budget is spent.
#[allow(
    clippy::too_many_arguments,
    reason = "classification needs components, listeners, retry state, and the fault inputs"
)]
async fn classify<I, O, E, P, W>(
    components: &Components<'_, I, O, P, W>,
    listener_context: ItemListenerContext<'_>,
    retry: &mut Option<PendingRetry>,
    state: &mut ExecutionState,
    key: RetryKey,
    fault: FaultDescriptor,
    evidence: FaultEvidence,
    sequence: ChunkCount,
    emit: &mut E,
) -> Result<FaultDecision, ChunkExecutionOutcome>
where
    I: Send + Sync,
    O: Send + Sync,
    E: FnMut(ChunkRuntimeEvent),
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
{
    let entered = retry
        .as_ref()
        .filter(|pending| pending.key == key)
        .map(|pending| pending.entered);
    if entered.is_some()
        && let Some(outcome) = complete_retry(
            components,
            listener_context,
            retry,
            state,
            key,
            RetryOutcome::Failed,
        )
        .await
    {
        return Err(outcome);
    }

    let Some(fault_runtime) = components.fault else {
        return Ok(FaultDecision::FailAndRollback);
    };
    let decision = fault_runtime.policy().decide(&fault, evidence);

    if !decision.is_retry()
        && let Some(entered) = entered
    {
        emit(ChunkRuntimeEvent::Fault(
            FaultRuntimeEvent::new(LifecycleEventKind::RetryExhausted, sequence, fault.phase())
                .with_summary(fault.summary())
                .with_ordinal(fault.retry_ordinal()),
        ));
        let failures = components
            .item_listeners
            .on_retry_exhausted(entered, fault, listener_context)
            .await;
        if let Some(first) = failures.first().copied() {
            state.item_listener_failures.extend(failures);
            return Err(item_listener_outcome(first.kind()));
        }
    }
    Ok(decision)
}

/// Builds the framework-owned classification input for one fault.
fn descriptor<I, O, P, W>(
    components: &Components<'_, I, O, P, W>,
    state: &mut ExecutionState,
    pending_skips: SkipCounts,
    phase: FaultPhase,
    category: FailureCategory,
) -> Option<FaultDescriptor>
where
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
{
    let delivery_mode = components.fault.map_or(
        crate::ChunkDeliveryMode::AtLeastOnce,
        FaultRuntime::delivery_mode,
    );
    let committed = projected_skips(state.skip_counts, pending_skips)?;
    state.next_failure_id = state.next_failure_id.saturating_add(1);
    let failure_id = FailureId::new(state.next_failure_id).ok()?;
    Some(FaultDescriptor::new(
        phase,
        FailureSummary::new(category, failure_id),
        RetryOrdinal::INITIAL,
        committed,
        true,
        delivery_mode,
    ))
}

#[derive(Clone, Copy)]
struct PhaseFault {
    key: RetryKey,
    phase: FaultPhase,
    category: FailureCategory,
    unknown: bool,
}

impl PhaseFault {
    fn new(key: RetryKey, phase: FaultPhase, category: FailureCategory) -> Self {
        Self {
            key,
            phase,
            category,
            unknown: category == FailureCategory::UnknownCommit,
        }
    }
}

/// Builds the phase fault descriptor with its durably reserved retry ordinal,
/// preserving `UnknownCommit` precedence when counting or lookup fails.
async fn resolve_phase_fault<I, O, P, W>(
    components: &Components<'_, I, O, P, W>,
    state: &mut ExecutionState,
    pending_skips: SkipCounts,
    transaction: &mut dyn ChunkTransaction,
    input: PhaseFault,
) -> Result<FaultDescriptor, ChunkExecutionOutcome>
where
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
{
    if input.unknown {
        components.latch_direct_unknown();
    }
    let Some(fault) = descriptor(
        components,
        state,
        pending_skips,
        input.phase,
        input.category,
    ) else {
        return Err(if input.unknown {
            ChunkExecutionOutcome::Unknown
        } else {
            ChunkExecutionOutcome::Failed(ChunkFailure::Count)
        });
    };
    with_reserved_ordinal(components, transaction, input.key, fault)
        .await
        .map_err(|lookup_error| {
            if input.unknown {
                ChunkExecutionOutcome::Unknown
            } else {
                fault_lookup_outcome(lookup_error)
            }
        })
}

/// Maps a retry-lookup storage error to its fail-closed terminal outcome.
const fn fault_lookup_outcome(error: crate::FaultStateError) -> ChunkExecutionOutcome {
    match error {
        crate::FaultStateError::ReservationCommitUnknown => ChunkExecutionOutcome::Unknown,
        _ => ChunkExecutionOutcome::Failed(ChunkFailure::FaultState),
    }
}

/// Replaces the descriptor ordinal with the durably reserved one.
///
/// Storage and integrity errors propagate explicitly instead of collapsing to
/// [`RetryOrdinal::INITIAL`]. Only an absent reservation (`Ok(None)`) maps to
/// `RetryOrdinal::INITIAL`.
async fn with_reserved_ordinal<I, O, P, W>(
    components: &Components<'_, I, O, P, W>,
    transaction: &mut dyn ChunkTransaction,
    key: RetryKey,
    fault: FaultDescriptor,
) -> Result<FaultDescriptor, crate::FaultStateError>
where
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
{
    let Some(fault_runtime) = components.fault else {
        return Ok(fault);
    };
    let ordinal = fault_runtime
        .state()
        .reserved_ordinal_in_transaction(key, transaction)
        .await?
        .unwrap_or(RetryOrdinal::INITIAL);
    Ok(FaultDescriptor::new(
        fault.phase(),
        fault.summary(),
        ordinal,
        fault.committed_skips(),
        fault.is_transaction_open(),
        fault.delivery_mode(),
    ))
}

/// Marks one retry key resolved because its unit of work finished.
async fn resolve_key<I, O, P, W>(components: &Components<'_, I, O, P, W>, key: RetryKey)
where
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
{
    if let Some(fault_runtime) = components.fault {
        let _ = fault_runtime.state().resolve(key).await;
    }
}

fn retry_key<I, O, P, W>(
    components: &Components<'_, I, O, P, W>,
    checkpoint_digest: [u8; 32],
    phase: FaultPhase,
    ordinal: u64,
) -> RetryKey
where
    P: ItemProcessor<I, O>,
    W: ItemWriter<O>,
{
    RetryKey::derive(
        &components.definition_digest,
        components.step_name,
        phase,
        &checkpoint_digest,
        ordinal,
    )
}

fn checkpoint_digest(checkpoint: &crate::Checkpoint) -> [u8; 32] {
    checkpoint.generation_digest()
}

fn emit_committed_skips<I, O, E>(buffer: &ChunkBuffer<I, O>, sequence: ChunkCount, emit: &mut E)
where
    E: FnMut(ChunkRuntimeEvent),
{
    for skip in &buffer.skips {
        emit(ChunkRuntimeEvent::Fault(
            FaultRuntimeEvent::new(LifecycleEventKind::ItemSkipped, sequence, skip.phase)
                .with_summary(skip.fault.summary()),
        ));
        if skip.disposition == RollbackDisposition::CommitSafeSkip {
            emit(ChunkRuntimeEvent::Fault(
                FaultRuntimeEvent::new(
                    LifecycleEventKind::FaultNoRollbackCommitted,
                    sequence,
                    skip.phase,
                )
                .with_summary(skip.fault.summary()),
            ));
        }
    }
}

const fn item_listener_outcome(kind: ListenerFailureKind) -> ChunkExecutionOutcome {
    match kind {
        ListenerFailureKind::Error => ChunkExecutionOutcome::Failed(ChunkFailure::ItemListener),
        ListenerFailureKind::Panic => {
            ChunkExecutionOutcome::Failed(ChunkFailure::ItemListenerPanic)
        }
    }
}

async fn finish_failed_attempt(
    listeners: &[Arc<dyn ChunkListener>],
    policy_attempt: CompletionPolicyAttempt<'_>,
    context: ChunkListenerContext<'_>,
    attempt_outcome: ChunkAttemptOutcome,
    outcome: ChunkExecutionOutcome,
    state: &mut ExecutionState,
) -> ChunkExecutionReport {
    let failures = run_after_listeners(listeners, context, attempt_outcome).await;
    // Always observed, regardless of listener outcome: `attempt_outcome` may
    // be `Committed` (for example this attempt's transaction committed but
    // bookkeeping afterward overflowed a counter), and `end_chunk` must see
    // that commit exactly once to keep a policy's durable and in-memory
    // state from disagreeing. A no-op when this attempt's `begin_chunk`
    // never ran (for example its transaction never began).
    let completion_policy_panicked = policy_attempt.finish(attempt_outcome).is_err();
    if let Some(first) = failures.first().copied() {
        state.listener_failures.extend(failures);
        if outcome == ChunkExecutionOutcome::Unknown {
            return state.drain().report(outcome, None);
        }
        return state
            .drain()
            .report(listener_failure_outcome(first.kind()), Some(outcome));
    }
    if completion_policy_panicked {
        if outcome == ChunkExecutionOutcome::Unknown {
            return state.drain().report(outcome, None);
        }
        return state.drain().report(
            ChunkExecutionOutcome::Failed(ChunkFailure::CompletionPolicyPanic),
            Some(outcome),
        );
    }
    state.drain().report(outcome, None)
}

async fn run_before_listeners(
    listeners: &[Arc<dyn ChunkListener>],
    context: ChunkListenerContext<'_>,
) -> Option<ChunkListenerFailure> {
    for (index, listener) in listeners.iter().enumerate() {
        if let Err(kind) = invoke_before_listener(listener.as_ref(), context).await {
            return Some(ChunkListenerFailure::new(
                ChunkListenerPhase::BeforeChunk,
                index,
                kind,
            ));
        }
    }
    None
}

async fn run_after_listeners(
    listeners: &[Arc<dyn ChunkListener>],
    context: ChunkListenerContext<'_>,
    outcome: ChunkAttemptOutcome,
) -> Vec<ChunkListenerFailure> {
    let mut failures = Vec::new();
    for (index, listener) in listeners.iter().enumerate().rev() {
        if let Err(kind) = invoke_after_listener(listener.as_ref(), context, outcome).await {
            failures.push(ChunkListenerFailure::new(
                ChunkListenerPhase::AfterChunk,
                index,
                kind,
            ));
        }
    }
    failures
}

const fn listener_failure_outcome(kind: ChunkListenerFailureKind) -> ChunkExecutionOutcome {
    match kind {
        ChunkListenerFailureKind::Error => ChunkExecutionOutcome::Failed(ChunkFailure::Listener),
        ChunkListenerFailureKind::Panic => {
            ChunkExecutionOutcome::Failed(ChunkFailure::ListenerPanic)
        }
    }
}

async fn invoke_before_listener(
    listener: &dyn ChunkListener,
    context: ChunkListenerContext<'_>,
) -> Result<(), ChunkListenerFailureKind> {
    let future = catch_unwind(AssertUnwindSafe(|| listener.before_chunk(context)))
        .map_err(|_| ChunkListenerFailureKind::Panic)?;
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(_)) => Err(ChunkListenerFailureKind::Error),
        Err(_) => Err(ChunkListenerFailureKind::Panic),
    }
}

async fn invoke_after_listener(
    listener: &dyn ChunkListener,
    context: ChunkListenerContext<'_>,
    outcome: ChunkAttemptOutcome,
) -> Result<(), ChunkListenerFailureKind> {
    let future = catch_unwind(AssertUnwindSafe(|| listener.after_chunk(context, outcome)))
        .map_err(|_| ChunkListenerFailureKind::Panic)?;
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(_)) => Err(ChunkListenerFailureKind::Error),
        Err(_) => Err(ChunkListenerFailureKind::Panic),
    }
}

/// Guards construction of the reader's call future against a synchronous
/// panic, without allocating.
///
/// Each `invoke_*` helper below drives its component call inside one `async`
/// block wrapped by [`FutureExt::catch_unwind`], rather than constructing the
/// call future in a plain closure passed to [`catch_unwind`]. An `async`
/// block is not desugared through the `Fn` family of traits, so it does not
/// hit the borrow-checker limitation where a closure that captures a `&mut`
/// receiver by move and returns its borrowed, opaque call future is rejected
/// as escaping a `FnMut` body — even though the closure is only ever called
/// once (rust-lang/rust#89976 and similar). Because the component call sits
/// before the block's only `await` point, a synchronous panic during call
/// construction happens during the block's first poll, which
/// `FutureExt::catch_unwind` already guards; polling panics are guarded the
/// same way. Neither step allocates: the block compiles to a plain state
/// machine borrowing the receiver for the call's lifetime, not a boxed future.
async fn invoke_reader<'a, I, R>(
    reader: &'a mut R,
    context: ReadContext<'a>,
) -> Invoked<ReadOutcome<I>, ReaderError>
where
    R: ItemReader<I>,
{
    let future = async move { reader.read(context).await };
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(Ok(outcome)) => Invoked::Completed(outcome),
        Ok(Err(error)) => Invoked::Failed(error),
        Err(_) => Invoked::Panicked,
    }
}

async fn invoke_processor<I, O, P>(
    processor: &P,
    item: &I,
    context: ProcessContext<'_>,
) -> Invoked<ProcessOutcome<O>, ProcessorError>
where
    P: ItemProcessor<I, O>,
{
    let future = async move { processor.process(item, context).await };
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(Ok(outcome)) => Invoked::Completed(outcome),
        Ok(Err(error)) => Invoked::Failed(error),
        Err(_) => Invoked::Panicked,
    }
}

async fn invoke_writer<'a, O, W>(
    writer: &'a W,
    items: &'a [O],
    context: WriteContext<'a>,
) -> Invoked<WriteOutcome, WriterError>
where
    W: ItemWriter<O>,
{
    let future = async move { writer.write(items, context).await };
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(Ok(outcome)) => Invoked::Completed(outcome),
        Ok(Err(error)) => Invoked::Failed(error),
        Err(_) => Invoked::Panicked,
    }
}

async fn invoke_completion(
    completion: &dyn ChunkCompletion,
    context: ChunkCompletionContext<'_>,
) -> Result<ChunkCompletionOutcome, ChunkFailure> {
    let future = catch_unwind(AssertUnwindSafe(|| completion.after_commit(context)))
        .map_err(|_| ChunkFailure::CompletionPanic)?;
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(Ok(outcome)) => Ok(outcome),
        Ok(Err(_)) => Err(ChunkFailure::Completion),
        Err(_) => Err(ChunkFailure::CompletionPanic),
    }
}

/// Calls a completion policy's synchronous `begin_chunk` inside the same
/// panic-containment boundary every other user-supplied component call in
/// this module already uses. A public [`CompletionPolicy`] implementation
/// panicking must fail this attempt through the ordinary typed-failure path,
/// never unwind through the chunk runtime.
fn invoke_completion_policy_begin(policy: &dyn CompletionPolicy) -> Result<(), ()> {
    catch_unwind(AssertUnwindSafe(|| policy.begin_chunk())).map_err(|_| ())
}

/// Calls a completion policy's synchronous `is_complete` under the same
/// panic containment as [`invoke_completion_policy_begin`].
fn invoke_completion_policy_is_complete(
    policy: &dyn CompletionPolicy,
    items_read: ChunkCount,
) -> Result<bool, ()> {
    catch_unwind(AssertUnwindSafe(|| policy.is_complete(items_read))).map_err(|_| ())
}

/// Calls a completion policy's synchronous `end_chunk` under the same panic
/// containment as [`invoke_completion_policy_begin`]. Called for every
/// terminal chunk-attempt outcome (committed, rolled back, stopped, or
/// unknown) so an [`AdaptiveCompletionPolicy`] can promote or discard its
/// speculative candidate; a no-op default for every other policy.
fn invoke_completion_policy_end(
    policy: Option<&dyn CompletionPolicy>,
    outcome: ChunkAttemptOutcome,
) -> Result<(), ()> {
    let Some(policy) = policy else {
        return Ok(());
    };
    catch_unwind(AssertUnwindSafe(|| policy.end_chunk(outcome))).map_err(|_| ())
}

/// Structurally enforces the [`CompletionPolicy`] begin/end lifecycle
/// contract documented on [`CompletionPolicy::begin_chunk`]:
/// [`Self::begin`] performs an attempt's one `begin_chunk` call, and
/// [`Self::finish`] performs its one matching `end_chunk` call -- so no call
/// site in this module can invoke `end_chunk` without a preceding
/// `begin_chunk` for the same attempt, and none can invoke `begin_chunk`
/// without the runtime later owing a matching `end_chunk`.
///
/// Dropping an attempt that began successfully but was never explicitly
/// [`finish`](Self::finish)ed (including cancellation during async cleanup)
/// still invokes `end_chunk` with its last recorded disposition, or
/// [`ChunkAttemptOutcome::Unknown`] if no disposition was established.
struct CompletionPolicyAttempt<'a> {
    policy: Option<&'a dyn CompletionPolicy>,
    began: bool,
    finished: bool,
    disposition: Option<ChunkAttemptOutcome>,
}

impl<'a> CompletionPolicyAttempt<'a> {
    /// Calls `begin_chunk` exactly once, if a policy is installed.
    ///
    /// [`Self::begin_panicked`] distinguishes a panic there from simply
    /// having no policy installed; either way, [`Self::finish`] becomes a
    /// deliberate no-op for this attempt.
    fn begin(policy: Option<&'a dyn CompletionPolicy>) -> Self {
        let began = match policy {
            Some(policy) => invoke_completion_policy_begin(policy).is_ok(),
            None => false,
        };
        Self {
            policy,
            began,
            finished: false,
            disposition: None,
        }
    }

    /// Represents an attempt whose transaction never began, so this
    /// attempt's `begin_chunk` was never called at all -- never even
    /// attempted. [`Self::finish`] on this value is always a no-op: no
    /// `begin_chunk` ran, so no `end_chunk` is owed.
    const fn not_begun(policy: Option<&'a dyn CompletionPolicy>) -> Self {
        Self {
            policy,
            began: false,
            finished: false,
            disposition: None,
        }
    }

    /// Reports whether a policy is installed and its `begin_chunk` panicked
    /// this attempt -- distinct from simply having no policy installed at
    /// all, which also leaves nothing owed but is not a failure.
    const fn begin_panicked(&self) -> bool {
        self.policy.is_some() && !self.began
    }

    /// Records an established disposition before any further suspension.
    fn record(&mut self, outcome: ChunkAttemptOutcome) {
        self.disposition = Some(outcome);
    }

    /// Calls `end_chunk` with `outcome`, exactly once, only when this
    /// attempt's `begin_chunk` actually ran without panicking. A `begin`
    /// that never ran (or panicked) owes no matching `end`, so this is a
    /// deliberate no-op in that case (never an error): a panicked `begin` is
    /// instead surfaced by the caller checking [`Self::begin_panicked`]
    /// immediately after construction.
    fn finish(mut self, outcome: ChunkAttemptOutcome) -> Result<(), ()> {
        self.finished = true;
        if !self.began {
            return Ok(());
        }
        invoke_completion_policy_end(self.policy, outcome)
    }
}

impl Drop for CompletionPolicyAttempt<'_> {
    fn drop(&mut self) {
        if self.finished || !self.began {
            return;
        }
        let _ = invoke_completion_policy_end(
            self.policy,
            self.disposition.unwrap_or(ChunkAttemptOutcome::Unknown),
        );
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::num::NonZeroU64;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::{
        BackoffPolicy, BackoffSleeper, BusinessStatement, BusinessTransaction,
        BusinessTransactionError, BusinessWriteResult, Checkpoint, ChunkCompletionError,
        ChunkDeliveryMode, ClassifierRevision, ExecutionAttempt, ExecutionContext, FaultAction,
        FaultClassifier, FaultPolicy, FaultRule, InMemoryFaultState, JobExecutionId, JobInstanceId,
        RetryLimit, RetryStateLimit, SkipLimit, StateLimits, StepExecutionId, StopSource,
    };

    thread_local! {
        static PEAK_PENDING_SKIPS_LEN: Cell<usize> = const { Cell::new(0) };
        static PEAK_PENDING_SKIPS_CAP: Cell<usize> = const { Cell::new(0) };
    }

    pub(super) fn record_pending_skip_peak(len: usize, cap: usize) {
        PEAK_PENDING_SKIPS_LEN.with(|peak| peak.set(peak.get().max(len)));
        PEAK_PENDING_SKIPS_CAP.with(|peak| peak.set(peak.get().max(cap)));
    }

    fn reset_pending_skip_peaks() {
        PEAK_PENDING_SKIPS_LEN.with(|peak| peak.set(0));
        PEAK_PENDING_SKIPS_CAP.with(|peak| peak.set(0));
    }

    fn pending_skip_peaks() -> (usize, usize) {
        (
            PEAK_PENDING_SKIPS_LEN.with(Cell::get),
            PEAK_PENDING_SKIPS_CAP.with(Cell::get),
        )
    }

    #[allow(clippy::unwrap_used, reason = "test fixtures are static valid values")]
    fn sample_descriptor(phase: FaultPhase, id: u64) -> FaultDescriptor {
        FaultDescriptor::new(
            phase,
            FailureSummary::new(FailureCategory::UserComponent, FailureId::new(id).unwrap()),
            RetryOrdinal::INITIAL,
            SkipCounts::ZERO,
            true,
            ChunkDeliveryMode::AtomicSameResource,
        )
    }

    #[test]
    fn chunk_buffer_running_totals_and_read_progress_are_checked() {
        let mut buffer: ChunkBuffer<i32, i32> = ChunkBuffer::new(0, [0; 32]);
        assert_eq!(buffer.read_progress(), 0);
        assert_eq!(buffer.accepted_fault_progress(), ChunkFaultProgress::NONE);

        assert_eq!(
            buffer.record_pending_skip(PendingSkip {
                phase: FaultPhase::Read,
                fault: sample_descriptor(FaultPhase::Read, 1),
                disposition: RollbackDisposition::CommitSafeSkip,
                slot: None,
                output: None,
            }),
            Ok(())
        );
        assert_eq!(buffer.read_progress(), 1);
        assert_eq!(buffer.pending_skips, SkipCounts::new(1, 0, 0));
        assert_eq!(buffer.pending_no_rollbacks, 1);
        assert_eq!(
            projected_skips(SkipCounts::new(2, 1, 0), buffer.pending_skips),
            Some(SkipCounts::new(3, 1, 0))
        );

        // Process skips do not count toward read_progress (their slot already does).
        buffer.slots.push(ItemSlot {
            item: 10,
            ordinal: 1,
            skipped: false,
        });
        assert_eq!(
            buffer.record_pending_skip(PendingSkip {
                phase: FaultPhase::Process,
                fault: sample_descriptor(FaultPhase::Process, 2),
                disposition: RollbackDisposition::Rollback,
                slot: Some(0),
                output: None,
            }),
            Ok(())
        );
        assert_eq!(buffer.read_progress(), 2);
        assert_eq!(
            buffer.accepted_fault_progress(),
            ChunkFaultProgress::new(SkipCounts::new(1, 1, 0), 1)
        );

        // Checked overflow rejects without mutating `skips` or running totals.
        buffer.pending_skips = SkipCounts::new(u64::MAX, 0, 0);
        let len_before = buffer.skips.len();
        assert_eq!(
            buffer.record_pending_skip(PendingSkip {
                phase: FaultPhase::Read,
                fault: sample_descriptor(FaultPhase::Read, 3),
                disposition: RollbackDisposition::CommitSafeSkip,
                slot: None,
                output: None,
            }),
            Err(ChunkFailure::Count)
        );
        assert_eq!(buffer.skips.len(), len_before);
        assert_eq!(buffer.pending_no_rollbacks, 1);
        assert_eq!(
            projected_skips(SkipCounts::new(1, 0, 0), buffer.pending_skips),
            None
        );

        buffer.pending_skips = SkipCounts::ZERO;
        buffer.pending_no_rollbacks = u64::MAX;
        assert_eq!(
            buffer.record_pending_skip(PendingSkip {
                phase: FaultPhase::Read,
                fault: sample_descriptor(FaultPhase::Read, 4),
                disposition: RollbackDisposition::CommitSafeSkip,
                slot: None,
                output: None,
            }),
            Err(ChunkFailure::Count)
        );
        assert_eq!(buffer.skips.len(), len_before);
        assert_eq!(buffer.pending_skips, SkipCounts::ZERO);
    }

    struct ConsecutiveReadSkipReader {
        skips_remaining: usize,
        items: Vec<i32>,
        next: usize,
    }

    impl ItemReader<i32> for ConsecutiveReadSkipReader {
        fn read(
            &mut self,
            _ctx: ReadContext<'_>,
        ) -> impl std::future::Future<Output = Result<ReadOutcome<i32>, ReaderError>> + Send
        {
            let outcome = if self.skips_remaining > 0 {
                self.skips_remaining -= 1;
                Err(ReaderError::with_category(FailureCategory::UserComponent)
                    .with_checkpoint_advanced(true))
            } else if self.next < self.items.len() {
                let value = self.items[self.next];
                self.next += 1;
                Ok(ReadOutcome::Item(value))
            } else {
                Ok(ReadOutcome::EndOfInput)
            };
            std::future::ready(outcome)
        }
    }

    struct IdentityProcessor;

    impl ItemProcessor<i32, i32> for IdentityProcessor {
        fn process(
            &self,
            item: &i32,
            _ctx: ProcessContext<'_>,
        ) -> impl std::future::Future<Output = Result<ProcessOutcome<i32>, ProcessorError>> + Send
        {
            std::future::ready(Ok(ProcessOutcome::Item(*item)))
        }
    }

    struct VecWriter(Arc<Mutex<Vec<Vec<i32>>>>);

    impl ItemWriter<i32> for VecWriter {
        fn write(
            &self,
            items: &[i32],
            _ctx: WriteContext<'_>,
        ) -> impl std::future::Future<Output = Result<WriteOutcome, WriterError>> + Send {
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(items.to_vec());
            std::future::ready(Ok(WriteOutcome::Written))
        }
    }

    struct NoopBiz;

    impl BusinessTransaction for NoopBiz {
        fn execute<'a>(
            &'a mut self,
            _statement: BusinessStatement<'a>,
        ) -> BoxFuture<'a, Result<BusinessWriteResult, BusinessTransactionError>> {
            Box::pin(async { Ok(BusinessWriteResult::new(1)) })
        }
    }

    struct CountingTx {
        enlisted: bool,
        biz: NoopBiz,
        commits: Arc<AtomicUsize>,
    }

    impl ChunkTransaction for CountingTx {
        fn business_transaction(&mut self) -> Option<&mut dyn BusinessTransaction> {
            self.enlisted
                .then_some(&mut self.biz as &mut dyn BusinessTransaction)
        }

        #[allow(clippy::unwrap_used, reason = "test fixtures are static valid json")]
        fn commit(
            &mut self,
            _counts: ChunkCounts,
            _fault: ChunkFaultProgress,
        ) -> BoxFuture<'_, Result<ChunkCommitReceipt, ChunkTransactionError>> {
            let n = self.commits.fetch_add(1, Ordering::SeqCst) + 1;
            let checkpoint = Checkpoint::from_json(
                format!(
                    r#"{{"format":"oxide-batch.checkpoint","format_version":1,"schema":"test.pos","schema_version":1,"payload":{{"n":{n}}}}}"#
                )
                .as_bytes(),
                StateLimits::default(),
            )
            .unwrap();
            let context = ExecutionContext::from_json(
                br#"{"format":"oxide-batch.execution-context","format_version":1,"schema":"test.ctx","schema_version":1,"payload":{}}"#,
                StateLimits::default(),
            )
            .unwrap();
            Box::pin(async move { Ok(ChunkCommitReceipt::new(checkpoint, context)) })
        }

        fn rollback(&mut self) -> BoxFuture<'_, Result<(), ChunkTransactionError>> {
            Box::pin(async { Ok(()) })
        }
    }

    struct CountingTxManager {
        enlisted: bool,
        commits: Arc<AtomicUsize>,
    }

    impl ChunkTransactionManager for CountingTxManager {
        fn begin(
            &self,
        ) -> BoxFuture<'_, Result<Box<dyn ChunkTransaction + '_>, ChunkTransactionError>> {
            let tx = CountingTx {
                enlisted: self.enlisted,
                biz: NoopBiz,
                commits: Arc::clone(&self.commits),
            };
            Box::pin(async move { Ok(Box::new(tx) as Box<dyn ChunkTransaction>) })
        }
    }

    struct AckCompletion;

    impl ChunkCompletion for AckCompletion {
        fn after_commit<'a>(
            &'a self,
            _ctx: ChunkCompletionContext<'a>,
        ) -> BoxFuture<'a, Result<ChunkCompletionOutcome, ChunkCompletionError>> {
            Box::pin(async { Ok(ChunkCompletionOutcome::Acknowledged) })
        }
    }

    struct InstantSleeper;

    impl BackoffSleeper for InstantSleeper {
        fn sleep<'a>(
            &'a self,
            _duration: Duration,
            _stop: &'a StopToken,
        ) -> BoxFuture<'a, BackoffOutcome> {
            Box::pin(async { BackoffOutcome::Elapsed })
        }
    }

    #[test]
    #[allow(clippy::unwrap_used, reason = "test constructs static valid fixtures")]
    fn peak_retained_pending_skips_stays_bounded_by_chunk_size_across_s_and_2s() {
        for disposition in [
            RollbackDisposition::CommitSafeSkip,
            RollbackDisposition::Rollback,
        ] {
            for chunk_size_val in [1_u32, 4_u32] {
                let mut observed_peaks = Vec::new();
                for skips in [256_usize, 512_usize] {
                    reset_pending_skip_peaks();
                    let batches = Arc::new(Mutex::new(Vec::new()));
                    let commits = Arc::new(AtomicUsize::new(0));
                    let delivery = if disposition == RollbackDisposition::CommitSafeSkip {
                        ChunkDeliveryMode::AtomicSameResource
                    } else {
                        ChunkDeliveryMode::AtLeastOnce
                    };
                    let classifier = FaultClassifier::new(
                        ClassifierRevision::new("bound_757_v1").unwrap(),
                        [FaultRule::new(
                            FaultPhase::Read,
                            FailureCategory::UserComponent,
                            FaultAction::skip(disposition),
                        )
                        .unwrap()],
                    )
                    .unwrap();
                    let policy = FaultPolicy::new(
                        classifier,
                        RetryLimit::NONE,
                        RetryStateLimit::new(16).unwrap(),
                        SkipLimit::new((skips * 2) as u64),
                        BackoffPolicy::none(),
                    )
                    .unwrap();
                    let runtime = FaultRuntime::new(
                        policy,
                        Arc::new(InstantSleeper),
                        Arc::new(InMemoryFaultState::new(RetryStateLimit::new(16).unwrap())),
                        delivery,
                    )
                    .unwrap();
                    let mut step = ChunkStep::new(
                        StepName::new("bounded_read_skips").unwrap(),
                        ChunkSize::new(chunk_size_val).unwrap(),
                        ConsecutiveReadSkipReader {
                            skips_remaining: skips,
                            items: vec![42],
                            next: 0,
                        },
                        IdentityProcessor,
                        VecWriter(Arc::clone(&batches)),
                        Arc::new(CountingTxManager {
                            enlisted: disposition == RollbackDisposition::CommitSafeSkip,
                            commits: Arc::clone(&commits),
                        }),
                        Arc::new(AckCompletion),
                    )
                    .with_fault_runtime(runtime);
                    let correlation = ExecutionCorrelation::new(
                        JobName::new("job_757").unwrap(),
                        JobInstanceId::new(1).unwrap(),
                        JobExecutionId::new(1).unwrap(),
                        ExecutionAttempt::new(NonZeroU64::MIN),
                        StepName::new("bounded_read_skips").unwrap(),
                        StepExecutionId::new(1).unwrap(),
                        ExecutionAttempt::new(NonZeroU64::MIN),
                    );
                    let (_source, stop_token) = StopSource::new();
                    let report =
                        futures_executor::block_on(step.execute(&correlation, &stop_token));
                    let (peak_len, peak_cap) = pending_skip_peaks();

                    assert_eq!(report.outcome(), ChunkExecutionOutcome::Completed);
                    assert_eq!(report.skip_counts().read(), skips as u64);
                    assert_eq!(*batches.lock().unwrap(), vec![vec![42]]);
                    assert_eq!(
                        peak_len, chunk_size_val as usize,
                        "disp={disposition:?} chunk_size={chunk_size_val} S={skips}"
                    );
                    assert!(
                        peak_cap <= (chunk_size_val as usize).next_power_of_two().max(4),
                        "capacity must stay O(ChunkSize), got {peak_cap} for chunk_size={chunk_size_val}"
                    );
                    observed_peaks.push((peak_len, peak_cap));
                }
                assert_eq!(
                    observed_peaks[0], observed_peaks[1],
                    "peak retained entries and capacity must be invariant from S to 2S"
                );
            }
        }
    }

    #[test]
    #[allow(clippy::unwrap_used, reason = "test constructs static valid fixtures")]
    fn mixed_read_process_and_write_skips_stay_bounded_by_chunk_size() {
        struct MixedProcessor;
        impl ItemProcessor<i32, i32> for MixedProcessor {
            fn process(
                &self,
                item: &i32,
                _ctx: ProcessContext<'_>,
            ) -> impl std::future::Future<Output = Result<ProcessOutcome<i32>, ProcessorError>> + Send
            {
                let res = if *item == 2 {
                    Err(ProcessorError::with_category(
                        FailureCategory::UserComponent,
                    ))
                } else {
                    Ok(ProcessOutcome::Item(*item))
                };
                std::future::ready(res)
            }
        }

        struct MixedWriter(Arc<Mutex<Vec<Vec<i32>>>>);
        impl ItemWriter<i32> for MixedWriter {
            fn write(
                &self,
                items: &[i32],
                _ctx: WriteContext<'_>,
            ) -> impl std::future::Future<Output = Result<WriteOutcome, WriterError>> + Send
            {
                if let Some(pos) = items.iter().position(|v| *v == 3) {
                    return std::future::ready(Err(WriterError::with_category(
                        FailureCategory::UserComponent,
                    )
                    .with_rolled_back_output(pos)));
                }
                self.0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(items.to_vec());
                std::future::ready(Ok(WriteOutcome::Written))
            }
        }

        // ChunkSize = 4 with 1 read skip + 3 items (item 2 process-skipped, item 3
        // write-skipped, item 1 written): total skips = 3 <= ChunkSize(4).
        // Even if every buffered slot is skipped, `read_skips + process_skips +
        // write_skips <= read_skips + slots.len() <= ChunkSize`.
        reset_pending_skip_peaks();
        let batches = Arc::new(Mutex::new(Vec::new()));
        let commits = Arc::new(AtomicUsize::new(0));
        let classifier = FaultClassifier::new(
            ClassifierRevision::new("mixed_757_v1").unwrap(),
            [
                FaultRule::new(
                    FaultPhase::Read,
                    FailureCategory::UserComponent,
                    FaultAction::skip(RollbackDisposition::Rollback),
                )
                .unwrap(),
                FaultRule::new(
                    FaultPhase::Process,
                    FailureCategory::UserComponent,
                    FaultAction::skip(RollbackDisposition::Rollback),
                )
                .unwrap(),
                FaultRule::new(
                    FaultPhase::Write,
                    FailureCategory::UserComponent,
                    FaultAction::skip(RollbackDisposition::Rollback),
                )
                .unwrap(),
            ],
        )
        .unwrap();
        let policy = FaultPolicy::new(
            classifier,
            RetryLimit::NONE,
            RetryStateLimit::new(16).unwrap(),
            SkipLimit::new(10),
            BackoffPolicy::none(),
        )
        .unwrap();
        let runtime = FaultRuntime::new(
            policy,
            Arc::new(InstantSleeper),
            Arc::new(InMemoryFaultState::new(RetryStateLimit::new(16).unwrap())),
            ChunkDeliveryMode::AtLeastOnce,
        )
        .unwrap();
        let mut step = ChunkStep::new(
            StepName::new("mixed_skip_bound").unwrap(),
            ChunkSize::new(4).unwrap(),
            ConsecutiveReadSkipReader {
                skips_remaining: 1,
                items: vec![1, 2, 3],
                next: 0,
            },
            MixedProcessor,
            MixedWriter(Arc::clone(&batches)),
            Arc::new(CountingTxManager {
                enlisted: false,
                commits,
            }),
            Arc::new(AckCompletion),
        )
        .with_fault_runtime(runtime);
        let correlation = ExecutionCorrelation::new(
            JobName::new("job_mixed_757").unwrap(),
            JobInstanceId::new(1).unwrap(),
            JobExecutionId::new(1).unwrap(),
            ExecutionAttempt::new(NonZeroU64::MIN),
            StepName::new("mixed_skip_bound").unwrap(),
            StepExecutionId::new(1).unwrap(),
            ExecutionAttempt::new(NonZeroU64::MIN),
        );
        let (_source, stop_token) = StopSource::new();
        let report = futures_executor::block_on(step.execute(&correlation, &stop_token));
        let (peak_len, _peak_cap) = pending_skip_peaks();

        assert_eq!(report.outcome(), ChunkExecutionOutcome::Completed);
        assert_eq!(report.committed_chunks().get(), 1);
        assert_eq!(report.skip_counts(), SkipCounts::new(1, 1, 1));
        assert_eq!(*batches.lock().unwrap(), vec![vec![1]]);
        assert_eq!(peak_len, 3);
        assert!(peak_len <= 4);
    }
}
