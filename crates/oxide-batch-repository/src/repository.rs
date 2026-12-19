//! Repository, clock, identifier, and unit-of-work contracts.

use std::collections::BTreeSet;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::num::NonZeroU64;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

use oxide_batch_core::{
    BatchStatus, DefinitionIdentity, DefinitionRevision, DefinitionUpgrade,
    DefinitionUpgradeExecution, DomainError, ExecutionContext, ExecutionMetadata,
    ExecutionTimestamps, ExecutionVersion, ExitStatus, FailureCategory, FailureId, FailureSummary,
    GateBContractVersion, GateBDefinitionContract, GateBEffectJournal, GateBInboundProtection,
    GateBMinimumValidityMs, GateBOutboundObligation, IdentifierKind, JobExecution, JobExecutionId,
    JobInstance, JobInstanceId, JobInstanceKey, JobName, JobParameters, LifecycleError,
    LifecycleTransition, NodeId, RecoveryDecisionId, RepeatId, ScopeKind, ScopedComponentId,
    StartLimit, StepExecution, StepExecutionId, StepName, StepPartitionId,
};

use crate::{
    ActorRef, DefinitionRegistration, FlowDecision, FlowDecisionId, FlowDecisionRequest,
    FlowStepState, FlowTransitionKind, ForkLineage, NestedJobLink, NestedJobLinkRequest,
    OperationId, OperatorAction, OperatorRecord, OperatorRecordDraft, OwnerToken,
    PartitionAggregate, PartitionAggregationError, PartitionPlanEntry, PurgeCounts, PurgePlan,
    PurgePlanRequest, PurgeSurvey, ReasonCode, RepeatCommitRequest, RepeatExecution, RepeatLineage,
    RetentionAction, RetentionHold, RetentionRecord, RetentionRecordDraft,
    ScopeResolutionProvenance, StepPartition,
};

const MAX_RECOVERY_REASON_BYTES: usize = 64;
const MAX_OPERATOR_REFERENCE_BYTES: usize = 128;
/// Maximum committed step states one fork-source snapshot may return.
#[doc(hidden)]
pub const MAX_FORK_SOURCE_STEPS: usize = 1024;

/// An owned, dynamically dispatched future used by public asynchronous ports.
///
/// The alias is runtime-neutral: callers may poll it with Tokio or another
/// compatible executor, and repository implementations need not expose their
/// executor or database-driver types.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Supplies instants to repository and runtime operations.
///
/// Implementations must be thread-safe. Test clocks should return controlled
/// instants rather than consulting wall-clock time.
pub trait Clock: Send + Sync {
    /// Returns the current instant.
    fn now(&self) -> SystemTime;
}

/// An explicitly injected wall-clock implementation.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }
}

/// Supplies facade-owned opaque identifiers.
///
/// One generator may use a shared sequence for all identifier kinds or
/// independent sequences. Implementations must never return zero.
pub trait IdGenerator: Send + Sync {
    /// Returns the next job-instance identifier.
    ///
    /// # Errors
    ///
    /// Returns [`IdGenerationError`] when the source is exhausted or produces
    /// an invalid value.
    fn next_job_instance_id(&self) -> Result<JobInstanceId, IdGenerationError>;

    /// Returns the next job-execution identifier.
    ///
    /// # Errors
    ///
    /// Returns [`IdGenerationError`] when the source is exhausted or produces
    /// an invalid value.
    fn next_job_execution_id(&self) -> Result<JobExecutionId, IdGenerationError>;

    /// Returns the next step-execution identifier.
    ///
    /// # Errors
    ///
    /// Returns [`IdGenerationError`] when the source is exhausted or produces
    /// an invalid value.
    fn next_step_execution_id(&self) -> Result<StepExecutionId, IdGenerationError>;

    /// Returns the next opaque failure-correlation identifier.
    ///
    /// # Errors
    ///
    /// Returns [`IdGenerationError`] when the source is exhausted or produces
    /// an invalid value.
    fn next_failure_id(&self) -> Result<FailureId, IdGenerationError>;
}

/// A thread-safe nonzero identifier sequence suitable for local execution.
///
/// The sequence is deterministic for a given call order. A single sequence is
/// shared by all identifier kinds so generated values cannot collide when
/// records are inspected together.
#[derive(Debug)]
pub struct SequentialIdGenerator {
    next: AtomicU64,
}

impl SequentialIdGenerator {
    /// Constructs a sequence whose first returned value is `first`.
    #[must_use]
    pub const fn new(first: NonZeroU64) -> Self {
        Self {
            next: AtomicU64::new(first.get()),
        }
    }

    fn next_raw(&self, kind: IdentifierKind) -> Result<u64, IdGenerationError> {
        self.next
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                if current == 0 {
                    None
                } else {
                    Some(current.checked_add(1).unwrap_or(0))
                }
            })
            .map_err(|_| IdGenerationError::Exhausted { kind })
    }
}

impl IdGenerator for SequentialIdGenerator {
    fn next_job_instance_id(&self) -> Result<JobInstanceId, IdGenerationError> {
        JobInstanceId::new(self.next_raw(IdentifierKind::JobInstance)?)
            .map_err(IdGenerationError::Invalid)
    }

    fn next_job_execution_id(&self) -> Result<JobExecutionId, IdGenerationError> {
        JobExecutionId::new(self.next_raw(IdentifierKind::JobExecution)?)
            .map_err(IdGenerationError::Invalid)
    }

    fn next_step_execution_id(&self) -> Result<StepExecutionId, IdGenerationError> {
        StepExecutionId::new(self.next_raw(IdentifierKind::StepExecution)?)
            .map_err(IdGenerationError::Invalid)
    }

    fn next_failure_id(&self) -> Result<FailureId, IdGenerationError> {
        FailureId::new(self.next_raw(IdentifierKind::Failure)?).map_err(IdGenerationError::Invalid)
    }
}

/// Failure from an injected identifier source.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum IdGenerationError {
    /// The source cannot issue another identifier of this kind.
    Exhausted {
        /// The identifier category that was requested.
        kind: IdentifierKind,
    },
    /// The source produced a value that violated a domain invariant.
    Invalid(DomainError),
}

impl fmt::Display for IdGenerationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Exhausted { kind } => write!(formatter, "{kind} identifier source is exhausted"),
            Self::Invalid(error) => write!(formatter, "generated identifier was invalid: {error}"),
        }
    }
}

impl Error for IdGenerationError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Invalid(error) => Some(error),
            Self::Exhausted { .. } => None,
        }
    }
}

/// The result of selecting the canonical instance for an identifying key.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum JobInstanceSelection {
    /// This unit of work created the logical instance.
    Created(JobInstance),
    /// The logical instance already existed.
    Existing(JobInstance),
}

impl JobInstanceSelection {
    /// Borrows the selected instance regardless of whether it was created.
    #[must_use]
    pub const fn instance(&self) -> &JobInstance {
        match self {
            Self::Created(instance) | Self::Existing(instance) => instance,
        }
    }

    /// Returns whether the instance was created by this operation.
    #[must_use]
    pub const fn was_created(&self) -> bool {
        matches!(self, Self::Created(_))
    }
}

/// Explicit operator disposition for an orphaned or ambiguous execution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RecoveryDisposition {
    /// Make the observed attempt restart-eligible.
    MarkFailed,
    /// Make the logical instance permanently non-restartable.
    Abandon,
}

impl RecoveryDisposition {
    /// Returns the durable status produced by this disposition.
    #[must_use]
    pub const fn resulting_status(self) -> BatchStatus {
        match self {
            Self::MarkFailed => BatchStatus::Failed,
            Self::Abandon => BatchStatus::Abandoned,
        }
    }
}

/// Bounded, value-redacted request for one audited recovery decision.
#[derive(Clone, Eq, PartialEq)]
pub struct RecoveryRequest {
    expected_version: ExecutionVersion,
    disposition: RecoveryDisposition,
    reason_code: String,
    operator_reference: String,
    evidence_digest: [u8; 32],
    failure: Option<FailureSummary>,
}

impl RecoveryRequest {
    /// Validates a request that makes an observed execution restart-eligible.
    ///
    /// Authentication and authorization remain deployment responsibilities;
    /// `operator_reference` is an opaque audit correlation, not a credential.
    ///
    /// # Errors
    ///
    /// Rejects empty, oversized, whitespace-padded, or control-containing
    /// reason and operator values.
    pub fn mark_failed(
        expected_version: ExecutionVersion,
        reason_code: impl Into<String>,
        operator_reference: impl Into<String>,
        evidence_digest: [u8; 32],
        failure_category: FailureCategory,
        failure_id: FailureId,
    ) -> Result<Self, RecoveryRequestError> {
        Self::new(
            expected_version,
            RecoveryDisposition::MarkFailed,
            reason_code,
            operator_reference,
            evidence_digest,
            Some(FailureSummary::new(failure_category, failure_id)),
        )
    }

    /// Validates a request that permanently abandons the logical instance.
    ///
    /// # Errors
    ///
    /// Rejects empty, oversized, whitespace-padded, or control-containing
    /// reason and operator values.
    pub fn abandon(
        expected_version: ExecutionVersion,
        reason_code: impl Into<String>,
        operator_reference: impl Into<String>,
        evidence_digest: [u8; 32],
    ) -> Result<Self, RecoveryRequestError> {
        Self::new(
            expected_version,
            RecoveryDisposition::Abandon,
            reason_code,
            operator_reference,
            evidence_digest,
            None,
        )
    }

    fn new(
        expected_version: ExecutionVersion,
        disposition: RecoveryDisposition,
        reason_code: impl Into<String>,
        operator_reference: impl Into<String>,
        evidence_digest: [u8; 32],
        failure: Option<FailureSummary>,
    ) -> Result<Self, RecoveryRequestError> {
        let reason_code = reason_code.into();
        validate_recovery_text(
            &reason_code,
            RecoveryField::ReasonCode,
            MAX_RECOVERY_REASON_BYTES,
        )?;
        let operator_reference = operator_reference.into();
        validate_recovery_text(
            &operator_reference,
            RecoveryField::OperatorReference,
            MAX_OPERATOR_REFERENCE_BYTES,
        )?;
        Ok(Self {
            expected_version,
            disposition,
            reason_code,
            operator_reference,
            evidence_digest,
            failure,
        })
    }

    /// Returns the observed optimistic version.
    #[must_use]
    pub const fn expected_version(&self) -> ExecutionVersion {
        self.expected_version
    }

    /// Returns the requested disposition.
    #[must_use]
    pub const fn disposition(&self) -> RecoveryDisposition {
        self.disposition
    }

    /// Borrows the bounded reason code.
    #[must_use]
    pub fn reason_code(&self) -> &str {
        &self.reason_code
    }

    /// Borrows the opaque operator correlation.
    #[must_use]
    pub fn operator_reference(&self) -> &str {
        &self.operator_reference
    }

    /// Returns the digest of externally retained inspection evidence.
    #[must_use]
    pub const fn evidence_digest(&self) -> &[u8; 32] {
        &self.evidence_digest
    }

    /// Returns the typed failure applied by a `FAILED` disposition.
    #[must_use]
    pub const fn failure(&self) -> Option<FailureSummary> {
        self.failure
    }
}

impl fmt::Debug for RecoveryRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RecoveryRequest")
            .field("expected_version", &self.expected_version)
            .field("disposition", &self.disposition)
            .field("reason_code", &self.reason_code)
            .field("operator_reference", &self.operator_reference)
            .field("evidence_digest", &"<redacted>")
            .field("failure", &self.failure)
            .finish()
    }
}

/// One append-only recovery audit record.
#[derive(Clone, Eq, PartialEq)]
pub struct RecoveryDecision {
    id: RecoveryDecisionId,
    job_execution_id: JobExecutionId,
    execution_version: ExecutionVersion,
    prior_status: BatchStatus,
    resulting_status: BatchStatus,
    reason_code: String,
    operator_reference: String,
    evidence_digest: [u8; 32],
    decided_at: SystemTime,
}

impl RecoveryDecision {
    /// Reconstructs one durable recovery decision read by an adapter.
    #[allow(clippy::too_many_arguments)]
    #[doc(hidden)]
    #[must_use]
    pub fn new(
        id: RecoveryDecisionId,
        job_execution_id: JobExecutionId,
        execution_version: ExecutionVersion,
        prior_status: BatchStatus,
        resulting_status: BatchStatus,
        reason_code: String,
        operator_reference: String,
        evidence_digest: [u8; 32],
        decided_at: SystemTime,
    ) -> Self {
        Self {
            id,
            job_execution_id,
            execution_version,
            prior_status,
            resulting_status,
            reason_code,
            operator_reference,
            evidence_digest,
            decided_at,
        }
    }

    /// Returns the opaque append-only decision identifier.
    #[must_use]
    pub const fn id(&self) -> RecoveryDecisionId {
        self.id
    }

    /// Returns the execution whose observed version was resolved.
    #[must_use]
    pub const fn job_execution_id(&self) -> JobExecutionId {
        self.job_execution_id
    }

    /// Returns the observed version before the decision.
    #[must_use]
    pub const fn execution_version(&self) -> ExecutionVersion {
        self.execution_version
    }

    /// Returns the status observed under lock.
    #[must_use]
    pub const fn prior_status(&self) -> BatchStatus {
        self.prior_status
    }

    /// Returns the durable status produced by the decision.
    #[must_use]
    pub const fn resulting_status(&self) -> BatchStatus {
        self.resulting_status
    }

    /// Borrows the bounded reason code.
    #[must_use]
    pub fn reason_code(&self) -> &str {
        &self.reason_code
    }

    /// Borrows the opaque operator correlation.
    #[must_use]
    pub fn operator_reference(&self) -> &str {
        &self.operator_reference
    }

    /// Returns the digest of externally retained evidence.
    #[must_use]
    pub const fn evidence_digest(&self) -> &[u8; 32] {
        &self.evidence_digest
    }

    /// Returns the injected facade-clock decision time.
    #[must_use]
    pub const fn decided_at(&self) -> SystemTime {
        self.decided_at
    }
}

impl fmt::Debug for RecoveryDecision {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RecoveryDecision")
            .field("id", &self.id)
            .field("job_execution_id", &self.job_execution_id)
            .field("execution_version", &self.execution_version)
            .field("prior_status", &self.prior_status)
            .field("resulting_status", &self.resulting_status)
            .field("reason_code", &self.reason_code)
            .field("operator_reference", &self.operator_reference)
            .field("evidence_digest", &"<redacted>")
            .field("decided_at", &self.decided_at)
            .finish()
    }
}

/// Result of atomically appending an audit decision and changing execution state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryResult {
    execution: JobExecution,
    decision: RecoveryDecision,
}

impl RecoveryResult {
    /// Pairs one recovered execution with the decision that produced it.
    #[doc(hidden)]
    #[must_use]
    pub const fn new(execution: JobExecution, decision: RecoveryDecision) -> Self {
        Self {
            execution,
            decision,
        }
    }

    /// Borrows the recovered execution snapshot.
    #[must_use]
    pub const fn execution(&self) -> &JobExecution {
        &self.execution
    }

    /// Borrows the append-only audit decision.
    #[must_use]
    pub const fn decision(&self) -> &RecoveryDecision {
        &self.decision
    }
}

/// Recovery request field category.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RecoveryField {
    /// Stable machine-readable reason code.
    ReasonCode,
    /// Opaque authenticated-operator correlation.
    OperatorReference,
}

/// Invalid bounded recovery request.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RecoveryRequestError {
    /// A field was empty.
    Empty {
        /// Invalid field.
        field: RecoveryField,
    },
    /// A field exceeded its UTF-8 byte bound.
    TooLong {
        /// Invalid field.
        field: RecoveryField,
        /// Maximum accepted UTF-8 bytes.
        max_bytes: usize,
    },
    /// A field had surrounding whitespace.
    SurroundingWhitespace {
        /// Invalid field.
        field: RecoveryField,
    },
    /// A field contained a control character.
    ControlCharacter {
        /// Invalid field.
        field: RecoveryField,
    },
}

impl fmt::Display for RecoveryRequestError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty { field } => write!(formatter, "{field:?} must not be empty"),
            Self::TooLong { field, max_bytes } => {
                write!(formatter, "{field:?} exceeds {max_bytes} bytes")
            }
            Self::SurroundingWhitespace { field } => {
                write!(formatter, "{field:?} has surrounding whitespace")
            }
            Self::ControlCharacter { field } => {
                write!(formatter, "{field:?} contains a control character")
            }
        }
    }
}

impl Error for RecoveryRequestError {}

fn validate_recovery_text(
    value: &str,
    field: RecoveryField,
    max_bytes: usize,
) -> Result<(), RecoveryRequestError> {
    if value.is_empty() {
        return Err(RecoveryRequestError::Empty { field });
    }
    if value.len() > max_bytes {
        return Err(RecoveryRequestError::TooLong { field, max_bytes });
    }
    if value.trim() != value {
        return Err(RecoveryRequestError::SurroundingWhitespace { field });
    }
    if value.chars().any(char::is_control) {
        return Err(RecoveryRequestError::ControlCharacter { field });
    }
    Ok(())
}

/// Applies one recovery decision to a prior execution snapshot.
///
/// # Errors
///
/// Returns [`RepositoryError::Lifecycle`] for a stale version and
/// [`RepositoryError::RecoveryNotAllowed`] for a non-recoverable status.
#[doc(hidden)]
pub fn recovered_execution(
    prior: &JobExecution,
    request: &RecoveryRequest,
    decided_at: SystemTime,
) -> Result<JobExecution, RepositoryError> {
    if prior.version() != request.expected_version() {
        return Err(RepositoryError::Lifecycle(LifecycleError::StaleVersion {
            expected: request.expected_version(),
            actual: prior.version(),
        }));
    }
    let prior_status = prior.metadata().status();
    if !matches!(
        prior_status,
        BatchStatus::Starting | BatchStatus::Started | BatchStatus::Stopping | BatchStatus::Unknown
    ) {
        return Err(RepositoryError::RecoveryNotAllowed {
            id: prior.id(),
            status: prior_status,
        });
    }
    let current_time = prior.metadata().timestamps();
    let timestamps = ExecutionTimestamps::new(
        current_time.created_at(),
        current_time.started_at(),
        Some(decided_at),
    )?;
    let resulting_status = request.disposition().resulting_status();
    let metadata = ExecutionMetadata::new(
        resulting_status,
        prior.metadata().exit_status().clone(),
        timestamps,
        prior.metadata().counts(),
        request.failure(),
    )?;
    Ok(JobExecution::from_snapshot(
        prior.id(),
        prior.job_instance_id(),
        metadata,
        prior.version().next()?,
    ))
}

/// Applies a parent recovery decision to one child step from the same attempt.
///
/// Finished child executions are left unchanged. Recoverable/nonterminal children
/// are closed with the parent's disposition, decision timestamp, and redacted
/// failure evidence while preserving exit status, counters, and durable state.
///
/// # Errors
///
/// Returns a domain or lifecycle error when the recovery timestamp or optimistic
/// version cannot be represented.
#[doc(hidden)]
pub fn recovered_step_execution(
    prior: &StepExecution,
    request: &RecoveryRequest,
    decided_at: SystemTime,
) -> Result<Option<StepExecution>, RepositoryError> {
    let prior_status = prior.metadata().status();
    if prior_status.is_finished() {
        return Ok(None);
    }
    if !prior_status.is_active() && !matches!(prior_status, BatchStatus::Unknown) {
        return Err(RepositoryError::Lifecycle(
            LifecycleError::IllegalTransition {
                from: prior_status,
                to: request.disposition().resulting_status(),
            },
        ));
    }
    let current_time = prior.metadata().timestamps();
    let timestamps = ExecutionTimestamps::new(
        current_time.created_at(),
        current_time.started_at(),
        Some(decided_at),
    )?;
    let metadata = ExecutionMetadata::new(
        request.disposition().resulting_status(),
        prior.metadata().exit_status().clone(),
        timestamps,
        prior.metadata().counts(),
        request.failure(),
    )?;
    Ok(Some(StepExecution::from_snapshot(
        prior.id(),
        prior.job_execution_id(),
        prior.step_name().clone(),
        metadata,
        prior.version().next()?,
    )))
}

/// Starts isolated repository units of work.
///
/// A unit of work does not become visible until it is committed. Dropping one
/// without committing has rollback semantics.
pub trait JobRepository: Send + Sync {
    /// Returns the finite connection budget available to one execution tree.
    ///
    /// In-memory adapters report a finite logical budget; durable adapters
    /// report the configured pool ceiling. Local-scale launch rejects a plan
    /// whose declared repository budget exceeds this value.
    fn connection_capacity(&self) -> u32 {
        1
    }

    /// Publishes the versioned capability descriptor for this deployment.
    ///
    /// The default declares nothing beyond the always-available lifecycle and
    /// checkpoint surface, so an adapter that has not been reviewed against a
    /// capability is negotiated as not providing it. Failing closed here costs
    /// a rejected launch; failing open would cost a silently weaker guarantee.
    fn descriptor(&self) -> RepositoryDescriptor {
        RepositoryDescriptor::new(0, [])
    }

    /// Begins a repository-owned unit of work.
    ///
    /// The returned object may borrow this repository and cannot outlive it.
    fn begin<'a>(
        &'a self,
    ) -> BoxFuture<'a, Result<Box<dyn RepositoryUnitOfWork + 'a>, RepositoryError>>;
}

/// The owning runtime's bounded observation of one durable execution control.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionControl {
    execution: JobExecution,
    owner_matches: bool,
    stop_requested: bool,
}

impl ExecutionControl {
    /// Records one bounded durable observation of an execution control.
    ///
    /// A metadata adapter constructs this value after comparing the complete
    /// owner token and reading the durable stop request.
    #[doc(hidden)]
    #[must_use]
    pub const fn new(execution: JobExecution, owner_matches: bool, stop_requested: bool) -> Self {
        Self {
            execution,
            owner_matches,
            stop_requested,
        }
    }

    /// Borrows the durable execution snapshot after the observation.
    #[must_use]
    pub const fn execution(&self) -> &JobExecution {
        &self.execution
    }

    /// Returns whether the complete durable token matched this process.
    #[must_use]
    pub const fn owner_matches(&self) -> bool {
        self.owner_matches
    }

    /// Returns whether a durable stop request was observed.
    #[must_use]
    pub const fn stop_requested(&self) -> bool {
        self.stop_requested
    }
}

/// Transaction-scoped metadata operations required by the executable kernel.
///
/// Methods borrow the unit of work for the returned future, allowing a future
/// durable adapter to keep its concrete transaction private. A successful
/// operation is still provisional until [`commit`](Self::commit) succeeds.
pub trait RepositoryUnitOfWork: Send {
    /// Looks up one immutable fork key in this transaction.
    fn fork_lineage<'a>(
        &'a mut self,
        _operation_id: &'a OperationId,
    ) -> BoxFuture<'a, Result<Option<ForkLineage>, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::DefinitionRegistry,
            })
        })
    }
    /// Stages explicitly transformed target job context in the new-lineage `UoW`.
    fn stage_fork_job_context<'a>(
        &'a mut self,
        _target_execution_id: JobExecutionId,
        _context: &'a ExecutionContext,
    ) -> BoxFuture<'a, Result<(), RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::DefinitionRegistry,
            })
        })
    }
    /// Serializes source validation against durable mutation.
    fn lock_fork_source(
        &mut self,
        _source_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<Option<JobExecution>, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::DefinitionRegistry,
            })
        })
    }

    /// Loads the bounded committed step-state snapshot of a locked fork source.
    ///
    /// Implementations declaring definition/fork support must return at most
    /// `MAX_FORK_SOURCE_STEPS` states and fail before returning an oversized set.
    fn fork_source_step_states(
        &mut self,
        _source_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<Vec<FlowStepState>, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::DefinitionRegistry,
            })
        })
    }
    /// Appends immutable lineage within the target creation `UoW`.
    fn append_fork_lineage<'a>(
        &'a mut self,
        _lineage: &'a ForkLineage,
    ) -> BoxFuture<'a, Result<(), RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::DefinitionRegistry,
            })
        })
    }

    /// Registers one immutable exact definition/artifact binding.
    ///
    /// Exact replay is idempotent. Reusing a revision with another manifest or
    /// artifact identity must fail closed rather than mutate the durable record.
    fn register_definition<'a>(
        &'a mut self,
        _registration: &'a DefinitionRegistration,
    ) -> BoxFuture<'a, Result<DefinitionRegistration, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::DefinitionRegistry,
            })
        })
    }

    /// Resolves one exact definition revision without scanning or revision inference.
    fn definition<'a>(
        &'a mut self,
        _job_name: &'a JobName,
        _revision: &'a DefinitionRevision,
    ) -> BoxFuture<'a, Result<Option<DefinitionRegistration>, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::DefinitionRegistry,
            })
        })
    }

    /// Registers one explicit directed definition compatibility edge.
    fn register_definition_upgrade<'a>(
        &'a mut self,
        job_name: &'a JobName,
        upgrade: &'a DefinitionUpgrade,
    ) -> BoxFuture<'a, Result<(), RepositoryError>>;

    /// Selects or creates the unique logical instance for `key`.
    fn select_or_create_job_instance<'a>(
        &'a mut self,
        key: &'a JobInstanceKey,
    ) -> BoxFuture<'a, Result<JobInstanceSelection, RepositoryError>>;

    /// Creates a new launch or restart attempt for an existing instance.
    ///
    /// A first attempt is allowed when no prior execution exists. A later
    /// attempt is allowed only after `STOPPED` or `FAILED`. Completed,
    /// abandoned, active, and unknown instances are rejected.
    fn create_job_execution(
        &mut self,
        job_instance_id: JobInstanceId,
    ) -> BoxFuture<'_, Result<JobExecution, RepositoryError>>;

    /// Creates an attempt bound to an exact restart-relevant definition.
    ///
    /// Durable adapters compare the supplied identity with the definition that
    /// produced the latest checkpoint before creating a restart attempt.
    fn create_job_execution_with_definition<'a>(
        &'a mut self,
        job_instance_id: JobInstanceId,
        definition: &'a DefinitionIdentity,
    ) -> BoxFuture<'a, Result<JobExecution, RepositoryError>>;

    /// Creates a compatible restart through one explicitly selected executable edge.
    ///
    /// Unlike the strict definition path, this method may cross a definition
    /// fingerprint. The supplied edge must be the exact immutable edge
    /// registered for the latest failed/stopped attempt, and every required
    /// transform must complete inside this unit of work before commit.
    fn create_job_execution_with_upgrade<'a>(
        &'a mut self,
        _job_instance_id: JobInstanceId,
        _upgrade: &'a DefinitionUpgradeExecution,
    ) -> BoxFuture<'a, Result<JobExecution, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::DefinitionRegistry,
            })
        })
    }

    /// Creates an explicit compatible restart and binds its complete parameter set.
    fn create_job_execution_with_upgrade_and_parameters<'a>(
        &'a mut self,
        _job_instance_id: JobInstanceId,
        _upgrade: &'a DefinitionUpgradeExecution,
        _parameters: &'a JobParameters,
    ) -> BoxFuture<'a, Result<JobExecution, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::DefinitionRegistry,
            })
        })
    }
    /// Creates one attempt and binds its complete immutable parameter set.
    ///
    /// Scoped late binding requires the execution record, not the logical
    /// instance key, to remain the authoritative source for non-identifying
    /// parameters. Adapters that do not declare scope resolution reject this
    /// path before user work starts.
    fn create_job_execution_with_definition_and_parameters<'a>(
        &'a mut self,
        _job_instance_id: JobInstanceId,
        _definition: &'a DefinitionIdentity,
        _parameters: &'a JobParameters,
    ) -> BoxFuture<'a, Result<JobExecution, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::ScopeResolution,
            })
        })
    }

    /// Loads the complete immutable parameter set owned by one execution attempt.
    fn job_execution_parameters(
        &mut self,
        _job_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<JobParameters, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::ScopeResolution,
            })
        })
    }

    /// Loads the exact durable definition identity bound to one scoped execution.
    fn scope_execution_definition(
        &mut self,
        _job_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<DefinitionIdentity, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::ScopeResolution,
            })
        })
    }

    /// Loads the durable one-based attempt ordinal bound to one execution.
    fn scope_execution_attempt(
        &mut self,
        _job_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<NonZeroU64, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::ScopeResolution,
            })
        })
    }

    /// Loads value-free provenance for one logical scoped component.
    #[doc(hidden)]
    fn scope_resolution_provenance<'a>(
        &'a mut self,
        _scope: ScopeKind,
        _component: &'a ScopedComponentId,
        _owner_job_execution_id: JobExecutionId,
        _owner_step_execution_id: Option<StepExecutionId>,
    ) -> BoxFuture<'a, Result<Vec<ScopeResolutionProvenance>, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::ScopeResolution,
            })
        })
    }

    /// Persists one component's complete bounded, value-free provenance set.
    ///
    /// Adapters must treat an exact repeat as idempotent and reject any
    /// conflicting record for an existing owner/component/input key.
    #[doc(hidden)]
    fn store_scope_resolution_provenance<'a>(
        &'a mut self,
        _entries: &'a [ScopeResolutionProvenance],
    ) -> BoxFuture<'a, Result<(), RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::ScopeResolution,
            })
        })
    }

    /// Creates a step attempt linked to an existing job execution.
    fn create_step_execution<'a>(
        &'a mut self,
        job_execution_id: JobExecutionId,
        step_name: &'a StepName,
    ) -> BoxFuture<'a, Result<StepExecution, RepositoryError>>;

    /// Atomically checks an instance-wide start limit and creates one logical
    /// step attempt.
    ///
    /// Entering `STARTING` consumes one start. The logical ID is independent
    /// of the display/durable step name and is the restart authority for a
    /// format-2 plan.
    fn create_flow_step_execution<'a>(
        &'a mut self,
        _job_execution_id: JobExecutionId,
        _step_name: &'a StepName,
        _node_id: &'a NodeId,
        _start_limit: StartLimit,
    ) -> BoxFuture<'a, Result<StepExecution, RepositoryError>> {
        Box::pin(async { Err(RepositoryError::FlowStateCorrupt) })
    }

    /// Applies a compare-and-swap lifecycle transition to a job execution.
    ///
    /// Returns the staged snapshot in the repository's persisted representation,
    /// including its timestamp precision. After a successful commit, fresh
    /// readback of this version must match the returned snapshot exactly.
    fn transition_job_execution(
        &mut self,
        id: JobExecutionId,
        expected_version: ExecutionVersion,
        transition: LifecycleTransition,
    ) -> BoxFuture<'_, Result<JobExecution, RepositoryError>>;

    /// Enriches a job execution's exit status with compare-and-swap semantics.
    fn enrich_job_exit_status<'a>(
        &'a mut self,
        id: JobExecutionId,
        expected_version: ExecutionVersion,
        exit_status: &'a ExitStatus,
    ) -> BoxFuture<'a, Result<JobExecution, RepositoryError>>;

    /// Applies a compare-and-swap lifecycle transition to a step execution.
    ///
    /// Returns the staged snapshot in the repository's persisted representation,
    /// including its timestamp precision. After a successful commit, fresh
    /// readback of this version must match the returned snapshot exactly.
    fn transition_step_execution(
        &mut self,
        id: StepExecutionId,
        expected_version: ExecutionVersion,
        transition: LifecycleTransition,
    ) -> BoxFuture<'_, Result<StepExecution, RepositoryError>>;

    /// Enriches a step execution's exit status with compare-and-swap semantics.
    fn enrich_step_exit_status<'a>(
        &'a mut self,
        id: StepExecutionId,
        expected_version: ExecutionVersion,
        exit_status: &'a ExitStatus,
    ) -> BoxFuture<'a, Result<StepExecution, RepositoryError>>;

    /// Commits one bounded custom-leaf execution context by compare-and-swap.
    ///
    /// Adapters that cannot persist custom-leaf restart state reject the
    /// negotiated capability rather than silently dropping the candidate.
    fn commit_step_execution_context<'a>(
        &'a mut self,
        _id: StepExecutionId,
        _expected_version: ExecutionVersion,
        _context: &'a ExecutionContext,
    ) -> BoxFuture<'a, Result<StepExecution, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::CustomLeafState,
            })
        })
    }

    /// Finds a job instance by its canonical identifying key.
    fn find_job_instance<'a>(
        &'a mut self,
        key: &'a JobInstanceKey,
    ) -> BoxFuture<'a, Result<Option<JobInstance>, RepositoryError>>;

    /// Loads one job instance snapshot by its opaque identifier.
    fn get_job_instance(
        &mut self,
        id: JobInstanceId,
    ) -> BoxFuture<'_, Result<Option<JobInstance>, RepositoryError>>;

    /// Loads one job execution snapshot for inspection.
    fn get_job_execution(
        &mut self,
        id: JobExecutionId,
    ) -> BoxFuture<'_, Result<Option<JobExecution>, RepositoryError>>;

    /// Loads one step execution snapshot for inspection.
    fn get_step_execution(
        &mut self,
        id: StepExecutionId,
    ) -> BoxFuture<'_, Result<Option<StepExecution>, RepositoryError>>;

    /// Loads the latest durable attempt for one instance/logical-step pair.
    fn latest_flow_step<'a>(
        &'a mut self,
        _job_instance_id: JobInstanceId,
        _node_id: &'a NodeId,
    ) -> BoxFuture<'a, Result<Option<FlowStepState>, RepositoryError>> {
        Box::pin(async { Err(RepositoryError::FlowStateCorrupt) })
    }

    /// Loads the exact logical step owned by one execution attempt.
    ///
    /// Production adapters override this with an indexed point lookup. This
    /// display-name fallback is P1 migration scaffolding only.
    fn flow_step_execution<'a>(
        &'a mut self,
        job_execution_id: JobExecutionId,
        node_id: &'a NodeId,
    ) -> BoxFuture<'a, Result<Option<StepExecution>, RepositoryError>>;

    /// Loads the authoritative latest execution for one logical instance.
    ///
    /// Production adapters override this with a bounded point/scalar query.
    /// This history-based body exists only as P1 migration scaffolding and is
    /// removed together with the legacy history methods in P2.
    fn latest_job_execution(
        &mut self,
        job_instance_id: JobInstanceId,
    ) -> BoxFuture<'_, Result<Option<JobExecution>, RepositoryError>>;

    /// Loads the durable one-based attempt ordinal bound to one execution.
    ///
    /// Production adapters override this with a bounded scalar read. This
    /// fallback exists only until P2 removes the legacy history methods.
    fn job_execution_attempt(
        &mut self,
        job_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<NonZeroU64, RepositoryError>>;

    /// Loads one exact flow-step attempt for scoped source re-resolution.
    fn scope_step_state(
        &mut self,
        _step_execution_id: StepExecutionId,
    ) -> BoxFuture<'_, Result<Option<FlowStepState>, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::ScopeResolution,
            })
        })
    }

    /// Appends one already plan-validated transition before its target starts.
    fn append_flow_decision<'a>(
        &'a mut self,
        _request: &'a FlowDecisionRequest,
    ) -> BoxFuture<'a, Result<FlowDecision, RepositoryError>> {
        Box::pin(async { Err(RepositoryError::FlowStateCorrupt) })
    }

    /// Finds a prior decision whose exact durable input may be reused.
    fn find_reusable_flow_decision<'a>(
        &'a mut self,
        _job_instance_id: JobInstanceId,
        _node_id: &'a NodeId,
        _plan_fingerprint: &'a [u8; 32],
        _input_digest: &'a [u8; 32],
        _kind: FlowTransitionKind,
    ) -> BoxFuture<'a, Result<Option<FlowDecision>, RepositoryError>> {
        Box::pin(async { Err(RepositoryError::FlowStateCorrupt) })
    }

    /// Loads one exact durable flow decision by identifier.
    ///
    /// Production adapters must override this with a bounded point lookup.
    fn get_flow_decision(
        &mut self,
        _id: FlowDecisionId,
    ) -> BoxFuture<'_, Result<Option<FlowDecision>, RepositoryError>>;

    /// Loads the current committed repeat record for one concrete step attempt.
    fn repeat_execution<'a>(
        &'a mut self,
        _step_execution_id: StepExecutionId,
        _repeat_id: &'a RepeatId,
    ) -> BoxFuture<'a, Result<Option<RepeatExecution>, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::RepeatState,
            })
        })
    }

    /// Loads the newest committed repeat record for one logical step lineage.
    fn latest_repeat_execution<'a>(
        &'a mut self,
        _job_instance_id: JobInstanceId,
        _node_id: &'a NodeId,
        _repeat_id: &'a RepeatId,
    ) -> BoxFuture<'a, Result<Option<RepeatExecution>, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::RepeatState,
            })
        })
    }

    /// Loads the newest committed repeat record for one exact nested lineage.
    fn latest_repeat_execution_in_lineage<'a>(
        &'a mut self,
        job_instance_id: JobInstanceId,
        node_id: &'a NodeId,
        repeat_id: &'a RepeatId,
        lineage: &'a RepeatLineage,
    ) -> BoxFuture<'a, Result<Option<RepeatExecution>, RepositoryError>> {
        if lineage.is_root() {
            return self.latest_repeat_execution(job_instance_id, node_id, repeat_id);
        }
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::RepeatState,
            })
        })
    }

    /// Commits one accepted repeat iteration.
    ///
    /// Exact replay is idempotent. A new commit must advance exactly one
    /// ordinal from the newest committed lineage record and may never advance
    /// after a committed complete decision.
    fn commit_repeat_iteration<'a>(
        &'a mut self,
        _request: &'a RepeatCommitRequest,
    ) -> BoxFuture<'a, Result<RepeatExecution, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::RepeatState,
            })
        })
    }

    /// Reads the current parent-attempt link for one nested-job node.
    fn nested_job_link<'a>(
        &'a mut self,
        _parent_job_execution_id: JobExecutionId,
        _node_id: &'a NodeId,
    ) -> BoxFuture<'a, Result<Option<NestedJobLink>, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::NestedJobs,
            })
        })
    }

    /// Reads the newest committed link for one parent instance/node lineage.
    fn latest_nested_job_link<'a>(
        &'a mut self,
        _parent_job_instance_id: JobInstanceId,
        _node_id: &'a NodeId,
    ) -> BoxFuture<'a, Result<Option<NestedJobLink>, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::NestedJobs,
            })
        })
    }

    /// Atomically selects/creates the child instance, creates or safely reuses
    /// its child execution, persists the complete child parameter set, and
    /// commits the parent-attempt link before child user work may start.
    fn create_nested_job_link<'a>(
        &'a mut self,
        _request: &'a NestedJobLinkRequest,
    ) -> BoxFuture<'a, Result<NestedJobLink, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::NestedJobs,
            })
        })
    }

    /// Creates the next parent-attempt link from a committed prior link without
    /// re-running parameter mapping. Completed child work is reused; a
    /// failed/stopped child may create a new execution of the same child
    /// instance with the exact persisted complete parameter set.
    fn continue_nested_job_link<'a>(
        &'a mut self,
        _parent_job_execution_id: JobExecutionId,
        _node_id: &'a NodeId,
        _prior_parent_job_execution_id: JobExecutionId,
        _linked_at: SystemTime,
    ) -> BoxFuture<'a, Result<NestedJobLink, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::NestedJobs,
            })
        })
    }

    /// Loads the complete typed child parameter set owned by a committed link.
    fn nested_job_parameters<'a>(
        &'a mut self,
        _parent_job_execution_id: JobExecutionId,
        _node_id: &'a NodeId,
    ) -> BoxFuture<'a, Result<JobParameters, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::NestedJobs,
            })
        })
    }

    /// Reads the committed job-execution context used by structured selectors.
    fn job_execution_context(
        &mut self,
        _job_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<Option<ExecutionContext>, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::NestedJobs,
            })
        })
    }

    /// Reads the committed job-execution context for scoped resolution.
    fn scope_job_execution_context(
        &mut self,
        _job_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<Option<ExecutionContext>, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::ScopeResolution,
            })
        })
    }

    /// Derives and commits one terminal observation from the linked child
    /// execution. Callers cannot supply a fabricated status or exit code.
    fn observe_nested_job_terminal<'a>(
        &'a mut self,
        _parent_job_execution_id: JobExecutionId,
        _node_id: &'a NodeId,
        _observed_at: SystemTime,
    ) -> BoxFuture<'a, Result<NestedJobLink, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::NestedJobs,
            })
        })
    }

    /// Inserts one complete bounded partition plan before any worker starts.
    ///
    /// Entry order becomes the stable one-based partition ordinal. The method
    /// rejects an empty, oversized, duplicate-key, or already-created plan
    /// without publishing a partial plan.
    fn create_step_partition_plan<'a>(
        &'a mut self,
        _step_execution_id: StepExecutionId,
        _entries: &'a [PartitionPlanEntry],
    ) -> BoxFuture<'a, Result<Vec<StepPartition>, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::StepPartitions,
            })
        })
    }

    /// Loads the complete partition plan in partition-key byte order.
    fn step_partition_plan(
        &mut self,
        _step_execution_id: StepExecutionId,
    ) -> BoxFuture<'_, Result<Vec<StepPartition>, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::StepPartitions,
            })
        })
    }

    /// Carries one prior attempt's committed partition plan into a new parent.
    ///
    /// Completed results are retained without rerunning their worker. Other
    /// results become unassigned `STARTING` work only after the source job has
    /// reached a restartable terminal state through ordinary failure/stop or
    /// explicit recovery. The operation publishes the complete target plan or
    /// nothing.
    fn restart_step_partition_plan(
        &mut self,
        _source_step_execution_id: StepExecutionId,
        _target_step_execution_id: StepExecutionId,
    ) -> BoxFuture<'_, Result<Vec<StepPartition>, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::StepPartitions,
            })
        })
    }

    /// Assigns a new or restart-eligible partition to a worker attempt by CAS.
    fn assign_step_partition(
        &mut self,
        _id: StepPartitionId,
        _expected_version: ExecutionVersion,
        _worker_step_execution_id: StepExecutionId,
    ) -> BoxFuture<'_, Result<StepPartition, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::StepPartitions,
            })
        })
    }

    /// Publishes one assigned worker's durable terminal snapshot by CAS.
    ///
    /// The adapter locks and verifies the exact assigned worker. Status, exit
    /// status, and counters are derived from that worker rather than accepted
    /// from a caller-supplied result, so an active or crossed worker cannot
    /// fabricate a partition result.
    fn complete_step_partition(
        &mut self,
        _id: StepPartitionId,
        _expected_version: ExecutionVersion,
        _worker_step_execution_id: StepExecutionId,
    ) -> BoxFuture<'_, Result<StepPartition, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::StepPartitions,
            })
        })
    }

    /// Aggregates every durable child and atomically terminates its parent step.
    ///
    /// The adapter reads the complete plan, derives the fixed key-ordered
    /// aggregate, and updates status, exit status, counters, failure, timestamp,
    /// and optimistic version in this unit of work. An active child prevents
    /// any parent mutation.
    fn aggregate_step_partitions(
        &mut self,
        _step_execution_id: StepExecutionId,
        _expected_version: ExecutionVersion,
        _transitioned_at: SystemTime,
    ) -> BoxFuture<'_, Result<StepExecution, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::StepPartitions,
            })
        })
    }

    /// Atomically resolves one orphaned or ambiguous execution and appends its audit record.
    fn recover_job_execution<'a>(
        &'a mut self,
        id: JobExecutionId,
        request: &'a RecoveryRequest,
    ) -> BoxFuture<'a, Result<RecoveryResult, RepositoryError>>;

    /// Loads the append-only recovery decision for one execution, when present.
    fn recovery_decision(
        &mut self,
        id: JobExecutionId,
    ) -> BoxFuture<'_, Result<Option<RecoveryDecision>, RepositoryError>>;

    /// Reads the recorded outcome of one `(action, operation id)` pair.
    ///
    /// An adapter without durable operator audit rejects the capability rather
    /// than inferring idempotency from timing or request similarity.
    fn find_operator_request<'a>(
        &'a mut self,
        _action: OperatorAction,
        _operation_id: &'a OperationId,
    ) -> BoxFuture<'a, Result<Option<OperatorRecord>, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::OperatorRequests,
            })
        })
    }

    /// Appends one operator audit row in the transaction of its effect.
    fn append_operator_request<'a>(
        &'a mut self,
        _draft: &'a OperatorRecordDraft,
    ) -> BoxFuture<'a, Result<OperatorRecord, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::OperatorRequests,
            })
        })
    }

    /// Records a durable stop request under compare-and-swap.
    ///
    /// The request does not transition the execution. The owning runtime
    /// observes it at the next chunk-commit boundary and at least once per its
    /// configured poll interval.
    fn request_execution_stop<'a>(
        &'a mut self,
        _id: JobExecutionId,
        _expected_version: ExecutionVersion,
        _actor: &'a ActorRef,
        _requested_at: SystemTime,
    ) -> BoxFuture<'a, Result<JobExecution, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::StopRequests,
            })
        })
    }

    /// Claims one newly created `STARTING` execution for the current process.
    ///
    /// The token is evidence rather than a lease. A different recorded token
    /// rejects the claim and never authorizes takeover of an existing attempt.
    fn claim_execution_owner<'a>(
        &'a mut self,
        _id: JobExecutionId,
        _expected_version: ExecutionVersion,
        _owner: &'a OwnerToken,
        _claimed_at: SystemTime,
    ) -> BoxFuture<'a, Result<JobExecution, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::ExecutionOwnership,
            })
        })
    }

    /// Observes a durable stop request as the owning process.
    ///
    /// When the owner matches and an active execution has a request, this call
    /// moves it to `STOPPING` in the same transaction. It never treats a token
    /// as a lease or takeover authority.
    fn observe_execution_control<'a>(
        &'a mut self,
        _id: JobExecutionId,
        _owner: &'a OwnerToken,
        _observed_at: SystemTime,
    ) -> BoxFuture<'a, Result<ExecutionControl, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::ExecutionOwnership,
            })
        })
    }

    /// Reads the active retention hold of one logical instance.
    fn job_instance_hold(
        &mut self,
        _id: JobInstanceId,
    ) -> BoxFuture<'_, Result<Option<RetentionHold>, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::InstanceHolds,
            })
        })
    }

    /// Places the single retention hold of one logical instance.
    fn place_instance_hold<'a>(
        &'a mut self,
        _id: JobInstanceId,
        _actor: &'a ActorRef,
        _reason: &'a ReasonCode,
        _placed_at: SystemTime,
    ) -> BoxFuture<'a, Result<RetentionHold, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::InstanceHolds,
            })
        })
    }

    /// Releases the retention hold of one logical instance.
    fn release_instance_hold(
        &mut self,
        _id: JobInstanceId,
    ) -> BoxFuture<'_, Result<Option<RetentionHold>, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::InstanceHolds,
            })
        })
    }

    /// Reads the recorded outcome of one retention `(action, operation id)`.
    fn find_retention_action<'a>(
        &'a mut self,
        _action: RetentionAction,
        _operation_id: &'a OperationId,
    ) -> BoxFuture<'a, Result<Option<RetentionRecord>, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::RetentionPurge,
            })
        })
    }

    /// Appends one retention audit row in the transaction it audits.
    fn append_retention_action<'a>(
        &'a mut self,
        _draft: &'a RetentionRecordDraft,
    ) -> BoxFuture<'a, Result<RetentionRecord, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::RetentionPurge,
            })
        })
    }

    /// Surveys bounded purge candidates with the versions observed for them.
    fn purge_survey<'a>(
        &'a mut self,
        _request: &'a PurgePlanRequest,
    ) -> BoxFuture<'a, Result<PurgeSurvey, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::RetentionPurge,
            })
        })
    }

    /// Re-validates a plan and deletes one bounded batch in instance-owned order.
    ///
    /// Any candidate whose eligibility or version changed produces
    /// [`RepositoryError::RetentionPlanStale`] and deletes nothing.
    fn apply_purge<'a>(
        &'a mut self,
        _plan: &'a PurgePlan,
    ) -> BoxFuture<'a, Result<PurgeCounts, RepositoryError>> {
        Box::pin(async {
            Err(RepositoryError::UnsupportedCapability {
                capability: RepositoryCapability::RetentionPurge,
            })
        })
    }

    /// Atomically publishes all changes made by this unit of work.
    fn commit<'a>(self: Box<Self>) -> BoxFuture<'a, Result<(), RepositoryError>>
    where
        Self: 'a;

    /// Explicitly rolls back this unit of work.
    ///
    /// Dropping a unit of work has the same metadata effect.
    fn rollback<'a>(self: Box<Self>) -> BoxFuture<'a, Result<(), RepositoryError>>
    where
        Self: 'a;
}

/// A separately negotiated durable repository capability.
///
/// An adapter that cannot provide a capability rejects it with a typed error
/// rather than emulating it with an unbounded scan or an inferred guarantee.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[non_exhaustive]
pub enum RepositoryCapability {
    /// Immutable exact definition registration and bounded revision lookup.
    DefinitionRegistry,
    /// Append-only operator audit and idempotency rows.
    OperatorRequests,
    /// Durable compare-and-swap stop requests.
    StopRequests,
    /// Per-process execution ownership evidence and stop observation.
    ExecutionOwnership,
    /// The single retention hold of a logical instance.
    InstanceHolds,
    /// Bounded two-phase retention purge.
    RetentionPurge,
    /// Durable local partition plans and compare-and-swap results.
    StepPartitions,
    /// Durable bounded custom-leaf execution-context state.
    CustomLeafState,
    /// Atomic nested-job child creation, linkage, restart reuse, and observation.
    NestedJobs,
    /// Durable scoped-selector source identity and value-free resolution provenance.
    ScopeResolution,
    /// Durable bounded Gate-C repeat ordinal, state, and committed decision.
    RepeatState,
}

impl RepositoryCapability {
    /// Returns the stable name of the capability.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DefinitionRegistry => "definition registry",
            Self::OperatorRequests => "operator requests",
            Self::StopRequests => "durable stop requests",
            Self::ExecutionOwnership => "execution ownership evidence",
            Self::InstanceHolds => "instance holds",
            Self::RetentionPurge => "retention purge",
            Self::StepPartitions => "durable step partitions",
            Self::CustomLeafState => "custom leaf state",
            Self::NestedJobs => "nested job linkage",
            Self::ScopeResolution => "scope resolution provenance",
            Self::RepeatState => "durable repeat state",
        }
    }
}

/// A versioned, deployment-owned Gate-B persistence capability profile.
///
/// This descriptor certifies only repository/local persistence semantics. It
/// never certifies remote idempotency, acknowledgement, unknown-outcome, or
/// broker-native transaction semantics.
///
/// Profile versions are explicit and non-zero. Chunk enlistment limits are
/// optional as a pair: omitting them makes no unbounded-capacity claim.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DurableEffectPersistenceDescriptor {
    contract_version: GateBContractVersion,
    effect_journal_profile_version: Option<GateBContractVersion>,
    outbox_profile_version: Option<GateBContractVersion>,
    inbox_dedup_profile_version: Option<GateBContractVersion>,
    inbox_dedup_effective_window_ms: Option<GateBMinimumValidityMs>,
    max_chunk_effect_records: Option<NonZeroU64>,
    max_chunk_effect_encoded_bytes: Option<NonZeroU64>,
}

impl DurableEffectPersistenceDescriptor {
    /// Starts a persistence profile for one recognized Gate-B contract version.
    #[must_use]
    pub const fn new(contract_version: GateBContractVersion) -> Self {
        Self {
            contract_version,
            effect_journal_profile_version: None,
            outbox_profile_version: None,
            inbox_dedup_profile_version: None,
            inbox_dedup_effective_window_ms: None,
            max_chunk_effect_records: None,
            max_chunk_effect_encoded_bytes: None,
        }
    }

    /// Declares certified `EffectJournal` persistence semantics.
    #[must_use]
    pub const fn with_effect_journal(mut self, profile_version: GateBContractVersion) -> Self {
        self.effect_journal_profile_version = Some(profile_version);
        self
    }

    /// Declares certified Outbox persistence semantics.
    #[must_use]
    pub const fn with_outbox(mut self, profile_version: GateBContractVersion) -> Self {
        self.outbox_profile_version = Some(profile_version);
        self
    }

    /// Declares certified `InboxDedup` persistence and its effective safety window.
    #[must_use]
    pub const fn with_inbox_dedup(
        mut self,
        profile_version: GateBContractVersion,
        effective_window_ms: GateBMinimumValidityMs,
    ) -> Self {
        self.inbox_dedup_profile_version = Some(profile_version);
        self.inbox_dedup_effective_window_ms = Some(effective_window_ms);
        self
    }

    /// Declares bounded transaction-scoped Gate-B enlistment capacity.
    #[must_use]
    pub const fn with_chunk_enlistment_limits(
        mut self,
        max_records: NonZeroU64,
        max_encoded_bytes: NonZeroU64,
    ) -> Self {
        self.max_chunk_effect_records = Some(max_records);
        self.max_chunk_effect_encoded_bytes = Some(max_encoded_bytes);
        self
    }

    /// Returns the Gate-B contract version this persistence profile implements.
    #[must_use]
    pub const fn contract_version(self) -> GateBContractVersion {
        self.contract_version
    }

    /// Returns the certified `EffectJournal` profile version, when declared.
    #[must_use]
    pub const fn effect_journal_profile_version(self) -> Option<GateBContractVersion> {
        self.effect_journal_profile_version
    }

    /// Returns the certified Outbox profile version, when declared.
    #[must_use]
    pub const fn outbox_profile_version(self) -> Option<GateBContractVersion> {
        self.outbox_profile_version
    }

    /// Returns the certified `InboxDedup` profile version, when declared.
    #[must_use]
    pub const fn inbox_dedup_profile_version(self) -> Option<GateBContractVersion> {
        self.inbox_dedup_profile_version
    }

    /// Returns the deployment's effective `InboxDedup` safety window.
    #[must_use]
    pub const fn inbox_dedup_effective_window_ms(self) -> Option<GateBMinimumValidityMs> {
        self.inbox_dedup_effective_window_ms
    }

    /// Returns the bounded chunk effect-record capacity, when certified.
    #[must_use]
    pub const fn max_chunk_effect_records(self) -> Option<NonZeroU64> {
        self.max_chunk_effect_records
    }

    /// Returns the bounded chunk encoded-byte capacity, when certified.
    #[must_use]
    pub const fn max_chunk_effect_encoded_bytes(self) -> Option<NonZeroU64> {
        self.max_chunk_effect_encoded_bytes
    }
}

/// A fail-closed Gate-B repository persistence negotiation failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum DurableEffectNegotiationError {
    /// The definition requires Gate-B persistence but the adapter declares no profile.
    PersistenceProfileMissing,
    /// The adapter's persistence profile targets another Gate-B contract version.
    ContractVersionMismatch {
        /// Gate-B contract version required by the definition/runtime.
        required: u16,
        /// Gate-B contract version advertised by the adapter profile.
        advertised: GateBContractVersion,
    },
    /// Required `EffectJournal` persistence is not certified.
    EffectJournalProfileMissing,
    /// Required Outbox persistence is not certified.
    OutboxProfileMissing,
    /// Required `InboxDedup` persistence is not certified.
    InboxDedupProfileMissing,
    /// The certified `InboxDedup` window is shorter than the definition floor.
    InboxDedupWindowTooShort {
        /// Definition-required minimum safety window.
        required: GateBMinimumValidityMs,
        /// Adapter-advertised effective safety window.
        effective: GateBMinimumValidityMs,
    },
}

impl fmt::Display for DurableEffectNegotiationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PersistenceProfileMissing => {
                formatter.write_str("repository declares no Gate-B persistence profile")
            }
            Self::ContractVersionMismatch {
                required,
                advertised,
            } => write!(
                formatter,
                "repository Gate-B persistence contract version {} does not match required version {required}",
                advertised.get()
            ),
            Self::EffectJournalProfileMissing => {
                formatter.write_str("repository does not certify EffectJournal persistence")
            }
            Self::OutboxProfileMissing => {
                formatter.write_str("repository does not certify Outbox persistence")
            }
            Self::InboxDedupProfileMissing => {
                formatter.write_str("repository does not certify InboxDedup persistence")
            }
            Self::InboxDedupWindowTooShort {
                required,
                effective,
            } => write!(
                formatter,
                "repository InboxDedup window {} ms is below required {} ms",
                effective.get(),
                required.get()
            ),
        }
    }
}

impl Error for DurableEffectNegotiationError {}

/// The versioned capability descriptor a durable adapter publishes.
///
/// Negotiation reads this descriptor before a launch does any durable work, so
/// a requirement the deployed adapter does not declare is rejected up front
/// rather than discovered part-way through an execution. The descriptor is the
/// adapter's own claim about the deployment it is connected to; it is not
/// derived from the compiled plan and never weakens a declared guarantee.
///
/// `descriptor_version` versions the shape of this declaration. It is distinct
/// from `schema_version`, which is the durable metadata schema the adapter is
/// connected to: a runtime can understand a descriptor whose schema it refuses.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RepositoryDescriptor {
    descriptor_version: u32,
    schema_version: u32,
    capabilities: BTreeSet<RepositoryCapability>,
    durable_effect_persistence: Option<DurableEffectPersistenceDescriptor>,
}

impl RepositoryDescriptor {
    /// The descriptor shape this runtime publishes and understands.
    pub const CURRENT_VERSION: u32 = 2;

    /// Declares the capabilities an adapter connected to `schema_version`
    /// provides.
    ///
    /// A capability that is absent is undeclared, which negotiation treats as
    /// unavailable. Declaring nothing is the conservative claim, not a
    /// permissive one.
    #[must_use]
    pub fn new(
        schema_version: u32,
        capabilities: impl IntoIterator<Item = RepositoryCapability>,
    ) -> Self {
        Self {
            descriptor_version: Self::CURRENT_VERSION,
            schema_version,
            capabilities: capabilities.into_iter().collect(),
            durable_effect_persistence: None,
        }
    }

    /// Adds the deployment's typed Gate-B persistence capability profile.
    #[must_use]
    pub const fn with_durable_effect_persistence(
        mut self,
        profile: DurableEffectPersistenceDescriptor,
    ) -> Self {
        self.durable_effect_persistence = Some(profile);
        self
    }

    /// Returns the typed Gate-B persistence capability profile, when declared.
    #[must_use]
    pub fn durable_effect_persistence(&self) -> Option<&DurableEffectPersistenceDescriptor> {
        self.durable_effect_persistence.as_ref()
    }

    /// Requires the local persistence semantics selected by a Gate-B definition.
    ///
    /// This method intentionally does not negotiate or certify remote
    /// replay/idempotency, acknowledgement, unknown-outcome, or broker-native
    /// transaction semantics.
    ///
    /// # Errors
    ///
    /// Returns [`DurableEffectNegotiationError`] when a required local
    /// persistence profile is absent, its Gate-B contract version differs, or
    /// the certified `InboxDedup` safety window is below the definition floor.
    pub fn require_durable_effect_persistence(
        &self,
        definition: &GateBDefinitionContract,
    ) -> Result<(), DurableEffectNegotiationError> {
        let requirements = definition.requirements();
        let requires_effect_journal = requirements.effect_journal() == GateBEffectJournal::Required;
        let requires_outbox = requirements.outbound_obligation() == GateBOutboundObligation::Outbox;
        let requires_inbox =
            requirements.inbound_protection() == GateBInboundProtection::InboxDedup;

        if !requires_effect_journal && !requires_outbox && !requires_inbox {
            return Ok(());
        }

        let profile = self
            .durable_effect_persistence
            .ok_or(DurableEffectNegotiationError::PersistenceProfileMissing)?;

        if profile.contract_version().get() != definition.contract_version() {
            return Err(DurableEffectNegotiationError::ContractVersionMismatch {
                required: definition.contract_version(),
                advertised: profile.contract_version(),
            });
        }

        if requires_effect_journal && profile.effect_journal_profile_version().is_none() {
            return Err(DurableEffectNegotiationError::EffectJournalProfileMissing);
        }

        if requires_outbox && profile.outbox_profile_version().is_none() {
            return Err(DurableEffectNegotiationError::OutboxProfileMissing);
        }

        if requires_inbox {
            if profile.inbox_dedup_profile_version().is_none() {
                return Err(DurableEffectNegotiationError::InboxDedupProfileMissing);
            }
            let effective = profile
                .inbox_dedup_effective_window_ms()
                .ok_or(DurableEffectNegotiationError::InboxDedupProfileMissing)?;

            if let Some(required) = definition.inbox_dedup_minimum_validity_ms()
                && effective < required
            {
                return Err(DurableEffectNegotiationError::InboxDedupWindowTooShort {
                    required,
                    effective,
                });
            }
        }

        Ok(())
    }

    /// Returns the version of this descriptor's shape.
    #[must_use]
    pub const fn descriptor_version(&self) -> u32 {
        self.descriptor_version
    }

    /// Returns the durable metadata schema version the adapter is connected to.
    #[must_use]
    pub const fn schema_version(&self) -> u32 {
        self.schema_version
    }

    /// Reports whether the adapter declared `capability`.
    #[must_use]
    pub fn declares(&self, capability: RepositoryCapability) -> bool {
        self.capabilities.contains(&capability)
    }

    /// Lists the declared capabilities in a stable order.
    pub fn capabilities(&self) -> impl ExactSizeIterator<Item = RepositoryCapability> + '_ {
        self.capabilities.iter().copied()
    }

    /// Requires `capability`, failing with a typed rejection when undeclared.
    ///
    /// # Errors
    ///
    /// Returns [`RepositoryError::UnsupportedCapability`] naming the
    /// requirement. The requirement is never silently downgraded to a weaker
    /// guarantee.
    pub fn require(&self, capability: RepositoryCapability) -> Result<(), RepositoryError> {
        if self.declares(capability) {
            Ok(())
        } else {
            Err(RepositoryError::UnsupportedCapability { capability })
        }
    }
}

impl fmt::Display for RepositoryCapability {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// A stable repository failure independent of a database or async runtime.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RepositoryError {
    /// The durable metadata schema has not been initialized.
    SchemaUninitialized,
    /// The durable metadata schema must be migrated before use.
    MigrationRequired {
        /// The version found in the database.
        current: u32,
        /// The version understood by this runtime.
        supported: u32,
    },
    /// The durable metadata schema is newer than this runtime.
    NewerSchema {
        /// The version found in the database.
        current: u32,
        /// The version understood by this runtime.
        supported: u32,
    },
    /// A facade identifier cannot be represented by the durable adapter.
    IdentifierOutOfRange {
        /// The identifier category.
        kind: IdentifierKind,
        /// The rejected facade value.
        value: u64,
    },
    /// A referenced job instance does not exist.
    JobInstanceNotFound {
        /// The missing identifier.
        id: JobInstanceId,
    },
    /// A referenced job execution does not exist.
    JobExecutionNotFound {
        /// The missing identifier.
        id: JobExecutionId,
    },
    /// A referenced step execution does not exist.
    StepExecutionNotFound {
        /// The missing identifier.
        id: StepExecutionId,
    },
    /// A referenced durable step partition does not exist.
    StepPartitionNotFound {
        /// The missing partition identifier.
        id: StepPartitionId,
    },
    /// A partition plan contained no work.
    EmptyPartitionPlan,
    /// A partition plan exceeded the accepted M4 bound.
    PartitionPlanTooLarge {
        /// Maximum accepted partition count.
        max: usize,
    },
    /// A partition plan repeated a byte-exact key.
    DuplicatePartitionKey,
    /// A durable plan already exists for the parent step execution.
    PartitionPlanExists {
        /// Parent partitioned step execution.
        step_execution_id: StepExecutionId,
    },
    /// Worker assignment was attempted before the new plan transaction committed.
    PartitionPlanNotCommitted {
        /// Parent partitioned step execution.
        step_execution_id: StepExecutionId,
    },
    /// A partition update was not valid for its durable state.
    PartitionUpdateNotAllowed {
        /// Rejected partition.
        id: StepPartitionId,
        /// Status observed under compare-and-swap.
        status: BatchStatus,
    },
    /// The worker attempt does not belong to the partition parent's job execution.
    PartitionWorkerMismatch {
        /// Rejected partition.
        partition_id: StepPartitionId,
        /// Worker attempt from a different job execution.
        worker_step_execution_id: StepExecutionId,
    },
    /// A worker attempt is already bound to another durable partition.
    PartitionWorkerAlreadyAssigned {
        /// Reused worker attempt.
        worker_step_execution_id: StepExecutionId,
    },
    /// A completion did not name the currently assigned worker attempt.
    PartitionWorkerStale {
        /// Rejected partition.
        partition_id: StepPartitionId,
        /// Worker expected by the caller.
        worker_step_execution_id: StepExecutionId,
    },
    /// The partition manager is no longer active and cannot mutate children.
    PartitionParentNotActive {
        /// Parent partitioned step execution.
        step_execution_id: StepExecutionId,
        /// Current parent lifecycle status.
        status: BatchStatus,
    },
    /// At least one durable child has not published a runtime-terminal result.
    PartitionAggregationIncomplete {
        /// Parent partitioned step execution.
        step_execution_id: StepExecutionId,
        /// Child status that prevented aggregation.
        status: BatchStatus,
    },
    /// Durable partition state is contradictory, corrupt, or cannot be decoded.
    PartitionStateCorrupt,
    /// An injected source reused an existing identifier.
    DuplicateIdentifier {
        /// The duplicated identifier category.
        kind: IdentifierKind,
        /// The duplicated numeric value.
        value: u64,
    },
    /// A completed logical instance cannot be launched again.
    CompletedInstance {
        /// The terminal logical instance.
        id: JobInstanceId,
    },
    /// An abandoned logical instance cannot be launched again.
    AbandonedInstance {
        /// The terminal logical instance.
        id: JobInstanceId,
    },
    /// A prior attempt is active or requires explicit recovery.
    ExecutionAlreadyActive {
        /// The logical instance selected for launch.
        instance_id: JobInstanceId,
        /// The attempt preventing another launch.
        execution_id: JobExecutionId,
        /// Its current framework status.
        status: BatchStatus,
    },
    /// One job name and revision were bound to a different manifest.
    DefinitionDrift {
        /// Definition whose application revision drifted.
        job_name: JobName,
        /// Reused application-owned revision.
        revision: DefinitionRevision,
    },
    /// No immutable registry record exists for the exact named definition revision.
    DefinitionNotRegistered {
        /// Definition whose exact registry binding is absent.
        job_name: JobName,
        /// Exact application-owned revision that was requested.
        revision: DefinitionRevision,
    },
    /// One immutable definition revision was rebound to another executable artifact.
    DefinitionArtifactDrift {
        /// Definition whose artifact identity drifted.
        job_name: JobName,
        /// Reused application-owned revision.
        revision: DefinitionRevision,
    },
    /// Durable definition-registry state is contradictory or cannot be decoded.
    DefinitionRegistryStateCorrupt,
    /// Normal identifying parameters already select a target instance.
    ForkInstanceCollision {
        /// Conflicting existing instance identity.
        id: JobInstanceId,
    },
    /// One operation ID was replayed with a divergent command.
    ForkOperationConflict,
    /// Source attempt or optimistic version is stale.
    ForkSourceStale,
    /// Source is not a terminal committed snapshot.
    ForkSourceNotTerminal,
    /// Source durable state is invalid or exceeds the fork bound.
    ForkStateCorrupt,
    /// An explicit fork context transform fails schema or revision validation.
    ForkTransformRejected,
    /// A manifest was registered or launched under a different job name.
    DefinitionJobMismatch {
        /// Job name selected by the instance or registration call.
        expected: JobName,
        /// Job name encoded in the definition manifest.
        actual: JobName,
    },
    /// The proposed definition cannot interpret the latest checkpoint.
    IncompatibleDefinition {
        /// Logical instance whose last definition is incompatible.
        instance_id: JobInstanceId,
    },
    /// The runtime cannot interpret the supplied or persisted manifest format.
    UnsupportedManifestVersion {
        /// Unsupported format version.
        format: u16,
    },
    /// A selected compatible-upgrade transformer failed before lifecycle commit.
    DefinitionUpgradeFailed,
    /// A registered directed edge did not map a required durable step.
    InvalidDefinitionUpgrade {
        /// New execution whose mapped state could not be resolved.
        execution_id: JobExecutionId,
    },
    /// A directed edge was already registered with different immutable content.
    DefinitionUpgradeConflict {
        /// Job whose edge conflicted.
        job_name: JobName,
    },
    /// A restartable definition required durable step state that was absent.
    RestartStateNotFound {
        /// New restart execution.
        execution_id: JobExecutionId,
        /// Target step whose source state was absent.
        step_name: StepName,
    },
    /// Durable fault state could not be interpreted, so no work may begin.
    ///
    /// Corruption, an unsupported fault-state version, a checksum mismatch, or
    /// state that belongs to a superseded checkpoint fails closed.
    FaultStateCorrupt,
    /// The instance-wide start limit for a logical step is exhausted.
    StartLimitExceeded {
        /// Logical instance whose historical starts were counted.
        instance_id: JobInstanceId,
        /// Stable logical step identifier.
        node_id: NodeId,
        /// Configured finite limit.
        limit: StartLimit,
    },
    /// Durable flow history is missing, contradictory, or corrupt.
    FlowStateCorrupt,
    /// A nested-job link, child identity, or persisted parameter set is contradictory.
    NestedJobStateCorrupt,
    /// Scoped-selector authoritative source or provenance state is contradictory.
    ScopeResolutionStateCorrupt,
    /// Durable repeat state is missing, contradictory, unsupported, or corrupt.
    RepeatStateCorrupt,
    /// A repeat commit did not advance exactly one ordinal from durable authority.
    RepeatOrdinalConflict {
        /// Ordinal required by the current committed lineage state.
        expected: u32,
        /// Ordinal supplied by the rejected commit.
        actual: u32,
    },
    /// A committed complete decision forbids a later repeat iteration.
    RepeatAlreadyComplete,
    /// The linked child is active or ambiguous and cannot be silently duplicated.
    NestedJobChildUnresolved {
        /// Linked child attempt that requires completion or explicit recovery.
        child_execution_id: JobExecutionId,
        /// Durable status preventing a new child attempt.
        status: BatchStatus,
    },
    /// Recovery was requested for a state that needs no recovery decision.
    RecoveryNotAllowed {
        /// Rejected execution.
        id: JobExecutionId,
        /// Durable status observed under lock.
        status: BatchStatus,
    },
    /// A different process token is already recorded for the execution.
    ExecutionOwned {
        /// Execution that remains owned by another process token.
        id: JobExecutionId,
    },
    /// Ownership was requested outside the newly-created `STARTING` boundary.
    ExecutionOwnershipNotAllowed {
        /// Execution that was not claimable.
        id: JobExecutionId,
        /// Durable status observed under lock.
        status: BatchStatus,
    },
    /// A domain value could not be constructed.
    Domain(DomainError),
    /// An injected identifier source failed.
    Identifier(IdGenerationError),
    /// A lifecycle or optimistic-version rule rejected an update.
    Lifecycle(LifecycleError),
    /// A purge candidate changed after its plan was produced.
    ///
    /// Nothing was deleted. A new plan observes the remaining candidates.
    RetentionPlanStale,
    /// The adapter does not provide a required repository capability.
    UnsupportedCapability {
        /// The capability the caller required.
        capability: RepositoryCapability,
    },
    /// Another committed unit of work invalidated this snapshot.
    ConcurrentModification,
    /// The repository transaction was definitively aborted before commit.
    ///
    /// No durable mutation from this transaction is visible. Callers may start
    /// a fresh unit of work; this is distinct from an optimistic conflict and
    /// from an ambiguous commit acknowledgement.
    TransactionAborted,
    /// A commit failed after the durable store may have made it visible.
    ///
    /// Callers must inspect durable metadata through a new healthy unit of
    /// work before deciding whether to retry.
    CommitOutcomeUnknown,
    /// The repository is unavailable because of an infrastructure failure.
    Unavailable,
}

impl fmt::Display for RepositoryError {
    #[allow(clippy::too_many_lines)]
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SchemaUninitialized => formatter.write_str("metadata schema is not initialized"),
            Self::MigrationRequired { current, supported } => write!(
                formatter,
                "metadata schema version {current} requires migration to {supported}"
            ),
            Self::NewerSchema { current, supported } => write!(
                formatter,
                "metadata schema version {current} is newer than supported version {supported}"
            ),
            Self::IdentifierOutOfRange { kind, value } => {
                write!(
                    formatter,
                    "{kind} identifier {value} exceeds the adapter durable range"
                )
            }
            Self::JobInstanceNotFound { id } => {
                write!(formatter, "job instance {id} was not found")
            }
            Self::JobExecutionNotFound { id } => {
                write!(formatter, "job execution {id} was not found")
            }
            Self::StepExecutionNotFound { id } => {
                write!(formatter, "step execution {id} was not found")
            }
            Self::StepPartitionNotFound { id } => {
                write!(formatter, "step partition {id} was not found")
            }
            Self::EmptyPartitionPlan => {
                formatter.write_str("partition plan must contain at least one entry")
            }
            Self::PartitionPlanTooLarge { max } => {
                write!(formatter, "partition plan exceeds {max} entries")
            }
            Self::DuplicatePartitionKey => {
                formatter.write_str("partition plan contains a duplicate key")
            }
            Self::PartitionPlanExists { step_execution_id } => write!(
                formatter,
                "step execution {step_execution_id} already has a partition plan"
            ),
            Self::PartitionPlanNotCommitted { step_execution_id } => write!(
                formatter,
                "step execution {step_execution_id} partition plan must commit before assignment"
            ),
            Self::PartitionUpdateNotAllowed { id, status } => write!(
                formatter,
                "step partition {id} cannot be updated from {status}"
            ),
            Self::PartitionWorkerMismatch {
                partition_id,
                worker_step_execution_id,
            } => write!(
                formatter,
                "worker step execution {worker_step_execution_id} does not belong to partition {partition_id}"
            ),
            Self::PartitionWorkerAlreadyAssigned {
                worker_step_execution_id,
            } => write!(
                formatter,
                "worker step execution {worker_step_execution_id} is already assigned to a partition"
            ),
            Self::PartitionWorkerStale {
                partition_id,
                worker_step_execution_id,
            } => write!(
                formatter,
                "worker step execution {worker_step_execution_id} is not the current worker for partition {partition_id}"
            ),
            Self::PartitionParentNotActive {
                step_execution_id,
                status,
            } => write!(
                formatter,
                "partition parent step execution {step_execution_id} cannot mutate children from {status}"
            ),
            Self::PartitionAggregationIncomplete {
                step_execution_id,
                status,
            } => write!(
                formatter,
                "step execution {step_execution_id} cannot aggregate a child in {status}"
            ),
            Self::PartitionStateCorrupt => {
                formatter.write_str("durable partition state is unusable and no work may begin")
            }
            Self::DuplicateIdentifier { kind, value } => {
                write!(formatter, "{kind} identifier {value} already exists")
            }
            Self::CompletedInstance { id } => {
                write!(formatter, "job instance {id} is already completed")
            }
            Self::AbandonedInstance { id } => {
                write!(formatter, "job instance {id} is abandoned")
            }
            Self::ExecutionAlreadyActive {
                instance_id,
                execution_id,
                status,
            } => write!(
                formatter,
                "job instance {instance_id} already has execution {execution_id} in {status}"
            ),
            Self::DefinitionDrift { job_name, revision } => write!(
                formatter,
                "job {job_name} definition revision {} has drifted",
                revision.as_str()
            ),
            Self::DefinitionNotRegistered { job_name, revision } => write!(
                formatter,
                "job {job_name} definition revision {} is not registered",
                revision.as_str()
            ),
            Self::DefinitionArtifactDrift { job_name, revision } => write!(
                formatter,
                "job {job_name} definition revision {} is already bound to another artifact",
                revision.as_str()
            ),
            Self::DefinitionRegistryStateCorrupt => {
                formatter.write_str("durable definition registry state is corrupt")
            }
            Self::ForkInstanceCollision { id } => {
                write!(formatter, "fork target instance {id} already exists")
            }
            Self::ForkOperationConflict => {
                formatter.write_str("fork operation conflicts with immutable lineage")
            }
            Self::ForkSourceStale => formatter.write_str("fork source execution is stale"),
            Self::ForkSourceNotTerminal => formatter.write_str("fork source is not terminal"),
            Self::ForkStateCorrupt => {
                formatter.write_str("fork source state is corrupt or unbounded")
            }
            Self::ForkTransformRejected => formatter.write_str("fork context transform rejected"),
            Self::DefinitionJobMismatch { expected, actual } => write!(
                formatter,
                "definition for job {actual} cannot be used for job {expected}"
            ),
            Self::IncompatibleDefinition { instance_id } => write!(
                formatter,
                "job instance {instance_id} has no direct compatible definition"
            ),
            Self::UnsupportedManifestVersion { format } => {
                write!(
                    formatter,
                    "definition manifest format {format} is unsupported"
                )
            }
            Self::DefinitionUpgradeFailed => {
                formatter.write_str("definition upgrade state transformation failed")
            }
            Self::InvalidDefinitionUpgrade { execution_id } => write!(
                formatter,
                "definition upgrade for execution {execution_id} is incomplete"
            ),
            Self::DefinitionUpgradeConflict { job_name } => {
                write!(formatter, "job {job_name} definition upgrade conflicts")
            }
            Self::RestartStateNotFound {
                execution_id,
                step_name,
            } => write!(
                formatter,
                "restart execution {execution_id} has no durable source for step {step_name}"
            ),
            Self::FaultStateCorrupt => {
                formatter.write_str("durable fault state is unusable and no work may begin")
            }
            Self::StartLimitExceeded {
                instance_id,
                node_id,
                limit,
            } => write!(
                formatter,
                "job instance {instance_id} exhausted start limit {} for node {}",
                limit.get(),
                node_id.as_str()
            ),
            Self::FlowStateCorrupt => {
                formatter.write_str("durable flow history is unusable and no work may begin")
            }
            Self::NestedJobStateCorrupt => formatter
                .write_str("durable nested-job state is unusable and no child work may begin"),
            Self::ScopeResolutionStateCorrupt => formatter.write_str(
                "durable scope-resolution state is unusable and no scoped work may begin",
            ),
            Self::RepeatStateCorrupt => formatter
                .write_str("durable repeat state is unusable and no repeated work may begin"),
            Self::RepeatOrdinalConflict { expected, actual } => write!(
                formatter,
                "repeat commit ordinal {actual} does not match required ordinal {expected}"
            ),
            Self::RepeatAlreadyComplete => {
                formatter.write_str("repeat is already durably complete and cannot advance")
            }
            Self::NestedJobChildUnresolved {
                child_execution_id,
                status,
            } => write!(
                formatter,
                "nested child execution {child_execution_id} in {status} requires completion or recovery"
            ),
            Self::RecoveryNotAllowed { id, status } => {
                write!(
                    formatter,
                    "job execution {id} in {status} cannot be recovered"
                )
            }
            Self::ExecutionOwned { id } => {
                write!(formatter, "job execution {id} is owned by another process")
            }
            Self::ExecutionOwnershipNotAllowed { id, status } => write!(
                formatter,
                "job execution {id} in {status} cannot acquire process ownership"
            ),
            Self::Domain(error) => write!(formatter, "invalid repository domain value: {error}"),
            Self::Identifier(error) => write!(formatter, "identifier generation failed: {error}"),
            Self::Lifecycle(error) => error.fmt(formatter),
            Self::RetentionPlanStale => {
                formatter.write_str("the purge plan is stale and nothing was deleted")
            }
            Self::UnsupportedCapability { capability } => {
                write!(formatter, "the adapter does not support {capability}")
            }
            Self::ConcurrentModification => {
                formatter.write_str("repository unit of work is based on a stale snapshot")
            }
            Self::TransactionAborted => {
                formatter.write_str("repository transaction was aborted before commit")
            }
            Self::CommitOutcomeUnknown => formatter
                .write_str("commit outcome is unknown; inspect durable metadata before recovery"),
            Self::Unavailable => formatter.write_str("repository is unavailable"),
        }
    }
}

/// Applies one partition aggregate to its parent step execution.
///
/// # Errors
///
/// Returns [`RepositoryError::Lifecycle`] when the parent cannot take the
/// aggregated transition.
#[doc(hidden)]
pub fn aggregate_partition_parent(
    parent: &StepExecution,
    expected_version: ExecutionVersion,
    aggregate: &PartitionAggregate,
    transitioned_at: SystemTime,
    failure: Option<FailureSummary>,
) -> Result<StepExecution, RepositoryError> {
    let transition = if aggregate.status() == BatchStatus::Failed {
        LifecycleTransition::failed(
            transitioned_at,
            failure.ok_or(LifecycleError::FailedTransitionMissingFailure)?,
        )
    } else {
        LifecycleTransition::new(aggregate.status(), transitioned_at)
    };
    let mut transitioned = parent.clone();
    transitioned.transition(expected_version, transition)?;
    let metadata = ExecutionMetadata::new(
        aggregate.status(),
        aggregate.exit_status().clone(),
        transitioned.metadata().timestamps(),
        aggregate.counts(),
        transitioned.metadata().failure(),
    )?;
    Ok(StepExecution::from_snapshot(
        transitioned.id(),
        transitioned.job_execution_id(),
        transitioned.step_name().clone(),
        metadata,
        transitioned.version(),
    ))
}

/// Maps one partition aggregation failure onto its repository error.
#[doc(hidden)]
#[must_use]
pub fn map_partition_aggregation(
    step_execution_id: StepExecutionId,
    error: PartitionAggregationError,
) -> RepositoryError {
    match error {
        PartitionAggregationError::Incomplete { status } => {
            RepositoryError::PartitionAggregationIncomplete {
                step_execution_id,
                status,
            }
        }
        PartitionAggregationError::CountExhausted => {
            RepositoryError::Lifecycle(LifecycleError::CountExhausted)
        }
        PartitionAggregationError::EmptyPlan
        | PartitionAggregationError::PlanTooLarge { .. }
        | PartitionAggregationError::DuplicateKey => RepositoryError::PartitionStateCorrupt,
    }
}

impl Error for RepositoryError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Domain(error) => Some(error),
            Self::Identifier(error) => Some(error),
            Self::Lifecycle(error) => Some(error),
            _ => None,
        }
    }
}

impl From<DomainError> for RepositoryError {
    fn from(error: DomainError) -> Self {
        Self::Domain(error)
    }
}

impl From<IdGenerationError> for RepositoryError {
    fn from(error: IdGenerationError) -> Self {
        Self::Identifier(error)
    }
}

impl From<LifecycleError> for RepositoryError {
    fn from(error: LifecycleError) -> Self {
        Self::Lifecycle(error)
    }
}

#[cfg(test)]
mod error_tests {
    use std::error::Error as _;

    use super::RepositoryError;

    #[test]
    fn transaction_aborted_is_a_source_free_known_not_committed_outcome() {
        let error = RepositoryError::TransactionAborted;

        assert_eq!(
            error.to_string(),
            "repository transaction was aborted before commit"
        );
        assert!(error.source().is_none());
        assert_ne!(error, RepositoryError::ConcurrentModification);
        assert_ne!(error, RepositoryError::CommitOutcomeUnknown);
        assert_ne!(error, RepositoryError::Unavailable);
    }
}
