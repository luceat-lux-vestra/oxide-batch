use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use oxide_batch_repository::{
    PartitionMutationError, ScopeResolutionProvenance, ScopeResolutionSource,
    aggregate_partition_parent, map_partition_aggregation, recovered_execution,
    recovered_step_execution,
};

use crate::{
    ActorRef, BatchStatus, CursorKey, DefinitionDescriptor, DefinitionIdentity,
    DefinitionRegistration, DefinitionRevision, DefinitionRevisionProjection, DefinitionStateKind,
    DefinitionStateTransform, DefinitionUpgrade, DefinitionUpgradeExecution,
    DefinitionUpgradeProjection, DurableStateKind, ExecutionAttempt, ExecutionContext,
    ExecutionCounts, ExecutionMetadata, ExecutionTimestamps, ExecutionVersion, ExitStatus,
    ExplorerError, ExplorerQuery, ExplorerRepository, FlowDecision, FlowDecisionId,
    FlowDecisionRequest, FlowStepState, FlowTransitionKind, ForkLineage, ForkLineageProjection,
    IdentifierKind, JobExecution, JobExecutionId, JobExecutionProjection, JobInstance,
    JobInstanceId, JobInstanceKey, JobInstanceProjection, JobName, JobParameters, LifecycleError,
    LifecycleTransition, MAX_PARTITIONS, NestedJobLink, NestedJobLinkProjection,
    NestedJobLinkRequest, NestedJobTerminalObservation, NodeId, OperationId, OperatorAction,
    OperatorRecord, OperatorRecordDraft, OperatorRequestId, OwnerObservation, OwnerToken,
    ParameterDescriptor, ParameterName, PartitionPlanEntry, PartitionResult, PurgeCandidate,
    PurgeCounts, PurgePlan, PurgePlanRequest, PurgeSurvey, QueryWindow, ReasonCode,
    RecoveryDecisionId, RecoveryRepository, RecoverySnapshot, RecoveryStepEvidence,
    RepeatCommitRequest, RepeatDecision, RepeatExecution, RepeatId, RepeatLineage, RepeatOrdinal,
    RepeatStateProjection, RestartControlDescriptor, RestartPolicy, RetentionAction,
    RetentionActionId, RetentionHold, RetentionRecord, RetentionRecordDraft, ScopeKind,
    ScopeResolutionProjection, ScopedComponentId, StartLimit, StateEnvelopeDescriptor, StateLimits,
    StepExecution, StepExecutionId, StepExecutionProjection, StepName, StepPartition,
    StepPartitionId, StepPartitionProjection,
};
use crate::{
    BoxFuture, Clock, IdGenerator, JobInstanceSelection, JobRepository, RecoveryDecision,
    RecoveryRequest, RecoveryResult, RepositoryCapability, RepositoryDescriptor, RepositoryError,
    RepositoryUnitOfWork,
};

/// Deterministic, process-local reference implementation of [`JobRepository`].
///
/// Each unit of work operates on an isolated snapshot and publishes it with a
/// repository-wide compare-and-swap commit. Concurrent commits therefore have
/// one winner; losers receive [`RepositoryError::ConcurrentModification`] and
/// can retry from a fresh snapshot. No state survives process termination.
#[derive(Clone)]
pub struct InMemoryJobRepository {
    state: Arc<Mutex<MemoryState>>,
    clock: Arc<dyn Clock>,
    ids: Arc<dyn IdGenerator>,
    fail_next_partition_aggregate_commit: Arc<AtomicBool>,
    fail_next_partition_publication: Arc<AtomicBool>,
    reject_next_flow_step_start: Arc<AtomicBool>,
    fail_next_job_terminal_commit: Arc<AtomicUsize>,
    lose_next_job_terminal_ack: Arc<AtomicBool>,
    terminal_ack_loss_observed: Arc<AtomicBool>,
    observe_terminal_step_reload: Arc<AtomicBool>,
    terminal_step_reload: Arc<Mutex<Option<StepExecution>>>,
    stale_terminal_ack_read: Arc<AtomicBool>,
    stale_step_read: Arc<Mutex<Option<StepExecution>>>,
    stale_step_read_ready: Arc<AtomicBool>,
    stale_step_read_observed: Arc<AtomicBool>,
    reject_terminal_ack_inspection: Arc<AtomicBool>,
    reject_next_begin: Arc<AtomicBool>,
    fail_next_step_terminal_commit: Arc<AtomicBool>,
    lose_next_step_terminal_ack: Arc<AtomicBool>,
    fail_next_repeat_commit: Arc<AtomicBool>,
    fail_next_fork_commit: Arc<AtomicBool>,
}

impl InMemoryJobRepository {
    /// Constructs an empty repository with explicitly injected time and IDs.
    #[must_use]
    pub fn new(clock: Arc<dyn Clock>, ids: Arc<dyn IdGenerator>) -> Self {
        Self {
            state: Arc::new(Mutex::new(MemoryState::default())),
            clock,
            ids,
            fail_next_partition_aggregate_commit: Arc::new(AtomicBool::new(false)),
            fail_next_partition_publication: Arc::new(AtomicBool::new(false)),
            reject_next_flow_step_start: Arc::new(AtomicBool::new(false)),
            fail_next_job_terminal_commit: Arc::new(AtomicUsize::new(0)),
            lose_next_job_terminal_ack: Arc::new(AtomicBool::new(false)),
            terminal_ack_loss_observed: Arc::new(AtomicBool::new(false)),
            observe_terminal_step_reload: Arc::new(AtomicBool::new(false)),
            terminal_step_reload: Arc::new(Mutex::new(None)),
            stale_terminal_ack_read: Arc::new(AtomicBool::new(false)),
            stale_step_read: Arc::new(Mutex::new(None)),
            stale_step_read_ready: Arc::new(AtomicBool::new(false)),
            stale_step_read_observed: Arc::new(AtomicBool::new(false)),
            reject_terminal_ack_inspection: Arc::new(AtomicBool::new(false)),
            reject_next_begin: Arc::new(AtomicBool::new(false)),
            fail_next_step_terminal_commit: Arc::new(AtomicBool::new(false)),
            lose_next_step_terminal_ack: Arc::new(AtomicBool::new(false)),
            fail_next_repeat_commit: Arc::new(AtomicBool::new(false)),
            fail_next_fork_commit: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Injects one lost commit response after the next partition aggregate is published.
    ///
    /// This deterministic failure fixture is intended for conformance tests of
    /// fresh-state inspection after an ambiguous repository commit.
    pub fn inject_next_partition_aggregate_commit_unknown(&self) {
        self.fail_next_partition_aggregate_commit
            .store(true, Ordering::Release);
    }

    /// Rejects the next worker result publication before mutation.
    pub fn inject_next_partition_publication_failure(&self) {
        self.fail_next_partition_publication
            .store(true, Ordering::Release);
    }

    /// Injects one start-limit rejection at the next flow-step admission.
    ///
    /// This fault fixture isolates the runtime's sibling-error arbitration
    /// from the independent historical start-count enforcement.
    pub fn inject_next_flow_step_start_limit(&self) {
        self.reject_next_flow_step_start
            .store(true, Ordering::Release);
    }

    /// Rejects the next terminal job commit before publishing its snapshot.
    pub fn inject_next_job_terminal_commit_failure(&self) {
        self.fail_next_job_terminal_commit
            .store(1, Ordering::Release);
    }

    /// Rejects the second staged terminal job commit reaching this fixture.
    ///
    /// Allows a nested child to commit before rejecting its parent's write.
    pub fn inject_second_job_terminal_commit_failure(&self) {
        self.fail_next_job_terminal_commit
            .store(2, Ordering::Release);
    }

    /// Publishes the next terminal job but loses its commit acknowledgment.
    pub fn inject_next_job_terminal_commit_unknown(&self) {
        self.lose_next_job_terminal_ack
            .store(true, Ordering::Release);
    }

    /// Whether a terminal job or step acknowledgement has actually been lost.
    ///
    /// Intended for independent fault-injection assertions on a fresh repository.
    #[must_use]
    pub fn terminal_ack_loss_observed(&self) -> bool {
        self.terminal_ack_loss_observed.load(Ordering::Acquire)
    }

    /// Enables terminal by-ID read observation for a sequential test.
    pub fn observe_terminal_step_reloads(&self) {
        self.observe_terminal_step_reload
            .store(true, Ordering::Release);
    }

    /// Last terminal step returned by a by-ID read on this reference store.
    ///
    /// Test observation only; reads of logical history are not included.
    #[must_use]
    pub fn observed_terminal_step_reload(&self) -> Option<StepExecution> {
        self.terminal_step_reload
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Loses the next terminal step ACK and returns its pre-commit record
    /// on the next by-ID read of that step. Sequential fault fixture only;
    /// the published state itself remains unchanged.
    pub fn inject_next_step_terminal_ack_mismatch(&self) {
        self.stale_terminal_ack_read.store(true, Ordering::Release);
        self.inject_next_step_terminal_commit_unknown();
    }

    /// Whether the injected stale step record was returned by inspection.
    #[must_use]
    pub fn stale_terminal_ack_read_observed(&self) -> bool {
        self.stale_step_read_observed.load(Ordering::Acquire)
    }

    /// Rejects the next unit of work opened after a terminal ACK is lost.
    ///
    /// Use with a terminal ACK injection in a sequential test; an unrelated
    /// concurrent transaction could otherwise consume the one-shot rejection.
    pub fn inject_next_terminal_ack_inspection_failure(&self) {
        self.reject_terminal_ack_inspection
            .store(true, Ordering::Release);
    }

    /// Rejects the next terminal step commit before publishing its snapshot.
    pub fn inject_next_step_terminal_commit_failure(&self) {
        self.fail_next_step_terminal_commit
            .store(true, Ordering::Release);
    }

    /// Publishes the next terminal step but loses the commit acknowledgment.
    pub fn inject_next_step_terminal_commit_unknown(&self) {
        self.lose_next_step_terminal_ack
            .store(true, Ordering::Release);
    }

    /// Injects one lost commit response after the next repeat iteration is published.
    ///
    /// A fresh unit of work must inspect durable repeat state before retrying.
    pub fn inject_next_repeat_commit_unknown(&self) {
        self.fail_next_repeat_commit.store(true, Ordering::Release);
    }

    /// Simulates a fork commit whose durable outcome is unknown to the caller.
    ///
    /// The staged target and lineage become visible, but the commit reports
    /// `CommitOutcomeUnknown` so the service must read back the exact key.
    pub fn inject_next_fork_commit_unknown(&self) {
        self.fail_next_fork_commit.store(true, Ordering::Release);
    }
}

impl fmt::Debug for InMemoryJobRepository {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = formatter.debug_struct("InMemoryJobRepository");
        match self.state.lock() {
            Ok(state) => debug
                .field("revision", &state.revision)
                .field("job_instance_count", &state.instances_by_id.len())
                .field("job_execution_count", &state.job_executions.len())
                .field("step_execution_count", &state.step_executions.len()),
            Err(_) => debug.field("state", &"<poisoned>"),
        };
        debug.finish_non_exhaustive()
    }
}

impl JobRepository for InMemoryJobRepository {
    fn connection_capacity(&self) -> u32 {
        u32::from(crate::MAX_PARTITION_WORKERS) + 1
    }

    /// The reference adapter implements every capability this milestone
    /// defines. It reports schema version `0` because it holds no durable
    /// metadata schema.
    fn descriptor(&self) -> RepositoryDescriptor {
        RepositoryDescriptor::new(
            0,
            [
                RepositoryCapability::CustomLeafState,
                RepositoryCapability::DefinitionRegistry,
                RepositoryCapability::ExecutionOwnership,
                RepositoryCapability::InstanceHolds,
                RepositoryCapability::NestedJobs,
                RepositoryCapability::ScopeResolution,
                RepositoryCapability::RepeatState,
                RepositoryCapability::OperatorRequests,
                RepositoryCapability::RetentionPurge,
                RepositoryCapability::StepPartitions,
                RepositoryCapability::StopRequests,
            ],
        )
    }

    fn begin<'a>(
        &'a self,
    ) -> BoxFuture<'a, Result<Box<dyn RepositoryUnitOfWork + 'a>, RepositoryError>> {
        Box::pin(async move {
            if self.reject_next_begin.swap(false, Ordering::AcqRel) {
                return Err(RepositoryError::Unavailable);
            }
            let snapshot = self
                .state
                .lock()
                .map_err(|_| RepositoryError::Unavailable)?
                .clone();
            let base_revision = snapshot.revision;
            Ok(Box::new(InMemoryUnitOfWork {
                repository: self,
                base_revision,
                staged: snapshot,
                definition_override: None,
                upgrade_override: None,
                created_partition_plans: BTreeSet::new(),
                aggregated_partition_parent: false,
                terminal_job: TerminalWrite::Absent,
                terminal_step: TerminalWrite::Absent,
                committed_repeat_iteration: false,
                created_fork_lineage: false,
            }) as Box<dyn RepositoryUnitOfWork + 'a>)
        })
    }
}

#[derive(Clone, Debug, Default)]
struct MemoryState {
    revision: u64,
    instances_by_key: BTreeMap<JobInstanceKey, JobInstanceId>,
    instances_by_id: BTreeMap<JobInstanceId, JobInstance>,
    job_executions: BTreeMap<JobExecutionId, JobExecution>,
    job_executions_by_instance: BTreeMap<JobInstanceId, Vec<JobExecutionId>>,
    execution_attempts: BTreeMap<JobExecutionId, ExecutionAttempt>,
    next_execution_attempt_by_instance: BTreeMap<JobInstanceId, u64>,
    job_parameters: BTreeMap<JobExecutionId, JobParameters>,
    scope_resolution_provenance: BTreeMap<
        (
            ScopeKind,
            ScopedComponentId,
            ParameterName,
            JobExecutionId,
            Option<StepExecutionId>,
        ),
        ScopeResolutionProvenance,
    >,
    scope_explorer_order: BTreeMap<
        (
            ScopeKind,
            ScopedComponentId,
            ParameterName,
            JobExecutionId,
            Option<StepExecutionId>,
        ),
        u64,
    >,
    nested_job_links: BTreeMap<(JobExecutionId, NodeId), NestedJobLink>,
    nested_job_links_by_instance: BTreeMap<(JobInstanceId, NodeId), Vec<JobExecutionId>>,
    step_executions: BTreeMap<StepExecutionId, StepExecution>,
    step_executions_by_job: BTreeMap<JobExecutionId, Vec<StepExecutionId>>,
    step_execution_by_logical: BTreeMap<(JobExecutionId, NodeId), StepExecutionId>,
    step_logical_ids: BTreeMap<StepExecutionId, NodeId>,
    step_contexts: BTreeMap<StepExecutionId, ExecutionContext>,
    step_partitions: BTreeMap<StepPartitionId, StepPartition>,
    step_partitions_by_step: BTreeMap<StepExecutionId, Vec<StepPartitionId>>,
    flow_decisions: BTreeMap<FlowDecisionId, FlowDecision>,
    flow_decisions_by_job: BTreeMap<JobExecutionId, Vec<FlowDecisionId>>,
    repeat_executions: BTreeMap<(StepExecutionId, RepeatId), RepeatExecution>,
    recovery_decisions: BTreeMap<JobExecutionId, Vec<RecoveryDecision>>,
    definitions: BTreeMap<(JobName, DefinitionRevision), DefinitionIdentity>,
    definition_registry: BTreeMap<(JobName, DefinitionRevision), DefinitionRegistration>,
    definition_explorer_order: BTreeMap<(JobName, DefinitionRevision), u64>,
    execution_definitions: BTreeMap<JobExecutionId, DefinitionIdentity>,
    definition_upgrades: BTreeMap<(JobName, [u8; 32], [u8; 32]), DefinitionUpgrade>,
    fork_lineages: BTreeMap<OperationId, ForkLineage>,
    fork_job_contexts: BTreeMap<JobExecutionId, ExecutionContext>,
    restart_sources: BTreeMap<JobExecutionId, JobExecutionId>,
    upgrade_sources: BTreeMap<JobExecutionId, JobExecutionId>,
    upgrade_seeds: BTreeMap<(JobExecutionId, NodeId), MemoryUpgradeNodeSeed>,
    job_name_order: BTreeMap<JobName, u64>,
    instance_created_at: BTreeMap<JobInstanceId, SystemTime>,
    execution_updated_at: BTreeMap<JobExecutionId, SystemTime>,
    holds: BTreeMap<JobInstanceId, RetentionHold>,
    stop_requests: BTreeMap<JobExecutionId, SystemTime>,
    owner_tokens: BTreeMap<JobExecutionId, OwnerToken>,
    operator_requests: BTreeMap<OperatorRequestId, OperatorRecord>,
    operator_request_keys: BTreeMap<(&'static str, String), OperatorRequestId>,
    retention_actions: BTreeMap<RetentionActionId, RetentionRecord>,
    retention_action_keys: BTreeMap<(&'static str, String), RetentionActionId>,
}

impl MemoryState {
    fn register_job_name(&mut self, job_name: &JobName) {
        if self.job_name_order.contains_key(job_name) {
            return;
        }
        let next = self
            .job_name_order
            .values()
            .copied()
            .max()
            .map_or(1, |value| value.saturating_add(1));
        self.job_name_order.insert(job_name.clone(), next);
    }

    fn attempt_of(&self, execution: &JobExecution) -> u32 {
        self.execution_attempts
            .get(&execution.id())
            .and_then(|attempt| u32::try_from(attempt.get()).ok())
            .unwrap_or(1)
    }

    fn job_name_of(&self, instance_id: JobInstanceId) -> Option<JobName> {
        self.instances_by_id
            .get(&instance_id)
            .map(|instance| instance.key().job_name().clone())
    }

    fn next_definition_explorer_order(&self) -> u64 {
        self.definition_explorer_order
            .values()
            .copied()
            .max()
            .map_or(1, |value| value.saturating_add(1))
    }

    fn next_scope_explorer_order(&self) -> u64 {
        self.scope_explorer_order
            .values()
            .copied()
            .max()
            .map_or(1, |value| value.saturating_add(1))
    }

    fn definition_descriptor(definition: &DefinitionIdentity) -> DefinitionDescriptor {
        DefinitionDescriptor::new(
            definition.revision().clone(),
            definition.manifest_format(),
            *definition.manifest_digest(),
        )
    }

    fn definition_restart_controls(
        definition: &DefinitionIdentity,
    ) -> Result<(RestartPolicy, Vec<RestartControlDescriptor>), ExplorerError> {
        fn policy(value: Option<&serde_json::Value>) -> Result<RestartPolicy, ExplorerError> {
            match value {
                None => Ok(RestartPolicy::Restartable),
                Some(serde_json::Value::String(value)) if value == "not_restartable" => {
                    Ok(RestartPolicy::NotRestartable)
                }
                _ => Err(ExplorerError::Repository(RepositoryError::FlowStateCorrupt)),
            }
        }

        fn visit(
            value: &serde_json::Value,
            controls: &mut BTreeMap<NodeId, RestartControlDescriptor>,
        ) -> Result<(), ExplorerError> {
            match value {
                serde_json::Value::Object(object) => {
                    if let (Some(id), Some(start)) = (
                        object.get("id").and_then(serde_json::Value::as_str),
                        object.get("start").and_then(serde_json::Value::as_object),
                    ) {
                        let node = NodeId::new(id).map_err(|_| {
                            ExplorerError::Repository(RepositoryError::FlowStateCorrupt)
                        })?;
                        let limit = start
                            .get("start_limit")
                            .and_then(serde_json::Value::as_u64)
                            .and_then(|value| u32::try_from(value).ok())
                            .ok_or(ExplorerError::Repository(RepositoryError::FlowStateCorrupt))?;
                        let allow = start
                            .get("allow_start_if_complete")
                            .and_then(serde_json::Value::as_bool)
                            .ok_or(ExplorerError::Repository(RepositoryError::FlowStateCorrupt))?;
                        let restart = policy(start.get("restart_policy"))?;
                        if controls
                            .insert(
                                node.clone(),
                                RestartControlDescriptor::new(node, limit, allow, restart),
                            )
                            .is_some()
                        {
                            return Err(ExplorerError::Repository(
                                RepositoryError::FlowStateCorrupt,
                            ));
                        }
                    }
                    for child in object.values() {
                        visit(child, controls)?;
                    }
                }
                serde_json::Value::Array(values) => {
                    for child in values {
                        visit(child, controls)?;
                    }
                }
                _ => {}
            }
            Ok(())
        }

        let document = serde_json::from_slice::<serde_json::Value>(definition.canonical_manifest())
            .map_err(|_| ExplorerError::Repository(RepositoryError::FlowStateCorrupt))?;
        let object = document
            .as_object()
            .ok_or(ExplorerError::Repository(RepositoryError::FlowStateCorrupt))?;
        let job_policy = policy(object.get("restart_policy"))?;
        let mut controls = BTreeMap::new();
        visit(&document, &mut controls)?;
        Ok((job_policy, controls.into_values().collect()))
    }

    fn definition_revision_projection(
        &self,
        key: &(JobName, DefinitionRevision),
        registration: &DefinitionRegistration,
    ) -> Result<DefinitionRevisionProjection, ExplorerError> {
        let order = self
            .definition_explorer_order
            .get(key)
            .copied()
            .ok_or(ExplorerError::Repository(RepositoryError::FlowStateCorrupt))?;
        let (restart_policy, restart_controls) =
            Self::definition_restart_controls(registration.definition())?;
        Ok(DefinitionRevisionProjection::new(
            order,
            registration.job_name().clone(),
            registration.artifact().clone(),
            Self::definition_descriptor(registration.definition()),
            restart_policy,
            restart_controls,
        ))
    }

    fn definition_upgrade_projection(
        &self,
        job_name: &JobName,
        upgrade: &DefinitionUpgrade,
    ) -> Result<(u64, u64, DefinitionUpgradeProjection), ExplorerError> {
        let source_key = (job_name.clone(), upgrade.from().revision().clone());
        let target_key = (job_name.clone(), upgrade.to().revision().clone());
        let source_order = self
            .definition_explorer_order
            .get(&source_key)
            .copied()
            .ok_or(ExplorerError::Repository(RepositoryError::FlowStateCorrupt))?;
        let target_order = self
            .definition_explorer_order
            .get(&target_key)
            .copied()
            .ok_or(ExplorerError::Repository(RepositoryError::FlowStateCorrupt))?;
        Ok((
            source_order,
            target_order,
            DefinitionUpgradeProjection::new(
                source_order,
                target_order,
                job_name.clone(),
                upgrade.key().clone(),
                upgrade.revision().cloned(),
                Self::definition_descriptor(upgrade.from()),
                Self::definition_descriptor(upgrade.to()),
                upgrade.step_mapping().len(),
                upgrade.node_mapping().len(),
                upgrade.transforms().len(),
            ),
        ))
    }

    fn fork_lineage_projection(lineage: &ForkLineage) -> ForkLineageProjection {
        ForkLineageProjection::new(
            lineage.source_execution_id(),
            lineage.source_version(),
            *lineage.source_definition_digest(),
            *lineage.source_state_digest(),
            Self::definition_descriptor(lineage.target().definition()),
            lineage.target().artifact().clone(),
            lineage.target_instance_id(),
            lineage.target_execution_id(),
            *lineage.target_parameters_digest(),
            lineage.context_transform().is_some(),
        )
    }

    fn nested_job_link_projection(link: &NestedJobLink) -> NestedJobLinkProjection {
        NestedJobLinkProjection::new(
            link.parent_job_instance_id(),
            link.parent_job_execution_id(),
            link.node_id().clone(),
            Self::definition_descriptor(link.child_definition()),
            link.child_job_instance_id(),
            link.child_job_execution_id(),
            link.linked_at(),
            link.terminal().cloned(),
        )
    }

    fn repeat_state_projection(repeat: &RepeatExecution) -> RepeatStateProjection {
        RepeatStateProjection::new(
            repeat.job_instance_id(),
            repeat.node_id().clone(),
            repeat.definition_node_id().clone(),
            repeat.step_execution_id(),
            repeat.repeat_id().clone(),
            repeat.lineage().clone(),
            repeat.ordinal().get(),
            StateEnvelopeDescriptor::new(
                DurableStateKind::ExecutionContext,
                repeat.state().format_version(),
                repeat.state().schema_id().clone(),
                repeat.state().schema_version(),
                repeat.state().encoded_len(),
            ),
            repeat.decision(),
            *repeat.plan_fingerprint(),
        )
    }

    fn job_execution_projection(
        &self,
        execution: &JobExecution,
    ) -> Result<JobExecutionProjection, ExplorerError> {
        let job_name =
            self.job_name_of(execution.job_instance_id())
                .ok_or(ExplorerError::Repository(
                    RepositoryError::JobInstanceNotFound {
                        id: execution.job_instance_id(),
                    },
                ))?;
        let definition = self
            .execution_definitions
            .get(&execution.id())
            .map(|definition| {
                DefinitionDescriptor::new(
                    definition.revision().clone(),
                    definition.manifest_format(),
                    *definition.manifest_digest(),
                )
            });
        Ok(JobExecutionProjection::new(
            execution.id(),
            execution.job_instance_id(),
            job_name,
            self.attempt_of(execution),
            execution.metadata().status(),
            execution.metadata().exit_status().clone(),
            execution.metadata().counts(),
            execution.version(),
            execution.metadata().timestamps(),
            self.execution_updated_at
                .get(&execution.id())
                .copied()
                .unwrap_or_else(|| updated_at(execution)),
            execution.metadata().failure(),
            definition,
            None,
            self.stop_requests.get(&execution.id()).copied(),
            false,
        ))
    }

    fn job_instance_projection(&self, instance: &JobInstance) -> JobInstanceProjection {
        let key = instance.key();
        let parameters = key
            .identifying_fields()
            .map(|(name, kind)| ParameterDescriptor::new(name.clone(), kind, true))
            .collect();
        JobInstanceProjection::new(
            instance.id(),
            key.job_name().clone(),
            key.digest(),
            parameters,
            self.instance_created_at.get(&instance.id()).copied(),
            self.holds.get(&instance.id()).cloned(),
        )
    }

    fn step_execution_projection(&self, execution: &StepExecution) -> StepExecutionProjection {
        StepExecutionProjection::new(
            execution.id(),
            execution.job_execution_id(),
            execution.step_name().clone(),
            self.step_logical_ids.get(&execution.id()).cloned(),
            execution.metadata().status(),
            execution.metadata().exit_status().clone(),
            execution.metadata().counts(),
            execution.version(),
            execution.metadata().timestamps(),
            execution.metadata().failure(),
            None,
            None,
        )
    }
}

fn updated_at(execution: &JobExecution) -> SystemTime {
    let timestamps = execution.metadata().timestamps();
    timestamps
        .ended_at()
        .or_else(|| timestamps.started_at())
        .unwrap_or_else(|| timestamps.created_at())
}

#[derive(Clone, Debug)]
struct MemoryScopeSeed {
    scope: ScopeKind,
    component: ScopedComponentId,
    input: ParameterName,
    source: ScopeResolutionSource,
}

#[derive(Clone, Debug)]
struct MemoryUpgradeNodeSeed {
    source_step_execution_id: StepExecutionId,
    counts: ExecutionCounts,
    context: Option<ExecutionContext>,
    repeats: Vec<RepeatExecution>,
    scope: Vec<MemoryScopeSeed>,
}

#[derive(Clone, Copy)]
enum TerminalWrite {
    Absent,
    Staged,
}

struct InMemoryUnitOfWork<'repository> {
    repository: &'repository InMemoryJobRepository,
    base_revision: u64,
    staged: MemoryState,
    definition_override: Option<DefinitionIdentity>,
    upgrade_override: Option<DefinitionUpgradeExecution>,
    created_partition_plans: BTreeSet<StepExecutionId>,
    aggregated_partition_parent: bool,
    terminal_job: TerminalWrite,
    terminal_step: TerminalWrite,
    committed_repeat_iteration: bool,
    created_fork_lineage: bool,
}

impl InMemoryUnitOfWork<'_> {
    fn create_starting_metadata(&self) -> Result<ExecutionMetadata, RepositoryError> {
        let created_at = self.repository.clock.now();
        let timestamps = ExecutionTimestamps::new(created_at, None, None)?;
        ExecutionMetadata::new(
            BatchStatus::Starting,
            ExitStatus::unknown(),
            timestamps,
            ExecutionCounts::default(),
            None,
        )
        .map_err(RepositoryError::from)
    }

    fn upgrade_transform<'a>(
        upgrade: &'a DefinitionUpgradeExecution,
        source_node: &NodeId,
        kind: DefinitionStateKind,
        state_id: Option<&str>,
    ) -> Result<Option<&'a DefinitionStateTransform>, RepositoryError> {
        let mut matches = upgrade.upgrade().transforms().iter().filter(|transform| {
            transform.source_node() == source_node
                && transform.kind() == kind
                && state_id.is_none_or(|id| transform.state_id().as_str() == id)
        });
        let selected = matches.next();
        if matches.next().is_some() {
            return Err(RepositoryError::DefinitionUpgradeFailed);
        }
        Ok(selected)
    }

    fn transform_context(
        upgrade: &DefinitionUpgradeExecution,
        transform: &DefinitionStateTransform,
        source: &ExecutionContext,
    ) -> Result<ExecutionContext, RepositoryError> {
        if source.schema_id() != transform.source_schema()
            || source.schema_version() != transform.source_version()
        {
            return Err(RepositoryError::DefinitionUpgradeFailed);
        }
        let implementation = upgrade
            .transformer(transform)
            .ok_or(RepositoryError::DefinitionUpgradeFailed)?;
        let source_payload = source
            .payload_json()
            .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
        let target_payload = implementation
            .apply(&source_payload)
            .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
        let payload: serde_json::Value = serde_json::from_slice(&target_payload)
            .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
        if !payload.is_object() {
            return Err(RepositoryError::DefinitionUpgradeFailed);
        }
        let envelope = serde_json::json!({
            "format": "oxide-batch.execution-context",
            "format_version": 1,
            "schema": transform.target_schema().as_str(),
            "schema_version": transform.target_version().get(),
            "payload": payload,
        });
        let bytes =
            serde_json::to_vec(&envelope).map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
        ExecutionContext::from_json(&bytes, StateLimits::new(1_048_576, 64).unwrap_or_default())
            .map_err(|_| RepositoryError::DefinitionUpgradeFailed)
    }

    fn build_scope_seeds(
        &self,
        owner_job_execution_id: JobExecutionId,
        owner_step_execution_id: Option<StepExecutionId>,
        upgrade: &DefinitionUpgradeExecution,
    ) -> Result<Vec<MemoryScopeSeed>, RepositoryError> {
        self.staged
            .scope_resolution_provenance
            .values()
            .filter(|entry| {
                entry.owner_job_execution_id() == owner_job_execution_id
                    && entry.owner_step_execution_id() == owner_step_execution_id
            })
            .map(|entry| {
                let source = match entry.source() {
                    ScopeResolutionSource::JobParameter {
                        job_execution_id,
                        parameter,
                    } => ScopeResolutionSource::JobParameter {
                        job_execution_id: *job_execution_id,
                        parameter: parameter.clone(),
                    },
                    ScopeResolutionSource::JobContext {
                        job_execution_id,
                        execution_version,
                        schema,
                        schema_version,
                        path,
                    } => ScopeResolutionSource::JobContext {
                        job_execution_id: *job_execution_id,
                        execution_version: *execution_version,
                        schema: schema.clone(),
                        schema_version: *schema_version,
                        path: path.clone(),
                    },
                    ScopeResolutionSource::StepContext {
                        node,
                        step_execution_id,
                        execution_version,
                        schema,
                        schema_version,
                        path,
                    } => {
                        if owner_step_execution_id.is_none() && step_execution_id.is_some() {
                            return Err(RepositoryError::DefinitionUpgradeFailed);
                        }
                        let target_node = upgrade
                            .upgrade()
                            .node_mapping()
                            .get(node)
                            .ok_or(RepositoryError::DefinitionUpgradeFailed)?
                            .clone();
                        let (schema, schema_version) = match Self::upgrade_transform(
                            upgrade,
                            node,
                            DefinitionStateKind::ExecutionContext,
                            None,
                        )? {
                            Some(transform) => (
                                transform.target_schema().clone(),
                                transform.target_version(),
                            ),
                            None => (schema.clone(), *schema_version),
                        };
                        ScopeResolutionSource::StepContext {
                            node: target_node,
                            step_execution_id: *step_execution_id,
                            execution_version: *execution_version,
                            schema,
                            schema_version,
                            path: path.clone(),
                        }
                    }
                    ScopeResolutionSource::Framework {
                        source,
                        job_execution_id,
                        step_execution_id,
                    } => ScopeResolutionSource::Framework {
                        source: *source,
                        job_execution_id: *job_execution_id,
                        step_execution_id: *step_execution_id,
                    },
                    _ => return Err(RepositoryError::DefinitionUpgradeFailed),
                };
                Ok(MemoryScopeSeed {
                    scope: entry.scope(),
                    component: entry.component().clone(),
                    input: entry.input().clone(),
                    source,
                })
            })
            .collect()
    }

    fn resolve_scope_seed_source(
        &self,
        job_execution_id: JobExecutionId,
        owner_step_execution_id: Option<StepExecutionId>,
        source: &ScopeResolutionSource,
    ) -> Result<ScopeResolutionSource, RepositoryError> {
        match source {
            ScopeResolutionSource::JobParameter {
                job_execution_id,
                parameter,
            } => Ok(ScopeResolutionSource::JobParameter {
                job_execution_id: *job_execution_id,
                parameter: parameter.clone(),
            }),
            ScopeResolutionSource::JobContext {
                job_execution_id,
                execution_version,
                schema,
                schema_version,
                path,
            } => Ok(ScopeResolutionSource::JobContext {
                job_execution_id: *job_execution_id,
                execution_version: *execution_version,
                schema: schema.clone(),
                schema_version: *schema_version,
                path: path.clone(),
            }),
            ScopeResolutionSource::StepContext {
                node,
                step_execution_id,
                schema,
                schema_version,
                path,
                ..
            } => {
                let (step_execution_id, execution_version) = if step_execution_id.is_some() {
                    let source_id = self
                        .staged
                        .step_executions_by_job
                        .get(&job_execution_id)
                        .into_iter()
                        .flatten()
                        .rev()
                        .find(|id| self.staged.step_logical_ids.get(id) == Some(node))
                        .copied()
                        .ok_or(RepositoryError::DefinitionUpgradeFailed)?;
                    let source = self
                        .staged
                        .step_executions
                        .get(&source_id)
                        .ok_or(RepositoryError::DefinitionUpgradeFailed)?;
                    (Some(source_id), Some(source.version()))
                } else {
                    (None, None)
                };
                Ok(ScopeResolutionSource::StepContext {
                    node: node.clone(),
                    step_execution_id,
                    execution_version,
                    schema: schema.clone(),
                    schema_version: *schema_version,
                    path: path.clone(),
                })
            }
            ScopeResolutionSource::Framework { source, .. } => {
                Ok(ScopeResolutionSource::Framework {
                    source: *source,
                    job_execution_id,
                    step_execution_id: owner_step_execution_id,
                })
            }
            _ => Err(RepositoryError::DefinitionUpgradeFailed),
        }
    }

    fn materialize_scope_seeds(
        &mut self,
        job_execution_id: JobExecutionId,
        owner_step_execution_id: Option<StepExecutionId>,
        seeds: &[MemoryScopeSeed],
    ) -> Result<(), RepositoryError> {
        let mut entries = Vec::with_capacity(seeds.len());
        for seed in seeds {
            let source = self.resolve_scope_seed_source(
                job_execution_id,
                owner_step_execution_id,
                &seed.source,
            )?;
            entries.push(
                ScopeResolutionProvenance::new(
                    seed.scope,
                    seed.component.clone(),
                    seed.input.clone(),
                    job_execution_id,
                    owner_step_execution_id,
                    source,
                )
                .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?,
            );
        }
        for entry in entries {
            let key = (
                entry.scope(),
                entry.component().clone(),
                entry.input().clone(),
                entry.owner_job_execution_id(),
                entry.owner_step_execution_id(),
            );
            self.staged.scope_resolution_provenance.insert(key, entry);
        }
        Ok(())
    }

    fn build_upgrade_seeds(
        &self,
        instance_id: JobInstanceId,
        upgrade: &DefinitionUpgradeExecution,
    ) -> Result<BTreeMap<NodeId, MemoryUpgradeNodeSeed>, RepositoryError> {
        let mut seeds = BTreeMap::new();
        for (source_node, target_node) in upgrade.upgrade().node_mapping() {
            let Some(prior) = self.latest_flow_step_snapshot(instance_id, source_node)? else {
                continue;
            };
            let context = match prior.context() {
                Some(source) => match Self::upgrade_transform(
                    upgrade,
                    source_node,
                    DefinitionStateKind::ExecutionContext,
                    None,
                )? {
                    Some(transform) => Some(Self::transform_context(upgrade, transform, source)?),
                    None => Some(source.clone()),
                },
                None => None,
            };
            let mut repeats = Vec::new();
            for ((step_id, _), repeat) in &self.staged.repeat_executions {
                if *step_id != prior.execution().id() {
                    continue;
                }
                let state = match Self::upgrade_transform(
                    upgrade,
                    source_node,
                    DefinitionStateKind::Repeat,
                    Some(repeat.repeat_id().as_str()),
                )? {
                    Some(transform) => Self::transform_context(upgrade, transform, repeat.state())?,
                    None => repeat.state().clone(),
                };
                repeats.push(RepeatExecution::new(
                    repeat.job_instance_id(),
                    target_node.clone(),
                    target_node.clone(),
                    repeat.step_execution_id(),
                    repeat.repeat_id().clone(),
                    repeat.lineage().clone(),
                    repeat.ordinal(),
                    state,
                    repeat.decision(),
                    *upgrade.upgrade().to().manifest_digest(),
                ));
            }
            let scope = self.build_scope_seeds(
                prior.execution().job_execution_id(),
                Some(prior.execution().id()),
                upgrade,
            )?;
            seeds.insert(
                target_node.clone(),
                MemoryUpgradeNodeSeed {
                    source_step_execution_id: prior.execution().id(),
                    counts: prior.execution().metadata().counts(),
                    context,
                    repeats,
                    scope,
                },
            );
        }
        Ok(seeds)
    }

    fn latest_job_execution_snapshot(
        &self,
        instance_id: JobInstanceId,
    ) -> Result<Option<&JobExecution>, RepositoryError> {
        let Some(execution_ids) = self.staged.job_executions_by_instance.get(&instance_id) else {
            if self.staged.instances_by_id.contains_key(&instance_id) {
                return Ok(None);
            }
            return Err(RepositoryError::JobInstanceNotFound { id: instance_id });
        };
        Ok(execution_ids
            .last()
            .and_then(|id| self.staged.job_executions.get(id)))
    }

    fn ensure_definition(
        &mut self,
        job_name: &JobName,
        definition: &DefinitionIdentity,
    ) -> Result<(), RepositoryError> {
        if let Some(actual) = definition.job_name()
            && actual != job_name
        {
            return Err(RepositoryError::DefinitionJobMismatch {
                expected: job_name.clone(),
                actual: actual.clone(),
            });
        }
        let key = (job_name.clone(), definition.revision().clone());
        if let Some(existing) = self.staged.definitions.get(&key) {
            if existing.manifest_digest() != definition.manifest_digest() {
                return Err(RepositoryError::DefinitionDrift {
                    job_name: job_name.clone(),
                    revision: definition.revision().clone(),
                });
            }
            return Ok(());
        }
        self.staged.register_job_name(job_name);
        self.staged.definitions.insert(key, definition.clone());
        Ok(())
    }

    fn instance_for_execution(
        &self,
        execution_id: JobExecutionId,
    ) -> Result<JobInstanceId, RepositoryError> {
        self.staged
            .job_executions
            .get(&execution_id)
            .map(JobExecution::job_instance_id)
            .ok_or(RepositoryError::JobExecutionNotFound { id: execution_id })
    }

    fn validate_scope_provenance_source(
        &self,
        entry: &ScopeResolutionProvenance,
    ) -> Result<(), RepositoryError> {
        let owner_instance = self.instance_for_execution(entry.owner_job_execution_id())?;
        let source_instance = match entry.source() {
            ScopeResolutionSource::JobParameter {
                job_execution_id, ..
            }
            | ScopeResolutionSource::JobContext {
                job_execution_id, ..
            } => {
                if *job_execution_id == entry.owner_job_execution_id() {
                    None
                } else {
                    Some(self.instance_for_execution(*job_execution_id)?)
                }
            }
            ScopeResolutionSource::StepContext {
                step_execution_id: Some(step_id),
                ..
            } => {
                let step = self
                    .staged
                    .step_executions
                    .get(step_id)
                    .ok_or(RepositoryError::ScopeResolutionStateCorrupt)?;
                Some(self.instance_for_execution(step.job_execution_id())?)
            }
            ScopeResolutionSource::StepContext {
                step_execution_id: None,
                ..
            }
            | ScopeResolutionSource::Framework { .. } => None,
            _ => return Err(RepositoryError::ScopeResolutionStateCorrupt),
        };
        if source_instance.is_some_and(|source| source != owner_instance) {
            return Err(RepositoryError::ScopeResolutionStateCorrupt);
        }
        Ok(())
    }

    fn copy_forward_scope_resolution_provenance(
        &mut self,
        source_owner_job: JobExecutionId,
        source_owner_step: Option<StepExecutionId>,
        target_owner_job: JobExecutionId,
        target_owner_step: Option<StepExecutionId>,
    ) -> Result<(), RepositoryError> {
        let source_entries = self
            .staged
            .scope_resolution_provenance
            .values()
            .filter(|entry| {
                entry.owner_job_execution_id() == source_owner_job
                    && entry.owner_step_execution_id() == source_owner_step
            })
            .cloned()
            .collect::<Vec<_>>();
        for entry in source_entries {
            let source = match entry.source() {
                ScopeResolutionSource::Framework { source, .. } => {
                    ScopeResolutionSource::Framework {
                        source: *source,
                        job_execution_id: target_owner_job,
                        step_execution_id: target_owner_step,
                    }
                }
                ScopeResolutionSource::JobParameter { .. }
                | ScopeResolutionSource::JobContext { .. }
                | ScopeResolutionSource::StepContext { .. } => entry.source().clone(),
                _ => return Err(RepositoryError::ScopeResolutionStateCorrupt),
            };
            let rebound = ScopeResolutionProvenance::new(
                entry.scope(),
                entry.component().clone(),
                entry.input().clone(),
                target_owner_job,
                target_owner_step,
                source,
            )
            .map_err(|_| RepositoryError::ScopeResolutionStateCorrupt)?;
            self.validate_scope_provenance_source(&rebound)?;
            let key = (
                rebound.scope(),
                rebound.component().clone(),
                rebound.input().clone(),
                rebound.owner_job_execution_id(),
                rebound.owner_step_execution_id(),
            );
            if self
                .staged
                .scope_resolution_provenance
                .insert(key, rebound)
                .is_some()
            {
                return Err(RepositoryError::ScopeResolutionStateCorrupt);
            }
        }
        Ok(())
    }

    fn matching_nested_job_link(
        &self,
        parent_job_execution_id: JobExecutionId,
        node_id: &NodeId,
        child_definition: &DefinitionIdentity,
        child_parameters: &JobParameters,
    ) -> Result<Option<NestedJobLink>, RepositoryError> {
        let Some(existing) = self
            .staged
            .nested_job_links
            .get(&(parent_job_execution_id, node_id.clone()))
            .cloned()
        else {
            return Ok(None);
        };
        let parameters = self
            .staged
            .job_parameters
            .get(&existing.child_job_execution_id())
            .ok_or(RepositoryError::NestedJobStateCorrupt)?;
        if existing.child_definition() != child_definition || parameters != child_parameters {
            return Err(RepositoryError::NestedJobStateCorrupt);
        }
        Ok(Some(existing))
    }

    fn store_nested_job_parameters(
        &mut self,
        child_execution_id: JobExecutionId,
        parameters: &JobParameters,
    ) -> Result<(), RepositoryError> {
        match self.staged.job_parameters.get(&child_execution_id) {
            Some(existing) if existing != parameters => Err(RepositoryError::NestedJobStateCorrupt),
            Some(_) => Ok(()),
            None => {
                self.staged
                    .job_parameters
                    .insert(child_execution_id, parameters.clone());
                Ok(())
            }
        }
    }

    fn next_recovery_decision_id(&self) -> Result<RecoveryDecisionId, RepositoryError> {
        let next = self
            .staged
            .recovery_decisions
            .values()
            .flatten()
            .map(|decision| decision.id().get())
            .max()
            .map_or(1, |id| id.checked_add(1).unwrap_or(0));
        RecoveryDecisionId::new(next).map_err(RepositoryError::from)
    }

    fn next_operator_request_id(&self) -> Result<OperatorRequestId, RepositoryError> {
        let next = self
            .staged
            .operator_requests
            .keys()
            .next_back()
            .map_or(1, |id| id.get().checked_add(1).unwrap_or(0));
        OperatorRequestId::new(next).map_err(RepositoryError::from)
    }

    fn next_retention_action_id(&self) -> Result<RetentionActionId, RepositoryError> {
        let next = self
            .staged
            .retention_actions
            .keys()
            .next_back()
            .map_or(1, |id| id.get().checked_add(1).unwrap_or(0));
        RetentionActionId::new(next).map_err(RepositoryError::from)
    }

    fn next_step_partition_id(&self) -> Result<StepPartitionId, RepositoryError> {
        let next = self
            .staged
            .step_partitions
            .keys()
            .next_back()
            .map_or(1, |id| id.get().checked_add(1).unwrap_or(0));
        StepPartitionId::new(next).map_err(RepositoryError::from)
    }

    fn remove_step_execution(&mut self, step_execution_id: StepExecutionId) {
        for partition_id in self
            .staged
            .step_partitions_by_step
            .remove(&step_execution_id)
            .unwrap_or_default()
        {
            self.staged.step_partitions.remove(&partition_id);
        }
        self.staged
            .repeat_executions
            .retain(|(step_id, _), _| *step_id != step_execution_id);
        if let (Some(execution), Some(node_id)) = (
            self.staged.step_executions.get(&step_execution_id),
            self.staged.step_logical_ids.get(&step_execution_id),
        ) {
            self.staged
                .step_execution_by_logical
                .remove(&(execution.job_execution_id(), node_id.clone()));
        }
        self.staged.step_executions.remove(&step_execution_id);
        self.staged.step_logical_ids.remove(&step_execution_id);
        self.staged.step_contexts.remove(&step_execution_id);
    }

    fn scope_source_referenced_by_other_execution(
        &self,
        execution_id: JobExecutionId,
        excluded_owners: &BTreeSet<JobExecutionId>,
    ) -> Result<bool, RepositoryError> {
        for provenance in self.staged.scope_resolution_provenance.values() {
            if provenance.owner_job_execution_id() == execution_id
                || excluded_owners.contains(&provenance.owner_job_execution_id())
            {
                continue;
            }
            let references = match provenance.source() {
                ScopeResolutionSource::JobParameter {
                    job_execution_id, ..
                }
                | ScopeResolutionSource::JobContext {
                    job_execution_id, ..
                }
                | ScopeResolutionSource::Framework {
                    job_execution_id, ..
                } => *job_execution_id == execution_id,
                ScopeResolutionSource::StepContext {
                    step_execution_id: Some(step_id),
                    ..
                } => {
                    self.staged
                        .step_executions
                        .get(step_id)
                        .ok_or(RepositoryError::ScopeResolutionStateCorrupt)?
                        .job_execution_id()
                        == execution_id
                }
                ScopeResolutionSource::StepContext {
                    step_execution_id: None,
                    ..
                } => false,
                _ => return Err(RepositoryError::ScopeResolutionStateCorrupt),
            };
            if references {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn flow_source_referenced_by_other_execution(
        &self,
        execution_id: JobExecutionId,
        excluded_owners: &BTreeSet<JobExecutionId>,
    ) -> Result<bool, RepositoryError> {
        for decision in self.staged.flow_decisions.values() {
            if decision.job_execution_id() == execution_id
                || excluded_owners.contains(&decision.job_execution_id())
            {
                continue;
            }
            if let Some(step_id) = decision.source_step_execution_id() {
                let step = self
                    .staged
                    .step_executions
                    .get(&step_id)
                    .ok_or(RepositoryError::RetentionPlanStale)?;
                if step.job_execution_id() == execution_id {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    fn has_restart_successor(
        &self,
        execution_id: JobExecutionId,
        excluded: &BTreeSet<JobExecutionId>,
    ) -> bool {
        self.staged
            .restart_sources
            .iter()
            .any(|(child, source)| *source == execution_id && !excluded.contains(child))
            || self
                .staged
                .upgrade_sources
                .iter()
                .any(|(child, source)| *source == execution_id && !excluded.contains(child))
    }

    fn has_fork_lineage_protection(
        &self,
        execution_id: JobExecutionId,
        instance_id: JobInstanceId,
    ) -> bool {
        self.staged.fork_lineages.values().any(|lineage| {
            lineage.source_execution_id() == execution_id
                || lineage.target_execution_id() == execution_id
                || lineage.target_instance_id() == instance_id
        })
    }

    fn has_nested_child_reference(&self, execution_id: JobExecutionId) -> bool {
        self.staged.nested_job_links.values().any(|link| {
            link.child_job_execution_id() == execution_id
                && link.parent_job_execution_id() != execution_id
        })
    }

    fn acyclic_subset(
        nodes: &BTreeSet<JobExecutionId>,
        blocked_by: &BTreeMap<JobExecutionId, Vec<JobExecutionId>>,
    ) -> BTreeSet<JobExecutionId> {
        let mut in_degree: BTreeMap<JobExecutionId, usize> =
            nodes.iter().map(|id| (*id, 0)).collect();
        let mut edges: BTreeMap<JobExecutionId, Vec<JobExecutionId>> = BTreeMap::new();
        let mut seen_edges = BTreeSet::new();
        for &blocker in nodes {
            if let Some(targets) = blocked_by.get(&blocker) {
                for &blocked in targets {
                    if nodes.contains(&blocked) && seen_edges.insert((blocker, blocked)) {
                        edges.entry(blocker).or_default().push(blocked);
                        if let Some(deg) = in_degree.get_mut(&blocked) {
                            *deg += 1;
                        }
                    }
                }
            }
        }
        let mut queue: VecDeque<JobExecutionId> = in_degree
            .iter()
            .filter_map(|(&id, &deg)| (deg == 0).then_some(id))
            .collect();
        let mut acyclic = BTreeSet::new();
        while let Some(node) = queue.pop_front() {
            acyclic.insert(node);
            if let Some(targets) = edges.get(&node) {
                for &blocked in targets {
                    if let Some(deg) = in_degree.get_mut(&blocked) {
                        *deg -= 1;
                        if *deg == 0 {
                            queue.push_back(blocked);
                        }
                    }
                }
            }
        }
        acyclic
    }

    fn execution_updated_at(&self, execution: &JobExecution) -> SystemTime {
        self.staged
            .execution_updated_at
            .get(&execution.id())
            .copied()
            .unwrap_or_else(|| updated_at(execution))
    }

    fn purge_eligible(&self, request: &PurgePlanRequest, now: SystemTime) -> Vec<PurgeCandidate> {
        let limit = usize::try_from(request.batch().get()).unwrap_or(usize::MAX);
        // Precompute dependency and protection indexes once so exclusion
        // propagation runs in O(N + E) instead of rescanning full chains.
        let mut restart_blocked_by: BTreeMap<JobExecutionId, Vec<JobExecutionId>> = BTreeMap::new();
        let mut delete_dep_blocked_by: BTreeMap<JobExecutionId, Vec<JobExecutionId>> =
            BTreeMap::new();
        for (child, parent) in self
            .staged
            .restart_sources
            .iter()
            .chain(self.staged.upgrade_sources.iter())
        {
            restart_blocked_by.entry(*child).or_default().push(*parent);
            delete_dep_blocked_by
                .entry(*child)
                .or_default()
                .push(*parent);
        }
        let mut prov_referenced_sources = BTreeSet::new();
        let mut prov_owners_by_source: BTreeMap<JobExecutionId, Vec<JobExecutionId>> =
            BTreeMap::new();
        for provenance in self.staged.scope_resolution_provenance.values() {
            let source_exec = match provenance.source() {
                ScopeResolutionSource::JobParameter {
                    job_execution_id, ..
                }
                | ScopeResolutionSource::JobContext {
                    job_execution_id, ..
                }
                | ScopeResolutionSource::Framework {
                    job_execution_id, ..
                } => Some(*job_execution_id),
                ScopeResolutionSource::StepContext {
                    step_execution_id: Some(step_id),
                    ..
                } => {
                    let Some(step) = self.staged.step_executions.get(step_id) else {
                        return Vec::new();
                    };
                    Some(step.job_execution_id())
                }
                ScopeResolutionSource::StepContext {
                    step_execution_id: None,
                    ..
                } => None,
                _ => return Vec::new(),
            };
            if let Some(source_exec) = source_exec
                && source_exec != provenance.owner_job_execution_id()
            {
                let owner = provenance.owner_job_execution_id();
                delete_dep_blocked_by
                    .entry(owner)
                    .or_default()
                    .push(source_exec);
                prov_referenced_sources.insert(source_exec);
                prov_owners_by_source
                    .entry(source_exec)
                    .or_default()
                    .push(owner);
            }
        }
        for decision in self.staged.flow_decisions.values() {
            if let Some(step_id) = decision.source_step_execution_id() {
                let Some(step) = self.staged.step_executions.get(&step_id) else {
                    return Vec::new();
                };
                let source_exec = step.job_execution_id();
                let owner = decision.job_execution_id();
                if source_exec != owner {
                    delete_dep_blocked_by
                        .entry(owner)
                        .or_default()
                        .push(source_exec);
                    prov_referenced_sources.insert(source_exec);
                    prov_owners_by_source
                        .entry(source_exec)
                        .or_default()
                        .push(owner);
                }
            }
        }
        let mut fork_protected_instances = BTreeSet::new();
        let mut fork_protected_executions = BTreeSet::new();
        for lineage in self.staged.fork_lineages.values() {
            fork_protected_instances.insert(lineage.target_instance_id());
            fork_protected_executions.insert(lineage.source_execution_id());
            fork_protected_executions.insert(lineage.target_execution_id());
        }
        let mut nested_child_executions = BTreeSet::new();
        for link in self.staged.nested_job_links.values() {
            if link.parent_job_execution_id() != link.child_job_execution_id() {
                nested_child_executions.insert(link.child_job_execution_id());
            }
        }

        let mut candidates = Vec::new();
        for (instance_id, instance) in &self.staged.instances_by_id {
            if candidates.len() >= limit {
                break;
            }
            if instance.key().job_name() != request.job_name()
                || self.staged.holds.contains_key(instance_id)
                || fork_protected_instances.contains(instance_id)
            {
                continue;
            }
            let executions = self
                .staged
                .job_executions_by_instance
                .get(instance_id)
                .into_iter()
                .flatten()
                .filter_map(|id| self.staged.job_executions.get(id))
                .collect::<Vec<_>>();
            if executions
                .iter()
                .any(|execution| !execution.metadata().status().is_finished())
            {
                continue;
            }
            let mut instance_exec_ids = BTreeSet::new();
            let mut selected = BTreeSet::new();
            for execution in &executions {
                let id = execution.id();
                instance_exec_ids.insert(id);
                let status = execution.metadata().status();
                let age = now
                    .duration_since(self.execution_updated_at(execution))
                    .unwrap_or(Duration::ZERO);
                if request.statuses().contains(status)
                    && age >= request.minimum_age()
                    && !fork_protected_executions.contains(&id)
                    && !nested_child_executions.contains(&id)
                {
                    selected.insert(id);
                }
            }
            if selected.is_empty() {
                continue;
            }

            // Exclude any cyclic dependency nodes (and nodes blocked by them)
            // inside `selected` via Kahn's O(N + E) topological sweep.
            selected = Self::acyclic_subset(&selected, &delete_dep_blocked_by);

            // Fixed-point closure via O(N + E) work queue: propagate exclusions
            // from any kept/cyclic/external execution across restart and scope
            // provenance edges, and enforce the non-resurrection rule if any
            // Failed/Stopped sibling stays kept.
            let mut excluded = BTreeSet::new();
            let mut queue = VecDeque::new();
            for &id in &instance_exec_ids {
                if !selected.contains(&id) && excluded.insert(id) {
                    queue.push_back(id);
                }
            }
            for &src in &selected {
                if let Some(owners) = prov_owners_by_source.get(&src) {
                    for &owner in owners {
                        if !selected.contains(&owner) && excluded.insert(owner) {
                            queue.push_back(owner);
                        }
                    }
                }
            }
            let mut resurrection_triggered = false;
            while let Some(blocker) = queue.pop_front() {
                if let Some(targets) = delete_dep_blocked_by.get(&blocker) {
                    for &blocked in targets {
                        if selected.remove(&blocked) && excluded.insert(blocked) {
                            queue.push_back(blocked);
                        }
                    }
                }
                if !resurrection_triggered
                    && instance_exec_ids.contains(&blocker)
                    && self.staged.job_executions.get(&blocker).is_some_and(|e| {
                        matches!(
                            e.metadata().status(),
                            BatchStatus::Failed | BatchStatus::Stopped
                        )
                    })
                {
                    resurrection_triggered = true;
                    let blocked_terminals = selected
                        .iter()
                        .copied()
                        .filter(|id| {
                            self.staged.job_executions.get(id).is_some_and(|e| {
                                matches!(
                                    e.metadata().status(),
                                    BatchStatus::Completed | BatchStatus::Abandoned
                                )
                            })
                        })
                        .collect::<Vec<_>>();
                    for term in blocked_terminals {
                        if selected.remove(&term) && excluded.insert(term) {
                            queue.push_back(term);
                        }
                    }
                }
            }
            if selected.is_empty() {
                continue;
            }
            let atomic_group = selected.iter().any(|id| {
                self.staged.job_executions.get(id).is_some_and(|e| {
                    matches!(
                        e.metadata().status(),
                        BatchStatus::Completed | BatchStatus::Abandoned
                    )
                })
            }) && selected.iter().any(|id| {
                self.staged.job_executions.get(id).is_some_and(|e| {
                    matches!(
                        e.metadata().status(),
                        BatchStatus::Failed | BatchStatus::Stopped
                    )
                })
            });
            if !atomic_group {
                // Preserve the non-atomic (e.g. Stopped -> Stopped) contract
                // where an execution referenced by another execution's scope
                // provenance stays excluded while the owner remains
                // independently purgeable.
                let mut prov_queue = VecDeque::new();
                let mut prov_blocked = BTreeSet::new();
                for &id in &selected {
                    if prov_referenced_sources.contains(&id) && prov_blocked.insert(id) {
                        prov_queue.push_back(id);
                    }
                }
                while let Some(blocker) = prov_queue.pop_front() {
                    selected.remove(&blocker);
                    if let Some(parents) = restart_blocked_by.get(&blocker) {
                        for &parent in parents {
                            if selected.contains(&parent) && prov_blocked.insert(parent) {
                                prov_queue.push_back(parent);
                            }
                        }
                    }
                }
                if selected.is_empty() {
                    continue;
                }
            }
            let remaining = limit - candidates.len();
            let chosen = if selected.len() <= remaining {
                selected
            } else if atomic_group {
                // Skip oversized terminal chain without starving smaller instances.
                continue;
            } else {
                // O(N log N) leaf-first Kahn selection picking highest IDs first.
                let mut leaf_in_degree: BTreeMap<JobExecutionId, usize> =
                    selected.iter().map(|id| (*id, 0)).collect();
                let mut restart_edges: BTreeMap<JobExecutionId, Vec<JobExecutionId>> =
                    BTreeMap::new();
                let mut seen_restart = BTreeSet::new();
                for &child in &selected {
                    if let Some(parents) = restart_blocked_by.get(&child) {
                        for &parent in parents {
                            if selected.contains(&parent) && seen_restart.insert((child, parent)) {
                                restart_edges.entry(child).or_default().push(parent);
                                if let Some(deg) = leaf_in_degree.get_mut(&parent) {
                                    *deg += 1;
                                }
                            }
                        }
                    }
                }
                let mut heap: BinaryHeap<JobExecutionId> = leaf_in_degree
                    .iter()
                    .filter_map(|(&id, &deg)| (deg == 0).then_some(id))
                    .collect();
                let mut picked = BTreeSet::new();
                while picked.len() < remaining {
                    let Some(leaf) = heap.pop() else {
                        break;
                    };
                    picked.insert(leaf);
                    if let Some(parents) = restart_edges.get(&leaf) {
                        for &parent in parents {
                            if let Some(deg) = leaf_in_degree.get_mut(&parent) {
                                *deg -= 1;
                                if *deg == 0 {
                                    heap.push(parent);
                                }
                            }
                        }
                    }
                }
                picked
            };
            for id in chosen {
                if let Some(execution) = self.staged.job_executions.get(&id) {
                    candidates.push(PurgeCandidate::new(
                        *instance_id,
                        execution.id(),
                        execution.version(),
                    ));
                }
            }
        }
        candidates.sort_unstable();
        candidates
    }

    fn purge_counts(&self, candidates: &[PurgeCandidate]) -> PurgeCounts {
        let mut flow_decisions = 0_u64;
        let mut recovery_decisions = 0_u64;
        let mut operator_requests = 0_u64;
        let mut step_partitions = 0_u64;
        let mut step_executions = 0_u64;
        let mut instances = BTreeMap::new();
        for candidate in candidates {
            let execution_id = candidate.job_execution_id();
            flow_decisions = flow_decisions.saturating_add(count_of(
                self.staged.flow_decisions_by_job.get(&execution_id),
            ));
            recovery_decisions = recovery_decisions
                .saturating_add(count_of(self.staged.recovery_decisions.get(&execution_id)));
            step_executions = step_executions.saturating_add(count_of(
                self.staged.step_executions_by_job.get(&execution_id),
            ));
            step_partitions = step_partitions.saturating_add(
                self.staged
                    .step_executions_by_job
                    .get(&execution_id)
                    .into_iter()
                    .flatten()
                    .map(|id| count_of(self.staged.step_partitions_by_step.get(id)))
                    .fold(0_u64, u64::saturating_add),
            );
            operator_requests = operator_requests.saturating_add(
                u64::try_from(
                    self.staged
                        .operator_requests
                        .values()
                        .filter(|record| record.job_execution_id() == Some(execution_id))
                        .count(),
                )
                .unwrap_or(u64::MAX),
            );
            *instances
                .entry(candidate.job_instance_id())
                .or_insert(0_u64) += 1;
        }
        let job_instances = instances
            .iter()
            .filter(|(instance_id, purged)| {
                count_of(self.staged.job_executions_by_instance.get(instance_id)) == **purged
            })
            .count();
        PurgeCounts::new(
            flow_decisions,
            recovery_decisions,
            operator_requests,
            step_partitions,
            step_executions,
            u64::try_from(candidates.len()).unwrap_or(u64::MAX),
            u64::try_from(job_instances).unwrap_or(u64::MAX),
        )
    }

    fn next_flow_decision_id(&self) -> Result<FlowDecisionId, RepositoryError> {
        let next = self
            .staged
            .flow_decisions
            .keys()
            .next_back()
            .map_or(1, |id| id.get().checked_add(1).unwrap_or(0));
        FlowDecisionId::new(next).map_err(RepositoryError::from)
    }

    fn latest_repeat_snapshot(
        &self,
        instance_id: JobInstanceId,
        node_id: &NodeId,
        repeat_id: &RepeatId,
    ) -> Result<Option<RepeatExecution>, RepositoryError> {
        let executions = self
            .staged
            .job_executions_by_instance
            .get(&instance_id)
            .ok_or(RepositoryError::JobInstanceNotFound { id: instance_id })?;
        for execution_id in executions.iter().rev() {
            for step_id in self
                .staged
                .step_executions_by_job
                .get(execution_id)
                .into_iter()
                .flatten()
                .rev()
            {
                if self.staged.step_logical_ids.get(step_id) == Some(node_id)
                    && let Some(record) = self
                        .staged
                        .repeat_executions
                        .get(&(*step_id, repeat_id.clone()))
                {
                    return Ok(Some(record.clone()));
                }
            }
        }
        Ok(None)
    }

    fn latest_repeat_snapshot_in_lineage(
        &self,
        instance_id: JobInstanceId,
        node_id: &NodeId,
        repeat_id: &RepeatId,
        lineage: &RepeatLineage,
    ) -> Result<Option<RepeatExecution>, RepositoryError> {
        let executions = self
            .staged
            .job_executions_by_instance
            .get(&instance_id)
            .ok_or(RepositoryError::JobInstanceNotFound { id: instance_id })?;
        for execution_id in executions.iter().rev() {
            for step_id in self
                .staged
                .step_executions_by_job
                .get(execution_id)
                .into_iter()
                .flatten()
                .rev()
            {
                if self.staged.step_logical_ids.get(step_id) == Some(node_id)
                    && let Some(record) = self
                        .staged
                        .repeat_executions
                        .get(&(*step_id, repeat_id.clone()))
                    && record.lineage() == lineage
                {
                    return Ok(Some(record.clone()));
                }
            }
        }
        Ok(None)
    }

    fn validate_repeat_lineage_request(
        &self,
        request: &RepeatCommitRequest,
    ) -> Result<(), RepositoryError> {
        let mut lineage = RepeatLineage::root();
        for (ancestor_id, ancestor_ordinal) in request.lineage().ancestors() {
            let prior = self.latest_repeat_snapshot_in_lineage(
                request.job_instance_id(),
                request.node_id(),
                ancestor_id,
                &lineage,
            )?;
            let expected = match prior {
                Some(prior) if prior.plan_fingerprint() != request.plan_fingerprint() => {
                    return Err(RepositoryError::RepeatStateCorrupt);
                }
                Some(prior) if prior.definition_node_id() != request.definition_node_id() => {
                    return Err(RepositoryError::RepeatStateCorrupt);
                }
                Some(prior) if prior.decision() == RepeatDecision::Complete => {
                    return Err(RepositoryError::RepeatAlreadyComplete);
                }
                Some(prior) => prior
                    .ordinal()
                    .checked_next()
                    .ok_or(RepositoryError::RepeatStateCorrupt)?,
                None => RepeatOrdinal::INITIAL,
            };
            if *ancestor_ordinal != expected {
                return Err(RepositoryError::RepeatStateCorrupt);
            }
            lineage = lineage
                .child(ancestor_id, *ancestor_ordinal)
                .ok_or(RepositoryError::RepeatStateCorrupt)?;
        }
        Ok(())
    }

    fn validate_repeat_owner_request(
        &self,
        request: &RepeatCommitRequest,
        owner: &super::RepeatManifestOwner,
    ) -> Result<(), RepositoryError> {
        match owner {
            super::RepeatManifestOwner::Static => {
                if request.node_id() != request.definition_node_id() {
                    return Err(RepositoryError::RepeatStateCorrupt);
                }
            }
            super::RepeatManifestOwner::Partitioned(manager_node_id) => {
                if request.node_id() == request.definition_node_id() {
                    return Err(RepositoryError::RepeatStateCorrupt);
                }
                let mut assigned = self.staged.step_partitions.values().filter(|partition| {
                    partition.worker_step_execution_id() == Some(request.step_execution_id())
                });
                let partition = assigned.next().ok_or(RepositoryError::RepeatStateCorrupt)?;
                if assigned.next().is_some() {
                    return Err(RepositoryError::RepeatStateCorrupt);
                }
                let parent = self
                    .staged
                    .step_executions
                    .get(&partition.step_execution_id())
                    .ok_or(RepositoryError::RepeatStateCorrupt)?;
                let worker = self
                    .staged
                    .step_executions
                    .get(&request.step_execution_id())
                    .ok_or(RepositoryError::RepeatStateCorrupt)?;
                let parent_node_id = self
                    .staged
                    .step_logical_ids
                    .get(&partition.step_execution_id())
                    .ok_or(RepositoryError::RepeatStateCorrupt)?;
                if parent.job_execution_id() != worker.job_execution_id()
                    || parent_node_id != manager_node_id
                    || super::partition_worker_token(manager_node_id, partition.key())
                        != request.node_id().as_str()
                {
                    return Err(RepositoryError::RepeatStateCorrupt);
                }
            }
        }
        Ok(())
    }

    fn validate_repeat_request(
        &self,
        request: &RepeatCommitRequest,
    ) -> Result<(), RepositoryError> {
        let step = self
            .staged
            .step_executions
            .get(&request.step_execution_id())
            .ok_or(RepositoryError::StepExecutionNotFound {
                id: request.step_execution_id(),
            })?;
        if self
            .staged
            .step_logical_ids
            .get(&request.step_execution_id())
            != Some(request.node_id())
            || self.instance_for_execution(step.job_execution_id())? != request.job_instance_id()
        {
            return Err(RepositoryError::RepeatStateCorrupt);
        }
        let definition = self
            .staged
            .execution_definitions
            .get(&step.job_execution_id())
            .ok_or(RepositoryError::RepeatStateCorrupt)?;
        if definition.manifest_digest() != request.plan_fingerprint() {
            return Err(RepositoryError::RepeatStateCorrupt);
        }
        let manifest: serde_json::Value = serde_json::from_slice(definition.canonical_manifest())
            .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
        let owner = super::repeat_request_manifest_owner(&manifest, request)
            .ok_or(RepositoryError::RepeatStateCorrupt)?;
        self.validate_repeat_owner_request(request, &owner)?;
        self.validate_repeat_lineage_request(request)?;
        Ok(())
    }

    fn latest_flow_step_snapshot(
        &self,
        instance_id: JobInstanceId,
        node_id: &NodeId,
    ) -> Result<Option<FlowStepState>, RepositoryError> {
        let executions = self
            .staged
            .job_executions_by_instance
            .get(&instance_id)
            .ok_or(RepositoryError::JobInstanceNotFound { id: instance_id })?;
        for execution_id in executions.iter().rev() {
            let step_ids = self
                .staged
                .step_executions_by_job
                .get(execution_id)
                .into_iter()
                .flatten();
            for step_id in step_ids.rev() {
                if self.staged.step_logical_ids.get(step_id) == Some(node_id) {
                    let execution = self
                        .staged
                        .step_executions
                        .get(step_id)
                        .cloned()
                        .ok_or(RepositoryError::FlowStateCorrupt)?;
                    let context = self.staged.step_contexts.get(step_id).cloned();
                    return Ok(Some(FlowStepState::new(
                        node_id.clone(),
                        execution,
                        context,
                    )));
                }
            }

            if let Some(seed) = self
                .staged
                .upgrade_seeds
                .get(&(*execution_id, node_id.clone()))
            {
                let source = self
                    .staged
                    .step_executions
                    .get(&seed.source_step_execution_id)
                    .cloned()
                    .ok_or(RepositoryError::FlowStateCorrupt)?;
                return Ok(Some(FlowStepState::new(
                    node_id.clone(),
                    source,
                    seed.context.clone(),
                )));
            }

            if self
                .staged
                .upgrade_seeds
                .keys()
                .any(|(job_id, _)| job_id == execution_id)
            {
                return Ok(None);
            }
        }
        Ok(None)
    }

    fn upgrade_seed_authorizes_source_step(
        &self,
        target_job_execution_id: JobExecutionId,
        target_node: &NodeId,
        source_step_execution_id: StepExecutionId,
    ) -> Result<bool, RepositoryError> {
        let target = self
            .staged
            .execution_definitions
            .get(&target_job_execution_id)
            .ok_or(RepositoryError::FlowStateCorrupt)?;
        let instance_id = self.instance_for_execution(target_job_execution_id)?;
        let executions = self
            .staged
            .job_executions_by_instance
            .get(&instance_id)
            .ok_or(RepositoryError::FlowStateCorrupt)?;
        Ok(executions.iter().any(|execution_id| {
            self.staged
                .execution_definitions
                .get(execution_id)
                .is_some_and(|definition| definition.manifest_digest() == target.manifest_digest())
                && self
                    .staged
                    .upgrade_seeds
                    .get(&(*execution_id, target_node.clone()))
                    .is_some_and(|seed| seed.source_step_execution_id == source_step_execution_id)
        }))
    }
}

impl RepositoryUnitOfWork for InMemoryUnitOfWork<'_> {
    fn fork_lineage<'a>(
        &'a mut self,
        operation_id: &'a OperationId,
    ) -> BoxFuture<'a, Result<Option<ForkLineage>, RepositoryError>> {
        Box::pin(async move { Ok(self.staged.fork_lineages.get(operation_id).cloned()) })
    }

    fn stage_fork_job_context<'a>(
        &'a mut self,
        target_execution_id: JobExecutionId,
        context: &'a ExecutionContext,
    ) -> BoxFuture<'a, Result<(), RepositoryError>> {
        Box::pin(async move {
            let target = self
                .staged
                .job_executions
                .get(&target_execution_id)
                .ok_or(RepositoryError::ForkStateCorrupt)?;
            if target.metadata().status() != BatchStatus::Starting
                || target.version() != ExecutionVersion::INITIAL
                || self
                    .staged
                    .fork_job_contexts
                    .contains_key(&target_execution_id)
                || self
                    .staged
                    .execution_attempts
                    .get(&target_execution_id)
                    .is_none_or(|attempt| attempt.get() != 1)
            {
                return Err(RepositoryError::ForkStateCorrupt);
            }
            self.staged
                .fork_job_contexts
                .insert(target_execution_id, context.clone());
            Ok(())
        })
    }

    fn lock_fork_source(
        &mut self,
        source_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<Option<JobExecution>, RepositoryError>> {
        // The memory UoW stages a whole-state snapshot and uses commit CAS.
        Box::pin(async move {
            Ok(self
                .staged
                .job_executions
                .get(&source_execution_id)
                .cloned())
        })
    }

    fn fork_source_step_states(
        &mut self,
        source_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<Vec<FlowStepState>, RepositoryError>> {
        Box::pin(async move {
            if !self
                .staged
                .job_executions
                .contains_key(&source_execution_id)
            {
                return Err(RepositoryError::JobExecutionNotFound {
                    id: source_execution_id,
                });
            }
            let ids = self
                .staged
                .step_executions_by_job
                .get(&source_execution_id)
                .cloned()
                .unwrap_or_default();
            if ids.len() > oxide_batch_repository::MAX_FORK_SOURCE_STEPS {
                return Err(RepositoryError::ForkStateCorrupt);
            }
            let mut states = Vec::with_capacity(ids.len());
            for id in ids {
                let execution = self
                    .staged
                    .step_executions
                    .get(&id)
                    .cloned()
                    .ok_or(RepositoryError::ForkStateCorrupt)?;
                let node_id = self
                    .staged
                    .step_logical_ids
                    .get(&id)
                    .cloned()
                    .ok_or(RepositoryError::ForkStateCorrupt)?;
                let context = self.staged.step_contexts.get(&id).cloned();
                states.push(FlowStepState::new(node_id, execution, context));
            }
            states.sort_by_key(|state| state.execution().id());
            Ok(states)
        })
    }

    fn append_fork_lineage<'a>(
        &'a mut self,
        lineage: &'a ForkLineage,
    ) -> BoxFuture<'a, Result<(), RepositoryError>> {
        Box::pin(async move {
            if self
                .staged
                .fork_lineages
                .contains_key(lineage.operation_id())
                || self.staged.fork_lineages.values().any(|existing| {
                    existing.target_instance_id() == lineage.target_instance_id()
                        || existing.target_execution_id() == lineage.target_execution_id()
                })
            {
                return Err(RepositoryError::ForkOperationConflict);
            }
            let target = self
                .staged
                .job_executions
                .get(&lineage.target_execution_id())
                .ok_or(RepositoryError::ForkStateCorrupt)?;
            let staged_context = self
                .staged
                .fork_job_contexts
                .get(&lineage.target_execution_id());
            if lineage.context_transform().is_some() != staged_context.is_some()
                || lineage.context_transform().zip(staged_context).is_some_and(
                    |(descriptor, context)| {
                        context.schema_id() != descriptor.descriptor().target_schema()
                            || context.schema_version() != descriptor.descriptor().target_version()
                    },
                )
            {
                return Err(RepositoryError::ForkStateCorrupt);
            }
            if target.job_instance_id() != lineage.target_instance_id()
                || self
                    .staged
                    .job_executions_by_instance
                    .get(&lineage.target_instance_id())
                    .is_none_or(|ids| ids.as_slice() != [lineage.target_execution_id()])
                || !self
                    .staged
                    .job_executions
                    .contains_key(&lineage.source_execution_id())
                || self
                    .staged
                    .execution_definitions
                    .get(&lineage.source_execution_id())
                    .is_none_or(|identity| {
                        identity.manifest_digest() != lineage.source_definition_digest()
                    })
                || self
                    .staged
                    .execution_definitions
                    .get(&lineage.target_execution_id())
                    != Some(lineage.target().definition())
                || self
                    .staged
                    .job_parameters
                    .get(&lineage.target_execution_id())
                    .is_none_or(|params| {
                        params.flow_input_digest() != *lineage.target_parameters_digest()
                    })
            {
                return Err(RepositoryError::ForkStateCorrupt);
            }
            self.staged
                .fork_lineages
                .insert(lineage.operation_id().clone(), lineage.clone());
            self.created_fork_lineage = true;
            Ok(())
        })
    }

    fn register_definition<'a>(
        &'a mut self,
        registration: &'a DefinitionRegistration,
    ) -> BoxFuture<'a, Result<DefinitionRegistration, RepositoryError>> {
        Box::pin(async move {
            self.ensure_definition(registration.job_name(), registration.definition())?;
            let key = (
                registration.job_name().clone(),
                registration.revision().clone(),
            );
            if let Some(existing) = self.staged.definition_registry.get(&key) {
                if existing.definition().manifest_digest()
                    != registration.definition().manifest_digest()
                {
                    return Err(RepositoryError::DefinitionDrift {
                        job_name: registration.job_name().clone(),
                        revision: registration.revision().clone(),
                    });
                }
                if existing.artifact() != registration.artifact() {
                    return Err(RepositoryError::DefinitionArtifactDrift {
                        job_name: registration.job_name().clone(),
                        revision: registration.revision().clone(),
                    });
                }
                return Ok(existing.clone());
            }
            let order = self.staged.next_definition_explorer_order();
            self.staged
                .definition_explorer_order
                .insert(key.clone(), order);
            self.staged
                .definition_registry
                .insert(key, registration.clone());
            Ok(registration.clone())
        })
    }

    fn definition<'a>(
        &'a mut self,
        job_name: &'a JobName,
        revision: &'a DefinitionRevision,
    ) -> BoxFuture<'a, Result<Option<DefinitionRegistration>, RepositoryError>> {
        Box::pin(async move {
            Ok(self
                .staged
                .definition_registry
                .get(&(job_name.clone(), revision.clone()))
                .cloned())
        })
    }

    fn register_definition_upgrade<'a>(
        &'a mut self,
        job_name: &'a JobName,
        upgrade: &'a DefinitionUpgrade,
    ) -> BoxFuture<'a, Result<(), RepositoryError>> {
        Box::pin(async move {
            self.ensure_definition(job_name, upgrade.from())?;
            self.ensure_definition(job_name, upgrade.to())?;
            let key = (
                job_name.clone(),
                *upgrade.from().manifest_digest(),
                *upgrade.to().manifest_digest(),
            );
            if let Some(existing) = self.staged.definition_upgrades.get(&key) {
                if existing != upgrade {
                    return Err(RepositoryError::DefinitionUpgradeConflict {
                        job_name: job_name.clone(),
                    });
                }
                return Ok(());
            }
            self.staged.definition_upgrades.insert(key, upgrade.clone());
            Ok(())
        })
    }

    fn select_or_create_job_instance<'a>(
        &'a mut self,
        key: &'a JobInstanceKey,
    ) -> BoxFuture<'a, Result<JobInstanceSelection, RepositoryError>> {
        Box::pin(async move {
            if let Some(id) = self.staged.instances_by_key.get(key) {
                let instance = self
                    .staged
                    .instances_by_id
                    .get(id)
                    .cloned()
                    .ok_or(RepositoryError::JobInstanceNotFound { id: *id })?;
                return Ok(JobInstanceSelection::Existing(instance));
            }

            let id = self.repository.ids.next_job_instance_id()?;
            if self.staged.instances_by_id.contains_key(&id) {
                return Err(RepositoryError::DuplicateIdentifier {
                    kind: IdentifierKind::JobInstance,
                    value: id.get(),
                });
            }
            let instance = JobInstance::new(id, key.clone());
            let created_at = self.repository.clock.now();
            self.staged.instances_by_key.insert(key.clone(), id);
            self.staged.instances_by_id.insert(id, instance.clone());
            self.staged.instance_created_at.insert(id, created_at);
            self.staged.register_job_name(key.job_name());
            self.staged
                .job_executions_by_instance
                .insert(id, Vec::new());
            Ok(JobInstanceSelection::Created(instance))
        })
    }

    fn create_job_execution(
        &mut self,
        job_instance_id: JobInstanceId,
    ) -> BoxFuture<'_, Result<JobExecution, RepositoryError>> {
        Box::pin(async move {
            let definition = self
                .definition_override
                .take()
                .unwrap_or_else(DefinitionIdentity::legacy);
            let selected_upgrade = self.upgrade_override.take();
            let job_name = self
                .staged
                .instances_by_id
                .get(&job_instance_id)
                .ok_or(RepositoryError::JobInstanceNotFound {
                    id: job_instance_id,
                })?
                .key()
                .job_name()
                .clone();
            self.ensure_definition(&job_name, &definition)?;
            let mut restart_parameters = None;
            let mut restart_source = None;
            if let Some(latest) = self
                .latest_job_execution_snapshot(job_instance_id)?
                .cloned()
            {
                restart_source = Some(latest.id());
                restart_parameters = self.staged.job_parameters.get(&latest.id()).cloned();
                match latest.metadata().status() {
                    BatchStatus::Stopped | BatchStatus::Failed => {}
                    BatchStatus::Completed => {
                        return Err(RepositoryError::CompletedInstance {
                            id: job_instance_id,
                        });
                    }
                    BatchStatus::Abandoned => {
                        return Err(RepositoryError::AbandonedInstance {
                            id: job_instance_id,
                        });
                    }
                    status => {
                        return Err(RepositoryError::ExecutionAlreadyActive {
                            instance_id: job_instance_id,
                            execution_id: latest.id(),
                            status,
                        });
                    }
                }
                let previous_definition =
                    self.staged.execution_definitions.get(&latest.id()).ok_or(
                        RepositoryError::IncompatibleDefinition {
                            instance_id: job_instance_id,
                        },
                    )?;
                let definition_changed =
                    previous_definition.manifest_digest() != definition.manifest_digest();
                if definition_changed {
                    let upgrade = selected_upgrade.as_ref().ok_or(
                        RepositoryError::IncompatibleDefinition {
                            instance_id: job_instance_id,
                        },
                    )?;
                    let edge = upgrade.upgrade();
                    let registered = self.staged.definition_upgrades.get(&(
                        job_name.clone(),
                        *previous_definition.manifest_digest(),
                        *definition.manifest_digest(),
                    ));
                    if edge.from() != previous_definition
                        || edge.to() != &definition
                        || registered != Some(edge)
                    {
                        return Err(RepositoryError::IncompatibleDefinition {
                            instance_id: job_instance_id,
                        });
                    }
                } else if selected_upgrade.is_some() {
                    return Err(RepositoryError::IncompatibleDefinition {
                        instance_id: job_instance_id,
                    });
                }
            }

            let upgrade_seeds = if let Some(upgrade) = selected_upgrade.as_ref() {
                self.build_upgrade_seeds(job_instance_id, upgrade)?
            } else {
                BTreeMap::new()
            };
            let upgrade_job_scope = match (selected_upgrade.as_ref(), restart_source) {
                (Some(upgrade), Some(source_id)) => {
                    self.build_scope_seeds(source_id, None, upgrade)?
                }
                _ => Vec::new(),
            };

            let id = self.repository.ids.next_job_execution_id()?;
            if self.staged.job_executions.contains_key(&id) {
                return Err(RepositoryError::DuplicateIdentifier {
                    kind: IdentifierKind::JobExecution,
                    value: id.get(),
                });
            }
            let next_attempt = self
                .staged
                .next_execution_attempt_by_instance
                .get(&job_instance_id)
                .copied()
                .unwrap_or(0)
                .checked_add(1)
                .and_then(std::num::NonZeroU64::new)
                .ok_or(RepositoryError::ScopeResolutionStateCorrupt)?;
            let attempt = ExecutionAttempt::new(next_attempt);
            let execution =
                JobExecution::new(id, job_instance_id, self.create_starting_metadata()?);
            self.staged
                .execution_updated_at
                .insert(id, execution.metadata().timestamps().created_at());
            self.staged.job_executions.insert(id, execution.clone());
            self.staged.execution_attempts.insert(id, attempt);
            self.staged
                .next_execution_attempt_by_instance
                .insert(job_instance_id, attempt.get());
            self.staged.execution_definitions.insert(id, definition);
            if let Some(source_id) = restart_source {
                self.staged.restart_sources.insert(id, source_id);
            }
            if selected_upgrade.is_some() {
                self.materialize_scope_seeds(id, None, &upgrade_job_scope)?;
                if let Some(source_id) = restart_source {
                    self.staged.upgrade_sources.insert(id, source_id);
                }
                for (target_node, seed) in upgrade_seeds {
                    self.staged.upgrade_seeds.insert((id, target_node), seed);
                }
            }
            if let Some(parameters) = restart_parameters {
                self.staged.job_parameters.insert(id, parameters);
            }
            if selected_upgrade.is_none()
                && let Some(source_id) = restart_source
            {
                self.copy_forward_scope_resolution_provenance(source_id, None, id, None)?;
            }
            self.staged
                .job_executions_by_instance
                .get_mut(&job_instance_id)
                .ok_or(RepositoryError::JobInstanceNotFound {
                    id: job_instance_id,
                })?
                .push(id);
            Ok(execution)
        })
    }

    fn create_job_execution_with_definition<'a>(
        &'a mut self,
        job_instance_id: JobInstanceId,
        definition: &'a DefinitionIdentity,
    ) -> BoxFuture<'a, Result<JobExecution, RepositoryError>> {
        Box::pin(async move {
            self.definition_override = Some(definition.clone());
            self.create_job_execution(job_instance_id).await
        })
    }

    fn create_job_execution_with_upgrade<'a>(
        &'a mut self,
        job_instance_id: JobInstanceId,
        upgrade: &'a DefinitionUpgradeExecution,
    ) -> BoxFuture<'a, Result<JobExecution, RepositoryError>> {
        Box::pin(async move {
            self.definition_override = Some(upgrade.upgrade().to().clone());
            self.upgrade_override = Some(upgrade.clone());
            self.create_job_execution(job_instance_id).await
        })
    }

    fn create_job_execution_with_upgrade_and_parameters<'a>(
        &'a mut self,
        job_instance_id: JobInstanceId,
        upgrade: &'a DefinitionUpgradeExecution,
        parameters: &'a JobParameters,
    ) -> BoxFuture<'a, Result<JobExecution, RepositoryError>> {
        Box::pin(async move {
            self.definition_override = Some(upgrade.upgrade().to().clone());
            self.upgrade_override = Some(upgrade.clone());
            let execution = self.create_job_execution(job_instance_id).await?;
            self.staged
                .job_parameters
                .insert(execution.id(), parameters.clone());
            Ok(execution)
        })
    }

    fn create_job_execution_with_definition_and_parameters<'a>(
        &'a mut self,
        job_instance_id: JobInstanceId,
        definition: &'a DefinitionIdentity,
        parameters: &'a JobParameters,
    ) -> BoxFuture<'a, Result<JobExecution, RepositoryError>> {
        Box::pin(async move {
            self.definition_override = Some(definition.clone());
            let execution = self.create_job_execution(job_instance_id).await?;
            self.staged
                .job_parameters
                .insert(execution.id(), parameters.clone());
            Ok(execution)
        })
    }

    fn job_execution_parameters(
        &mut self,
        job_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<JobParameters, RepositoryError>> {
        Box::pin(async move {
            self.instance_for_execution(job_execution_id)?;
            self.staged
                .job_parameters
                .get(&job_execution_id)
                .cloned()
                .ok_or(RepositoryError::ScopeResolutionStateCorrupt)
        })
    }

    fn scope_execution_definition(
        &mut self,
        job_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<DefinitionIdentity, RepositoryError>> {
        Box::pin(async move {
            self.instance_for_execution(job_execution_id)?;
            self.staged
                .execution_definitions
                .get(&job_execution_id)
                .cloned()
                .ok_or(RepositoryError::ScopeResolutionStateCorrupt)
        })
    }

    fn scope_execution_attempt(
        &mut self,
        job_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<std::num::NonZeroU64, RepositoryError>> {
        Box::pin(async move {
            self.instance_for_execution(job_execution_id)?;
            self.staged
                .execution_attempts
                .get(&job_execution_id)
                .and_then(|attempt| std::num::NonZeroU64::new(attempt.get()))
                .ok_or(RepositoryError::ScopeResolutionStateCorrupt)
        })
    }

    fn scope_resolution_provenance<'a>(
        &'a mut self,
        scope: ScopeKind,
        component: &'a ScopedComponentId,
        owner_job_execution_id: JobExecutionId,
        owner_step_execution_id: Option<StepExecutionId>,
    ) -> BoxFuture<'a, Result<Vec<ScopeResolutionProvenance>, RepositoryError>> {
        Box::pin(async move {
            self.instance_for_execution(owner_job_execution_id)?;
            if let Some(step_id) = owner_step_execution_id {
                let step = self
                    .staged
                    .step_executions
                    .get(&step_id)
                    .ok_or(RepositoryError::StepExecutionNotFound { id: step_id })?;
                if step.job_execution_id() != owner_job_execution_id {
                    return Err(RepositoryError::ScopeResolutionStateCorrupt);
                }
            }
            Ok(self
                .staged
                .scope_resolution_provenance
                .iter()
                .filter_map(
                    |((entry_scope, entry_component, _, owner_job, owner_step), entry)| {
                        (*entry_scope == scope
                            && entry_component == component
                            && *owner_job == owner_job_execution_id
                            && *owner_step == owner_step_execution_id)
                            .then_some(entry.clone())
                    },
                )
                .collect())
        })
    }

    fn store_scope_resolution_provenance<'a>(
        &'a mut self,
        entries: &'a [ScopeResolutionProvenance],
    ) -> BoxFuture<'a, Result<(), RepositoryError>> {
        Box::pin(async move {
            if entries.len() > oxide_batch_core::MAX_LATE_BOUND_INPUTS {
                return Err(RepositoryError::ScopeResolutionStateCorrupt);
            }
            let Some(first) = entries.first() else {
                return Ok(());
            };
            let mut inputs = BTreeSet::new();
            for entry in entries {
                if entry.scope() != first.scope()
                    || entry.component() != first.component()
                    || entry.owner_job_execution_id() != first.owner_job_execution_id()
                    || entry.owner_step_execution_id() != first.owner_step_execution_id()
                    || !inputs.insert(entry.input().clone())
                {
                    return Err(RepositoryError::ScopeResolutionStateCorrupt);
                }
                self.instance_for_execution(entry.owner_job_execution_id())?;
                if let Some(step_id) = entry.owner_step_execution_id() {
                    let step = self
                        .staged
                        .step_executions
                        .get(&step_id)
                        .ok_or(RepositoryError::StepExecutionNotFound { id: step_id })?;
                    if step.job_execution_id() != entry.owner_job_execution_id() {
                        return Err(RepositoryError::ScopeResolutionStateCorrupt);
                    }
                }
                self.validate_scope_provenance_source(entry)?;
                let key = (
                    entry.scope(),
                    entry.component().clone(),
                    entry.input().clone(),
                    entry.owner_job_execution_id(),
                    entry.owner_step_execution_id(),
                );
                match self.staged.scope_resolution_provenance.get(&key) {
                    Some(existing) if existing != entry => {
                        return Err(RepositoryError::ScopeResolutionStateCorrupt);
                    }
                    Some(_) => {}
                    None => {
                        let order = self.staged.next_scope_explorer_order();
                        self.staged.scope_explorer_order.insert(key.clone(), order);
                        self.staged
                            .scope_resolution_provenance
                            .insert(key, entry.clone());
                    }
                }
            }
            Ok(())
        })
    }

    fn create_step_execution<'a>(
        &'a mut self,
        job_execution_id: JobExecutionId,
        step_name: &'a StepName,
    ) -> BoxFuture<'a, Result<StepExecution, RepositoryError>> {
        Box::pin(async move {
            let node_id =
                NodeId::new(step_name.as_str()).map_err(|_| RepositoryError::FlowStateCorrupt)?;
            self.create_flow_step_execution(
                job_execution_id,
                step_name,
                &node_id,
                StartLimit::UNRESTRICTED,
            )
            .await
        })
    }

    fn create_flow_step_execution<'a>(
        &'a mut self,
        job_execution_id: JobExecutionId,
        step_name: &'a StepName,
        node_id: &'a NodeId,
        start_limit: StartLimit,
    ) -> BoxFuture<'a, Result<StepExecution, RepositoryError>> {
        Box::pin(async move {
            let instance_id = self.instance_for_execution(job_execution_id)?;
            let historical_starts = self
                .staged
                .job_executions_by_instance
                .get(&instance_id)
                .into_iter()
                .flatten()
                .flat_map(|execution_id| {
                    self.staged
                        .step_executions_by_job
                        .get(execution_id)
                        .into_iter()
                        .flatten()
                })
                .filter(|step_id| self.staged.step_logical_ids.get(step_id) == Some(node_id))
                .count();
            if self
                .repository
                .reject_next_flow_step_start
                .swap(false, Ordering::AcqRel)
                || u64::try_from(historical_starts).unwrap_or(u64::MAX)
                    >= u64::from(start_limit.get())
            {
                return Err(RepositoryError::StartLimitExceeded {
                    instance_id,
                    node_id: node_id.clone(),
                    limit: start_limit,
                });
            }
            let upgrade_seed = self
                .staged
                .upgrade_seeds
                .get(&(job_execution_id, node_id.clone()))
                .cloned();
            if self
                .staged
                .step_execution_by_logical
                .contains_key(&(job_execution_id, node_id.clone()))
            {
                return Err(RepositoryError::ConcurrentModification);
            }
            let id = self.repository.ids.next_step_execution_id()?;
            if self.staged.step_executions.contains_key(&id) {
                return Err(RepositoryError::DuplicateIdentifier {
                    kind: IdentifierKind::StepExecution,
                    value: id.get(),
                });
            }
            let upgraded = self.staged.upgrade_sources.contains_key(&job_execution_id);
            let prior = if upgraded {
                None
            } else {
                self.latest_flow_step_snapshot(instance_id, node_id)?
            };
            let source_owner = prior
                .as_ref()
                .map(|state| (state.execution().job_execution_id(), state.execution().id()));
            let counts = upgrade_seed.as_ref().map_or_else(
                || {
                    prior
                        .as_ref()
                        .map_or_else(ExecutionCounts::default, |state| {
                            state.execution().metadata().counts()
                        })
                },
                |seed| seed.counts,
            );
            let inherited_context = upgrade_seed
                .as_ref()
                .and_then(|seed| seed.context.clone())
                .or_else(|| prior.as_ref().and_then(|state| state.context().cloned()));
            let created_at = self.repository.clock.now();
            let metadata = ExecutionMetadata::new(
                BatchStatus::Starting,
                ExitStatus::unknown(),
                ExecutionTimestamps::new(created_at, None, None)?,
                counts,
                None,
            )?;
            let execution = StepExecution::new(id, job_execution_id, step_name.clone(), metadata);
            self.staged.step_executions.insert(id, execution.clone());
            self.staged
                .step_execution_by_logical
                .insert((job_execution_id, node_id.clone()), id);
            self.staged.step_logical_ids.insert(id, node_id.clone());
            if let Some(context) = inherited_context {
                self.staged.step_contexts.insert(id, context);
            }
            if let Some(seed) = upgrade_seed {
                for repeat in &seed.repeats {
                    let materialized = RepeatExecution::new(
                        instance_id,
                        node_id.clone(),
                        node_id.clone(),
                        id,
                        repeat.repeat_id().clone(),
                        repeat.lineage().clone(),
                        repeat.ordinal(),
                        repeat.state().clone(),
                        repeat.decision(),
                        *self
                            .staged
                            .execution_definitions
                            .get(&job_execution_id)
                            .ok_or(RepositoryError::RepeatStateCorrupt)?
                            .manifest_digest(),
                    );
                    self.staged
                        .repeat_executions
                        .insert((id, materialized.repeat_id().clone()), materialized);
                }
                self.materialize_scope_seeds(job_execution_id, Some(id), &seed.scope)?;
            }
            if let Some((source_job, source_step)) = source_owner {
                self.copy_forward_scope_resolution_provenance(
                    source_job,
                    Some(source_step),
                    job_execution_id,
                    Some(id),
                )?;
            }
            self.staged
                .step_executions_by_job
                .entry(job_execution_id)
                .or_default()
                .push(id);
            Ok(execution)
        })
    }

    fn transition_job_execution(
        &mut self,
        id: JobExecutionId,
        expected_version: ExecutionVersion,
        transition: LifecycleTransition,
    ) -> BoxFuture<'_, Result<JobExecution, RepositoryError>> {
        Box::pin(async move {
            let execution = self
                .staged
                .job_executions
                .get_mut(&id)
                .ok_or(RepositoryError::JobExecutionNotFound { id })?;
            execution.transition(expected_version, transition)?;
            if matches!(
                transition.target(),
                BatchStatus::Completed
                    | BatchStatus::Failed
                    | BatchStatus::Stopped
                    | BatchStatus::Unknown
                    | BatchStatus::Abandoned
            ) {
                self.terminal_job = TerminalWrite::Staged;
            }
            self.staged
                .execution_updated_at
                .insert(id, transition.transitioned_at());
            Ok(execution.clone())
        })
    }

    fn enrich_job_exit_status<'a>(
        &'a mut self,
        id: JobExecutionId,
        expected_version: ExecutionVersion,
        exit_status: &'a ExitStatus,
    ) -> BoxFuture<'a, Result<JobExecution, RepositoryError>> {
        Box::pin(async move {
            let execution = self
                .staged
                .job_executions
                .get_mut(&id)
                .ok_or(RepositoryError::JobExecutionNotFound { id })?;
            execution.enrich_exit_status(expected_version, exit_status.clone())?;
            Ok(execution.clone())
        })
    }

    fn transition_step_execution(
        &mut self,
        id: StepExecutionId,
        expected_version: ExecutionVersion,
        transition: LifecycleTransition,
    ) -> BoxFuture<'_, Result<StepExecution, RepositoryError>> {
        Box::pin(async move {
            let execution = self
                .staged
                .step_executions
                .get_mut(&id)
                .ok_or(RepositoryError::StepExecutionNotFound { id })?;
            execution.transition(expected_version, transition)?;
            if matches!(
                transition.target(),
                BatchStatus::Completed
                    | BatchStatus::Failed
                    | BatchStatus::Stopped
                    | BatchStatus::Unknown
                    | BatchStatus::Abandoned
            ) {
                self.terminal_step = TerminalWrite::Staged;
            }
            Ok(execution.clone())
        })
    }

    fn enrich_step_exit_status<'a>(
        &'a mut self,
        id: StepExecutionId,
        expected_version: ExecutionVersion,
        exit_status: &'a ExitStatus,
    ) -> BoxFuture<'a, Result<StepExecution, RepositoryError>> {
        Box::pin(async move {
            let execution = self
                .staged
                .step_executions
                .get_mut(&id)
                .ok_or(RepositoryError::StepExecutionNotFound { id })?;
            execution.enrich_exit_status(expected_version, exit_status.clone())?;
            Ok(execution.clone())
        })
    }

    fn commit_step_execution_context<'a>(
        &'a mut self,
        id: StepExecutionId,
        expected_version: ExecutionVersion,
        context: &'a ExecutionContext,
    ) -> BoxFuture<'a, Result<StepExecution, RepositoryError>> {
        Box::pin(async move {
            let execution = self
                .staged
                .step_executions
                .get(&id)
                .cloned()
                .ok_or(RepositoryError::StepExecutionNotFound { id })?;
            if execution.version() != expected_version {
                return Err(RepositoryError::Lifecycle(LifecycleError::StaleVersion {
                    expected: expected_version,
                    actual: execution.version(),
                }));
            }
            if execution.metadata().status() != BatchStatus::Started {
                return Err(RepositoryError::FlowStateCorrupt);
            }
            let next_version = expected_version.next()?;
            let updated = StepExecution::from_snapshot(
                execution.id(),
                execution.job_execution_id(),
                execution.step_name().clone(),
                execution.metadata().clone(),
                next_version,
            );
            self.staged.step_executions.insert(id, updated.clone());
            self.staged.step_contexts.insert(id, context.clone());
            Ok(updated)
        })
    }

    fn find_job_instance<'a>(
        &'a mut self,
        key: &'a JobInstanceKey,
    ) -> BoxFuture<'a, Result<Option<JobInstance>, RepositoryError>> {
        Box::pin(async move {
            Ok(self
                .staged
                .instances_by_key
                .get(key)
                .and_then(|id| self.staged.instances_by_id.get(id))
                .cloned())
        })
    }

    fn get_job_execution(
        &mut self,
        id: JobExecutionId,
    ) -> BoxFuture<'_, Result<Option<JobExecution>, RepositoryError>> {
        Box::pin(async move { Ok(self.staged.job_executions.get(&id).cloned()) })
    }

    fn latest_job_execution(
        &mut self,
        job_instance_id: JobInstanceId,
    ) -> BoxFuture<'_, Result<Option<JobExecution>, RepositoryError>> {
        Box::pin(async move {
            Ok(self
                .latest_job_execution_snapshot(job_instance_id)?
                .cloned())
        })
    }

    fn job_execution_attempt(
        &mut self,
        job_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<std::num::NonZeroU64, RepositoryError>> {
        Box::pin(async move {
            if !self.staged.job_executions.contains_key(&job_execution_id) {
                return Err(RepositoryError::JobExecutionNotFound {
                    id: job_execution_id,
                });
            }
            self.staged
                .execution_attempts
                .get(&job_execution_id)
                .and_then(|attempt| std::num::NonZeroU64::new(attempt.get()))
                .ok_or(RepositoryError::Unavailable)
        })
    }

    fn get_job_instance(
        &mut self,
        id: JobInstanceId,
    ) -> BoxFuture<'_, Result<Option<JobInstance>, RepositoryError>> {
        Box::pin(async move { Ok(self.staged.instances_by_id.get(&id).cloned()) })
    }

    fn get_step_execution(
        &mut self,
        id: StepExecutionId,
    ) -> BoxFuture<'_, Result<Option<StepExecution>, RepositoryError>> {
        Box::pin(async move {
            let step = if self
                .repository
                .stale_step_read_ready
                .load(Ordering::Acquire)
            {
                let mut stale = self
                    .repository
                    .stale_step_read
                    .lock()
                    .map_err(|_| RepositoryError::Unavailable)?;
                if stale.as_ref().is_some_and(|record| record.id() == id) {
                    self.repository
                        .stale_step_read_observed
                        .store(true, Ordering::Release);
                    self.repository
                        .stale_step_read_ready
                        .store(false, Ordering::Release);
                    stale.take()
                } else {
                    self.staged.step_executions.get(&id).cloned()
                }
            } else {
                self.staged.step_executions.get(&id).cloned()
            };
            if self
                .repository
                .observe_terminal_step_reload
                .load(Ordering::Acquire)
                && let Some(step) = step.as_ref()
                && matches!(
                    step.metadata().status(),
                    BatchStatus::Completed
                        | BatchStatus::Failed
                        | BatchStatus::Stopped
                        | BatchStatus::Unknown
                        | BatchStatus::Abandoned
                )
            {
                *self
                    .repository
                    .terminal_step_reload
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(step.clone());
            }
            Ok(step)
        })
    }

    fn flow_step_execution<'a>(
        &'a mut self,
        job_execution_id: JobExecutionId,
        node_id: &'a NodeId,
    ) -> BoxFuture<'a, Result<Option<StepExecution>, RepositoryError>> {
        Box::pin(async move {
            if !self.staged.job_executions.contains_key(&job_execution_id) {
                return Err(RepositoryError::JobExecutionNotFound {
                    id: job_execution_id,
                });
            }
            Ok(self
                .staged
                .step_execution_by_logical
                .get(&(job_execution_id, node_id.clone()))
                .and_then(|id| self.staged.step_executions.get(id))
                .cloned())
        })
    }

    fn latest_flow_step<'a>(
        &'a mut self,
        job_instance_id: JobInstanceId,
        node_id: &'a NodeId,
    ) -> BoxFuture<'a, Result<Option<FlowStepState>, RepositoryError>> {
        Box::pin(async move { self.latest_flow_step_snapshot(job_instance_id, node_id) })
    }

    fn scope_step_state(
        &mut self,
        step_execution_id: StepExecutionId,
    ) -> BoxFuture<'_, Result<Option<FlowStepState>, RepositoryError>> {
        Box::pin(async move {
            let Some(execution) = self.staged.step_executions.get(&step_execution_id).cloned()
            else {
                return Ok(None);
            };
            let node = self
                .staged
                .step_logical_ids
                .get(&step_execution_id)
                .cloned()
                .ok_or(RepositoryError::ScopeResolutionStateCorrupt)?;
            let context = self.staged.step_contexts.get(&step_execution_id).cloned();
            Ok(Some(FlowStepState::new(node, execution, context)))
        })
    }

    fn append_flow_decision<'a>(
        &'a mut self,
        request: &'a FlowDecisionRequest,
    ) -> BoxFuture<'a, Result<FlowDecision, RepositoryError>> {
        Box::pin(async move {
            let instance_id = self.instance_for_execution(request.job_execution_id())?;
            let definition = self
                .staged
                .execution_definitions
                .get(&request.job_execution_id())
                .ok_or(RepositoryError::FlowStateCorrupt)?;
            if definition.manifest_digest() != request.plan_fingerprint() {
                return Err(RepositoryError::FlowStateCorrupt);
            }
            let manifest = serde_json::from_slice(definition.canonical_manifest())
                .map_err(|_| RepositoryError::FlowStateCorrupt)?;
            if !crate::flow::decision_matches_manifest(&manifest, request) {
                return Err(RepositoryError::FlowStateCorrupt);
            }
            let existing = self
                .staged
                .flow_decisions_by_job
                .get(&request.job_execution_id())
                .cloned()
                .unwrap_or_default();
            let advanced = manifest
                .get("format")
                .and_then(serde_json::Value::as_u64)
                .is_some_and(|format| {
                    format == u64::from(oxide_batch_core::MANIFEST_FORMAT_ADVANCED_FLOW)
                });
            let duplicate = existing.iter().any(|id| {
                self.staged.flow_decisions.get(id).is_some_and(|decision| {
                    decision.source_node_id() == request.source_node_id()
                        || decision.sequence() == request.sequence()
                })
            });
            let invalid_sequence = if advanced {
                false
            } else {
                let expected_sequence = u64::try_from(existing.len())
                    .ok()
                    .and_then(|value| value.checked_add(1))
                    .ok_or(RepositoryError::FlowStateCorrupt)?;
                request.sequence().get() != expected_sequence
            };
            if invalid_sequence || duplicate {
                return Err(RepositoryError::ConcurrentModification);
            }
            if let Some(step_id) = request.source_step_execution_id() {
                let step = self
                    .staged
                    .step_executions
                    .get(&step_id)
                    .ok_or(RepositoryError::FlowStateCorrupt)?;
                let exact_node =
                    self.staged.step_logical_ids.get(&step_id) == Some(request.source_node_id());
                let upgraded_node = self.upgrade_seed_authorizes_source_step(
                    request.job_execution_id(),
                    request.source_node_id(),
                    step_id,
                )?;
                if self.instance_for_execution(step.job_execution_id())? != instance_id
                    || (!exact_node && !upgraded_node)
                {
                    return Err(RepositoryError::FlowStateCorrupt);
                }
            } else if !matches!(
                request.kind(),
                FlowTransitionKind::Decider
                    | FlowTransitionKind::SplitAggregate
                    | FlowTransitionKind::NestedJobExit
            ) {
                return Err(RepositoryError::FlowStateCorrupt);
            }
            if let Some(reused_id) = request.reused_decision_id() {
                let reused = self
                    .staged
                    .flow_decisions
                    .get(&reused_id)
                    .ok_or(RepositoryError::FlowStateCorrupt)?;
                let reused_instance = self.instance_for_execution(reused.job_execution_id())?;
                if reused_instance != instance_id
                    || reused.source_node_id() != request.source_node_id()
                    || reused.plan_fingerprint() != request.plan_fingerprint()
                    || reused.input_digest() != request.input_digest()
                    || reused.observed_outcome() != request.observed_outcome()
                    || reused.target() != request.target()
                {
                    return Err(RepositoryError::FlowStateCorrupt);
                }
            }
            let id = self.next_flow_decision_id()?;
            let decision = FlowDecision::new(
                id,
                request.job_execution_id(),
                request.sequence(),
                request.source_node_id().clone(),
                request.source_step_execution_id(),
                request.kind(),
                request.observed_outcome().clone(),
                request.target().clone(),
                *request.plan_fingerprint(),
                *request.input_digest(),
                request.reused_decision_id(),
                request.decided_at(),
            );
            self.staged.flow_decisions.insert(id, decision.clone());
            self.staged
                .flow_decisions_by_job
                .entry(request.job_execution_id())
                .or_default()
                .push(id);
            Ok(decision)
        })
    }

    fn find_reusable_flow_decision<'a>(
        &'a mut self,
        job_instance_id: JobInstanceId,
        node_id: &'a NodeId,
        plan_fingerprint: &'a [u8; 32],
        input_digest: &'a [u8; 32],
        kind: FlowTransitionKind,
    ) -> BoxFuture<'a, Result<Option<FlowDecision>, RepositoryError>> {
        Box::pin(async move {
            let executions = self
                .staged
                .job_executions_by_instance
                .get(&job_instance_id)
                .ok_or(RepositoryError::JobInstanceNotFound {
                    id: job_instance_id,
                })?;
            for execution_id in executions.iter().rev() {
                for decision_id in self
                    .staged
                    .flow_decisions_by_job
                    .get(execution_id)
                    .into_iter()
                    .flatten()
                    .rev()
                {
                    let decision = self
                        .staged
                        .flow_decisions
                        .get(decision_id)
                        .ok_or(RepositoryError::FlowStateCorrupt)?;
                    if decision.source_node_id() == node_id
                        && decision.plan_fingerprint() == plan_fingerprint
                        && decision.input_digest() == input_digest
                        && decision.kind() == kind
                    {
                        return Ok(Some(decision.clone()));
                    }
                }
            }
            Ok(None)
        })
    }

    fn get_flow_decision(
        &mut self,
        id: FlowDecisionId,
    ) -> BoxFuture<'_, Result<Option<FlowDecision>, RepositoryError>> {
        Box::pin(async move { Ok(self.staged.flow_decisions.get(&id).cloned()) })
    }

    fn repeat_execution<'a>(
        &'a mut self,
        step_execution_id: StepExecutionId,
        repeat_id: &'a RepeatId,
    ) -> BoxFuture<'a, Result<Option<RepeatExecution>, RepositoryError>> {
        Box::pin(async move {
            if !self.staged.step_executions.contains_key(&step_execution_id) {
                return Err(RepositoryError::StepExecutionNotFound {
                    id: step_execution_id,
                });
            }
            Ok(self
                .staged
                .repeat_executions
                .get(&(step_execution_id, repeat_id.clone()))
                .cloned())
        })
    }

    fn latest_repeat_execution<'a>(
        &'a mut self,
        job_instance_id: JobInstanceId,
        node_id: &'a NodeId,
        repeat_id: &'a RepeatId,
    ) -> BoxFuture<'a, Result<Option<RepeatExecution>, RepositoryError>> {
        Box::pin(async move { self.latest_repeat_snapshot(job_instance_id, node_id, repeat_id) })
    }

    fn latest_repeat_execution_in_lineage<'a>(
        &'a mut self,
        job_instance_id: JobInstanceId,
        node_id: &'a NodeId,
        repeat_id: &'a RepeatId,
        lineage: &'a RepeatLineage,
    ) -> BoxFuture<'a, Result<Option<RepeatExecution>, RepositoryError>> {
        Box::pin(async move {
            self.latest_repeat_snapshot_in_lineage(job_instance_id, node_id, repeat_id, lineage)
        })
    }

    fn commit_repeat_iteration<'a>(
        &'a mut self,
        request: &'a RepeatCommitRequest,
    ) -> BoxFuture<'a, Result<RepeatExecution, RepositoryError>> {
        Box::pin(async move {
            self.validate_repeat_request(request)?;
            let key = (request.step_execution_id(), request.repeat_id().clone());
            let current = self.staged.repeat_executions.get(&key).cloned();
            if let Some(existing) = current
                .as_ref()
                .filter(|existing| existing.lineage() == request.lineage())
            {
                let exact_replay = existing.job_instance_id() == request.job_instance_id()
                    && existing.node_id() == request.node_id()
                    && existing.definition_node_id() == request.definition_node_id()
                    && existing.ordinal() == request.ordinal()
                    && existing.state() == request.state()
                    && existing.decision() == request.decision()
                    && existing.plan_fingerprint() == request.plan_fingerprint();
                if exact_replay {
                    return Ok(existing.clone());
                }
                if existing.ordinal() == request.ordinal() {
                    return Err(RepositoryError::RepeatStateCorrupt);
                }
                if existing.decision() == RepeatDecision::Complete {
                    return Err(RepositoryError::RepeatAlreadyComplete);
                }
                let expected = existing
                    .ordinal()
                    .checked_next()
                    .ok_or(RepositoryError::RepeatStateCorrupt)?;
                if request.ordinal() != expected {
                    return Err(RepositoryError::RepeatOrdinalConflict {
                        expected: expected.get(),
                        actual: request.ordinal().get(),
                    });
                }
            } else {
                let prior = self.latest_repeat_snapshot_in_lineage(
                    request.job_instance_id(),
                    request.node_id(),
                    request.repeat_id(),
                    request.lineage(),
                )?;
                let expected = match prior {
                    Some(prior) if prior.plan_fingerprint() != request.plan_fingerprint() => {
                        return Err(RepositoryError::RepeatStateCorrupt);
                    }
                    Some(prior) if prior.definition_node_id() != request.definition_node_id() => {
                        return Err(RepositoryError::RepeatStateCorrupt);
                    }
                    Some(prior) if prior.decision() == RepeatDecision::Complete => {
                        return Err(RepositoryError::RepeatAlreadyComplete);
                    }
                    Some(prior) => prior
                        .ordinal()
                        .checked_next()
                        .ok_or(RepositoryError::RepeatStateCorrupt)?,
                    None => RepeatOrdinal::INITIAL,
                };
                if request.ordinal() != expected {
                    return Err(RepositoryError::RepeatOrdinalConflict {
                        expected: expected.get(),
                        actual: request.ordinal().get(),
                    });
                }
            }
            let record = RepeatExecution::new(
                request.job_instance_id(),
                request.node_id().clone(),
                request.definition_node_id().clone(),
                request.step_execution_id(),
                request.repeat_id().clone(),
                request.lineage().clone(),
                request.ordinal(),
                request.state().clone(),
                request.decision(),
                *request.plan_fingerprint(),
            );
            self.staged.repeat_executions.insert(key, record.clone());
            self.committed_repeat_iteration = true;
            Ok(record)
        })
    }

    fn nested_job_link<'a>(
        &'a mut self,
        parent_job_execution_id: JobExecutionId,
        node_id: &'a NodeId,
    ) -> BoxFuture<'a, Result<Option<NestedJobLink>, RepositoryError>> {
        Box::pin(async move {
            self.instance_for_execution(parent_job_execution_id)?;
            Ok(self
                .staged
                .nested_job_links
                .get(&(parent_job_execution_id, node_id.clone()))
                .cloned())
        })
    }

    fn latest_nested_job_link<'a>(
        &'a mut self,
        parent_job_instance_id: JobInstanceId,
        node_id: &'a NodeId,
    ) -> BoxFuture<'a, Result<Option<NestedJobLink>, RepositoryError>> {
        Box::pin(async move {
            if !self
                .staged
                .instances_by_id
                .contains_key(&parent_job_instance_id)
            {
                return Err(RepositoryError::JobInstanceNotFound {
                    id: parent_job_instance_id,
                });
            }
            let Some(parent_execution_id) = self
                .staged
                .nested_job_links_by_instance
                .get(&(parent_job_instance_id, node_id.clone()))
                .and_then(|ids| ids.last())
                .copied()
            else {
                return Ok(None);
            };
            self.staged
                .nested_job_links
                .get(&(parent_execution_id, node_id.clone()))
                .cloned()
                .map(Some)
                .ok_or(RepositoryError::NestedJobStateCorrupt)
        })
    }

    fn create_nested_job_link<'a>(
        &'a mut self,
        request: &'a NestedJobLinkRequest,
    ) -> BoxFuture<'a, Result<NestedJobLink, RepositoryError>> {
        Box::pin(async move {
            let parent_instance = self.instance_for_execution(request.parent_job_execution_id())?;
            if parent_instance != request.parent_job_instance_id() {
                return Err(RepositoryError::NestedJobStateCorrupt);
            }
            let link_key = (request.parent_job_execution_id(), request.node_id().clone());
            if let Some(existing) = self.matching_nested_job_link(
                request.parent_job_execution_id(),
                request.node_id(),
                request.child_definition(),
                request.child_parameters(),
            )? {
                return Ok(existing);
            }

            let child_name = request
                .child_definition()
                .job_name()
                .cloned()
                .ok_or(RepositoryError::NestedJobStateCorrupt)?;
            let child_key = JobInstanceKey::new(child_name, request.child_parameters());
            let child_instance = self
                .select_or_create_job_instance(&child_key)
                .await?
                .instance()
                .clone();
            let latest = self.latest_job_execution(child_instance.id()).await?;
            let child_execution = match latest {
                None => {
                    self.create_job_execution_with_definition(
                        child_instance.id(),
                        request.child_definition(),
                    )
                    .await?
                }
                Some(latest) => {
                    let definition = self
                        .staged
                        .execution_definitions
                        .get(&latest.id())
                        .ok_or(RepositoryError::NestedJobStateCorrupt)?;
                    if definition != request.child_definition() {
                        return Err(RepositoryError::NestedJobStateCorrupt);
                    }
                    match latest.metadata().status() {
                        BatchStatus::Completed => {
                            let parameters = self
                                .staged
                                .job_parameters
                                .get(&latest.id())
                                .ok_or(RepositoryError::NestedJobStateCorrupt)?;
                            if parameters != request.child_parameters() {
                                return Err(RepositoryError::NestedJobStateCorrupt);
                            }
                            latest
                        }
                        BatchStatus::Failed | BatchStatus::Stopped => {
                            self.create_job_execution_with_definition(
                                child_instance.id(),
                                request.child_definition(),
                            )
                            .await?
                        }
                        BatchStatus::Starting
                        | BatchStatus::Started
                        | BatchStatus::Stopping
                        | BatchStatus::Unknown => {
                            return Err(RepositoryError::NestedJobChildUnresolved {
                                child_execution_id: latest.id(),
                                status: latest.metadata().status(),
                            });
                        }
                        _ => {
                            return Err(RepositoryError::NestedJobStateCorrupt);
                        }
                    }
                }
            };
            self.store_nested_job_parameters(child_execution.id(), request.child_parameters())?;

            let link = NestedJobLink::new(
                parent_instance,
                request.parent_job_execution_id(),
                request.node_id().clone(),
                request.child_definition().clone(),
                child_instance.id(),
                child_execution.id(),
                request.linked_at(),
                None,
            );
            self.staged.nested_job_links.insert(link_key, link.clone());
            self.staged
                .nested_job_links_by_instance
                .entry((parent_instance, request.node_id().clone()))
                .or_default()
                .push(request.parent_job_execution_id());
            Ok(link)
        })
    }

    fn continue_nested_job_link<'a>(
        &'a mut self,
        parent_job_execution_id: JobExecutionId,
        node_id: &'a NodeId,
        prior_parent_job_execution_id: JobExecutionId,
        linked_at: SystemTime,
    ) -> BoxFuture<'a, Result<NestedJobLink, RepositoryError>> {
        Box::pin(async move {
            let parent_instance = self.instance_for_execution(parent_job_execution_id)?;
            if let Some(existing) = self
                .staged
                .nested_job_links
                .get(&(parent_job_execution_id, node_id.clone()))
                .cloned()
            {
                return Ok(existing);
            }
            let prior = self
                .staged
                .nested_job_links
                .get(&(prior_parent_job_execution_id, node_id.clone()))
                .cloned()
                .ok_or(RepositoryError::NestedJobStateCorrupt)?;
            if prior.parent_job_instance_id() != parent_instance {
                return Err(RepositoryError::NestedJobStateCorrupt);
            }
            let prior_parameters = self
                .staged
                .job_parameters
                .get(&prior.child_job_execution_id())
                .cloned()
                .ok_or(RepositoryError::NestedJobStateCorrupt)?;
            let prior_child = self
                .staged
                .job_executions
                .get(&prior.child_job_execution_id())
                .cloned()
                .ok_or(RepositoryError::NestedJobStateCorrupt)?;
            let child_execution = match prior_child.metadata().status() {
                BatchStatus::Completed => prior_child,
                BatchStatus::Failed | BatchStatus::Stopped => {
                    self.create_job_execution_with_definition(
                        prior.child_job_instance_id(),
                        prior.child_definition(),
                    )
                    .await?
                }
                BatchStatus::Starting
                | BatchStatus::Started
                | BatchStatus::Stopping
                | BatchStatus::Unknown => {
                    return Err(RepositoryError::NestedJobChildUnresolved {
                        child_execution_id: prior_child.id(),
                        status: prior_child.metadata().status(),
                    });
                }
                _ => {
                    return Err(RepositoryError::NestedJobStateCorrupt);
                }
            };
            match self.staged.job_parameters.get(&child_execution.id()) {
                Some(existing) if existing != &prior_parameters => {
                    return Err(RepositoryError::NestedJobStateCorrupt);
                }
                Some(_) => {}
                None => {
                    self.staged
                        .job_parameters
                        .insert(child_execution.id(), prior_parameters);
                }
            }
            let link = NestedJobLink::new(
                parent_instance,
                parent_job_execution_id,
                node_id.clone(),
                prior.child_definition().clone(),
                prior.child_job_instance_id(),
                child_execution.id(),
                linked_at,
                if child_execution.id() == prior.child_job_execution_id() {
                    prior.terminal().cloned()
                } else {
                    None
                },
            );
            self.staged
                .nested_job_links
                .insert((parent_job_execution_id, node_id.clone()), link.clone());
            self.staged
                .nested_job_links_by_instance
                .entry((parent_instance, node_id.clone()))
                .or_default()
                .push(parent_job_execution_id);
            Ok(link)
        })
    }

    fn nested_job_parameters<'a>(
        &'a mut self,
        parent_job_execution_id: JobExecutionId,
        node_id: &'a NodeId,
    ) -> BoxFuture<'a, Result<JobParameters, RepositoryError>> {
        Box::pin(async move {
            let link = self
                .staged
                .nested_job_links
                .get(&(parent_job_execution_id, node_id.clone()))
                .ok_or(RepositoryError::NestedJobStateCorrupt)?;
            self.staged
                .job_parameters
                .get(&link.child_job_execution_id())
                .cloned()
                .ok_or(RepositoryError::NestedJobStateCorrupt)
        })
    }

    fn job_execution_context(
        &mut self,
        job_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<Option<crate::ExecutionContext>, RepositoryError>> {
        Box::pin(async move {
            self.instance_for_execution(job_execution_id)?;
            Ok(self
                .staged
                .fork_job_contexts
                .get(&job_execution_id)
                .cloned())
        })
    }

    fn scope_job_execution_context(
        &mut self,
        job_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<Option<crate::ExecutionContext>, RepositoryError>> {
        Box::pin(async move {
            self.instance_for_execution(job_execution_id)?;
            Ok(self
                .staged
                .fork_job_contexts
                .get(&job_execution_id)
                .cloned())
        })
    }

    fn observe_nested_job_terminal<'a>(
        &'a mut self,
        parent_job_execution_id: JobExecutionId,
        node_id: &'a NodeId,
        observed_at: SystemTime,
    ) -> BoxFuture<'a, Result<NestedJobLink, RepositoryError>> {
        Box::pin(async move {
            let key = (parent_job_execution_id, node_id.clone());
            let link = self
                .staged
                .nested_job_links
                .get(&key)
                .cloned()
                .ok_or(RepositoryError::NestedJobStateCorrupt)?;
            let child = self
                .staged
                .job_executions
                .get(&link.child_job_execution_id())
                .ok_or(RepositoryError::NestedJobStateCorrupt)?;
            let status = child.metadata().status();
            if !matches!(
                status,
                BatchStatus::Completed | BatchStatus::Failed | BatchStatus::Stopped
            ) {
                return Err(RepositoryError::NestedJobChildUnresolved {
                    child_execution_id: child.id(),
                    status,
                });
            }
            if let Some(existing) = link.terminal() {
                if existing.status() != status
                    || existing.exit_status() != child.metadata().exit_status()
                {
                    return Err(RepositoryError::NestedJobStateCorrupt);
                }
                return Ok(link);
            }
            let observed = NestedJobTerminalObservation::new(
                status,
                child.metadata().exit_status().clone(),
                observed_at,
            );
            let link = link.with_terminal(observed);
            self.staged.nested_job_links.insert(key, link.clone());
            Ok(link)
        })
    }

    fn create_step_partition_plan<'a>(
        &'a mut self,
        step_execution_id: StepExecutionId,
        entries: &'a [PartitionPlanEntry],
    ) -> BoxFuture<'a, Result<Vec<StepPartition>, RepositoryError>> {
        Box::pin(async move {
            let parent = self.staged.step_executions.get(&step_execution_id).ok_or(
                RepositoryError::StepExecutionNotFound {
                    id: step_execution_id,
                },
            )?;
            if !matches!(
                parent.metadata().status(),
                BatchStatus::Starting | BatchStatus::Started
            ) {
                return Err(RepositoryError::PartitionParentNotActive {
                    step_execution_id,
                    status: parent.metadata().status(),
                });
            }
            if entries.is_empty() {
                return Err(RepositoryError::EmptyPartitionPlan);
            }
            if entries.len() > usize::from(MAX_PARTITIONS) {
                return Err(RepositoryError::PartitionPlanTooLarge {
                    max: usize::from(MAX_PARTITIONS),
                });
            }
            if self
                .staged
                .step_partitions_by_step
                .contains_key(&step_execution_id)
            {
                return Err(RepositoryError::PartitionPlanExists { step_execution_id });
            }
            let mut keys = BTreeSet::new();
            for entry in entries {
                if !keys.insert(entry.key().clone()) {
                    return Err(RepositoryError::DuplicatePartitionKey);
                }
            }

            let mut partitions = Vec::with_capacity(entries.len());
            for (index, entry) in entries.iter().cloned().enumerate() {
                let id = self.next_step_partition_id()?;
                let ordinal = u32::try_from(index.saturating_add(1))
                    .map_err(|_| RepositoryError::PartitionStateCorrupt)?;
                let partition = StepPartition::starting(id, step_execution_id, ordinal, entry);
                self.staged.step_partitions.insert(id, partition.clone());
                partitions.push(partition);
            }
            self.staged.step_partitions_by_step.insert(
                step_execution_id,
                partitions.iter().map(StepPartition::id).collect(),
            );
            self.created_partition_plans.insert(step_execution_id);
            Ok(partitions)
        })
    }

    fn step_partition_plan(
        &mut self,
        step_execution_id: StepExecutionId,
    ) -> BoxFuture<'_, Result<Vec<StepPartition>, RepositoryError>> {
        Box::pin(async move {
            if !self.staged.step_executions.contains_key(&step_execution_id) {
                return Err(RepositoryError::StepExecutionNotFound {
                    id: step_execution_id,
                });
            }
            let mut partitions = self
                .staged
                .step_partitions_by_step
                .get(&step_execution_id)
                .into_iter()
                .flatten()
                .map(|id| {
                    self.staged
                        .step_partitions
                        .get(id)
                        .cloned()
                        .ok_or(RepositoryError::PartitionStateCorrupt)
                })
                .collect::<Result<Vec<_>, _>>()?;
            partitions.sort_by(|left, right| left.key().cmp(right.key()));
            Ok(partitions)
        })
    }

    fn restart_step_partition_plan(
        &mut self,
        source_step_execution_id: StepExecutionId,
        target_step_execution_id: StepExecutionId,
    ) -> BoxFuture<'_, Result<Vec<StepPartition>, RepositoryError>> {
        Box::pin(async move {
            if self
                .staged
                .step_partitions_by_step
                .contains_key(&target_step_execution_id)
            {
                return Err(RepositoryError::PartitionPlanExists {
                    step_execution_id: target_step_execution_id,
                });
            }
            let source_parent = self
                .staged
                .step_executions
                .get(&source_step_execution_id)
                .ok_or(RepositoryError::StepExecutionNotFound {
                    id: source_step_execution_id,
                })?;
            let source_job = self
                .staged
                .job_executions
                .get(&source_parent.job_execution_id())
                .ok_or(RepositoryError::PartitionStateCorrupt)?;
            if !matches!(
                source_job.metadata().status(),
                BatchStatus::Failed | BatchStatus::Stopped
            ) {
                return Err(RepositoryError::PartitionStateCorrupt);
            }
            let target_parent = self
                .staged
                .step_executions
                .get(&target_step_execution_id)
                .ok_or(RepositoryError::StepExecutionNotFound {
                    id: target_step_execution_id,
                })?;
            let target_job = self
                .staged
                .job_executions
                .get(&target_parent.job_execution_id())
                .ok_or(RepositoryError::PartitionStateCorrupt)?;
            if source_job.job_instance_id() != target_job.job_instance_id()
                || self.staged.attempt_of(source_job) >= self.staged.attempt_of(target_job)
            {
                return Err(RepositoryError::PartitionStateCorrupt);
            }
            if !matches!(
                target_parent.metadata().status(),
                BatchStatus::Starting | BatchStatus::Started
            ) {
                return Err(RepositoryError::PartitionParentNotActive {
                    step_execution_id: target_step_execution_id,
                    status: target_parent.metadata().status(),
                });
            }
            let source_ids = self
                .staged
                .step_partitions_by_step
                .get(&source_step_execution_id)
                .cloned()
                .ok_or(RepositoryError::PartitionStateCorrupt)?;
            let mut copied = Vec::with_capacity(source_ids.len());
            for source_id in source_ids {
                let source = self
                    .staged
                    .step_partitions
                    .get(&source_id)
                    .cloned()
                    .ok_or(RepositoryError::PartitionStateCorrupt)?;
                let id = self.next_step_partition_id()?;
                let partition = if source.status() == BatchStatus::Completed {
                    if source.worker_step_execution_id().is_none() {
                        return Err(RepositoryError::PartitionStateCorrupt);
                    }
                    StepPartition::from_snapshot(
                        id,
                        target_step_execution_id,
                        source.worker_step_execution_id(),
                        source.key().clone(),
                        source.ordinal(),
                        source.status(),
                        source.exit_status().clone(),
                        source.counts(),
                        source.context().clone(),
                        ExecutionVersion::INITIAL,
                    )
                } else {
                    StepPartition::starting(
                        id,
                        target_step_execution_id,
                        source.ordinal(),
                        PartitionPlanEntry::new(source.key().clone(), source.context().clone())
                            .map_err(|_| RepositoryError::PartitionStateCorrupt)?,
                    )
                };
                self.staged.step_partitions.insert(id, partition.clone());
                copied.push(partition);
            }
            self.staged.step_partitions_by_step.insert(
                target_step_execution_id,
                copied.iter().map(StepPartition::id).collect(),
            );
            self.created_partition_plans
                .insert(target_step_execution_id);
            Ok(copied)
        })
    }

    fn assign_step_partition(
        &mut self,
        id: StepPartitionId,
        expected_version: ExecutionVersion,
        worker_step_execution_id: StepExecutionId,
    ) -> BoxFuture<'_, Result<StepPartition, RepositoryError>> {
        Box::pin(async move {
            let mut partition = self
                .staged
                .step_partitions
                .get(&id)
                .cloned()
                .ok_or(RepositoryError::StepPartitionNotFound { id })?;
            if self
                .created_partition_plans
                .contains(&partition.step_execution_id())
            {
                return Err(RepositoryError::PartitionPlanNotCommitted {
                    step_execution_id: partition.step_execution_id(),
                });
            }
            let parent = self
                .staged
                .step_executions
                .get(&partition.step_execution_id())
                .ok_or(RepositoryError::PartitionStateCorrupt)?;
            if parent.metadata().status() != BatchStatus::Started {
                return Err(RepositoryError::PartitionParentNotActive {
                    step_execution_id: parent.id(),
                    status: parent.metadata().status(),
                });
            }
            partition
                .assign(expected_version, worker_step_execution_id)
                .map_err(|error| map_partition_mutation(id, error))?;
            let worker = self
                .staged
                .step_executions
                .get(&worker_step_execution_id)
                .ok_or(RepositoryError::StepExecutionNotFound {
                    id: worker_step_execution_id,
                })?;
            if partition.step_execution_id() == worker_step_execution_id
                || parent.job_execution_id() != worker.job_execution_id()
            {
                return Err(RepositoryError::PartitionWorkerMismatch {
                    partition_id: id,
                    worker_step_execution_id,
                });
            }
            if self.staged.step_partitions.values().any(|candidate| {
                candidate.worker_step_execution_id() == Some(worker_step_execution_id)
            }) {
                return Err(RepositoryError::PartitionWorkerAlreadyAssigned {
                    worker_step_execution_id,
                });
            }
            self.staged.step_partitions.insert(id, partition.clone());
            Ok(partition)
        })
    }

    fn complete_step_partition(
        &mut self,
        id: StepPartitionId,
        expected_version: ExecutionVersion,
        worker_step_execution_id: StepExecutionId,
    ) -> BoxFuture<'_, Result<StepPartition, RepositoryError>> {
        Box::pin(async move {
            if self
                .repository
                .fail_next_partition_publication
                .swap(false, Ordering::AcqRel)
            {
                return Err(RepositoryError::Unavailable);
            }
            let mut partition = self
                .staged
                .step_partitions
                .get(&id)
                .cloned()
                .ok_or(RepositoryError::StepPartitionNotFound { id })?;
            let parent = self
                .staged
                .step_executions
                .get(&partition.step_execution_id())
                .ok_or(RepositoryError::PartitionStateCorrupt)?;
            if !matches!(
                parent.metadata().status(),
                BatchStatus::Started | BatchStatus::Stopping
            ) {
                return Err(RepositoryError::PartitionParentNotActive {
                    step_execution_id: parent.id(),
                    status: parent.metadata().status(),
                });
            }
            if partition.worker_step_execution_id() != Some(worker_step_execution_id) {
                return Err(RepositoryError::PartitionWorkerStale {
                    partition_id: id,
                    worker_step_execution_id,
                });
            }
            let worker = self
                .staged
                .step_executions
                .get(&worker_step_execution_id)
                .ok_or(RepositoryError::StepExecutionNotFound {
                    id: worker_step_execution_id,
                })?;
            if worker.job_execution_id() != parent.job_execution_id() {
                return Err(RepositoryError::PartitionWorkerMismatch {
                    partition_id: id,
                    worker_step_execution_id,
                });
            }
            let result = PartitionResult::from_worker(worker).map_err(|_| {
                RepositoryError::PartitionAggregationIncomplete {
                    step_execution_id: parent.id(),
                    status: worker.metadata().status(),
                }
            })?;
            partition
                .complete(expected_version, &result)
                .map_err(|error| map_partition_mutation(id, error))?;
            self.staged.step_partitions.insert(id, partition.clone());
            Ok(partition.clone())
        })
    }

    fn aggregate_step_partitions(
        &mut self,
        step_execution_id: StepExecutionId,
        expected_version: ExecutionVersion,
        transitioned_at: SystemTime,
    ) -> BoxFuture<'_, Result<StepExecution, RepositoryError>> {
        Box::pin(async move {
            let partitions = self.step_partition_plan(step_execution_id).await?;
            let aggregate = crate::aggregate_step_partitions(&partitions)
                .map_err(|error| map_partition_aggregation(step_execution_id, error))?;
            for partition in &partitions {
                let worker_id = partition.worker_step_execution_id().ok_or(
                    RepositoryError::PartitionAggregationIncomplete {
                        step_execution_id,
                        status: partition.status(),
                    },
                )?;
                let worker = self
                    .staged
                    .step_executions
                    .get(&worker_id)
                    .ok_or(RepositoryError::PartitionStateCorrupt)?;
                if worker.metadata().status() != partition.status()
                    || worker.metadata().exit_status() != partition.exit_status()
                    || worker.metadata().counts() != partition.counts()
                {
                    return Err(RepositoryError::PartitionStateCorrupt);
                }
            }
            let parent = self
                .staged
                .step_executions
                .get(&step_execution_id)
                .cloned()
                .ok_or(RepositoryError::StepExecutionNotFound {
                    id: step_execution_id,
                })?;
            let selected_worker = self
                .staged
                .step_executions
                .get(&aggregate.selected_worker_step_execution_id())
                .ok_or(RepositoryError::PartitionStateCorrupt)?;
            let failure = selected_worker.metadata().failure();
            if let Some(next) = expected_version.get().checked_add(1)
                && parent.version().get() == next
                && parent.metadata().status() == aggregate.status()
                && parent.metadata().exit_status() == aggregate.exit_status()
                && parent.metadata().counts() == aggregate.counts()
                && parent.metadata().failure() == failure
            {
                return Ok(parent);
            }
            if !matches!(
                parent.metadata().status(),
                BatchStatus::Started | BatchStatus::Stopping
            ) {
                return Err(RepositoryError::PartitionParentNotActive {
                    step_execution_id,
                    status: parent.metadata().status(),
                });
            }
            let aggregated = aggregate_partition_parent(
                &parent,
                expected_version,
                &aggregate,
                transitioned_at,
                failure,
            )?;
            self.staged
                .step_executions
                .insert(step_execution_id, aggregated.clone());
            self.aggregated_partition_parent = true;
            self.terminal_step = TerminalWrite::Staged;
            Ok(aggregated)
        })
    }

    fn recover_job_execution<'a>(
        &'a mut self,
        id: JobExecutionId,
        request: &'a RecoveryRequest,
    ) -> BoxFuture<'a, Result<RecoveryResult, RepositoryError>> {
        Box::pin(async move {
            let prior = self
                .staged
                .job_executions
                .get(&id)
                .cloned()
                .ok_or(RepositoryError::JobExecutionNotFound { id })?;
            if self
                .staged
                .recovery_decisions
                .get(&id)
                .is_some_and(|decisions| {
                    decisions
                        .iter()
                        .any(|decision| decision.execution_version() == request.expected_version())
                })
            {
                return Err(RepositoryError::ConcurrentModification);
            }
            let decided_at = self.repository.clock.now();
            let recovered = recovered_execution(&prior, request, decided_at)?;
            let child_ids = self
                .staged
                .step_executions_by_job
                .get(&id)
                .cloned()
                .unwrap_or_default();
            let mut recovered_children = Vec::new();
            for child_id in child_ids {
                let prior_child = self
                    .staged
                    .step_executions
                    .get(&child_id)
                    .cloned()
                    .ok_or(RepositoryError::FlowStateCorrupt)?;
                if let Some(child) = recovered_step_execution(&prior_child, request, decided_at)? {
                    recovered_children.push(child);
                }
            }
            let decision_id = self.next_recovery_decision_id()?;
            let decision = RecoveryDecision::new(
                decision_id,
                id,
                request.expected_version(),
                prior.metadata().status(),
                recovered.metadata().status(),
                request.reason_code().to_owned(),
                request.operator_reference().to_owned(),
                *request.evidence_digest(),
                decided_at,
            );
            self.staged.job_executions.insert(id, recovered.clone());
            self.terminal_job = TerminalWrite::Staged;
            for child in recovered_children {
                self.staged.step_executions.insert(child.id(), child);
                self.terminal_step = TerminalWrite::Staged;
            }
            self.staged.execution_updated_at.insert(id, decided_at);
            self.staged
                .recovery_decisions
                .entry(id)
                .or_default()
                .push(decision.clone());
            Ok(RecoveryResult::new(recovered, decision))
        })
    }

    fn recovery_decision(
        &mut self,
        id: JobExecutionId,
    ) -> BoxFuture<'_, Result<Option<RecoveryDecision>, RepositoryError>> {
        Box::pin(async move {
            if !self.staged.job_executions.contains_key(&id) {
                return Err(RepositoryError::JobExecutionNotFound { id });
            }
            Ok(self
                .staged
                .recovery_decisions
                .get(&id)
                .and_then(|decisions| decisions.first())
                .cloned())
        })
    }

    fn find_operator_request<'a>(
        &'a mut self,
        action: OperatorAction,
        operation_id: &'a OperationId,
    ) -> BoxFuture<'a, Result<Option<OperatorRecord>, RepositoryError>> {
        Box::pin(async move {
            Ok(self
                .staged
                .operator_request_keys
                .get(&(action.as_str(), operation_id.as_str().to_owned()))
                .and_then(|id| self.staged.operator_requests.get(id))
                .cloned())
        })
    }

    fn append_operator_request<'a>(
        &'a mut self,
        draft: &'a OperatorRecordDraft,
    ) -> BoxFuture<'a, Result<OperatorRecord, RepositoryError>> {
        Box::pin(async move {
            let key = (
                draft.action().as_str(),
                draft.operation_id().as_str().to_owned(),
            );
            if self.staged.operator_request_keys.contains_key(&key) {
                return Err(RepositoryError::ConcurrentModification);
            }
            let id = self.next_operator_request_id()?;
            let record = OperatorRecord::from_parts(id, draft.clone());
            self.staged.operator_requests.insert(id, record.clone());
            self.staged.operator_request_keys.insert(key, id);
            Ok(record)
        })
    }

    fn request_execution_stop<'a>(
        &'a mut self,
        id: JobExecutionId,
        expected_version: ExecutionVersion,
        _actor: &'a ActorRef,
        requested_at: SystemTime,
    ) -> BoxFuture<'a, Result<JobExecution, RepositoryError>> {
        Box::pin(async move {
            let execution = self
                .staged
                .job_executions
                .get(&id)
                .cloned()
                .ok_or(RepositoryError::JobExecutionNotFound { id })?;
            if execution.version() != expected_version {
                return Err(RepositoryError::Lifecycle(LifecycleError::StaleVersion {
                    expected: expected_version,
                    actual: execution.version(),
                }));
            }
            self.staged.stop_requests.insert(id, requested_at);
            let previous = self
                .staged
                .execution_updated_at
                .get(&id)
                .copied()
                .unwrap_or_else(|| updated_at(&execution));
            self.staged
                .execution_updated_at
                .insert(id, previous.max(requested_at));
            Ok(execution)
        })
    }

    fn claim_execution_owner<'a>(
        &'a mut self,
        id: JobExecutionId,
        expected_version: ExecutionVersion,
        owner: &'a OwnerToken,
        claimed_at: SystemTime,
    ) -> BoxFuture<'a, Result<JobExecution, RepositoryError>> {
        Box::pin(async move {
            let execution = self
                .staged
                .job_executions
                .get(&id)
                .cloned()
                .ok_or(RepositoryError::JobExecutionNotFound { id })?;
            if execution.version() != expected_version {
                return Err(RepositoryError::Lifecycle(LifecycleError::StaleVersion {
                    expected: expected_version,
                    actual: execution.version(),
                }));
            }
            if execution.metadata().status() != BatchStatus::Starting {
                return Err(RepositoryError::ExecutionOwnershipNotAllowed {
                    id,
                    status: execution.metadata().status(),
                });
            }
            if self
                .staged
                .owner_tokens
                .get(&id)
                .is_some_and(|recorded| recorded != owner)
            {
                return Err(RepositoryError::ExecutionOwned { id });
            }
            self.staged.owner_tokens.insert(id, *owner);
            let previous = self
                .staged
                .execution_updated_at
                .get(&id)
                .copied()
                .unwrap_or_else(|| updated_at(&execution));
            self.staged
                .execution_updated_at
                .insert(id, previous.max(claimed_at));
            Ok(execution)
        })
    }

    fn observe_execution_control<'a>(
        &'a mut self,
        id: JobExecutionId,
        owner: &'a OwnerToken,
        observed_at: SystemTime,
    ) -> BoxFuture<'a, Result<crate::ExecutionControl, RepositoryError>> {
        Box::pin(async move {
            let owner_matches = self.staged.owner_tokens.get(&id) == Some(owner);
            let stop_requested = self.staged.stop_requests.contains_key(&id);
            let execution = self
                .staged
                .job_executions
                .get_mut(&id)
                .ok_or(RepositoryError::JobExecutionNotFound { id })?;
            if owner_matches
                && stop_requested
                && matches!(
                    execution.metadata().status(),
                    BatchStatus::Starting | BatchStatus::Started
                )
            {
                execution.transition(
                    execution.version(),
                    LifecycleTransition::new(BatchStatus::Stopping, observed_at),
                )?;
                self.staged.execution_updated_at.insert(id, observed_at);
            }
            Ok(crate::ExecutionControl::new(
                execution.clone(),
                owner_matches,
                stop_requested,
            ))
        })
    }

    fn job_instance_hold(
        &mut self,
        id: JobInstanceId,
    ) -> BoxFuture<'_, Result<Option<RetentionHold>, RepositoryError>> {
        Box::pin(async move {
            if !self.staged.instances_by_id.contains_key(&id) {
                return Err(RepositoryError::JobInstanceNotFound { id });
            }
            Ok(self.staged.holds.get(&id).cloned())
        })
    }

    fn place_instance_hold<'a>(
        &'a mut self,
        id: JobInstanceId,
        actor: &'a ActorRef,
        reason: &'a ReasonCode,
        placed_at: SystemTime,
    ) -> BoxFuture<'a, Result<RetentionHold, RepositoryError>> {
        Box::pin(async move {
            if !self.staged.instances_by_id.contains_key(&id) {
                return Err(RepositoryError::JobInstanceNotFound { id });
            }
            let hold = RetentionHold::new(id, actor.clone(), reason.clone(), placed_at);
            self.staged.holds.insert(id, hold.clone());
            Ok(hold)
        })
    }

    fn release_instance_hold(
        &mut self,
        id: JobInstanceId,
    ) -> BoxFuture<'_, Result<Option<RetentionHold>, RepositoryError>> {
        Box::pin(async move {
            if !self.staged.instances_by_id.contains_key(&id) {
                return Err(RepositoryError::JobInstanceNotFound { id });
            }
            Ok(self.staged.holds.remove(&id))
        })
    }

    fn find_retention_action<'a>(
        &'a mut self,
        action: RetentionAction,
        operation_id: &'a OperationId,
    ) -> BoxFuture<'a, Result<Option<RetentionRecord>, RepositoryError>> {
        Box::pin(async move {
            Ok(self
                .staged
                .retention_action_keys
                .get(&(action.as_str(), operation_id.as_str().to_owned()))
                .and_then(|id| self.staged.retention_actions.get(id))
                .cloned())
        })
    }

    fn append_retention_action<'a>(
        &'a mut self,
        draft: &'a RetentionRecordDraft,
    ) -> BoxFuture<'a, Result<RetentionRecord, RepositoryError>> {
        Box::pin(async move {
            let key = (
                draft.action().as_str(),
                draft.operation_id().as_str().to_owned(),
            );
            if self.staged.retention_action_keys.contains_key(&key) {
                return Err(RepositoryError::ConcurrentModification);
            }
            let id = self.next_retention_action_id()?;
            let record = RetentionRecord::from_parts(id, draft.clone());
            self.staged.retention_actions.insert(id, record.clone());
            self.staged.retention_action_keys.insert(key, id);
            Ok(record)
        })
    }

    fn purge_survey<'a>(
        &'a mut self,
        request: &'a PurgePlanRequest,
    ) -> BoxFuture<'a, Result<PurgeSurvey, RepositoryError>> {
        Box::pin(async move {
            let now = self.repository.clock.now();
            let candidates = self.purge_eligible(request, now);
            let counts = self.purge_counts(&candidates);
            Ok(PurgeSurvey::new(candidates, counts))
        })
    }

    fn apply_purge<'a>(
        &'a mut self,
        plan: &'a PurgePlan,
    ) -> BoxFuture<'a, Result<PurgeCounts, RepositoryError>> {
        Box::pin(async move {
            if plan.candidates().is_empty() {
                return Ok(PurgeCounts::default());
            }
            let batch_limit = usize::try_from(plan.request().batch().get()).unwrap_or(usize::MAX);
            if plan.candidates().len() > batch_limit {
                return Err(RepositoryError::RetentionPlanStale);
            }
            let mut batch_ids = BTreeSet::new();
            for candidate in plan.candidates() {
                if !batch_ids.insert(candidate.job_execution_id()) {
                    return Err(RepositoryError::RetentionPlanStale);
                }
            }
            let now = self.repository.clock.now();
            for candidate in plan.candidates() {
                let execution = self
                    .staged
                    .job_executions
                    .get(&candidate.job_execution_id())
                    .ok_or(RepositoryError::RetentionPlanStale)?;
                let instance = self
                    .staged
                    .instances_by_id
                    .get(&candidate.job_instance_id())
                    .ok_or(RepositoryError::RetentionPlanStale)?;
                let status = execution.metadata().status();
                let age = now
                    .duration_since(self.execution_updated_at(execution))
                    .unwrap_or(Duration::ZERO);
                if execution.job_instance_id() != candidate.job_instance_id()
                    || instance.key().job_name() != plan.request().job_name()
                    || execution.version() != candidate.version()
                    || !plan.request().statuses().contains(status)
                    || age < plan.request().minimum_age()
                    || self.staged.holds.contains_key(&candidate.job_instance_id())
                {
                    return Err(RepositoryError::RetentionPlanStale);
                }
                let siblings_resolved = self
                    .staged
                    .job_executions_by_instance
                    .get(&candidate.job_instance_id())
                    .into_iter()
                    .flatten()
                    .filter_map(|id| self.staged.job_executions.get(id))
                    .all(|sibling| sibling.metadata().status().is_finished());
                let resurrects_restartable =
                    matches!(status, BatchStatus::Completed | BatchStatus::Abandoned)
                        && self
                            .staged
                            .job_executions_by_instance
                            .get(&candidate.job_instance_id())
                            .into_iter()
                            .flatten()
                            .filter(|id| !batch_ids.contains(id))
                            .filter_map(|id| self.staged.job_executions.get(id))
                            .any(|kept| {
                                matches!(
                                    kept.metadata().status(),
                                    BatchStatus::Failed | BatchStatus::Stopped
                                )
                            });
                if !siblings_resolved
                    || resurrects_restartable
                    || self
                        .scope_source_referenced_by_other_execution(execution.id(), &batch_ids)
                        .unwrap_or(true)
                    || self
                        .flow_source_referenced_by_other_execution(execution.id(), &batch_ids)
                        .unwrap_or(true)
                    || self.has_restart_successor(execution.id(), &batch_ids)
                    || self.has_fork_lineage_protection(execution.id(), candidate.job_instance_id())
                    || self.has_nested_child_reference(execution.id())
                {
                    return Err(RepositoryError::RetentionPlanStale);
                }
            }
            // Verify the candidate batch has an acyclic owner-first/leaf-first
            // deletion order before mutating any state (matching PostgreSQL's
            // wave-loop stale check).
            let mut batch_dep_blocked_by: BTreeMap<JobExecutionId, Vec<JobExecutionId>> =
                BTreeMap::new();
            for (child, parent) in self
                .staged
                .restart_sources
                .iter()
                .chain(self.staged.upgrade_sources.iter())
            {
                if batch_ids.contains(child) && batch_ids.contains(parent) {
                    batch_dep_blocked_by
                        .entry(*child)
                        .or_default()
                        .push(*parent);
                }
            }
            for provenance in self.staged.scope_resolution_provenance.values() {
                let owner = provenance.owner_job_execution_id();
                if !batch_ids.contains(&owner) {
                    continue;
                }
                let source_exec = match provenance.source() {
                    ScopeResolutionSource::JobParameter {
                        job_execution_id, ..
                    }
                    | ScopeResolutionSource::JobContext {
                        job_execution_id, ..
                    }
                    | ScopeResolutionSource::Framework {
                        job_execution_id, ..
                    } => Some(*job_execution_id),
                    ScopeResolutionSource::StepContext {
                        step_execution_id: Some(step_id),
                        ..
                    } => Some(
                        self.staged
                            .step_executions
                            .get(step_id)
                            .ok_or(RepositoryError::RetentionPlanStale)?
                            .job_execution_id(),
                    ),
                    ScopeResolutionSource::StepContext {
                        step_execution_id: None,
                        ..
                    } => None,
                    _ => return Err(RepositoryError::RetentionPlanStale),
                };
                if let Some(source_exec) = source_exec
                    && source_exec != owner
                    && batch_ids.contains(&source_exec)
                {
                    batch_dep_blocked_by
                        .entry(owner)
                        .or_default()
                        .push(source_exec);
                }
            }
            for decision in self.staged.flow_decisions.values() {
                let owner = decision.job_execution_id();
                if !batch_ids.contains(&owner) {
                    continue;
                }
                if let Some(step_id) = decision.source_step_execution_id() {
                    let source_exec = self
                        .staged
                        .step_executions
                        .get(&step_id)
                        .ok_or(RepositoryError::RetentionPlanStale)?
                        .job_execution_id();
                    if source_exec != owner && batch_ids.contains(&source_exec) {
                        batch_dep_blocked_by
                            .entry(owner)
                            .or_default()
                            .push(source_exec);
                    }
                }
            }
            if Self::acyclic_subset(&batch_ids, &batch_dep_blocked_by).len() != batch_ids.len() {
                return Err(RepositoryError::RetentionPlanStale);
            }
            let counts = self.purge_counts(plan.candidates());
            // Clear surviving flow decisions' `reused_decision_id` citations
            // pointing at purged decisions, matching PostgreSQL's apply_purge.
            let mut removed_decision_ids = BTreeSet::new();
            for candidate in plan.candidates() {
                if let Some(decision_ids) = self
                    .staged
                    .flow_decisions_by_job
                    .get(&candidate.job_execution_id())
                {
                    removed_decision_ids.extend(decision_ids.iter().copied());
                }
            }
            if !removed_decision_ids.is_empty() {
                for decision in self.staged.flow_decisions.values_mut() {
                    if !batch_ids.contains(&decision.job_execution_id())
                        && decision
                            .reused_decision_id()
                            .is_some_and(|reused| removed_decision_ids.contains(&reused))
                    {
                        *decision = FlowDecision::new(
                            decision.id(),
                            decision.job_execution_id(),
                            decision.sequence(),
                            decision.source_node_id().clone(),
                            decision.source_step_execution_id(),
                            decision.kind(),
                            decision.observed_outcome().clone(),
                            decision.target().clone(),
                            *decision.plan_fingerprint(),
                            *decision.input_digest(),
                            None,
                            decision.decided_at(),
                        );
                    }
                }
            }
            for candidate in plan.candidates() {
                let execution_id = candidate.job_execution_id();
                for decision_id in self
                    .staged
                    .flow_decisions_by_job
                    .remove(&execution_id)
                    .unwrap_or_default()
                {
                    self.staged.flow_decisions.remove(&decision_id);
                }
                self.staged.recovery_decisions.remove(&execution_id);
                let request_ids = self
                    .staged
                    .operator_requests
                    .iter()
                    .filter(|(_, record)| record.job_execution_id() == Some(execution_id))
                    .map(|(id, _)| *id)
                    .collect::<Vec<_>>();
                for request_id in request_ids {
                    if let Some(record) = self.staged.operator_requests.remove(&request_id) {
                        self.staged.operator_request_keys.remove(&(
                            record.action().as_str(),
                            record.operation_id().as_str().to_owned(),
                        ));
                    }
                }
                for step_id in self
                    .staged
                    .step_executions_by_job
                    .remove(&execution_id)
                    .unwrap_or_default()
                {
                    self.remove_step_execution(step_id);
                }
                let removed_links = self
                    .staged
                    .nested_job_links
                    .iter()
                    .filter(|((parent_exec, _), _)| *parent_exec == execution_id)
                    .map(|(key, link)| {
                        (
                            key.clone(),
                            link.parent_job_instance_id(),
                            link.node_id().clone(),
                        )
                    })
                    .collect::<Vec<_>>();
                for (key, parent_inst, node_id) in removed_links {
                    self.staged.nested_job_links.remove(&key);
                    if let Some(parents) = self
                        .staged
                        .nested_job_links_by_instance
                        .get_mut(&(parent_inst, node_id.clone()))
                    {
                        parents.retain(|id| *id != execution_id);
                        if parents.is_empty() {
                            self.staged
                                .nested_job_links_by_instance
                                .remove(&(parent_inst, node_id));
                        }
                    }
                }
                self.staged.job_executions.remove(&execution_id);
                self.staged.execution_attempts.remove(&execution_id);
                self.staged.job_parameters.remove(&execution_id);
                self.staged.fork_job_contexts.remove(&execution_id);
                self.staged.restart_sources.remove(&execution_id);
                self.staged.upgrade_sources.remove(&execution_id);
                self.staged
                    .scope_resolution_provenance
                    .retain(|(_, _, _, owner_job, _), _| *owner_job != execution_id);
                self.staged.execution_updated_at.remove(&execution_id);
                self.staged.owner_tokens.remove(&execution_id);
                self.staged.execution_definitions.remove(&execution_id);
                self.staged.stop_requests.remove(&execution_id);
                if let Some(executions) = self
                    .staged
                    .job_executions_by_instance
                    .get_mut(&candidate.job_instance_id())
                {
                    executions.retain(|id| *id != execution_id);
                }
            }
            let mut touched = plan
                .candidates()
                .iter()
                .map(PurgeCandidate::job_instance_id)
                .collect::<Vec<_>>();
            touched.sort_unstable();
            touched.dedup();
            for instance_id in touched {
                if self
                    .staged
                    .job_executions_by_instance
                    .get(&instance_id)
                    .is_none_or(|executions| !executions.is_empty())
                    || self.staged.nested_job_links.values().any(|link| {
                        link.parent_job_instance_id() == instance_id
                            || link.child_job_instance_id() == instance_id
                    })
                    || self
                        .staged
                        .fork_lineages
                        .values()
                        .any(|lineage| lineage.target_instance_id() == instance_id)
                {
                    continue;
                }
                let Some(instance) = self.staged.instances_by_id.remove(&instance_id) else {
                    continue;
                };
                self.staged.instances_by_key.remove(instance.key());
                self.staged.job_executions_by_instance.remove(&instance_id);
                self.staged
                    .next_execution_attempt_by_instance
                    .remove(&instance_id);
                self.staged.instance_created_at.remove(&instance_id);
                self.staged.holds.remove(&instance_id);
            }
            Ok(counts)
        })
    }

    fn commit<'a>(self: Box<Self>) -> BoxFuture<'a, Result<(), RepositoryError>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            let mut current = self
                .repository
                .state
                .lock()
                .map_err(|_| RepositoryError::Unavailable)?;
            if current.revision != self.base_revision {
                return Err(RepositoryError::ConcurrentModification);
            }
            if matches!(self.terminal_step, TerminalWrite::Staged)
                && self
                    .repository
                    .fail_next_step_terminal_commit
                    .swap(false, Ordering::AcqRel)
            {
                return Err(RepositoryError::Unavailable);
            }
            if matches!(self.terminal_job, TerminalWrite::Staged)
                && self.repository.fail_next_job_terminal_commit.try_update(
                    Ordering::AcqRel,
                    Ordering::Acquire,
                    |remaining| remaining.checked_sub(1),
                ) == Ok(1)
            {
                return Err(RepositoryError::Unavailable);
            }
            let mut staged = self.staged;
            staged.revision = current
                .revision
                .checked_add(1)
                .ok_or(RepositoryError::ConcurrentModification)?;
            let terminal_unknown = matches!(self.terminal_step, TerminalWrite::Staged)
                && self
                    .repository
                    .lose_next_step_terminal_ack
                    .swap(false, Ordering::AcqRel);
            if terminal_unknown
                && self
                    .repository
                    .stale_terminal_ack_read
                    .swap(false, Ordering::AcqRel)
            {
                let previous = staged.step_executions.iter().find_map(|(id, next)| {
                    let old = current.step_executions.get(id)?;
                    (old != next
                        && matches!(
                            next.metadata().status(),
                            BatchStatus::Completed
                                | BatchStatus::Failed
                                | BatchStatus::Stopped
                                | BatchStatus::Unknown
                                | BatchStatus::Abandoned
                        ))
                    .then(|| old.clone())
                });
                let ready = previous.is_some();
                *self
                    .repository
                    .stale_step_read
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = previous;
                self.repository
                    .stale_step_read_ready
                    .store(ready, Ordering::Release);
            }
            *current = staged;
            let partition_unknown = self.aggregated_partition_parent
                && self
                    .repository
                    .fail_next_partition_aggregate_commit
                    .swap(false, Ordering::AcqRel);
            let repeat_unknown = self.committed_repeat_iteration
                && self
                    .repository
                    .fail_next_repeat_commit
                    .swap(false, Ordering::AcqRel);
            let fork_unknown = self.created_fork_lineage
                && self
                    .repository
                    .fail_next_fork_commit
                    .swap(false, Ordering::AcqRel);

            let job_unknown = matches!(self.terminal_job, TerminalWrite::Staged)
                && self
                    .repository
                    .lose_next_job_terminal_ack
                    .swap(false, Ordering::AcqRel);
            if terminal_unknown || job_unknown {
                self.repository
                    .terminal_ack_loss_observed
                    .store(true, Ordering::Release);
                if self
                    .repository
                    .reject_terminal_ack_inspection
                    .swap(false, Ordering::AcqRel)
                {
                    self.repository
                        .reject_next_begin
                        .store(true, Ordering::Release);
                }
            }
            if partition_unknown
                || repeat_unknown
                || fork_unknown
                || terminal_unknown
                || job_unknown
            {
                return Err(RepositoryError::CommitOutcomeUnknown);
            }
            Ok(())
        })
    }

    fn rollback<'a>(self: Box<Self>) -> BoxFuture<'a, Result<(), RepositoryError>>
    where
        Self: 'a,
    {
        Box::pin(async move { Ok(()) })
    }
}

fn count_of<T>(values: Option<&Vec<T>>) -> u64 {
    values.map_or(0, |values| u64::try_from(values.len()).unwrap_or(u64::MAX))
}

fn map_partition_mutation(id: StepPartitionId, error: PartitionMutationError) -> RepositoryError {
    match error {
        PartitionMutationError::StaleVersion { expected, actual } => {
            RepositoryError::Lifecycle(LifecycleError::StaleVersion { expected, actual })
        }
        PartitionMutationError::InvalidState { status } => {
            RepositoryError::PartitionUpdateNotAllowed { id, status }
        }
        PartitionMutationError::VersionExhausted => RepositoryError::PartitionStateCorrupt,
    }
}

/// The bounded keyset read port of [`InMemoryJobRepository`].
///
/// The reference explorer reads a consistent snapshot of process-local state.
/// It records no job/step execution context or checkpoint, so those projection
/// fields are absent rather than guessed. Partition plans retain their bounded
/// contexts and expose only redacted descriptors. Its unresolved-execution age
/// bound uses the injected facade clock, because a process-local repository has
/// no separate server time.
#[derive(Clone)]
pub struct InMemoryExplorer {
    state: Arc<Mutex<MemoryState>>,
    clock: Arc<dyn Clock>,
}

impl InMemoryExplorer {
    /// Binds one in-memory repository's state to the explorer port.
    #[must_use]
    pub fn new(repository: &InMemoryJobRepository) -> Self {
        Self {
            state: Arc::clone(&repository.state),
            clock: Arc::clone(&repository.clock),
        }
    }

    fn snapshot(&self) -> Result<MemoryState, ExplorerError> {
        self.state
            .lock()
            .map(|state| state.clone())
            .map_err(|_| ExplorerError::Repository(RepositoryError::Unavailable))
    }
}

impl fmt::Debug for InMemoryExplorer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("InMemoryExplorer")
            .finish_non_exhaustive()
    }
}

const fn identity_after(window: &QueryWindow) -> Option<u64> {
    match window.after() {
        Some(CursorKey::Identity(value)) => Some(*value),
        _ => None,
    }
}

const fn ordered_after(window: &QueryWindow) -> Option<(u64, u64)> {
    match window.after() {
        Some(CursorKey::Ordered { primary, identity }) => Some((*primary, *identity)),
        _ => None,
    }
}

fn name_after(window: &QueryWindow) -> Option<&str> {
    match window.after() {
        Some(CursorKey::Name(value)) => Some(value.as_str()),
        _ => None,
    }
}

fn limit_of(window: &QueryWindow) -> usize {
    usize::from(window.limit())
}

impl ExplorerRepository for InMemoryExplorer {
    fn identity_ceiling<'a>(
        &'a self,
        query: &'a ExplorerQuery,
    ) -> BoxFuture<'a, Result<u64, ExplorerError>> {
        Box::pin(async move {
            let state = self.snapshot()?;
            let ceiling = match query {
                ExplorerQuery::JobNames => state.job_name_order.values().copied().max(),
                ExplorerQuery::Instances { .. } => {
                    state.instances_by_id.keys().next_back().map(|id| id.get())
                }
                ExplorerQuery::Executions { .. } | ExplorerQuery::UnresolvedExecutions { .. } => {
                    state.job_executions.keys().next_back().map(|id| id.get())
                }
                ExplorerQuery::StepExecutions { .. } => {
                    state.step_executions.keys().next_back().map(|id| id.get())
                }
                ExplorerQuery::RecoveryDecisions { .. } => state
                    .recovery_decisions
                    .values()
                    .flatten()
                    .map(|decision| decision.id().get())
                    .max(),
                ExplorerQuery::FlowDecisions { .. } => {
                    state.flow_decisions.keys().next_back().map(|id| id.get())
                }
                ExplorerQuery::StepPartitions { .. } => {
                    state.step_partitions.keys().next_back().map(|id| id.get())
                }
                ExplorerQuery::OperatorRequests { .. } => state
                    .operator_requests
                    .keys()
                    .next_back()
                    .map(|id| id.get()),
                ExplorerQuery::DefinitionRevisions { job_name }
                | ExplorerQuery::DefinitionUpgrades { job_name } => state
                    .definition_explorer_order
                    .iter()
                    .filter(|((name, _), _)| name == job_name)
                    .map(|(_, order)| *order)
                    .max(),
                ExplorerQuery::ForkLineages {
                    source_execution_id,
                } => state
                    .fork_lineages
                    .values()
                    .filter(|lineage| lineage.source_execution_id() == *source_execution_id)
                    .map(|lineage| lineage.target_execution_id().get())
                    .max(),
                ExplorerQuery::NestedJobLinks {
                    parent_job_execution_id,
                } => state
                    .nested_job_links
                    .values()
                    .filter(|link| link.parent_job_execution_id() == *parent_job_execution_id)
                    .map(|link| link.child_job_execution_id().get())
                    .max(),
                ExplorerQuery::ScopeResolutions { job_execution_id } => state
                    .scope_explorer_order
                    .iter()
                    .filter(|((_, _, _, owner, _), _)| owner == job_execution_id)
                    .map(|(_, order)| *order)
                    .max(),
                // Absorbs any query added later: this adapter cannot bound a
                // traversal it does not know, so it reports the missing
                // capability instead of paging from a guessed ceiling.
                _ => return Err(ExplorerError::UnsupportedCapability),
            };
            Ok(ceiling.unwrap_or(0))
        })
    }

    fn job_names<'a>(
        &'a self,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<JobName>, ExplorerError>> {
        Box::pin(async move {
            let state = self.snapshot()?;
            let after = name_after(window);
            Ok(state
                .job_name_order
                .iter()
                .filter(|(_, order)| **order <= window.ceiling())
                .map(|(name, _)| name)
                .filter(|name| after.is_none_or(|after| name.as_str() > after))
                .take(limit_of(window))
                .cloned()
                .collect())
        })
    }

    fn instances<'a>(
        &'a self,
        job_name: &'a JobName,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<JobInstanceProjection>, ExplorerError>> {
        Box::pin(async move {
            let state = self.snapshot()?;
            let after = identity_after(window);
            let rows = state
                .instances_by_id
                .values()
                .rev()
                .filter(|instance| instance.key().job_name() == job_name)
                .filter(|instance| instance.id().get() <= window.ceiling())
                .filter(|instance| after.is_none_or(|after| instance.id().get() < after))
                .take(limit_of(window))
                .map(|instance| state.job_instance_projection(instance))
                .collect::<Vec<_>>();
            Ok(rows)
        })
    }

    fn executions<'a>(
        &'a self,
        job_instance_id: JobInstanceId,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<JobExecutionProjection>, ExplorerError>> {
        Box::pin(async move {
            let state = self.snapshot()?;
            if !state.instances_by_id.contains_key(&job_instance_id) {
                return Err(ExplorerError::Repository(
                    RepositoryError::JobInstanceNotFound {
                        id: job_instance_id,
                    },
                ));
            }
            let after = ordered_after(window);
            state
                .job_executions_by_instance
                .get(&job_instance_id)
                .into_iter()
                .flatten()
                .rev()
                .filter_map(|id| state.job_executions.get(id))
                .filter(|execution| execution.id().get() <= window.ceiling())
                .filter(|execution| {
                    after.is_none_or(|after| {
                        (u64::from(state.attempt_of(execution)), execution.id().get()) < after
                    })
                })
                .take(limit_of(window))
                .map(|execution| state.job_execution_projection(execution))
                .collect()
        })
    }

    fn execution(
        &self,
        job_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<Option<JobExecutionProjection>, ExplorerError>> {
        Box::pin(async move {
            let state = self.snapshot()?;
            state
                .job_executions
                .get(&job_execution_id)
                .map(|execution| state.job_execution_projection(execution))
                .transpose()
        })
    }

    fn step_executions<'a>(
        &'a self,
        job_execution_id: JobExecutionId,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<StepExecutionProjection>, ExplorerError>> {
        Box::pin(async move {
            let state = self.snapshot()?;
            if !state.job_executions.contains_key(&job_execution_id) {
                return Err(ExplorerError::Repository(
                    RepositoryError::JobExecutionNotFound {
                        id: job_execution_id,
                    },
                ));
            }
            let after = identity_after(window);
            Ok(state
                .step_executions_by_job
                .get(&job_execution_id)
                .into_iter()
                .flatten()
                .filter_map(|id| state.step_executions.get(id))
                .filter(|execution| execution.id().get() <= window.ceiling())
                .filter(|execution| after.is_none_or(|after| execution.id().get() > after))
                .take(limit_of(window))
                .map(|execution| state.step_execution_projection(execution))
                .collect())
        })
    }

    fn unresolved_executions<'a>(
        &'a self,
        minimum_age: Duration,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<JobExecutionProjection>, ExplorerError>> {
        Box::pin(async move {
            let state = self.snapshot()?;
            let now = self.clock.now();
            let after = identity_after(window);
            state
                .job_executions
                .values()
                .filter(|execution| !execution.metadata().status().is_finished())
                .filter(|execution| execution.id().get() <= window.ceiling())
                .filter(|execution| after.is_none_or(|after| execution.id().get() > after))
                .filter(|execution| {
                    now.duration_since(updated_at(execution))
                        .unwrap_or(Duration::ZERO)
                        >= minimum_age
                })
                .take(limit_of(window))
                .map(|execution| state.job_execution_projection(execution))
                .collect()
        })
    }

    fn recovery_decisions<'a>(
        &'a self,
        job_execution_id: JobExecutionId,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<RecoveryDecision>, ExplorerError>> {
        Box::pin(async move {
            let state = self.snapshot()?;
            let after = identity_after(window);
            Ok(state
                .recovery_decisions
                .get(&job_execution_id)
                .into_iter()
                .flatten()
                .filter(|decision| decision.id().get() <= window.ceiling())
                .filter(|decision| after.is_none_or(|after| decision.id().get() > after))
                .take(limit_of(window))
                .cloned()
                .collect())
        })
    }

    fn flow_decisions<'a>(
        &'a self,
        job_execution_id: JobExecutionId,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<FlowDecision>, ExplorerError>> {
        Box::pin(async move {
            let state = self.snapshot()?;
            let after = ordered_after(window);
            let mut decisions = state
                .flow_decisions_by_job
                .get(&job_execution_id)
                .into_iter()
                .flatten()
                .filter_map(|id| state.flow_decisions.get(id))
                .filter(|decision| decision.id().get() <= window.ceiling())
                .filter(|decision| {
                    after.is_none_or(|after| {
                        (decision.sequence().get(), decision.id().get()) > after
                    })
                })
                .collect::<Vec<_>>();
            // Format-4 branches may commit in any order. Apply the keyset
            // ordering before the page limit, or a cursor can skip a row.
            decisions.sort_by_key(|decision| (decision.sequence(), decision.id()));
            Ok(decisions
                .into_iter()
                .take(limit_of(window))
                .cloned()
                .collect())
        })
    }

    fn step_partitions<'a>(
        &'a self,
        step_execution_id: StepExecutionId,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<StepPartitionProjection>, ExplorerError>> {
        Box::pin(async move {
            let state = self.snapshot()?;
            if !state.step_executions.contains_key(&step_execution_id) {
                return Err(ExplorerError::Repository(
                    RepositoryError::StepExecutionNotFound {
                        id: step_execution_id,
                    },
                ));
            }
            let after = identity_after(window);
            state
                .step_partitions_by_step
                .get(&step_execution_id)
                .into_iter()
                .flatten()
                .filter_map(|id| state.step_partitions.get(id))
                .filter(|partition| partition.id().get() <= window.ceiling())
                .filter(|partition| after.is_none_or(|after| partition.id().get() > after))
                .take(limit_of(window))
                .map(|partition| {
                    Ok(StepPartitionProjection::new(
                        partition.id(),
                        partition.step_execution_id(),
                        partition.key().as_str().to_owned(),
                        partition.ordinal(),
                        partition.status(),
                        partition.exit_status().clone(),
                        partition.counts(),
                        partition.version(),
                        partition.worker_step_execution_id(),
                        Some(StateEnvelopeDescriptor::new(
                            DurableStateKind::ExecutionContext,
                            partition.context().format_version(),
                            partition.context().schema_id().clone(),
                            partition.context().schema_version(),
                            partition.context().encoded_len(),
                        )),
                    ))
                })
                .collect()
        })
    }

    fn operator_requests<'a>(
        &'a self,
        job_execution_id: JobExecutionId,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<OperatorRecord>, ExplorerError>> {
        Box::pin(async move {
            let state = self.snapshot()?;
            let after = identity_after(window);
            Ok(state
                .operator_requests
                .values()
                .filter(|record| record.job_execution_id() == Some(job_execution_id))
                .filter(|record| record.id().get() <= window.ceiling())
                .filter(|record| after.is_none_or(|after| record.id().get() > after))
                .take(limit_of(window))
                .cloned()
                .collect())
        })
    }

    fn definition_revisions<'a>(
        &'a self,
        job_name: &'a JobName,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<DefinitionRevisionProjection>, ExplorerError>> {
        Box::pin(async move {
            let state = self.snapshot()?;
            let after = identity_after(window);
            let mut rows = state
                .definition_registry
                .iter()
                .filter(|((name, _), _)| name == job_name)
                .filter_map(|(key, registration)| {
                    state
                        .definition_explorer_order
                        .get(key)
                        .copied()
                        .map(|order| (order, key, registration))
                })
                .filter(|(order, _, _)| *order <= window.ceiling())
                .filter(|(order, _, _)| after.is_none_or(|after| *order < after))
                .collect::<Vec<_>>();
            rows.sort_by_key(|(order, _, _)| std::cmp::Reverse(*order));
            rows.into_iter()
                .take(limit_of(window))
                .map(|(_, key, registration)| {
                    state.definition_revision_projection(key, registration)
                })
                .collect()
        })
    }

    fn definition_upgrades<'a>(
        &'a self,
        job_name: &'a JobName,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<DefinitionUpgradeProjection>, ExplorerError>> {
        Box::pin(async move {
            let state = self.snapshot()?;
            let after = ordered_after(window);
            let mut rows = state
                .definition_upgrades
                .iter()
                .filter(|((name, _, _), _)| name == job_name)
                .map(|(_, upgrade)| state.definition_upgrade_projection(job_name, upgrade))
                .collect::<Result<Vec<_>, _>>()?;
            rows.retain(|(source_order, target_order, _)| {
                *source_order <= window.ceiling()
                    && *target_order <= window.ceiling()
                    && after.is_none_or(|after| (*source_order, *target_order) > after)
            });
            rows.sort_by_key(|(source_order, target_order, _)| (*source_order, *target_order));
            Ok(rows
                .into_iter()
                .take(limit_of(window))
                .map(|(_, _, projection)| projection)
                .collect())
        })
    }

    fn fork_lineages<'a>(
        &'a self,
        source_execution_id: JobExecutionId,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<ForkLineageProjection>, ExplorerError>> {
        Box::pin(async move {
            let state = self.snapshot()?;
            let after = identity_after(window);
            let mut rows = state
                .fork_lineages
                .values()
                .filter(|lineage| lineage.source_execution_id() == source_execution_id)
                .filter(|lineage| lineage.target_execution_id().get() <= window.ceiling())
                .filter(|lineage| {
                    after.is_none_or(|after| lineage.target_execution_id().get() > after)
                })
                .map(MemoryState::fork_lineage_projection)
                .collect::<Vec<_>>();
            rows.sort_by_key(ForkLineageProjection::target_execution_id);
            Ok(rows.into_iter().take(limit_of(window)).collect())
        })
    }

    fn nested_job_links<'a>(
        &'a self,
        parent_job_execution_id: JobExecutionId,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<NestedJobLinkProjection>, ExplorerError>> {
        Box::pin(async move {
            let state = self.snapshot()?;
            let after = identity_after(window);
            let mut rows = state
                .nested_job_links
                .values()
                .filter(|link| link.parent_job_execution_id() == parent_job_execution_id)
                .filter(|link| link.child_job_execution_id().get() <= window.ceiling())
                .filter(|link| {
                    after.is_none_or(|after| link.child_job_execution_id().get() > after)
                })
                .map(MemoryState::nested_job_link_projection)
                .collect::<Vec<_>>();
            rows.sort_by_key(NestedJobLinkProjection::child_execution_id);
            Ok(rows.into_iter().take(limit_of(window)).collect())
        })
    }

    fn scope_resolutions<'a>(
        &'a self,
        job_execution_id: JobExecutionId,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<ScopeResolutionProjection>, ExplorerError>> {
        Box::pin(async move {
            let state = self.snapshot()?;
            let after = identity_after(window);
            let mut rows = state
                .scope_resolution_provenance
                .iter()
                .filter(|((_, _, _, owner, _), _)| *owner == job_execution_id)
                .filter_map(|(key, provenance)| {
                    state
                        .scope_explorer_order
                        .get(key)
                        .copied()
                        .map(|order| (order, provenance.clone()))
                })
                .filter(|(order, _)| *order <= window.ceiling())
                .filter(|(order, _)| after.is_none_or(|after| *order > after))
                .collect::<Vec<_>>();
            rows.sort_by_key(|(order, _)| *order);
            Ok(rows
                .into_iter()
                .take(limit_of(window))
                .map(|(order, provenance)| ScopeResolutionProjection::new(order, provenance))
                .collect())
        })
    }

    fn repeat_state<'a>(
        &'a self,
        step_execution_id: StepExecutionId,
        repeat_id: &'a RepeatId,
    ) -> BoxFuture<'a, Result<Option<RepeatStateProjection>, ExplorerError>> {
        Box::pin(async move {
            let state = self.snapshot()?;
            Ok(state
                .repeat_executions
                .get(&(step_execution_id, repeat_id.clone()))
                .map(MemoryState::repeat_state_projection))
        })
    }
}

impl RecoveryRepository for InMemoryExplorer {
    fn recovery_snapshot<'a>(
        &'a self,
        execution_id: JobExecutionId,
        current_owner: &'a OwnerToken,
    ) -> BoxFuture<'a, Result<RecoverySnapshot, RepositoryError>> {
        Box::pin(async move {
            let state = self
                .state
                .lock()
                .map_err(|_| RepositoryError::Unavailable)?
                .clone();
            let execution = state
                .job_executions
                .get(&execution_id)
                .ok_or(RepositoryError::JobExecutionNotFound { id: execution_id })?;
            let owner = match state.owner_tokens.get(&execution_id) {
                None => OwnerObservation::Absent,
                Some(recorded) if recorded == current_owner => OwnerObservation::CurrentProcess,
                Some(_) => OwnerObservation::OtherProcess,
            };
            let latest_step = state
                .step_executions_by_job
                .get(&execution_id)
                .and_then(|ids| ids.last())
                .and_then(|id| state.step_executions.get(id))
                .map(|step| RecoveryStepEvidence::new(step.id(), step.metadata().status(), None));
            let unknown_commit = execution.metadata().status() == BatchStatus::Unknown
                || execution.metadata().failure().is_some_and(|failure| {
                    failure.category() == crate::FailureCategory::UnknownCommit
                })
                || latest_step
                    .as_ref()
                    .is_some_and(|step| step.status() == BatchStatus::Unknown);
            let committed_flow_decision = state
                .flow_decisions_by_job
                .get(&execution_id)
                .is_some_and(|decisions| !decisions.is_empty());
            let ambiguous_external_effect = state
                .execution_definitions
                .get(&execution_id)
                .is_none_or(definition_has_ambiguous_effect);
            Ok(RecoverySnapshot::new(
                execution_id,
                execution.metadata().status(),
                state.attempt_of(execution),
                execution.version(),
                owner,
                state
                    .execution_updated_at
                    .get(&execution_id)
                    .copied()
                    .unwrap_or_else(|| updated_at(execution)),
                self.clock.now(),
                latest_step,
                crate::RecoveryMarkers::new()
                    .with_unknown_commit(unknown_commit)
                    .with_committed_flow_decision(committed_flow_decision)
                    .with_ambiguous_external_effect(ambiguous_external_effect),
            ))
        })
    }
}

fn definition_has_ambiguous_effect(definition: &DefinitionIdentity) -> bool {
    let Ok(document) = serde_json::from_slice::<serde_json::Value>(definition.canonical_manifest())
    else {
        return true;
    };
    document
        .get("delivery_mode")
        .and_then(serde_json::Value::as_str)
        != Some("atomic_same_resource")
}
