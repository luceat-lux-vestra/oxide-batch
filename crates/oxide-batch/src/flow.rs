//! Durable execution of bounded M3 flows and the M4 tasklet-only local
//! parallel-split and partition slices.

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt;
use std::num::NonZeroU64;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::SystemTime;

use futures_util::{FutureExt, StreamExt};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::custom_leaf::invoke_custom_leaf;
use crate::runtime::{invoke_after_step, invoke_before_step, invoke_tasklet};
use crate::{
    BackoffOutcome, BatchStatus, BoxFuture, Clock, CompiledExecutionPlan, CompiledFlowScope,
    ExecutionAttempt, ExecutionCorrelation, ExecutionCounts, ExitCode, ExitStatus, FailureCategory,
    FailureSummary, FaultDecision, FaultDescriptor, FaultEvidence, FaultPhase, FlowDecision,
    FlowDecisionRequest, FlowDecisionSequence, FlowNode, FlowSelectionError, FlowStepState,
    FlowTarget, FlowTransitionKind, IdGenerator, JobExecution, JobExecutionId, JobInstance,
    JobInstanceId, JobInstanceKey, JobName, JobParameters, JobRepository, LifecycleTransition,
    ListenerContext, ListenerFailure, ListenerFailureKind, ListenerPhase, NodeId, PartitionKey,
    PartitionPlanEntry, RepositoryCapability, RepositoryError, RetryOrdinal, RetryReservation,
    ScopeKind, ScopedComponentId, SkipCounts, StartLimit, StepExecution, StepExecutionId, StepName,
    StepPartition, StopPollInterval, StopTiming, StopToken, TaskletContext,
    TaskletExecutionOutcome, TaskletFailure, TaskletJob, TaskletOutcome, TaskletStep, TerminalKind,
};

pub(crate) fn decision_matches_manifest(manifest: &Value, request: &FlowDecisionRequest) -> bool {
    let Some(document) = manifest.as_object() else {
        return false;
    };
    let format = document.get("format").and_then(Value::as_u64);
    if !matches!(
        format,
        Some(value)
            if value == u64::from(oxide_batch_core::MANIFEST_FORMAT_FLOW)
                || value == u64::from(oxide_batch_core::MANIFEST_FORMAT_LOCAL_SCALE)
                || value == u64::from(oxide_batch_core::MANIFEST_FORMAT_ADVANCED_FLOW)
    ) {
        return false;
    }
    let advanced = matches!(
        format,
        Some(value)
            if value == u64::from(oxide_batch_core::MANIFEST_FORMAT_ADVANCED_FLOW)
    );
    let source_is_declared = document
        .get("nodes")
        .and_then(Value::as_array)
        .is_some_and(|nodes| {
            nodes.iter().any(|node| {
                let kind = node.get("kind").and_then(Value::as_str);
                let kind_matches = match request.kind() {
                    FlowTransitionKind::Decider => kind == Some("decision"),
                    FlowTransitionKind::SplitAggregate => kind == Some("join"),
                    FlowTransitionKind::NestedJobExit => kind == Some("nested_job"),
                    FlowTransitionKind::StepExit | FlowTransitionKind::CompletedStepReuse => {
                        matches!(kind, Some("step" | "partitioned_step" | "custom_leaf"))
                    }
                    // Absorbs any transition kind added later: an unrecognized
                    // kind matches no declared node, so the decision is
                    // rejected rather than accepted against a guessed node.
                    _ => false,
                };
                node.get("id").and_then(Value::as_str) == Some(request.source_node_id().as_str())
                    && kind_matches
                    && (!advanced
                        || node.get("decision_sequence").and_then(Value::as_u64)
                            == Some(request.sequence().get()))
            })
        });
    if !source_is_declared {
        return false;
    }
    document
        .get("transitions")
        .and_then(Value::as_array)
        .and_then(|transitions| {
            transitions.iter().find(|transition| {
                transition.get("source").and_then(Value::as_str)
                    == Some(request.source_node_id().as_str())
                    && transition
                        .get("pattern")
                        .and_then(Value::as_str)
                        .and_then(|pattern| crate::ExitPattern::new(pattern).ok())
                        .is_some_and(|pattern| pattern.matches(request.observed_outcome()))
            })
        })
        .and_then(|transition| transition.get("target"))
        .is_some_and(|target| manifest_target_matches(target, request.target()))
}

fn manifest_target_matches(value: &Value, target: &FlowTarget) -> bool {
    match target {
        FlowTarget::Node(node) => value.get("node").and_then(Value::as_str) == Some(node.as_str()),
        FlowTarget::Terminal(terminal) => {
            value.get("terminal").and_then(Value::as_str) == Some(terminal.as_str())
        }
    }
}

/// Durable preceding-step data supplied to a decider.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DecisionStepInput {
    node_id: NodeId,
    execution_id: StepExecutionId,
    status: BatchStatus,
    exit_status: ExitStatus,
    counts: ExecutionCounts,
    context: Option<crate::ExecutionContext>,
}

impl DecisionStepInput {
    fn from_state(state: &FlowStepState) -> Self {
        Self {
            node_id: state.node_id().clone(),
            execution_id: state.execution().id(),
            status: state.execution().metadata().status(),
            exit_status: state.execution().metadata().exit_status().clone(),
            counts: state.execution().metadata().counts(),
            context: state.context().cloned(),
        }
    }

    /// Borrows the preceding stable logical ID.
    #[must_use]
    pub const fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    /// Returns the durable step-attempt identifier.
    #[must_use]
    pub const fn execution_id(&self) -> StepExecutionId {
        self.execution_id
    }

    /// Returns the durable lifecycle status.
    #[must_use]
    pub const fn status(&self) -> BatchStatus {
        self.status
    }

    /// Borrows the durable exit outcome.
    #[must_use]
    pub const fn exit_status(&self) -> &ExitStatus {
        &self.exit_status
    }

    /// Returns the durable counters.
    #[must_use]
    pub const fn counts(&self) -> ExecutionCounts {
        self.counts
    }

    /// Borrows committed step context when available.
    #[must_use]
    pub const fn context(&self) -> Option<&crate::ExecutionContext> {
        self.context.as_ref()
    }
}

/// Immutable, sensitivity-aware input supplied to one decider invocation.
pub struct DecisionInput<'a> {
    job_instance_id: JobInstanceId,
    job_execution_id: JobExecutionId,
    attempt: ExecutionAttempt,
    plan_fingerprint: [u8; 32],
    node_id: &'a NodeId,
    parameters: &'a JobParameters,
    preceding_step: Option<DecisionStepInput>,
}

impl fmt::Debug for DecisionInput<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DecisionInput")
            .field("job_instance_id", &self.job_instance_id)
            .field("job_execution_id", &self.job_execution_id)
            .field("attempt", &self.attempt)
            .field("node_id", &self.node_id)
            .field("parameters", &"<redacted>")
            .field("preceding_step", &self.preceding_step)
            .finish_non_exhaustive()
    }
}

impl DecisionInput<'_> {
    /// Returns the logical job instance.
    #[must_use]
    pub const fn job_instance_id(&self) -> JobInstanceId {
        self.job_instance_id
    }

    /// Returns the current execution attempt.
    #[must_use]
    pub const fn job_execution_id(&self) -> JobExecutionId {
        self.job_execution_id
    }

    /// Returns the positive attempt number.
    #[must_use]
    pub const fn attempt(&self) -> ExecutionAttempt {
        self.attempt
    }

    /// Returns the exact plan fingerprint.
    #[must_use]
    pub const fn plan_fingerprint(&self) -> &[u8; 32] {
        &self.plan_fingerprint
    }

    /// Borrows the decision-node logical ID.
    #[must_use]
    pub const fn node_id(&self) -> &NodeId {
        self.node_id
    }

    /// Borrows typed parameters; their debug representation remains redacted.
    #[must_use]
    pub const fn parameters(&self) -> &JobParameters {
        self.parameters
    }

    /// Borrows the preceding durable step observation, when one exists.
    #[must_use]
    pub const fn preceding_step(&self) -> Option<&DecisionStepInput> {
        self.preceding_step.as_ref()
    }
}

/// A value-redacted decider failure.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DeciderError;

impl DeciderError {
    /// Constructs a redacted failure.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl fmt::Display for DeciderError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("flow decider failed")
    }
}

impl Error for DeciderError {}

/// A deterministic, side-effect-free M3 flow decider.
pub trait JobExecutionDecider: Send + Sync {
    /// Selects one bounded flow-facing exit outcome from durable input.
    fn decide<'a>(
        &'a self,
        input: DecisionInput<'a>,
    ) -> BoxFuture<'a, Result<ExitStatus, DeciderError>>;
}

async fn invoke_decider(
    decider: &dyn JobExecutionDecider,
    input: DecisionInput<'_>,
) -> Result<ExitStatus, FlowFailure> {
    let future = catch_unwind(AssertUnwindSafe(|| decider.decide(input)))
        .map_err(|_| FlowFailure::DeciderPanic)?;
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(Ok(outcome)) => Ok(outcome),
        Ok(Err(_)) => Err(FlowFailure::DeciderError),
        Err(_) => Err(FlowFailure::DeciderPanic),
    }
}

/// A launch-scoped factory for one tasklet inside a bounded split branch.
///
/// A factory is invoked once per branch step and launch attempt before durable
/// work begins. This keeps component instances branch-owned instead of
/// silently sharing one tasklet across concurrent children.
#[derive(Clone)]
pub struct TaskletStepFactory {
    step_name: StepName,
    create: Arc<dyn Fn() -> TaskletStep + Send + Sync>,
}

/// Deterministic inputs supplied once when a partition plan does not yet exist.
#[derive(Clone, Copy, Debug)]
pub struct PartitionPlanRequest<'a> {
    plan_fingerprint: &'a [u8; 32],
    job_instance_id: JobInstanceId,
    node_id: &'a NodeId,
    partition_count: crate::PartitionCount,
}

impl<'a> PartitionPlanRequest<'a> {
    /// Borrows the exact restart-relevant plan fingerprint.
    #[must_use]
    pub const fn plan_fingerprint(self) -> &'a [u8; 32] {
        self.plan_fingerprint
    }

    /// Returns the stable job-instance identity.
    #[must_use]
    pub const fn job_instance_id(self) -> JobInstanceId {
        self.job_instance_id
    }

    /// Borrows the partition-manager logical ID.
    #[must_use]
    pub const fn node_id(self) -> &'a NodeId {
        self.node_id
    }

    /// Returns the exact declared partition count.
    #[must_use]
    pub const fn partition_count(self) -> crate::PartitionCount {
        self.partition_count
    }
}

/// Redacted rejection from an application partitioner.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum PartitionFactoryError {
    /// The partitioner could not produce a valid complete plan.
    Rejected,
}

impl fmt::Display for PartitionFactoryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("partition factory rejected the requested plan")
    }
}

impl Error for PartitionFactoryError {}

/// Launch-scoped deterministic constructor for one complete partition plan.
type PartitionPlanConstructor = dyn for<'a> Fn(PartitionPlanRequest<'a>) -> Result<Vec<PartitionPlanEntry>, PartitionFactoryError>
    + Send
    + Sync;

/// Launch-scoped deterministic constructor for one complete partition plan.
#[derive(Clone)]
pub struct PartitionPlanFactory {
    create: Arc<PartitionPlanConstructor>,
}

impl PartitionPlanFactory {
    /// Wraps one deterministic, bounded plan constructor.
    #[must_use]
    pub fn new(
        create: impl for<'a> Fn(
            PartitionPlanRequest<'a>,
        ) -> Result<Vec<PartitionPlanEntry>, PartitionFactoryError>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self {
            create: Arc::new(create),
        }
    }

    fn create(
        &self,
        request: PartitionPlanRequest<'_>,
    ) -> Result<Vec<PartitionPlanEntry>, PartitionFactoryError> {
        (self.create)(request)
    }
}

impl fmt::Debug for PartitionPlanFactory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("PartitionPlanFactory(<redacted>)")
    }
}

/// Owned, bounded input supplied to one partition worker factory.
#[derive(Clone, Eq, PartialEq)]
pub struct PartitionWorkerInput {
    key: PartitionKey,
    ordinal: u32,
    context: crate::ExecutionContext,
}

impl PartitionWorkerInput {
    fn from_partition(partition: &StepPartition) -> Self {
        Self {
            key: partition.key().clone(),
            ordinal: partition.ordinal(),
            context: partition.context().clone(),
        }
    }

    /// Borrows the byte-exact durable partition key.
    #[must_use]
    pub const fn key(&self) -> &PartitionKey {
        &self.key
    }

    /// Returns the stable one-based partition ordinal.
    #[must_use]
    pub const fn ordinal(&self) -> u32 {
        self.ordinal
    }

    /// Borrows the bounded durable partition context.
    #[must_use]
    pub const fn context(&self) -> &crate::ExecutionContext {
        &self.context
    }
}

impl fmt::Debug for PartitionWorkerInput {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PartitionWorkerInput")
            .field("key", &self.key)
            .field("ordinal", &self.ordinal)
            .field("context", &"<redacted>")
            .finish()
    }
}

/// Per-child constructor that creates an independently owned tasklet step.
#[derive(Clone)]
pub struct PartitionTaskletFactory {
    step_name: StepName,
    create: Arc<dyn Fn(PartitionWorkerInput) -> TaskletStep + Send + Sync>,
}

impl PartitionTaskletFactory {
    /// Declares the worker name and its per-partition constructor.
    #[must_use]
    pub fn new(
        step_name: StepName,
        create: impl Fn(PartitionWorkerInput) -> TaskletStep + Send + Sync + 'static,
    ) -> Self {
        Self {
            step_name,
            create: Arc::new(create),
        }
    }

    /// Borrows the worker step name promised by the factory.
    #[must_use]
    pub const fn step_name(&self) -> &StepName {
        &self.step_name
    }

    fn create(&self, input: PartitionWorkerInput) -> TaskletStep {
        (self.create)(input)
    }
}

impl fmt::Debug for PartitionTaskletFactory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PartitionTaskletFactory")
            .field("step_name", &self.step_name)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
enum NestedJobBinding {
    Tasklet(Arc<TaskletJob>),
}

impl NestedJobBinding {
    fn definition_identity(&self) -> &crate::DefinitionIdentity {
        match self {
            Self::Tasklet(job) => job.definition_identity(),
        }
    }
}

impl fmt::Debug for NestedJobBinding {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("NestedJobBinding")
            .field("definition", self.definition_identity())
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug)]
struct PartitionedTaskletBinding {
    partitioner: PartitionPlanFactory,
    worker: PartitionTaskletFactory,
}

impl TaskletStepFactory {
    /// Declares the step name and its launch-scoped constructor.
    #[must_use]
    pub fn new(
        step_name: StepName,
        create: impl Fn() -> TaskletStep + Send + Sync + 'static,
    ) -> Self {
        Self {
            step_name,
            create: Arc::new(create),
        }
    }

    /// Borrows the step name promised by this factory.
    #[must_use]
    pub const fn step_name(&self) -> &StepName {
        &self.step_name
    }

    fn create(&self) -> TaskletStep {
        (self.create)()
    }
}

impl fmt::Debug for TaskletStepFactory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TaskletStepFactory")
            .field("step_name", &self.step_name)
            .finish_non_exhaustive()
    }
}

/// An executable binding for one compiled format-2 or bounded split flow.
pub struct FlowJob {
    name: JobName,
    plan: CompiledExecutionPlan,
    steps: BTreeMap<NodeId, TaskletStep>,
    deciders: BTreeMap<NodeId, Arc<dyn JobExecutionDecider>>,
    split_tasklets: BTreeMap<NodeId, TaskletStepFactory>,
    partitioned_tasklets: BTreeMap<NodeId, PartitionedTaskletBinding>,
    nested_jobs: BTreeMap<NodeId, NestedJobBinding>,
    custom_leaves: BTreeMap<NodeId, crate::CustomLeafRegistration>,
    repeat_registrations: BTreeMap<NodeId, crate::RepeatRuntimeRegistration>,
    scoped_components:
        BTreeMap<(ScopeKind, crate::ScopedComponentId), crate::ScopedComponentRegistration>,
}

impl fmt::Debug for FlowJob {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FlowJob")
            .field("name", &self.name)
            .field("definition", self.plan.definition_identity())
            .field("step_count", &self.steps.len())
            .field("decider_count", &self.deciders.len())
            .field("split_tasklet_count", &self.split_tasklets.len())
            .field(
                "partitioned_tasklet_count",
                &self.partitioned_tasklets.len(),
            )
            .field("nested_job_count", &self.nested_jobs.len())
            .field("custom_leaf_count", &self.custom_leaves.len())
            .field(
                "repeat_registration_count",
                &self.repeat_registrations.len(),
            )
            .field("scoped_component_count", &self.scoped_components.len())
            .finish()
    }
}

impl FlowJob {
    /// Starts binding executable components to a compiled format-2 or format-3 plan.
    ///
    /// # Errors
    ///
    /// Rejects a compatibility plan or a plan identified under another job.
    pub fn new(name: JobName, plan: CompiledExecutionPlan) -> Result<Self, FlowJobError> {
        if !matches!(
            plan.manifest_format(),
            oxide_batch_core::MANIFEST_FORMAT_FLOW
                | oxide_batch_core::MANIFEST_FORMAT_LOCAL_SCALE
                | oxide_batch_core::MANIFEST_FORMAT_ADVANCED_FLOW
        ) {
            return Err(FlowJobError::UnsupportedManifest {
                format: plan.manifest_format(),
            });
        }
        if plan.definition_identity().job_name() != Some(&name) {
            return Err(FlowJobError::JobNameMismatch);
        }
        Ok(Self {
            name,
            plan,
            steps: BTreeMap::new(),
            deciders: BTreeMap::new(),
            split_tasklets: BTreeMap::new(),
            partitioned_tasklets: BTreeMap::new(),
            nested_jobs: BTreeMap::new(),
            custom_leaves: BTreeMap::new(),
            repeat_registrations: BTreeMap::new(),
            scoped_components: BTreeMap::new(),
        })
    }

    /// Binds one tasklet step to a compiled step node.
    ///
    /// # Errors
    ///
    /// Rejects an unknown node, a decision node, a name mismatch, or a second
    /// binding for the same logical ID.
    pub fn with_tasklet_step(
        mut self,
        node_id: NodeId,
        step: TaskletStep,
    ) -> Result<Self, FlowJobError> {
        self.bind_tasklet_step(node_id, step)?;
        Ok(self)
    }

    pub(crate) fn bind_tasklet_step(
        &mut self,
        node_id: NodeId,
        step: TaskletStep,
    ) -> Result<(), FlowJobError> {
        let Some(FlowNode::Step(compiled)) = self.plan.node(&node_id) else {
            return Err(FlowJobError::WrongNodeKind { node: node_id });
        };
        if !matches!(compiled.components(), crate::StepComponents::Tasklet(_)) {
            return Err(FlowJobError::ComponentMismatch { node: node_id });
        }
        if compiled.step_name() != step.name() {
            return Err(FlowJobError::StepNameMismatch { node: node_id });
        }
        if self.steps.insert(node_id.clone(), step).is_some() {
            return Err(FlowJobError::DuplicateBinding { node: node_id });
        }
        Ok(())
    }

    pub(crate) fn bind_chunk_tasklet(
        &mut self,
        node_id: NodeId,
        step: TaskletStep,
    ) -> Result<(), FlowJobError> {
        let Some(FlowNode::Step(compiled)) = self.plan.node(&node_id) else {
            return Err(FlowJobError::WrongNodeKind { node: node_id });
        };
        if !matches!(compiled.components(), crate::StepComponents::Chunk { .. }) {
            return Err(FlowJobError::ComponentMismatch { node: node_id });
        }
        if compiled.step_name() != step.name() {
            return Err(FlowJobError::StepNameMismatch { node: node_id });
        }
        if self.steps.insert(node_id.clone(), step).is_some() {
            return Err(FlowJobError::DuplicateBinding { node: node_id });
        }
        Ok(())
    }

    /// Binds one deterministic decider to a compiled decision node.
    ///
    /// # Errors
    ///
    /// Rejects an unknown/step node or a duplicate binding.
    pub fn with_decider(
        mut self,
        node_id: NodeId,
        decider: Arc<dyn JobExecutionDecider>,
    ) -> Result<Self, FlowJobError> {
        if !matches!(self.plan.node(&node_id), Some(FlowNode::Decision(_))) {
            return Err(FlowJobError::WrongNodeKind { node: node_id });
        }
        if self.deciders.insert(node_id.clone(), decider).is_some() {
            return Err(FlowJobError::DuplicateBinding { node: node_id });
        }
        Ok(self)
    }

    /// Binds a launch-scoped tasklet factory to one embedded split step.
    ///
    /// # Errors
    ///
    /// Rejects an unknown/non-tasklet branch step, a declared-name mismatch,
    /// or a second binding for the same logical ID.
    pub fn with_split_tasklet_factory(
        mut self,
        node_id: NodeId,
        factory: TaskletStepFactory,
    ) -> Result<Self, FlowJobError> {
        let Some(compiled) = split_step(&self.plan, &node_id) else {
            return Err(FlowJobError::WrongNodeKind { node: node_id });
        };
        if !matches!(compiled.components(), crate::StepComponents::Tasklet(_)) {
            return Err(FlowJobError::ComponentMismatch { node: node_id });
        }
        if compiled.step_name() != factory.step_name() {
            return Err(FlowJobError::StepNameMismatch { node: node_id });
        }
        if self
            .split_tasklets
            .insert(node_id.clone(), factory)
            .is_some()
        {
            return Err(FlowJobError::DuplicateBinding { node: node_id });
        }
        Ok(self)
    }

    /// Binds a deterministic plan factory and independent tasklet factory to
    /// one compiled local partition manager.
    ///
    /// # Errors
    ///
    /// Rejects an unknown/non-tasklet partition node, worker-name mismatch,
    /// or duplicate binding.
    pub fn with_partitioned_tasklet(
        mut self,
        node_id: NodeId,
        partitioner: PartitionPlanFactory,
        worker: PartitionTaskletFactory,
    ) -> Result<Self, FlowJobError> {
        let Some(FlowNode::PartitionedStep(compiled)) = self.plan.node(&node_id) else {
            return Err(FlowJobError::WrongNodeKind { node: node_id });
        };
        if !matches!(
            compiled.worker().components(),
            crate::StepComponents::Tasklet(_)
        ) {
            return Err(FlowJobError::ComponentMismatch { node: node_id });
        }
        if compiled.worker().step_name() != worker.step_name() {
            return Err(FlowJobError::StepNameMismatch { node: node_id });
        }
        if self
            .partitioned_tasklets
            .insert(
                node_id.clone(),
                PartitionedTaskletBinding {
                    partitioner,
                    worker,
                },
            )
            .is_some()
        {
            return Err(FlowJobError::DuplicateBinding { node: node_id });
        }
        Ok(self)
    }

    /// Binds one separately durable tasklet child job to a nested-job node.
    ///
    /// # Errors
    ///
    /// Rejects a non-nested node, a child whose exact definition identity differs
    /// from the compiled declaration, or a second binding for the same node.
    pub fn with_nested_tasklet_job(
        mut self,
        node_id: NodeId,
        child: Arc<TaskletJob>,
    ) -> Result<Self, FlowJobError> {
        let Some(FlowNode::NestedJob(compiled)) = self.plan.node(&node_id) else {
            return Err(FlowJobError::WrongNodeKind { node: node_id });
        };
        if compiled.child_definition() != child.definition_identity() {
            return Err(FlowJobError::NestedJobDefinitionMismatch { node: node_id });
        }
        if self
            .nested_jobs
            .insert(node_id.clone(), NestedJobBinding::Tasklet(child))
            .is_some()
        {
            return Err(FlowJobError::DuplicateBinding { node: node_id });
        }
        Ok(self)
    }

    /// Binds one exact registered handler to a compiled custom-leaf node.
    ///
    /// # Errors
    ///
    /// Rejects a non-custom node, identity/listener mismatch, or duplicate binding.
    pub fn with_custom_leaf_registration(
        mut self,
        node_id: NodeId,
        registration: crate::CustomLeafRegistration,
    ) -> Result<Self, FlowJobError> {
        let Some(FlowNode::CustomLeaf(compiled)) = self.plan.node(&node_id) else {
            return Err(FlowJobError::WrongNodeKind { node: node_id });
        };
        if !custom_leaf_registration_matches(compiled, &registration) {
            return Err(FlowJobError::CustomLeafRegistrationMismatch { node: node_id });
        }
        if self
            .custom_leaves
            .insert(node_id.clone(), registration)
            .is_some()
        {
            return Err(FlowJobError::DuplicateBinding { node: node_id });
        }
        Ok(self)
    }

    /// Binds one executable repeat wrapper to a compiled step declaration.
    ///
    /// # Errors
    ///
    /// Rejects an undeclared repeat, any policy/interceptor/nesting identity
    /// drift, or a second registration for the same logical step.
    pub fn with_repeat_registration(
        mut self,
        node_id: NodeId,
        registration: crate::RepeatRuntimeRegistration,
    ) -> Result<Self, FlowJobError> {
        let Some(compiled) = repeat_step(&self.plan, &node_id) else {
            return Err(FlowJobError::WrongNodeKind { node: node_id });
        };
        let Some(definition) = compiled.repeat_definition() else {
            return Err(FlowJobError::RepeatRegistrationMismatch { node: node_id });
        };
        if !registration.matches_definition(definition) {
            return Err(FlowJobError::RepeatRegistrationMismatch { node: node_id });
        }
        if self
            .repeat_registrations
            .insert(node_id.clone(), registration)
            .is_some()
        {
            return Err(FlowJobError::DuplicateRepeatBinding { node: node_id });
        }
        Ok(self)
    }

    /// Binds one explicit live component factory to its compiled scoped definition.
    ///
    /// # Errors
    ///
    /// Rejects an undeclared component, factory kind/revision drift, or a second
    /// registration for the same scope and logical component identifier.
    pub fn with_scoped_component_registration(
        mut self,
        registration: crate::ScopedComponentRegistration,
    ) -> Result<Self, FlowJobError> {
        let scope = registration.scope();
        let component = registration.id().clone();
        let Some(compiled) = self.plan.scoped_component(scope, &component) else {
            return Err(FlowJobError::ScopedComponentRegistrationMismatch { scope, component });
        };
        if compiled.factory_kind() != registration.factory_kind()
            || compiled.factory_revision() != registration.factory_revision()
        {
            return Err(FlowJobError::ScopedComponentRegistrationMismatch { scope, component });
        }
        let key = (scope, component.clone());
        if self.scoped_components.insert(key, registration).is_some() {
            return Err(FlowJobError::DuplicateScopedComponentBinding { scope, component });
        }
        Ok(self)
    }

    /// Validates that every compiled node has exactly one executable binding.
    ///
    /// # Errors
    ///
    /// Returns the first missing node in canonical identifier order.
    pub fn validate(&self) -> Result<(), FlowJobError> {
        for (id, node) in self.plan.nodes() {
            if let FlowNode::Split(split) = node {
                for step in split.branches().iter().flat_map(crate::SplitBranch::steps) {
                    if !self.split_tasklets.contains_key(step.id()) {
                        return Err(FlowJobError::MissingBinding {
                            node: step.id().clone(),
                        });
                    }
                    self.validate_repeat_registration(step)?;
                }
                continue;
            }
            let present = match node {
                FlowNode::Step(_) => self.steps.contains_key(id),
                FlowNode::Decision(_) => self.deciders.contains_key(id),
                FlowNode::NestedJob(compiled) => self.nested_jobs.get(id).is_some_and(|binding| {
                    binding.definition_identity() == compiled.child_definition()
                }),
                FlowNode::CustomLeaf(compiled) => {
                    self.custom_leaves.get(id).is_some_and(|registration| {
                        custom_leaf_registration_matches(compiled, registration)
                    })
                }
                FlowNode::Split(_) | FlowNode::Join(_) => true,
                FlowNode::PartitionedStep(_) => self.partitioned_tasklets.contains_key(id),
                // A `FlowNode` variant added after this build accepts no
                // binding this builder knows how to take, so it is reported
                // unbound rather than passed as satisfied.
                _ => false,
            };
            if !present {
                return Err(FlowJobError::MissingBinding { node: id.clone() });
            }
            match node {
                FlowNode::Step(step) => self.validate_repeat_registration(step)?,
                FlowNode::PartitionedStep(partitioned) => {
                    self.validate_repeat_registration(partitioned.worker())?;
                }
                _ => {}
            }
        }

        for component in self.plan.scoped_components() {
            let key = (component.scope(), component.id().clone());
            if !self.scoped_components.contains_key(&key) {
                return Err(FlowJobError::MissingScopedComponentBinding {
                    scope: component.scope(),
                    component: component.id().clone(),
                });
            }
        }
        for scope in [ScopeKind::Job, ScopeKind::Step] {
            let registrations = self
                .scoped_components
                .values()
                .filter(|registration| registration.scope() == scope)
                .cloned()
                .collect::<Vec<_>>();
            if let Err(failure) = crate::scope_live::validate_graph(scope, registrations) {
                return Err(FlowJobError::InvalidScopedComponentGraph {
                    scope,
                    component: failure.component().cloned(),
                });
            }
        }
        Ok(())
    }

    fn validate_repeat_registration(&self, step: &crate::StepNode) -> Result<(), FlowJobError> {
        match (
            step.repeat_definition(),
            self.repeat_registrations.get(step.id()),
        ) {
            (None, None) => Ok(()),
            (Some(definition), Some(registration))
                if registration.matches_definition(definition) =>
            {
                Ok(())
            }
            (Some(_), None) => Err(FlowJobError::MissingRepeatBinding {
                node: step.id().clone(),
            }),
            _ => Err(FlowJobError::RepeatRegistrationMismatch {
                node: step.id().clone(),
            }),
        }
    }

    pub(crate) fn repeat_registration(
        &self,
        node_id: &NodeId,
    ) -> Option<&crate::RepeatRuntimeRegistration> {
        self.repeat_registrations.get(node_id)
    }

    pub(crate) fn scoped_component_registrations(
        &self,
        scope: ScopeKind,
    ) -> Vec<crate::ScopedComponentRegistration> {
        self.scoped_components
            .values()
            .filter(|registration| registration.scope() == scope)
            .cloned()
            .collect()
    }

    fn materialize_split_tasklets(&self) -> Result<BTreeMap<NodeId, TaskletStep>, FlowJobError> {
        let mut tasklets = BTreeMap::new();
        for (node, factory) in &self.split_tasklets {
            let step = catch_unwind(AssertUnwindSafe(|| factory.create()))
                .map_err(|_| FlowJobError::FactoryPanic { node: node.clone() })?;
            if step.name() != factory.step_name() {
                return Err(FlowJobError::StepNameMismatch { node: node.clone() });
            }
            tasklets.insert(node.clone(), step);
        }
        Ok(tasklets)
    }

    /// Borrows the compiled plan.
    #[must_use]
    pub const fn compiled_plan(&self) -> &CompiledExecutionPlan {
        &self.plan
    }
}

/// An executable component assembly that does not match its compiled plan.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum FlowJobError {
    /// General flows require canonical manifest format 2.
    UnsupportedManifest {
        /// Observed manifest format.
        format: u16,
    },
    /// The facade job name and manifest identity differ.
    JobNameMismatch,
    /// The node is absent or has the other executable kind.
    WrongNodeKind {
        /// Logical node that could not accept the binding.
        node: NodeId,
    },
    /// The durable step name differs from the compiled declaration.
    StepNameMismatch {
        /// Logical node whose durable step name differed.
        node: NodeId,
    },
    /// A node was bound more than once.
    DuplicateBinding {
        /// Logical node bound more than once.
        node: NodeId,
    },
    /// A compiled node has no executable component.
    MissingBinding {
        /// Logical node without executable code.
        node: NodeId,
    },
    /// A nested child executable does not match the exact compiled child definition.
    NestedJobDefinitionMismatch {
        /// Mismatched logical nested-job node.
        node: NodeId,
    },
    /// A custom-leaf handler/listener registration does not match its declaration.
    CustomLeafRegistrationMismatch {
        /// Mismatched logical custom-leaf node.
        node: NodeId,
    },
    /// The bound executable does not match the compiled step declaration.
    ComponentMismatch {
        /// Mismatched logical node.
        node: NodeId,
    },
    /// A branch component factory panicked before durable launch.
    FactoryPanic {
        /// Logical branch step whose factory panicked.
        node: NodeId,
    },
    /// A repeat runtime registration does not match its compiled declaration.
    RepeatRegistrationMismatch {
        /// Logical step whose repeat executable identity drifted.
        node: NodeId,
    },
    /// A repeat runtime was registered more than once for one logical step.
    DuplicateRepeatBinding {
        /// Logical step containing the duplicate repeat registration.
        node: NodeId,
    },
    /// A compiled repeat declaration has no executable runtime registration.
    MissingRepeatBinding {
        /// Logical step missing its repeat runtime.
        node: NodeId,
    },
    /// A live component registration does not match its compiled definition.
    ScopedComponentRegistrationMismatch {
        /// Attempt-local scope whose registration mismatched.
        scope: ScopeKind,
        /// Logical component whose registration mismatched.
        component: ScopedComponentId,
    },
    /// One scoped component was registered more than once.
    DuplicateScopedComponentBinding {
        /// Attempt-local scope containing the duplicate.
        scope: ScopeKind,
        /// Logical component registered more than once.
        component: ScopedComponentId,
    },
    /// A compiled scoped component has no application factory registration.
    MissingScopedComponentBinding {
        /// Attempt-local scope missing the registration.
        scope: ScopeKind,
        /// Logical component without a factory registration.
        component: ScopedComponentId,
    },
    /// The process-local component dependency graph is invalid.
    InvalidScopedComponentGraph {
        /// Attempt-local scope whose dependency graph is invalid.
        scope: ScopeKind,
        /// Component nearest the detected graph failure, when available.
        component: Option<ScopedComponentId>,
    },
}

impl fmt::Display for FlowJobError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedManifest { format } => {
                write!(
                    formatter,
                    "flow execution requires manifest format 2 or bounded format 3, found {format}"
                )
            }
            Self::JobNameMismatch => formatter.write_str("flow job name does not match its plan"),
            Self::WrongNodeKind { node } => {
                write!(
                    formatter,
                    "node {} has no matching executable kind",
                    node.as_str()
                )
            }
            Self::StepNameMismatch { node } => {
                write!(
                    formatter,
                    "node {} was bound to a different step name",
                    node.as_str()
                )
            }
            Self::DuplicateBinding { node } => {
                write!(
                    formatter,
                    "node {} has more than one executable binding",
                    node.as_str()
                )
            }
            Self::MissingBinding { node } => {
                write!(
                    formatter,
                    "node {} has no executable binding",
                    node.as_str()
                )
            }
            Self::NestedJobDefinitionMismatch { node } => write!(
                formatter,
                "nested-job node {} was bound to a different child definition",
                node.as_str()
            ),
            Self::CustomLeafRegistrationMismatch { node } => write!(
                formatter,
                "custom-leaf node {} registration does not match its compiled identity",
                node.as_str()
            ),
            Self::ComponentMismatch { node } => write!(
                formatter,
                "node {} executable components do not match the compiled declaration",
                node.as_str()
            ),
            Self::FactoryPanic { node } => write!(
                formatter,
                "node {} component factory panicked",
                node.as_str()
            ),
            Self::RepeatRegistrationMismatch { node } => write!(
                formatter,
                "node {} repeat runtime does not match its compiled declaration",
                node.as_str()
            ),
            Self::DuplicateRepeatBinding { node } => write!(
                formatter,
                "node {} has more than one repeat runtime registration",
                node.as_str()
            ),
            Self::MissingRepeatBinding { node } => write!(
                formatter,
                "node {} declares repeat semantics but has no runtime registration",
                node.as_str()
            ),
            Self::ScopedComponentRegistrationMismatch { scope, component } => write!(
                formatter,
                "{} scoped component {} registration does not match its compiled definition",
                scope.as_str(),
                component.as_str()
            ),
            Self::DuplicateScopedComponentBinding { scope, component } => write!(
                formatter,
                "{} scoped component {} was registered more than once",
                scope.as_str(),
                component.as_str()
            ),
            Self::MissingScopedComponentBinding { scope, component } => write!(
                formatter,
                "{} scoped component {} has no factory registration",
                scope.as_str(),
                component.as_str()
            ),
            Self::InvalidScopedComponentGraph { scope, component } => {
                if let Some(component) = component {
                    write!(
                        formatter,
                        "{} scoped component dependency graph is invalid near {}",
                        scope.as_str(),
                        component.as_str()
                    )
                } else {
                    write!(
                        formatter,
                        "{} scoped component dependency graph is invalid",
                        scope.as_str()
                    )
                }
            }
        }
    }
}

impl Error for FlowJobError {}

const RESERVED_CUSTOM_LEAF_STATE_SCHEMA: &str = "oxide_batch.empty.v1";

fn custom_leaf_registration_matches(
    compiled: &crate::CustomLeafNode,
    registration: &crate::CustomLeafRegistration,
) -> bool {
    compiled.state_schema_id().as_str() != RESERVED_CUSTOM_LEAF_STATE_SCHEMA
        && compiled.kind() == registration.kind()
        && compiled.handler_revision() == registration.handler_revision()
        && compiled.state_schema_id() == registration.state_schema_id()
        && compiled.state_schema_version() == registration.state_schema_version()
        && compiled.fault_policy()
            == registration
                .fault_runtime()
                .map(crate::FaultRuntime::policy)
        && compiled.listener_revisions().len() == registration.listeners().len()
        && compiled
            .listener_revisions()
            .iter()
            .zip(registration.listeners())
            .all(|(declared, (registered, _))| declared == registered)
}

fn split_step<'a>(
    plan: &'a CompiledExecutionPlan,
    node_id: &NodeId,
) -> Option<&'a crate::StepNode> {
    plan.nodes().find_map(|(_, node)| match node {
        FlowNode::Split(split) => split
            .branches()
            .iter()
            .flat_map(crate::SplitBranch::steps)
            .find(|step| step.id() == node_id),
        _ => None,
    })
}

fn repeat_step<'a>(
    plan: &'a CompiledExecutionPlan,
    node_id: &NodeId,
) -> Option<&'a crate::StepNode> {
    if let Some(FlowNode::Step(step)) = plan.node(node_id) {
        return Some(step);
    }
    if let Some(step) = split_step(plan, node_id) {
        return Some(step);
    }
    plan.nodes().find_map(|(_, node)| match node {
        FlowNode::PartitionedStep(partitioned) if partitioned.worker().id() == node_id => {
            Some(partitioned.worker())
        }
        _ => None,
    })
}

/// Why a durable flow attempt ended.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum FlowExecutionOutcome {
    /// A `Complete` terminal was reached.
    Completed,
    /// A `Stop` terminal or cooperative stop was reached.
    Stopped,
    /// The durable outcome is ambiguous and no transition was selected.
    Unknown,
    /// A step, decider, listener, mapping, or start control failed closed.
    Failed(FlowFailure),
}

/// Stable, value-redacted flow failure classification.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum FlowFailure {
    /// A tasklet returned an error or panicked.
    Tasklet(TaskletFailure),
    /// A repeat policy/interceptor boundary failed around the existing body engine.
    Repeat {
        /// Logical step whose repeat wrapper failed.
        node: NodeId,
        /// Deterministic primary/secondary repeat failure authority.
        failure: crate::RepeatFailure,
    },
    /// A step listener returned an error or panicked.
    Listener(TaskletFailure),
    /// A decider returned an error.
    DeciderError,
    /// A decider panicked at the framework boundary.
    DeciderPanic,
    /// The deterministic partitioner rejected its bounded request.
    PartitionerError,
    /// The deterministic partitioner panicked at the framework boundary.
    PartitionerPanic,
    /// A per-child component factory panicked before tasklet invocation.
    PartitionFactoryPanic,
    /// Deterministic nested-job parameter resolution failed before linkage.
    NestedJobMapping {
        /// Logical nested-job node.
        node: NodeId,
        /// Value-redacted mapping category.
        failure: crate::NestedJobMappingFailure,
    },
    /// A linked nested child committed `FAILED`.
    NestedJobChildFailed {
        /// Logical nested-job node.
        node: NodeId,
    },
    /// A custom leaf could not safely admit work or reserve a retry.
    CustomLeafRetryAdmission {
        /// Logical custom-leaf node.
        node: NodeId,
        /// Value-redacted fault-state rejection.
        error: crate::FaultStateError,
    },
    /// A known terminal custom leaf could not retire its exact reservation.
    CustomLeafRetryRetirement {
        /// Logical custom-leaf node.
        node: NodeId,
        /// Value-redacted fault-state rejection.
        error: crate::FaultStateError,
    },
    /// A custom leaf produced or inherited state outside its declared schema.
    CustomLeafState {
        /// Logical custom-leaf node.
        node: NodeId,
    },
    /// A produced exit outcome had no mapping.
    UnmappedExitOutcome {
        /// Source logical node.
        node: NodeId,
        /// Unmapped bounded outcome.
        code: ExitCode,
    },
    /// The instance-wide start limit was exhausted.
    StartLimitExceeded {
        /// Logical step whose start was rejected.
        node: NodeId,
        /// Configured instance-wide maximum.
        limit: StartLimit,
    },
    /// The compiled flow deliberately selected a `Fail` terminal.
    FailTerminal,
    /// A live scoped component failed cleanup after otherwise successful work.
    ScopedCleanup {
        /// Scope whose reverse cleanup observed failures.
        scope: ScopeKind,
        /// Number of components whose cleanup failed.
        failures: usize,
    },
}

/// Final durable observations from one flow attempt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FlowLaunchReport {
    instance: JobInstance,
    job_execution: JobExecution,
    step_executions: Vec<StepExecution>,
    decisions: Vec<FlowDecision>,
    outcome: FlowExecutionOutcome,
    listener_failures: Vec<ListenerFailure>,
    unknown_failure: Option<FlowFailure>,
}

/// Stable, post-commit observations for the bounded flow runtime.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[non_exhaustive]
pub enum FlowEventKind {
    /// One step's terminal lifecycle result committed before transition selection.
    StepResultCommitted,
    /// A selected result and target committed before the target starts.
    DecisionCommitted,
    /// A completed historical step supplied the source result on restart.
    CompletedStepReused,
    /// The instance-wide logical-step start limit rejected another start.
    StartLimitExceeded,
    /// An after-step listener failed without an available diagnostic identifier.
    ///
    /// This event does not imply an UNKNOWN step outcome.
    StepAfterListenerFailed,
}

impl FlowEventKind {
    /// Maps this flow observation into telemetry schema version 1.
    #[must_use]
    pub const fn telemetry_kind(self) -> crate::TelemetryEventKind {
        match self {
            Self::StepResultCommitted => crate::TelemetryEventKind::FlowStepResultCommitted,
            Self::DecisionCommitted => crate::TelemetryEventKind::FlowDecisionCommitted,
            Self::CompletedStepReused => crate::TelemetryEventKind::FlowCompletedStepReused,
            Self::StartLimitExceeded => crate::TelemetryEventKind::StepStartLimitExceeded,
            Self::StepAfterListenerFailed => crate::TelemetryEventKind::StepAfterListenerFailed,
        }
    }

    /// Returns the stable dotted event name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StepResultCommitted => "flow.step_result_committed",
            Self::DecisionCommitted => "flow.decision_committed",
            Self::CompletedStepReused => "flow.completed_step_reused",
            Self::StartLimitExceeded => "step.start_limit_exceeded",
            Self::StepAfterListenerFailed => "step.after_listener.failed",
        }
    }
}

impl fmt::Display for FlowEventKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// A value-redacted flow observation emitted only after its named decision.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FlowEvent {
    kind: FlowEventKind,
    job_name: JobName,
    job_instance_id: JobInstanceId,
    job_execution_id: JobExecutionId,
    job_attempt: ExecutionAttempt,
    source_node_id: NodeId,
    source_step_execution_id: Option<StepExecutionId>,
    target: Option<FlowTarget>,
    occurred_at: SystemTime,
}

impl FlowEvent {
    /// Returns the telemetry schema version carried by this event mapping.
    #[must_use]
    pub const fn schema_version(&self) -> u16 {
        crate::TELEMETRY_SCHEMA_VERSION
    }
    #[allow(clippy::too_many_arguments)]
    const fn new(
        kind: FlowEventKind,
        job_name: JobName,
        job_instance_id: JobInstanceId,
        job_execution_id: JobExecutionId,
        job_attempt: ExecutionAttempt,
        source_node_id: NodeId,
        source_step_execution_id: Option<StepExecutionId>,
        target: Option<FlowTarget>,
        occurred_at: SystemTime,
    ) -> Self {
        Self {
            kind,
            job_name,
            job_instance_id,
            job_execution_id,
            job_attempt,
            source_node_id,
            source_step_execution_id,
            target,
            occurred_at,
        }
    }

    /// Returns the stable event category.
    #[must_use]
    pub const fn kind(&self) -> FlowEventKind {
        self.kind
    }

    /// Borrows the bounded job definition name.
    #[must_use]
    pub const fn job_name(&self) -> &JobName {
        &self.job_name
    }

    /// Returns the logical job instance.
    #[must_use]
    pub const fn job_instance_id(&self) -> JobInstanceId {
        self.job_instance_id
    }

    /// Returns the attempt that emitted this observation.
    #[must_use]
    pub const fn job_execution_id(&self) -> JobExecutionId {
        self.job_execution_id
    }

    /// Returns the instance-scoped job attempt ordinal.
    #[must_use]
    pub const fn job_attempt(&self) -> ExecutionAttempt {
        self.job_attempt
    }

    /// Borrows the bounded logical source node.
    #[must_use]
    pub const fn source_node_id(&self) -> &NodeId {
        &self.source_node_id
    }

    /// Returns the durable source step when this event follows step work.
    #[must_use]
    pub const fn source_step_execution_id(&self) -> Option<StepExecutionId> {
        self.source_step_execution_id
    }

    /// Borrows the selected target for a committed decision.
    #[must_use]
    pub const fn target(&self) -> Option<&FlowTarget> {
        self.target.as_ref()
    }

    /// Returns the injected facade-clock observation instant.
    #[must_use]
    pub const fn occurred_at(&self) -> SystemTime {
        self.occurred_at
    }
}

/// A non-authoritative observer of committed flow decisions.
pub trait FlowEventSink: Send + Sync {
    /// Observes one bounded event. Failure or panic cannot change traversal.
    fn emit(&self, event: &FlowEvent);
}

impl FlowLaunchReport {
    /// Borrows the selected logical instance.
    #[must_use]
    pub const fn instance(&self) -> &JobInstance {
        &self.instance
    }
    /// Borrows the final job-attempt snapshot.
    #[must_use]
    pub const fn job_execution(&self) -> &JobExecution {
        &self.job_execution
    }
    /// Borrows step attempts created by this execution in traversal order.
    #[must_use]
    pub fn step_executions(&self) -> &[StepExecution] {
        &self.step_executions
    }
    /// Borrows committed selected transitions in sequence order.
    #[must_use]
    pub fn decisions(&self) -> &[FlowDecision] {
        &self.decisions
    }
    /// Borrows the classified terminal outcome.
    #[must_use]
    pub const fn outcome(&self) -> &FlowExecutionOutcome {
        &self.outcome
    }
    /// Borrows redacted step-listener failures.
    #[must_use]
    pub fn listener_failures(&self) -> &[ListenerFailure] {
        &self.listener_failures
    }

    /// Borrows the selected redacted failure diagnostic for an unknown outcome,
    /// if one was retained (for example, a failing repeat unwind callback).
    ///
    /// This diagnostic never changes the authoritative `Unknown` outcome.
    #[must_use]
    pub const fn unknown_failure(&self) -> Option<&FlowFailure> {
        self.unknown_failure.as_ref()
    }
}

/// A flow operation that could not produce a trustworthy final report.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum FlowRuntimeError {
    /// The executable assembly is incomplete or mismatched.
    Job(FlowJobError),
    /// Parameter incrementer declaration or application failed before launch.
    Incrementer(crate::IncrementerError),
    /// A repository transaction failed.
    Repository(RepositoryError),
    /// The source custom-leaf retry scope could not be cleared for upgrade.
    DefinitionUpgradeRetirementBlocked {
        /// Source node whose reservations must be reconciled before upgrading.
        node: NodeId,
        /// Value-redacted fault-state rejection.
        error: crate::FaultStateError,
    },
    /// A commit acknowledgement was lost and fresh inspection also failed.
    CommitReconciliation {
        /// Failure encountered while inspecting the ambiguous commit.
        cause: Box<FlowRuntimeError>,
    },
    /// More than one parallel execution reported or confirmed uncertainty.
    ParallelUncertainty {
        /// Higher-priority uncertainty (confirmed before unconfirmed).
        primary: Box<FlowRuntimeError>,
        /// Other uncertainty that must not be discarded.
        secondary: Box<FlowRuntimeError>,
    },
    /// A nested standalone launch could not confirm its persistence.
    NestedLaunchUncertainty {
        /// Original standalone launch error, including child execution identity.
        cause: Box<crate::LaunchError>,
    },
    /// A nested child was unresolved, but parent job finalization also failed.
    NestedUnresolvedFinalization {
        /// Original unresolved child error, including the observed status.
        prior: Box<FlowRuntimeError>,
        /// Error preventing parent finalization.
        cause: Box<FlowRuntimeError>,
    },
    /// A step reported UNKNOWN, but its terminal persistence was not confirmed.
    ///
    /// The execution must not be replayed or treated as durably terminal.
    UnknownStepPersistence {
        /// Execution whose handler reported uncertainty.
        step_execution_id: StepExecutionId,
        /// Original value-redacted flow diagnostic, when available.
        diagnostic: Option<Box<FlowFailure>>,
        /// Error preventing confirmation of the terminal record.
        cause: Box<FlowRuntimeError>,
    },
    /// A durable UNKNOWN child was observed, but parent finalization failed.
    UnknownPartitionFinalization {
        /// Parent step whose terminal persistence was not confirmed.
        step_execution_id: StepExecutionId,
        /// Original worker error, when present.
        prior: Option<Box<FlowRuntimeError>>,
        /// Original value-redacted diagnostic from the selected UNKNOWN worker, when available.
        diagnostic: Option<Box<FlowFailure>>,
        /// Error preventing parent finalization.
        cause: Box<FlowRuntimeError>,
    },
    /// An UNKNOWN job disposition was selected, but finalization was not confirmed.
    UnknownJobFinalization {
        /// Job whose terminal persistence could not be confirmed.
        job_execution_id: JobExecutionId,
        /// Whether an exact durable UNKNOWN child or step was observed.
        confirmed_unknown: bool,
        /// Original parallel or nested execution error, when present.
        prior: Option<Box<FlowRuntimeError>>,
        /// Original value-redacted flow diagnostic, when available.
        diagnostic: Option<Box<FlowFailure>>,
        /// Error preventing job finalization.
        cause: Box<FlowRuntimeError>,
    },
    /// A split observed a durable UNKNOWN branch and a sibling error.
    ///
    /// The job must be finalized as UNKNOWN rather than reporting a
    /// complete split aggregate.
    SplitSiblingUnknown {
        /// Original value-redacted diagnostic from the selected UNKNOWN branch, when available.
        diagnostic: Option<Box<FlowFailure>>,
        /// Original error from the sibling execution.
        sibling: Box<FlowRuntimeError>,
    },
    /// A split observed an unresolved (not confirmed UNKNOWN) nested child
    /// alongside a sibling error. The parent must still fail closed.
    SplitSiblingUnresolved {
        /// Original error from the sibling execution.
        sibling: Box<FlowRuntimeError>,
    },
    /// A split observed a custom-leaf retry retirement failure alongside a
    /// sibling error.
    SplitSiblingRetirementFailure {
        /// Logical custom-leaf node whose reservation could not be retired.
        node: NodeId,
        /// Value-redacted fault-state rejection from retirement.
        error: crate::FaultStateError,
        /// Original error from the sibling execution.
        sibling: Box<FlowRuntimeError>,
    },
    /// A durable UNKNOWN child was observed before a secondary
    /// parallel execution or state-reload error.
    ParallelChildUnknown {
        /// Original value-redacted diagnostic from the selected UNKNOWN child, when available.
        diagnostic: Option<Box<FlowFailure>>,
        /// The secondary error, without a fabricated aggregate result.
        cause: Box<FlowRuntimeError>,
    },
    /// The decision sequence exceeded `u64`.
    DecisionSequenceExhausted,
    /// A facade count could not be represented safely.
    CountExhausted,
    /// Process shutdown stopped intake before this launch was accepted.
    ShuttingDown,
    /// The job definition forbids creating a later execution attempt.
    NonRestartableJob {
        /// Logical instance whose prior committed attempt blocks restart.
        instance_id: JobInstanceId,
    },
    /// The logical step definition forbids re-entry from a later job attempt.
    NonRestartableStep {
        /// Logical instance whose step history blocks re-entry.
        instance_id: JobInstanceId,
        /// Stable logical step identity whose policy rejected restart.
        node_id: NodeId,
    },
    /// The connected repository does not declare a capability the plan needs.
    UndeclaredCapability {
        /// The requirement the plan carries.
        capability: RepositoryCapability,
        /// Shape version of the descriptor that was negotiated.
        descriptor_version: u32,
    },
    /// The connected repository cannot supply the manifest connection budget.
    InsufficientPoolCapacity {
        /// Required finite connection count.
        required: u32,
        /// Repository-reported finite capacity.
        configured: u32,
    },
    /// A durable ambiguous child blocks assignment and parent aggregation.
    UnresolvedPartitionOutcome {
        /// Parent partitioned step execution blocked by uncertainty.
        step_execution_id: StepExecutionId,
    },
    /// A durable ambiguous child blocks assignment and parent aggregation, with a diagnostic.
    UnresolvedPartitionOutcomeWithDiagnostic {
        /// Parent partitioned step execution blocked by uncertainty.
        step_execution_id: StepExecutionId,
        /// Original value-redacted diagnostic from the selected UNKNOWN worker.
        diagnostic: Box<FlowFailure>,
    },
    /// The application partitioner failed before a complete plan committed.
    PartitionerRejected {
        /// Whether the failure crossed a panic boundary.
        panicked: bool,
    },
    /// Typed late-bound input resolution failed before component construction.
    ScopeResolution {
        /// Attempt-local scope that could not resolve.
        scope: ScopeKind,
        /// Logical component whose inputs could not resolve.
        component: ScopedComponentId,
        /// Value-redacted resolution category.
        failure: crate::ScopeResolutionFailure,
    },
    /// Process-local component construction failed before user work.
    ScopeConstruction {
        /// Attempt-local scope that could not be constructed.
        scope: ScopeKind,
        /// Stable value-redacted construction failure category.
        failure: crate::ScopeBuildFailureKind,
        /// Logical component nearest the failure, when available.
        component: Option<ScopedComponentId>,
        /// Number of secondary cleanup failures observed while unwinding.
        cleanup_failures: usize,
    },
}

impl fmt::Display for FlowRuntimeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Job(error) => write!(formatter, "flow job is invalid: {error}"),
            Self::Incrementer(error) => {
                write!(formatter, "flow parameter increment failed: {error}")
            }
            Self::Repository(error) => {
                write!(formatter, "flow repository operation failed: {error}")
            }
            Self::DefinitionUpgradeRetirementBlocked { node, error } => write!(
                formatter,
                "definition upgrade blocked by source custom-leaf retry state at {}: {error}",
                node.as_str()
            ),
            Self::CommitReconciliation { cause } => write!(
                formatter,
                "repository commit outcome is unknown and reconciliation failed: {cause}"
            ),
            Self::ParallelUncertainty { primary, secondary } => write!(
                formatter,
                "parallel uncertainty: {primary}; additional uncertainty: {secondary}"
            ),
            Self::NestedLaunchUncertainty { cause } => {
                write!(formatter, "nested launch persistence is uncertain: {cause}")
            }
            Self::NestedUnresolvedFinalization { prior, cause } => write!(
                formatter,
                "nested child is unresolved: {prior}; parent finalization failed: {cause}"
            ),
            Self::UnknownStepPersistence {
                step_execution_id,
                cause,
                ..
            } => write!(
                formatter,
                "step {step_execution_id} reported UNKNOWN but terminal persistence was not confirmed: {cause}"
            ),
            Self::UnknownPartitionFinalization {
                step_execution_id,
                prior,
                cause,
                ..
            } => {
                write!(
                    formatter,
                    "partition parent {step_execution_id} finalization was not confirmed after durable UNKNOWN: {cause}"
                )?;
                if let Some(prior) = prior {
                    write!(formatter, "; original error: {prior}")?;
                }
                Ok(())
            }
            Self::UnknownJobFinalization {
                job_execution_id,
                confirmed_unknown,
                prior,
                cause,
                ..
            } => {
                write!(
                    formatter,
                    "job {job_execution_id} UNKNOWN finalization was not confirmed (durable UNKNOWN evidence: {confirmed_unknown}): {cause}"
                )?;
                if let Some(prior) = prior {
                    write!(formatter, "; original error: {prior}")?;
                }
                Ok(())
            }
            Self::SplitSiblingUnknown { sibling, .. } => {
                write!(
                    formatter,
                    "split contains an UNKNOWN branch and a sibling error: {sibling}"
                )
            }
            Self::SplitSiblingUnresolved { sibling } => {
                write!(
                    formatter,
                    "split contains an unresolved nested child and a sibling error: {sibling}"
                )
            }
            Self::SplitSiblingRetirementFailure {
                node,
                error,
                sibling,
            } => {
                write!(
                    formatter,
                    "split custom-leaf {} retry retirement failed ({error}) alongside a sibling error: {sibling}",
                    node.as_str()
                )
            }
            Self::ParallelChildUnknown { cause, .. } => {
                write!(formatter, "parallel child is UNKNOWN: {cause}")
            }
            Self::DecisionSequenceExhausted => {
                formatter.write_str("flow decision sequence is exhausted")
            }
            Self::CountExhausted => formatter.write_str("flow execution count is exhausted"),
            Self::ShuttingDown => formatter.write_str("runtime intake is shutting down"),
            Self::NonRestartableJob { instance_id } => write!(
                formatter,
                "job instance {instance_id} is declared non-restartable"
            ),
            Self::NonRestartableStep {
                instance_id,
                node_id,
            } => write!(
                formatter,
                "logical step {} in job instance {instance_id} is declared non-restartable",
                node_id.as_str()
            ),
            Self::UndeclaredCapability { capability, .. } => write!(
                formatter,
                "flow requires {capability}, which the connected repository does not declare"
            ),
            Self::InsufficientPoolCapacity {
                required,
                configured,
            } => write!(
                formatter,
                "flow requires {required} repository connections but only {configured} are configured"
            ),
            Self::UnresolvedPartitionOutcome { step_execution_id }
            | Self::UnresolvedPartitionOutcomeWithDiagnostic {
                step_execution_id, ..
            } => write!(
                formatter,
                "partition parent step execution {step_execution_id} is blocked by an unknown child outcome"
            ),
            Self::PartitionerRejected { panicked } => {
                if *panicked {
                    formatter.write_str("partition factory panicked")
                } else {
                    formatter.write_str("partition factory rejected the plan")
                }
            }
            Self::ScopeResolution {
                scope,
                component,
                failure,
            } => write!(
                formatter,
                "{} scoped component {} input resolution failed: {failure}",
                scope.as_str(),
                component.as_str()
            ),
            Self::ScopeConstruction {
                scope,
                failure,
                component,
                cleanup_failures,
            } => {
                write!(
                    formatter,
                    "{} live scope construction failed: {failure}",
                    scope.as_str()
                )?;
                if let Some(component) = component {
                    write!(formatter, " near {}", component.as_str())?;
                }
                if *cleanup_failures != 0 {
                    write!(
                        formatter,
                        " with {cleanup_failures} secondary cleanup failure(s)"
                    )?;
                }
                Ok(())
            }
        }
    }
}

impl Error for FlowRuntimeError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Job(error) => Some(error),
            Self::Incrementer(error) => Some(error),
            Self::Repository(error) => Some(error),
            Self::DefinitionUpgradeRetirementBlocked { error, .. } => Some(error),
            Self::CommitReconciliation { cause }
            | Self::NestedUnresolvedFinalization { cause, .. }
            | Self::UnknownStepPersistence { cause, .. }
            | Self::UnknownPartitionFinalization { cause, .. }
            | Self::UnknownJobFinalization { cause, .. }
            | Self::ParallelChildUnknown { cause, .. } => Some(cause.as_ref()),
            Self::NestedLaunchUncertainty { cause } => Some(cause.as_ref()),
            Self::ParallelUncertainty { primary, .. } => Some(primary.as_ref()),
            Self::SplitSiblingUnknown { sibling, .. }
            | Self::SplitSiblingUnresolved { sibling }
            | Self::SplitSiblingRetirementFailure { sibling, .. } => Some(sibling.as_ref()),
            Self::DecisionSequenceExhausted
            | Self::CountExhausted
            | Self::ShuttingDown
            | Self::NonRestartableJob { .. }
            | Self::NonRestartableStep { .. }
            | Self::UndeclaredCapability { .. }
            | Self::InsufficientPoolCapacity { .. }
            | Self::UnresolvedPartitionOutcome { .. }
            | Self::UnresolvedPartitionOutcomeWithDiagnostic { .. }
            | Self::PartitionerRejected { .. }
            | Self::ScopeResolution { .. }
            | Self::ScopeConstruction { .. } => None,
        }
    }
}

impl FlowRuntimeError {
    /// Returns the value-redacted diagnostic captured alongside an UNKNOWN
    /// outcome when one was preserved across terminalization or parallel error
    /// arbitration.
    #[must_use]
    pub fn unknown_diagnostic(&self) -> Option<&FlowFailure> {
        match self {
            Self::UnknownStepPersistence { diagnostic, .. } => diagnostic.as_deref(),
            Self::SplitSiblingUnknown {
                diagnostic,
                sibling,
            } => diagnostic
                .as_deref()
                .or_else(|| sibling.unknown_diagnostic()),
            Self::UnknownPartitionFinalization {
                diagnostic, prior, ..
            }
            | Self::UnknownJobFinalization {
                diagnostic, prior, ..
            } => diagnostic
                .as_deref()
                .or_else(|| prior.as_deref().and_then(Self::unknown_diagnostic)),
            Self::ParallelChildUnknown { diagnostic, cause } => {
                diagnostic.as_deref().or_else(|| cause.unknown_diagnostic())
            }
            Self::UnresolvedPartitionOutcomeWithDiagnostic { diagnostic, .. } => {
                Some(diagnostic.as_ref())
            }
            Self::ParallelUncertainty { primary, secondary } => primary
                .unknown_diagnostic()
                .or_else(|| secondary.unknown_diagnostic()),
            Self::SplitSiblingRetirementFailure { sibling, .. }
            | Self::SplitSiblingUnresolved { sibling } => sibling.unknown_diagnostic(),
            _ => None,
        }
    }

    fn try_attach_unknown_diagnostic(
        &mut self,
        selected: Box<FlowFailure>,
    ) -> Result<(), Box<FlowFailure>> {
        match self {
            Self::ParallelChildUnknown {
                diagnostic: slot @ None,
                ..
            }
            | Self::UnknownPartitionFinalization {
                diagnostic: slot @ None,
                ..
            }
            | Self::UnknownJobFinalization {
                diagnostic: slot @ None,
                ..
            }
            | Self::SplitSiblingUnknown {
                diagnostic: slot @ None,
                ..
            } => *slot = Some(selected),
            Self::UnresolvedPartitionOutcome { step_execution_id } => {
                *self = Self::UnresolvedPartitionOutcomeWithDiagnostic {
                    step_execution_id: *step_execution_id,
                    diagnostic: selected,
                };
            }
            _ => return Err(selected),
        }
        Ok(())
    }

    fn with_partition_unknown_diagnostic(mut self, diagnostic: Option<Box<FlowFailure>>) -> Self {
        if self.unknown_diagnostic().is_none()
            && let Some(selected) = diagnostic
            && let Err(selected) = self.try_attach_unknown_diagnostic(selected)
        {
            // The joined diagnostic is not necessarily from either of the
            // workers that produced this error. Preserve it beside the
            // original arbitration result rather than decorating an arbitrary leaf.
            return Self::ParallelChildUnknown {
                diagnostic: Some(selected),
                cause: Box::new(self),
            };
        }
        self
    }

    fn with_split_unknown_diagnostic(mut self, diagnostic: Option<Box<FlowFailure>>) -> Self {
        if self.unknown_diagnostic().is_none()
            && let Some(selected) = diagnostic
            && let Err(selected) = self.try_attach_unknown_diagnostic(selected)
        {
            // A joined UNKNOWN branch carries a diagnostic that cannot be
            // stored inside this error (for example, `NestedLaunchUncertainty`
            // or `ParallelUncertainty`). Wrap it in `SplitSiblingUnknown` so
            // the original error, retirement evidence, and confirmed UNKNOWN
            // disposition are all preserved.
            return Self::SplitSiblingUnknown {
                diagnostic: Some(selected),
                sibling: Box::new(self),
            };
        }
        self
    }

    fn step_persistence(
        self,
        step_execution_id: StepExecutionId,
        outcome: TaskletExecutionOutcome,
        diagnostic: Option<FlowFailure>,
    ) -> Self {
        if outcome == TaskletExecutionOutcome::Unknown {
            Self::UnknownStepPersistence {
                step_execution_id,
                diagnostic: diagnostic.map(Box::new),
                cause: Box::new(self),
            }
        } else {
            self
        }
    }

    fn reconciliation(self) -> Self {
        Self::CommitReconciliation {
            cause: Box::new(self),
        }
    }

    fn merge_parallel_error(prior: Option<Self>, error: Self) -> Self {
        let Some(prior) = prior else {
            return error;
        };
        let prior_priority = prior.uncertainty_priority();
        let error_priority = error.uncertainty_priority();
        let retain_secondary = (prior_priority > 0 && error.carries_retirement_failure())
            || (error_priority > 0 && prior.carries_retirement_failure());
        if (prior_priority > 0 && error_priority > 0) || retain_secondary {
            let (primary, secondary) = if error_priority > prior_priority {
                (error, prior)
            } else {
                (prior, error)
            };
            Self::ParallelUncertainty {
                primary: Box::new(primary),
                secondary: Box::new(secondary),
            }
        } else if error_priority > prior_priority
            || (prior_priority == 0
                && error_priority == 0
                && !prior.carries_retirement_failure()
                && error.carries_retirement_failure())
        {
            error
        } else {
            prior
        }
    }

    fn carries_retirement_failure(&self) -> bool {
        match self {
            Self::SplitSiblingRetirementFailure { .. } => true,
            Self::ParallelUncertainty { primary, secondary } => {
                primary.carries_retirement_failure() || secondary.carries_retirement_failure()
            }
            Self::SplitSiblingUnknown { sibling, .. }
            | Self::SplitSiblingUnresolved { sibling } => sibling.carries_retirement_failure(),
            Self::UnknownJobFinalization {
                prior: Some(prior), ..
            }
            | Self::UnknownPartitionFinalization {
                prior: Some(prior), ..
            } => prior.carries_retirement_failure(),
            _ => false,
        }
    }

    fn uncertainty_priority(&self) -> u8 {
        if let Self::ParallelUncertainty { primary, .. } = self {
            return primary.uncertainty_priority();
        }
        if let Self::SplitSiblingRetirementFailure { sibling, .. } = self {
            return sibling.uncertainty_priority();
        }
        if self.carries_confirmed_unknown() {
            2
        } else {
            u8::from(matches!(
                self,
                Self::UnknownStepPersistence { .. }
                    | Self::UnknownJobFinalization {
                        confirmed_unknown: false,
                        ..
                    }
                    | Self::NestedUnresolvedFinalization { .. }
                    | Self::SplitSiblingUnresolved { .. }
                    | Self::NestedLaunchUncertainty { .. }
                    | Self::CommitReconciliation { .. }
                    | Self::Repository(
                        RepositoryError::NestedJobChildUnresolved { .. }
                            | RepositoryError::CommitOutcomeUnknown
                    )
            ))
        }
    }

    // A handler's UNKNOWN is sufficient to fence the job even when the
    // terminal step write is not confirmed. Do not promote this evidence to
    // a confirmed durable step or partition result.
    fn carries_reported_unknown(&self) -> bool {
        match self {
            Self::ParallelUncertainty { primary, secondary } => {
                primary.carries_reported_unknown() || secondary.carries_reported_unknown()
            }
            Self::SplitSiblingUnresolved { sibling }
            | Self::SplitSiblingRetirementFailure { sibling, .. } => {
                sibling.carries_reported_unknown()
            }
            Self::UnknownStepPersistence { .. } => true,
            Self::UnknownJobFinalization {
                prior: Some(prior), ..
            } => prior.carries_reported_unknown(),
            Self::NestedLaunchUncertainty { cause } => matches!(
                cause.as_ref(),
                crate::LaunchError::UnknownStepPersistence { .. }
                    | crate::LaunchError::UnknownStepJobFinalization { .. }
            ),
            _ => false,
        }
    }

    fn requires_unresolved_nested_finalization(&self) -> bool {
        match self {
            Self::ParallelUncertainty { primary, secondary } => {
                primary.requires_unresolved_nested_finalization()
                    || secondary.requires_unresolved_nested_finalization()
            }
            Self::Repository(RepositoryError::NestedJobChildUnresolved { .. })
            | Self::SplitSiblingUnresolved { .. } => true,
            Self::SplitSiblingRetirementFailure { sibling, .. } => {
                sibling.requires_unresolved_nested_finalization()
            }
            _ => false,
        }
    }

    fn carries_confirmed_unknown(&self) -> bool {
        if let Self::ParallelUncertainty { primary, .. } = self {
            return primary.carries_confirmed_unknown();
        }
        if let Self::SplitSiblingRetirementFailure { sibling, .. } = self {
            return sibling.carries_confirmed_unknown();
        }
        if let Self::NestedLaunchUncertainty { cause } = self {
            return matches!(
                cause.as_ref(),
                crate::LaunchError::UnknownJobFinalization { .. }
            );
        }
        matches!(
            self,
            Self::SplitSiblingUnknown { .. }
                | Self::ParallelChildUnknown { .. }
                | Self::UnknownPartitionFinalization { .. }
                | Self::UnknownJobFinalization {
                    confirmed_unknown: true,
                    ..
                }
                | Self::UnresolvedPartitionOutcome { .. }
                | Self::UnresolvedPartitionOutcomeWithDiagnostic { .. }
                | Self::Repository(RepositoryError::NestedJobChildUnresolved {
                    status: BatchStatus::Unknown,
                    ..
                })
        )
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod uncertainty_priority_tests {
    use super::*;

    #[test]
    fn joined_partition_diagnostic_survives_existing_parallel_uncertainty() {
        let id = StepExecutionId::new(1).expect("nonzero fixture ID");
        let primary = FlowRuntimeError::UnresolvedPartitionOutcome {
            step_execution_id: id,
        };
        let secondary = FlowRuntimeError::Repository(RepositoryError::CommitOutcomeUnknown);
        let diagnostic = FlowFailure::CustomLeafState {
            node: NodeId::new("joined-worker").expect("fixture node"),
        };
        let combined = FlowRuntimeError::merge_parallel_error(Some(secondary), primary);
        assert!(combined.carries_confirmed_unknown());
        assert!(combined.unknown_diagnostic().is_none());

        let with_joined_diagnostic = combined
            .clone()
            .with_partition_unknown_diagnostic(Some(Box::new(diagnostic.clone())));

        assert!(with_joined_diagnostic.carries_confirmed_unknown());
        assert_eq!(
            with_joined_diagnostic.unknown_diagnostic(),
            Some(&diagnostic)
        );
        assert!(matches!(
            with_joined_diagnostic,
            FlowRuntimeError::ParallelChildUnknown { cause, .. } if *cause == combined
        ));
    }

    #[test]
    fn joined_partition_diagnostic_does_not_replace_already_preserved_evidence() {
        let id = StepExecutionId::new(1).expect("nonzero fixture ID");
        let diagnostic = |name| FlowFailure::CustomLeafState {
            node: NodeId::new(name).expect("fixture node"),
        };
        let plain = FlowRuntimeError::UnresolvedPartitionOutcome {
            step_execution_id: id,
        };
        assert_eq!(plain.clone().with_partition_unknown_diagnostic(None), plain);

        let enriched = plain.with_partition_unknown_diagnostic(Some(Box::new(diagnostic("first"))));
        assert!(matches!(
            enriched,
            FlowRuntimeError::UnresolvedPartitionOutcomeWithDiagnostic { step_execution_id, .. }
                if step_execution_id == id
        ));
        assert_eq!(enriched.unknown_diagnostic(), Some(&diagnostic("first")));
        assert_eq!(
            enriched
                .clone()
                .with_partition_unknown_diagnostic(Some(Box::new(diagnostic("later")))),
            enriched
        );
    }

    #[test]
    fn joined_split_diagnostic_survives_confirmed_nested_launch_uncertainty() {
        let job_id = JobExecutionId::new(1).expect("nonzero fixture ID");
        let step_id = StepExecutionId::new(2).expect("nonzero fixture ID");
        let nested = FlowRuntimeError::NestedLaunchUncertainty {
            cause: Box::new(crate::LaunchError::UnknownJobFinalization {
                job_execution_id: job_id,
                step_execution_id: step_id,
                cause: Box::new(crate::LaunchError::Repository(RepositoryError::Unavailable)),
            }),
        };
        assert!(nested.carries_confirmed_unknown());
        assert!(nested.unknown_diagnostic().is_none());
        assert_eq!(nested.clone().with_split_unknown_diagnostic(None), nested);

        let diagnostic = FlowFailure::CustomLeafState {
            node: NodeId::new("joined-branch").expect("fixture node"),
        };
        let enriched = nested
            .clone()
            .with_split_unknown_diagnostic(Some(Box::new(diagnostic.clone())));
        assert!(enriched.carries_confirmed_unknown());
        assert_eq!(enriched.unknown_diagnostic(), Some(&diagnostic));
        assert!(matches!(
            enriched,
            FlowRuntimeError::SplitSiblingUnknown { ref sibling, .. } if sibling.as_ref() == &nested
        ));

        let later = FlowFailure::CustomLeafState {
            node: NodeId::new("later-branch").expect("fixture node"),
        };
        assert_eq!(
            enriched
                .clone()
                .with_split_unknown_diagnostic(Some(Box::new(later))),
            enriched
        );
    }

    #[test]
    fn priority_zero_parallel_merge_preserves_retirement_failure_in_either_order() {
        let ordinary = FlowRuntimeError::Repository(RepositoryError::Unavailable);
        let retirement = FlowRuntimeError::SplitSiblingRetirementFailure {
            node: NodeId::new("leaf").expect("fixture node"),
            error: crate::FaultStateError::Unavailable,
            sibling: Box::new(ordinary.clone()),
        };
        for (first, second) in [
            (ordinary.clone(), retirement.clone()),
            (retirement.clone(), ordinary),
        ] {
            let merged = FlowRuntimeError::merge_parallel_error(Some(first), second);
            assert_eq!(merged, retirement);
        }
    }

    #[test]
    fn uncertainty_retains_priority_zero_retirement_failure_as_secondary_in_either_order() {
        let ordinary = FlowRuntimeError::Repository(RepositoryError::Unavailable);
        let retirement = FlowRuntimeError::SplitSiblingRetirementFailure {
            node: NodeId::new("leaf").expect("fixture node"),
            error: crate::FaultStateError::Unavailable,
            sibling: Box::new(ordinary),
        };
        let confirmed_unknown = FlowRuntimeError::UnresolvedPartitionOutcome {
            step_execution_id: StepExecutionId::new(1).expect("nonzero fixture ID"),
        };
        let commit_unknown = FlowRuntimeError::Repository(RepositoryError::CommitOutcomeUnknown);

        for uncertain in [confirmed_unknown, commit_unknown] {
            let expected = FlowRuntimeError::ParallelUncertainty {
                primary: Box::new(uncertain.clone()),
                secondary: Box::new(retirement.clone()),
            };
            for (first, second) in [
                (uncertain.clone(), retirement.clone()),
                (retirement.clone(), uncertain.clone()),
            ] {
                let merged = FlowRuntimeError::merge_parallel_error(Some(first), second);
                assert_eq!(merged, expected);
                assert_eq!(
                    merged.uncertainty_priority(),
                    uncertain.uncertainty_priority()
                );
                assert_eq!(
                    merged.carries_confirmed_unknown(),
                    uncertain.carries_confirmed_unknown()
                );
                assert!(merged.carries_retirement_failure());
            }
        }
    }

    #[test]
    fn split_sibling_unknown_falls_back_to_sibling_diagnostic_when_outer_is_absent() {
        let sibling_diag = FlowFailure::CustomLeafState {
            node: NodeId::new("sibling-branch").expect("fixture node"),
        };
        let outer_diag = FlowFailure::CustomLeafState {
            node: NodeId::new("outer-branch").expect("fixture node"),
        };
        let sibling = FlowRuntimeError::UnknownStepPersistence {
            step_execution_id: StepExecutionId::new(1).expect("nonzero fixture ID"),
            diagnostic: Some(Box::new(sibling_diag.clone())),
            cause: Box::new(FlowRuntimeError::Repository(RepositoryError::Unavailable)),
        };
        let without_outer = FlowRuntimeError::SplitSiblingUnknown {
            diagnostic: None,
            sibling: Box::new(sibling.clone()),
        };
        assert_eq!(without_outer.unknown_diagnostic(), Some(&sibling_diag));

        let with_outer = FlowRuntimeError::SplitSiblingUnknown {
            diagnostic: Some(Box::new(outer_diag.clone())),
            sibling: Box::new(sibling),
        };
        assert_eq!(with_outer.unknown_diagnostic(), Some(&outer_diag));
    }

    #[test]
    fn raw_commit_uncertainty_outranks_ordinary_error_in_either_order() {
        let uncertain = FlowRuntimeError::Repository(RepositoryError::CommitOutcomeUnknown);
        let ordinary = FlowRuntimeError::Repository(RepositoryError::Unavailable);
        for (first, second) in [
            (ordinary.clone(), uncertain.clone()),
            (uncertain.clone(), ordinary),
        ] {
            let merged = FlowRuntimeError::merge_parallel_error(Some(first), second);
            assert_eq!(merged, uncertain);
            assert!(!merged.carries_confirmed_unknown());
        }
    }

    #[test]
    fn unresolved_nested_split_retains_fail_closed_disposition_without_confirming_unknown() {
        let unresolved = FlowRuntimeError::SplitSiblingUnresolved {
            sibling: Box::new(FlowRuntimeError::Repository(RepositoryError::Unavailable)),
        };
        let uncertain = FlowRuntimeError::Repository(RepositoryError::CommitOutcomeUnknown);
        for (first, second) in [
            (unresolved.clone(), uncertain.clone()),
            (uncertain.clone(), unresolved.clone()),
        ] {
            let merged = FlowRuntimeError::merge_parallel_error(Some(first), second);
            assert!(merged.requires_unresolved_nested_finalization());
            assert!(!merged.carries_confirmed_unknown());
        }
    }

    #[test]
    fn split_selection_retains_unknown_diagnostic_and_failed_precedence() {
        let node = NodeId::new("leaf").expect("fixture node");
        let diagnostic = FlowFailure::CustomLeafState { node: node.clone() };
        let blocked = FlowFailure::CustomLeafRetryAdmission {
            node,
            error: crate::FaultStateError::StaleReservation,
        };
        let branch = |index, status, flow_failure| SplitBranchRun {
            index,
            confirmed_unknown: status == BatchStatus::Unknown,
            status,
            exit_status: ExitStatus::unknown(),
            failure: None,
            flow_failure,
            states: Vec::new(),
            step_executions: Vec::new(),
            decisions: Vec::new(),
            listener_failures: Vec::new(),
        };
        let branches = [
            branch(0, BatchStatus::Unknown, None),
            branch(1, BatchStatus::Unknown, Some(diagnostic.clone())),
            branch(2, BatchStatus::Unknown, Some(blocked.clone())),
            branch(3, BatchStatus::Failed, Some(blocked.clone())),
        ];
        let selected =
            select_split_branch(&branches, BatchStatus::Unknown).expect("an UNKNOWN branch");
        assert_eq!(selected.index, 1);
        assert_eq!(selected.flow_failure.as_ref(), Some(&diagnostic));

        let branches = [
            branch(0, BatchStatus::Failed, Some(diagnostic)),
            branch(1, BatchStatus::Failed, Some(blocked)),
        ];
        assert_eq!(
            select_split_branch(&branches, BatchStatus::Failed)
                .expect("a FAILED branch")
                .index,
            1
        );
        let branches = [
            branch(0, BatchStatus::Unknown, None),
            branch(1, BatchStatus::Unknown, None),
        ];
        assert_eq!(
            select_split_branch(&branches, BatchStatus::Unknown)
                .expect("an UNKNOWN branch")
                .index,
            0
        );
    }

    #[test]
    fn reported_unknown_survives_an_unrelated_commit_uncertainty_in_either_order() {
        let id = StepExecutionId::new(1).expect("nonzero fixture ID");
        let reported = FlowRuntimeError::UnknownStepPersistence {
            step_execution_id: id,
            diagnostic: None,
            cause: Box::new(FlowRuntimeError::Repository(RepositoryError::Unavailable)),
        };
        let other = FlowRuntimeError::Repository(RepositoryError::CommitOutcomeUnknown);
        for (first, second) in [(reported.clone(), other.clone()), (other.clone(), reported)] {
            let merged = FlowRuntimeError::merge_parallel_error(Some(first), second);
            assert!(merged.carries_reported_unknown());
            assert!(!merged.carries_confirmed_unknown());
        }
    }

    #[test]
    fn parallel_uncertainty_retains_both_errors_in_either_order() {
        let id = StepExecutionId::new(1).expect("nonzero fixture ID");
        let reported = FlowRuntimeError::UnknownStepPersistence {
            step_execution_id: id,
            diagnostic: None,
            cause: Box::new(FlowRuntimeError::Repository(RepositoryError::Unavailable)),
        };
        let confirmed = FlowRuntimeError::UnresolvedPartitionOutcome {
            step_execution_id: id,
        };
        for (first, second) in [
            (reported.clone(), confirmed.clone()),
            (confirmed.clone(), reported.clone()),
        ] {
            let merged = FlowRuntimeError::merge_parallel_error(Some(first), second);
            assert!(merged.carries_confirmed_unknown());
            assert_eq!(
                merged,
                FlowRuntimeError::ParallelUncertainty {
                    primary: Box::new(confirmed.clone()),
                    secondary: Box::new(reported.clone()),
                }
            );
        }
    }
}

/// The repository capabilities a compiled plan requires to run at all.
///
/// This is the plan half of the requirement set; the launcher half is added by
/// [`FlowLauncher::required_capabilities`]. Capabilities that only an operator
/// action needs appear in neither, because they are negotiated where that
/// action is applied: a plan that is never purged does not need the deployment
/// to support purging.
fn plan_capabilities(plan: &CompiledExecutionPlan) -> BTreeSet<RepositoryCapability> {
    let mut required = plan
        .nodes()
        .filter_map(|(_, node)| match node {
            FlowNode::PartitionedStep(_) => Some(RepositoryCapability::StepPartitions),
            FlowNode::NestedJob(_) => Some(RepositoryCapability::NestedJobs),
            FlowNode::CustomLeaf(_) => Some(RepositoryCapability::CustomLeafState),
            _ => None,
        })
        .collect::<BTreeSet<_>>();
    if plan.scoped_components().len() != 0 {
        required.insert(RepositoryCapability::ScopeResolution);
    }
    if plan.nodes().any(|(_, node)| match node {
        FlowNode::Step(step) => step.repeat_definition().is_some(),
        FlowNode::PartitionedStep(partitioned) => {
            partitioned.worker().repeat_definition().is_some()
        }
        FlowNode::Split(split) => split
            .branches()
            .iter()
            .flat_map(crate::SplitBranch::steps)
            .any(|step| step.repeat_definition().is_some()),
        _ => false,
    }) {
        required.insert(RepositoryCapability::RepeatState);
    }
    required
}

impl From<RepositoryError> for FlowRuntimeError {
    fn from(error: RepositoryError) -> Self {
        Self::Repository(error)
    }
}

impl From<FlowJobError> for FlowRuntimeError {
    fn from(error: FlowJobError) -> Self {
        Self::Job(error)
    }
}

impl From<crate::IncrementerError> for FlowRuntimeError {
    fn from(error: crate::IncrementerError) -> Self {
        Self::Incrementer(error)
    }
}

enum NestedJobDisposition {
    Terminal(Box<crate::NestedJobLink>),
    Unresolved(BatchStatus),
}

// Within step execution an error is unconfirmed by default. A failed scope
// assembly can report confirmation only after the terminal step write succeeds.
struct StepRunError(ScopeError);

impl From<FlowRuntimeError> for StepRunError {
    fn from(error: FlowRuntimeError) -> Self {
        Self(ScopeError::unconfirmed(error))
    }
}

impl From<RepositoryError> for StepRunError {
    fn from(error: RepositoryError) -> Self {
        FlowRuntimeError::from(error).into()
    }
}

struct ScopeError {
    error: FlowRuntimeError,
    /// True only when no step, nested child, or partition started by the scope
    /// remains in an unconfirmed non-terminal state.
    terminal_confirmed: bool,
}

impl ScopeError {
    fn confirmed(error: FlowRuntimeError) -> Self {
        let terminal_confirmed = error.uncertainty_priority() == 0;
        Self {
            error,
            terminal_confirmed,
        }
    }

    const fn new(error: FlowRuntimeError, terminal_confirmed: bool) -> Self {
        Self {
            error,
            terminal_confirmed,
        }
    }

    const fn unconfirmed(error: FlowRuntimeError) -> Self {
        Self {
            error,
            terminal_confirmed: false,
        }
    }
}

impl From<FlowRuntimeError> for ScopeError {
    fn from(error: FlowRuntimeError) -> Self {
        Self::confirmed(error)
    }
}

impl From<RepositoryError> for ScopeError {
    fn from(error: RepositoryError) -> Self {
        Self::confirmed(error.into())
    }
}

enum NestedJobPrepareError {
    Repository(RepositoryError),
    Mapping(crate::NestedJobMappingFailure),
}

impl From<RepositoryError> for NestedJobPrepareError {
    fn from(error: RepositoryError) -> Self {
        Self::Repository(error)
    }
}

impl From<crate::nested_job_runtime::NestedJobResolutionError> for NestedJobPrepareError {
    fn from(error: crate::nested_job_runtime::NestedJobResolutionError) -> Self {
        match error {
            crate::nested_job_runtime::NestedJobResolutionError::Repository(error) => {
                Self::Repository(error)
            }
            crate::nested_job_runtime::NestedJobResolutionError::Mapping(error) => {
                Self::Mapping(error)
            }
        }
    }
}

/// Async-first launcher for durable sequential, conditional, and bounded split flows.
pub struct FlowLauncher<'a> {
    repository: &'a dyn JobRepository,
    clock: &'a dyn Clock,
    ids: &'a dyn IdGenerator,
    event_sink: Option<&'a dyn FlowEventSink>,
    execution_control: Option<(crate::OwnerToken, StopPollInterval)>,
    shutdown_signal: Option<&'a crate::ShutdownSignal>,
}

impl<'a> FlowLauncher<'a> {
    /// Constructs a launcher from explicit infrastructure ports.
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

    /// Attaches a non-authoritative flow-event sink.
    #[must_use]
    pub const fn with_event_sink(mut self, event_sink: &'a dyn FlowEventSink) -> Self {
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

    /// Executes one registry-proven durable flow attempt.
    ///
    /// The exact live definition fingerprint and application-owned executable artifact
    /// identity are verified against the immutable registry before any lifecycle state
    /// is created.
    ///
    /// # Errors
    ///
    /// Returns [`FlowRuntimeError`] before lifecycle creation when the exact definition
    /// is unregistered, drifted, or bound to another artifact; otherwise returns the same
    /// failures as [`Self::launch`].
    pub async fn launch_registered(
        &self,
        job: &FlowJob,
        artifact: &crate::DefinitionArtifactId,
        parameters: &JobParameters,
        stop_token: &StopToken,
    ) -> Result<FlowLaunchReport, FlowRuntimeError> {
        self.ensure_accepting()?;
        crate::service::verify_registered_definition(
            self.repository,
            job.compiled_plan().definition_identity(),
            artifact,
        )
        .await?;
        self.launch(job, parameters, stop_token).await
    }

    /// Derives exactly one next typed parameter set and launches it.
    ///
    /// The compiled format-4 definition must declare the same incrementer kind
    /// and revision as the supplied callback. The caller supplies the exact
    /// prior parameters; this method performs no repository search, retry loop,
    /// sequence inference, or ambient input lookup.
    ///
    /// # Errors
    ///
    /// Returns [`FlowRuntimeError::Incrementer`] before application callback or
    /// lifecycle creation when the definition has no matching incrementer
    /// identity. Callback/shape failures are likewise returned before launch.
    pub async fn increment_and_launch(
        &self,
        job: &FlowJob,
        incrementer: &crate::ParameterIncrementer,
        prior: &JobParameters,
        stop_token: &StopToken,
    ) -> Result<FlowLaunchReport, FlowRuntimeError> {
        self.ensure_accepting()?;
        job.validate()?;
        let declared = job
            .compiled_plan()
            .parameter_incrementer_identity()
            .ok_or(crate::IncrementerError::IdentityMismatch)?;
        if declared != incrementer.identity() {
            return Err(crate::IncrementerError::IdentityMismatch.into());
        }
        let proposal = incrementer.increment(job.compiled_plan().definition_identity(), prior)?;
        self.launch(job, proposal.parameters(), stop_token).await
    }

    /// Executes one durable sequential, conditional, or bounded split attempt.
    ///
    /// The source step result is committed before its transition, and the
    /// transition is committed before the next target starts. Expected user
    /// failures are returned in [`FlowLaunchReport`]; infrastructure failures
    /// that prevent a trustworthy final snapshot return [`FlowRuntimeError`].
    ///
    /// # Errors
    ///
    /// Returns [`FlowRuntimeError`] when the job bindings are invalid or the
    /// repository cannot durably create, update, or read the execution.
    pub async fn launch(
        &self,
        job: &FlowJob,
        parameters: &JobParameters,
        stop_token: &StopToken,
    ) -> Result<FlowLaunchReport, FlowRuntimeError> {
        self.launch_selected(job, parameters, stop_token, None)
            .await
    }

    /// Executes one explicitly selected compatible flow restart.
    ///
    /// The edge is never inferred or traversed transitively. It must target
    /// the exact compiled definition supplied by the job, and the repository
    /// validates it against the durable direct edge before creating the new
    /// attempt or materializing transformed state.
    ///
    /// # Errors
    ///
    /// Returns a runtime error before lifecycle creation when the edge targets
    /// another definition, is not the registered direct edge, or any required
    /// restart-state transformation fails.
    pub async fn launch_compatible(
        &self,
        job: &FlowJob,
        upgrade: &crate::DefinitionUpgradeExecution,
        parameters: &JobParameters,
        stop_token: &StopToken,
    ) -> Result<FlowLaunchReport, FlowRuntimeError> {
        if upgrade.upgrade().to() != job.compiled_plan().definition_identity() {
            return Err(RepositoryError::DefinitionUpgradeFailed.into());
        }
        self.launch_selected(job, parameters, stop_token, Some(upgrade))
            .await
    }

    #[allow(clippy::too_many_lines)]
    async fn launch_selected(
        &self,
        job: &FlowJob,
        parameters: &JobParameters,
        stop_token: &StopToken,
        upgrade: Option<&crate::DefinitionUpgradeExecution>,
    ) -> Result<FlowLaunchReport, FlowRuntimeError> {
        self.ensure_accepting()?;
        job.validate()?;
        self.validate_repository_capabilities(job.compiled_plan())?;
        self.validate_repository_capacity(job.compiled_plan())?;
        for registration in job.custom_leaves.values() {
            if let Some(fault) = registration.fault_runtime() {
                fault
                    .state()
                    .validate_custom_leaf(fault.policy().retry_state_limit())
                    .map_err(|_| RepositoryError::Unavailable)?;
            }
        }
        let split_tasklets = job.materialize_split_tasklets()?;
        // Reserve one real job-failure identifier before creating an attempt
        // that may need to reject custom-leaf admission or retirement. Any
        // job-level terminal failure may use it; only the selected terminal
        // scope persists the summary, never a step or listener diagnostic.
        let retry_boundary_id = if job
            .custom_leaves
            .values()
            .any(|registration| registration.fault_runtime().is_some())
        {
            Some(
                self.ids
                    .next_failure_id()
                    .map_err(RepositoryError::Identifier)?,
            )
        } else {
            None
        };
        let key = JobInstanceKey::new(job.name.clone(), parameters);
        let (instance, mut execution, attempt) = self
            .create_job_execution(&key, job, parameters, upgrade)
            .await?;
        let mut job_scope = match self
            .build_live_scope(
                job,
                ScopeKind::Job,
                instance.id(),
                execution.id(),
                attempt,
                None,
            )
            .await
        {
            Ok(scope) => scope,
            Err(error) if is_scope_assembly_failure(&error) => {
                let summary =
                    self.job_failure_summary(FailureCategory::UserComponent, retry_boundary_id)?;
                self.finish_job(&execution, BatchStatus::Failed, Some(summary))
                    .await?;
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        execution = match self.start_job(&execution).await {
            Ok(started) => started,
            Err(error) => {
                if let Some(scope) = job_scope.as_mut() {
                    let _ = scope.close().await;
                }
                return Err(error);
            }
        };
        if let Err(error) = self
            .poll_execution_control(execution.id(), stop_token)
            .await
        {
            if let Some(scope) = job_scope.as_mut() {
                let _ = scope.close().await;
            }
            return Err(error);
        }
        self.observe_process_shutdown(stop_token);

        let run_result = self
            .run_scope(
                job,
                job.plan.root_scope(),
                &split_tasklets,
                instance.id(),
                execution.id(),
                attempt,
                parameters,
                stop_token,
                job_scope.as_ref(),
                0,
                retry_boundary_id,
            )
            .await;
        let job_cleanup = match job_scope.as_mut() {
            Some(scope) => scope.close().await,
            None => crate::scope_live::ScopeCleanupReport::default(),
        };

        let mut run = match run_result {
            Ok(run) => run,
            Err(scope_error) if scope_error.error.carries_confirmed_unknown() => {
                let error = scope_error.error;
                return match self
                    .finish_job(&execution, BatchStatus::Unknown, None)
                    .await
                {
                    Ok(_) => Err(error),
                    Err(cause) => Err(FlowRuntimeError::UnknownJobFinalization {
                        job_execution_id: execution.id(),
                        confirmed_unknown: true,
                        prior: Some(Box::new(error)),
                        diagnostic: None,
                        cause: Box::new(cause),
                    }),
                };
            }
            Err(scope_error) if scope_error.error.carries_reported_unknown() => {
                let error = scope_error.error;
                // The failed step write is not success. Persist only the
                // job's UNKNOWN fence; preserve the original typed error.
                return match self
                    .finish_job(&execution, BatchStatus::Unknown, None)
                    .await
                {
                    Ok(_) => Err(error),
                    Err(cause) => Err(FlowRuntimeError::UnknownJobFinalization {
                        job_execution_id: execution.id(),
                        confirmed_unknown: false,
                        prior: Some(Box::new(error)),
                        diagnostic: None,
                        cause: Box::new(cause),
                    }),
                };
            }
            Err(scope_error) if scope_error.error.requires_unresolved_nested_finalization() => {
                let error = scope_error.error;
                // Preserve the existing fail-closed parent disposition without
                // claiming the unresolved child itself has a durable UNKNOWN.
                return match self
                    .finish_job(&execution, BatchStatus::Unknown, None)
                    .await
                {
                    Ok(_) => Err(error),
                    Err(cause) => Err(FlowRuntimeError::NestedUnresolvedFinalization {
                        prior: Box::new(error),
                        cause: Box::new(cause),
                    }),
                };
            }
            Err(scope_error)
                if scope_error.terminal_confirmed
                    && is_scope_assembly_failure(&scope_error.error) =>
            {
                let summary =
                    self.job_failure_summary(FailureCategory::UserComponent, retry_boundary_id)?;
                self.finish_job(&execution, BatchStatus::Failed, Some(summary))
                    .await?;
                return Err(scope_error.error);
            }
            Err(scope_error)
                if scope_error.terminal_confirmed
                    && matches!(
                        scope_error.error,
                        FlowRuntimeError::SplitSiblingRetirementFailure { .. }
                    ) =>
            {
                let category = match &scope_error.error {
                    FlowRuntimeError::SplitSiblingRetirementFailure { error, .. } => {
                        fault_state_category(*error)
                    }
                    _ => FailureCategory::TransientInfrastructure,
                };
                let summary = self.job_failure_summary(category, retry_boundary_id)?;
                self.finish_job(&execution, BatchStatus::Failed, Some(summary))
                    .await?;
                return Err(scope_error.error);
            }
            Err(scope_error) => return Err(scope_error.error),
        };
        if !job_cleanup.is_clean() && run.status == BatchStatus::Completed {
            let failure =
                self.job_failure_summary(FailureCategory::UserComponent, retry_boundary_id)?;
            run.status = BatchStatus::Failed;
            run.exit_status = ExitStatus::failed();
            run.failure = Some(ScopeFailure::Allocated(failure));
            run.flow_failure = Some(FlowFailure::ScopedCleanup {
                scope: ScopeKind::Job,
                failures: job_cleanup.failures().len(),
            });
        }
        let outcome = match run.status {
            BatchStatus::Completed => FlowExecutionOutcome::Completed,
            BatchStatus::Stopped => FlowExecutionOutcome::Stopped,
            BatchStatus::Unknown => FlowExecutionOutcome::Unknown,
            BatchStatus::Failed => FlowExecutionOutcome::Failed(
                run.flow_failure
                    .clone()
                    .unwrap_or(FlowFailure::FailTerminal),
            ),
            _ => {
                return Err(FlowRuntimeError::Repository(
                    RepositoryError::FlowStateCorrupt,
                ));
            }
        };
        let failure = match run.failure {
            Some(ScopeFailure::Deferred(category)) => {
                Some(self.job_failure_summary(category, retry_boundary_id)?)
            }
            Some(ScopeFailure::Allocated(summary)) => Some(summary),
            None => None,
        };
        let final_job = match self.finish_job(&execution, run.status, failure).await {
            Ok(finished) => finished,
            Err(cause) if run.status == BatchStatus::Unknown => {
                return Err(FlowRuntimeError::UnknownJobFinalization {
                    job_execution_id: execution.id(),
                    confirmed_unknown: run.confirmed_unknown,
                    prior: None,
                    diagnostic: run.flow_failure.map(Box::new),
                    cause: Box::new(cause),
                });
            }
            Err(cause) => return Err(cause),
        };
        Ok(FlowLaunchReport {
            instance,
            job_execution: final_job,
            step_executions: run.step_executions,
            decisions: run.decisions,
            outcome,
            listener_failures: run.listener_failures,
            unknown_failure: if run.status == BatchStatus::Unknown {
                run.flow_failure
            } else {
                None
            },
        })
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn run_scope<'b>(
        &'b self,
        job: &'b FlowJob,
        scope: &'b CompiledFlowScope,
        split_tasklets: &'b BTreeMap<NodeId, TaskletStep>,
        instance_id: JobInstanceId,
        execution_id: JobExecutionId,
        attempt: ExecutionAttempt,
        parameters: &'b JobParameters,
        stop_token: &'b StopToken,
        job_scope: Option<&'b crate::scope_live::LiveScope>,
        ordinal_base: usize,
        retry_boundary_id: Option<crate::FailureId>,
    ) -> BoxFuture<'b, Result<ScopeRun, ScopeError>> {
        Box::pin(async move {
            let mut node_id = scope.entry().clone();
            let mut preceding: Option<FlowStepState> = None;
            let mut steps = Vec::new();
            let mut decisions = Vec::new();
            let mut states = Vec::new();
            let mut listener_failures = Vec::new();

            loop {
                self.observe_process_shutdown(stop_token);
                if stop_token.is_stop_requested() {
                    return Ok(ScopeRun::terminal(
                        BatchStatus::Stopped,
                        ExitStatus::stopped(),
                        None,
                        None,
                        steps,
                        decisions,
                        states,
                        listener_failures,
                    ));
                }

                let node = job.plan.node(&node_id).ok_or_else(|| {
                    FlowRuntimeError::Job(FlowJobError::MissingBinding {
                        node: node_id.clone(),
                    })
                })?;
                let mut source_failure_category = FailureCategory::UserComponent;
                let (
                    transition_node,
                    observed,
                    source_step,
                    kind,
                    input_digest,
                    reused,
                    source_failure,
                ) = match node {
                    FlowNode::Step(compiled) => {
                        let historical = self.latest_step(instance_id, &node_id).await?;
                        if let Some(history) = historical.as_ref()
                            && history.execution().metadata().status() == BatchStatus::Completed
                            && !compiled.start_controls().allow_start_if_complete()
                        {
                            let digest = step_input_digest(job.plan.fingerprint(), history);
                            let reused = self
                                .reusable_decision(
                                    instance_id,
                                    &node_id,
                                    job.plan.fingerprint(),
                                    &digest,
                                    FlowTransitionKind::StepExit,
                                )
                                .await?;
                            preceding = Some(history.clone());
                            states.push(history.clone());
                            (
                                node_id.clone(),
                                history.execution().metadata().exit_status().clone(),
                                Some(history.execution().id()),
                                FlowTransitionKind::CompletedStepReuse,
                                digest,
                                reused.map(|decision| decision.id()),
                                None,
                            )
                        } else {
                            let tasklet = job.steps.get(&node_id).ok_or_else(|| {
                                FlowRuntimeError::Job(FlowJobError::MissingBinding {
                                    node: node_id.clone(),
                                })
                            })?;
                            let created = match self
                                .create_step(
                                    execution_id,
                                    compiled.step_name(),
                                    &node_id,
                                    compiled.start_controls().start_limit(),
                                    compiled.start_controls().restart_policy(),
                                )
                                .await
                            {
                                Ok(created) => created,
                                Err(FlowRuntimeError::Repository(
                                    RepositoryError::StartLimitExceeded { limit, .. },
                                )) => {
                                    self.emit_flow_event(&FlowEvent::new(
                                        FlowEventKind::StartLimitExceeded,
                                        job.name.clone(),
                                        instance_id,
                                        execution_id,
                                        attempt,
                                        node_id.clone(),
                                        None,
                                        None,
                                        self.clock.now(),
                                    ));
                                    let failure =
                                        ScopeFailure::Deferred(FailureCategory::IllegalTransition);
                                    return Ok(ScopeRun::terminal(
                                        BatchStatus::Failed,
                                        ExitStatus::failed(),
                                        Some(failure),
                                        Some(FlowFailure::StartLimitExceeded {
                                            node: node_id,
                                            limit,
                                        }),
                                        steps,
                                        decisions,
                                        states,
                                        listener_failures,
                                    ));
                                }
                                Err(error) => return Err(ScopeError::confirmed(error)),
                            };
                            let correlation = correlation(
                                &job.name,
                                instance_id,
                                execution_id,
                                attempt,
                                compiled.step_name(),
                                created.id(),
                                ordinal_base.saturating_add(steps.len()),
                            )
                            .map_err(ScopeError::unconfirmed)?;
                            let run = self
                                .run_step(
                                    job,
                                    &node_id,
                                    &node_id,
                                    tasklet,
                                    created,
                                    parameters,
                                    stop_token,
                                    job_scope,
                                    &correlation,
                                )
                                .await
                                .map_err(|step_error| step_error.0)?;
                            listener_failures.extend(run.listener_failures);
                            steps.push(run.execution.clone());
                            if run.outcome == TaskletExecutionOutcome::Unknown {
                                return Ok(ScopeRun::terminal(
                                    BatchStatus::Unknown,
                                    ExitStatus::unknown(),
                                    run.failure.map(ScopeFailure::Allocated),
                                    run.flow_failure,
                                    steps,
                                    decisions,
                                    states,
                                    listener_failures,
                                ));
                            }
                            if matches!(run.outcome, TaskletExecutionOutcome::Stopped(_)) {
                                return Ok(ScopeRun::terminal(
                                    BatchStatus::Stopped,
                                    ExitStatus::stopped(),
                                    None,
                                    run.flow_failure,
                                    steps,
                                    decisions,
                                    states,
                                    listener_failures,
                                ));
                            }
                            let state = self.latest_step(instance_id, &node_id).await?.ok_or(
                                FlowRuntimeError::Repository(RepositoryError::FlowStateCorrupt),
                            )?;
                            let digest = step_input_digest(job.plan.fingerprint(), &state);
                            preceding = Some(state.clone());
                            states.push(state);
                            (
                                node_id.clone(),
                                run.exit_status,
                                Some(run.execution.id()),
                                FlowTransitionKind::StepExit,
                                digest,
                                None,
                                run.flow_failure,
                            )
                        }
                    }

                    FlowNode::CustomLeaf(compiled) => {
                        let historical = self.latest_step(instance_id, &node_id).await?;
                        let previous_state = historical.as_ref().and_then(FlowStepState::context);
                        if previous_state
                            .is_some_and(|state| !custom_leaf_state_matches(compiled, state))
                        {
                            let failure =
                                ScopeFailure::Deferred(FailureCategory::InvalidDefinition);
                            return Ok(ScopeRun::terminal(
                                BatchStatus::Failed,
                                ExitStatus::failed(),
                                Some(failure),
                                Some(FlowFailure::CustomLeafState {
                                    node: node_id.clone(),
                                }),
                                steps,
                                decisions,
                                states,
                                listener_failures,
                            ));
                        }
                        let registration = job.custom_leaves.get(&node_id).ok_or_else(|| {
                            FlowRuntimeError::Job(FlowJobError::MissingBinding {
                                node: node_id.clone(),
                            })
                        })?;
                        let reuse = historical.as_ref().is_some_and(|history| {
                            history.execution().metadata().status() == BatchStatus::Completed
                                && !compiled.start_controls().allow_start_if_complete()
                        });
                        if let Some(fault) = registration.fault_runtime() {
                            let (scope, key, legacy_key) = custom_leaf_retry_keys(
                                job.plan.fingerprint(),
                                instance_id,
                                compiled,
                                previous_state,
                            )?;
                            let admission = async {
                                recover_custom_leaf_retirement(
                                    fault.state(),
                                    scope,
                                    key,
                                    historical.as_ref(),
                                )
                                .await?;
                                if !reuse {
                                    fault
                                        .state()
                                        .custom_leaf_ordinal(scope, key, legacy_key)
                                        .await?;
                                }
                                Ok::<(), crate::FaultStateError>(())
                            }
                            .await;
                            if let Err(error) = admission {
                                let flow_failure = Some(FlowFailure::CustomLeafRetryAdmission {
                                    node: node_id.clone(),
                                    error,
                                });
                                if historical.as_ref().is_some_and(|history| {
                                    history.execution().metadata().status() == BatchStatus::Unknown
                                }) {
                                    return Ok(ScopeRun::terminal(
                                        BatchStatus::Unknown,
                                        ExitStatus::unknown(),
                                        None,
                                        flow_failure,
                                        steps,
                                        decisions,
                                        states,
                                        listener_failures,
                                    ));
                                }
                                let failure = ScopeFailure::Allocated(retry_boundary_summary(
                                    error,
                                    retry_boundary_id,
                                )?);
                                return Ok(ScopeRun::terminal(
                                    BatchStatus::Failed,
                                    ExitStatus::failed(),
                                    Some(failure),
                                    flow_failure,
                                    steps,
                                    decisions,
                                    states,
                                    listener_failures,
                                ));
                            }
                        }
                        if let Some(history) = historical.as_ref()
                            && reuse
                        {
                            let digest = step_input_digest(job.plan.fingerprint(), history);
                            let reused = self
                                .reusable_decision(
                                    instance_id,
                                    &node_id,
                                    job.plan.fingerprint(),
                                    &digest,
                                    FlowTransitionKind::StepExit,
                                )
                                .await?;
                            preceding = Some(history.clone());
                            states.push(history.clone());
                            (
                                node_id.clone(),
                                history.execution().metadata().exit_status().clone(),
                                Some(history.execution().id()),
                                FlowTransitionKind::CompletedStepReuse,
                                digest,
                                reused.map(|decision| decision.id()),
                                None,
                            )
                        } else {
                            let created = match self
                                .create_step(
                                    execution_id,
                                    compiled.step_name(),
                                    &node_id,
                                    compiled.start_controls().start_limit(),
                                    compiled.start_controls().restart_policy(),
                                )
                                .await
                            {
                                Ok(created) => created,
                                Err(FlowRuntimeError::Repository(
                                    RepositoryError::StartLimitExceeded { limit, .. },
                                )) => {
                                    self.emit_flow_event(&FlowEvent::new(
                                        FlowEventKind::StartLimitExceeded,
                                        job.name.clone(),
                                        instance_id,
                                        execution_id,
                                        attempt,
                                        node_id.clone(),
                                        None,
                                        None,
                                        self.clock.now(),
                                    ));
                                    let failure =
                                        ScopeFailure::Deferred(FailureCategory::IllegalTransition);
                                    return Ok(ScopeRun::terminal(
                                        BatchStatus::Failed,
                                        ExitStatus::failed(),
                                        Some(failure),
                                        Some(FlowFailure::StartLimitExceeded {
                                            node: node_id,
                                            limit,
                                        }),
                                        steps,
                                        decisions,
                                        states,
                                        listener_failures,
                                    ));
                                }
                                Err(error) => return Err(ScopeError::confirmed(error)),
                            };
                            let correlation = correlation(
                                &job.name,
                                instance_id,
                                execution_id,
                                attempt,
                                compiled.step_name(),
                                created.id(),
                                ordinal_base.saturating_add(steps.len()),
                            )
                            .map_err(ScopeError::unconfirmed)?;
                            let run = self
                                .run_custom_leaf(
                                    job,
                                    job.plan.fingerprint(),
                                    compiled,
                                    registration,
                                    previous_state,
                                    created,
                                    parameters,
                                    stop_token,
                                    job_scope,
                                    &correlation,
                                    retry_boundary_id,
                                )
                                .await
                                .map_err(|step_error| step_error.0)?;
                            listener_failures.extend(run.listener_failures);
                            steps.push(run.execution.clone());
                            if run.outcome == TaskletExecutionOutcome::Unknown {
                                return Ok(ScopeRun::terminal(
                                    BatchStatus::Unknown,
                                    ExitStatus::unknown(),
                                    run.failure.map(ScopeFailure::Allocated),
                                    run.flow_failure,
                                    steps,
                                    decisions,
                                    states,
                                    listener_failures,
                                ));
                            }
                            if blocks_flow_transition(run.flow_failure.as_ref()) {
                                return Ok(ScopeRun::terminal(
                                    BatchStatus::Failed,
                                    ExitStatus::failed(),
                                    run.failure.map(ScopeFailure::Allocated),
                                    run.flow_failure,
                                    steps,
                                    decisions,
                                    states,
                                    listener_failures,
                                ));
                            }
                            if matches!(run.outcome, TaskletExecutionOutcome::Stopped(_)) {
                                return Ok(ScopeRun::terminal(
                                    BatchStatus::Stopped,
                                    ExitStatus::stopped(),
                                    None,
                                    run.flow_failure,
                                    steps,
                                    decisions,
                                    states,
                                    listener_failures,
                                ));
                            }
                            let state = self.latest_step(instance_id, &node_id).await?.ok_or(
                                FlowRuntimeError::Repository(RepositoryError::FlowStateCorrupt),
                            )?;
                            let digest = step_input_digest(job.plan.fingerprint(), &state);
                            preceding = Some(state.clone());
                            states.push(state);
                            (
                                node_id.clone(),
                                run.exit_status,
                                Some(run.execution.id()),
                                FlowTransitionKind::StepExit,
                                digest,
                                None,
                                run.flow_failure,
                            )
                        }
                    }

                    FlowNode::Decision(compiled) => {
                        let digest = decision_input_digest(
                            job.plan.fingerprint(),
                            &node_id,
                            compiled.revision().as_str(),
                            compiled.input_version().get(),
                            instance_id,
                            parameters,
                            preceding.as_ref(),
                        );
                        if let Some(prior) = self
                            .reusable_decision(
                                instance_id,
                                &node_id,
                                job.plan.fingerprint(),
                                &digest,
                                FlowTransitionKind::Decider,
                            )
                            .await?
                        {
                            (
                                node_id.clone(),
                                ExitStatus::new(prior.observed_outcome().clone()),
                                None,
                                FlowTransitionKind::Decider,
                                digest,
                                Some(prior.id()),
                                None,
                            )
                        } else {
                            let decider = job.deciders.get(&node_id).ok_or_else(|| {
                                FlowRuntimeError::Job(FlowJobError::MissingBinding {
                                    node: node_id.clone(),
                                })
                            })?;
                            let input = DecisionInput {
                                job_instance_id: instance_id,
                                job_execution_id: execution_id,
                                attempt,
                                plan_fingerprint: *job.plan.fingerprint(),
                                node_id: &node_id,
                                parameters,
                                preceding_step: preceding
                                    .as_ref()
                                    .map(DecisionStepInput::from_state),
                            };
                            match invoke_decider(decider.as_ref(), input).await {
                                Ok(outcome) => (
                                    node_id.clone(),
                                    outcome,
                                    None,
                                    FlowTransitionKind::Decider,
                                    digest,
                                    None,
                                    None,
                                ),
                                Err(flow_failure) => {
                                    let failure =
                                        ScopeFailure::Deferred(FailureCategory::UserComponent);
                                    return Ok(ScopeRun::terminal(
                                        BatchStatus::Failed,
                                        ExitStatus::failed(),
                                        Some(failure),
                                        Some(flow_failure),
                                        steps,
                                        decisions,
                                        states,
                                        listener_failures,
                                    ));
                                }
                            }
                        }
                    }
                    FlowNode::NestedJob(compiled) => {
                        let link = match self
                            .prepare_nested_job_link(
                                job,
                                compiled,
                                instance_id,
                                execution_id,
                                attempt,
                                parameters,
                            )
                            .await
                        {
                            Ok(link) => link,
                            Err(NestedJobPrepareError::Repository(error)) => {
                                return Err(ScopeError::unconfirmed(error.into()));
                            }
                            Err(NestedJobPrepareError::Mapping(failure_kind)) => {
                                let failure =
                                    ScopeFailure::Deferred(FailureCategory::InvalidDefinition);
                                return Ok(ScopeRun::terminal(
                                    BatchStatus::Failed,
                                    ExitStatus::failed(),
                                    Some(failure),
                                    Some(FlowFailure::NestedJobMapping {
                                        node: node_id,
                                        failure: failure_kind,
                                    }),
                                    steps,
                                    decisions,
                                    states,
                                    listener_failures,
                                ));
                            }
                        };
                        let terminal_link = match self
                            .run_or_observe_nested_job(job, compiled, link, stop_token)
                            .await
                            .map_err(ScopeError::unconfirmed)?
                        {
                            NestedJobDisposition::Terminal(link) => link,
                            NestedJobDisposition::Unresolved(child_status) => {
                                return Ok(ScopeRun::terminal(
                                    BatchStatus::Unknown,
                                    ExitStatus::unknown(),
                                    None,
                                    None,
                                    steps,
                                    decisions,
                                    states,
                                    listener_failures,
                                )
                                .with_confirmed_unknown(child_status == BatchStatus::Unknown));
                            }
                        };
                        let terminal =
                            terminal_link
                                .terminal()
                                .ok_or(FlowRuntimeError::Repository(
                                    RepositoryError::FlowStateCorrupt,
                                ))?;
                        match terminal.status() {
                            BatchStatus::Completed => {
                                let digest = nested_job_input_digest(
                                    job.plan.fingerprint(),
                                    &node_id,
                                    &terminal_link,
                                );
                                let reused = self
                                    .reusable_decision(
                                        instance_id,
                                        &node_id,
                                        job.plan.fingerprint(),
                                        &digest,
                                        FlowTransitionKind::NestedJobExit,
                                    )
                                    .await?;
                                (
                                    node_id.clone(),
                                    terminal.exit_status().clone(),
                                    None,
                                    FlowTransitionKind::NestedJobExit,
                                    digest,
                                    reused.map(|decision| decision.id()),
                                    None,
                                )
                            }
                            BatchStatus::Failed => {
                                let failure =
                                    ScopeFailure::Deferred(FailureCategory::UserComponent);
                                return Ok(ScopeRun::terminal(
                                    BatchStatus::Failed,
                                    ExitStatus::failed(),
                                    Some(failure),
                                    Some(FlowFailure::NestedJobChildFailed { node: node_id }),
                                    steps,
                                    decisions,
                                    states,
                                    listener_failures,
                                ));
                            }
                            BatchStatus::Stopped => {
                                return Ok(ScopeRun::terminal(
                                    BatchStatus::Stopped,
                                    ExitStatus::stopped(),
                                    None,
                                    None,
                                    steps,
                                    decisions,
                                    states,
                                    listener_failures,
                                ));
                            }
                            _ => {
                                return Err(ScopeError::confirmed(FlowRuntimeError::Repository(
                                    RepositoryError::FlowStateCorrupt,
                                )));
                            }
                        }
                    }
                    FlowNode::Split(split) => {
                        let run = self
                            .run_split(
                                job,
                                split,
                                split_tasklets,
                                instance_id,
                                execution_id,
                                attempt,
                                parameters,
                                stop_token,
                                job_scope,
                                ordinal_base.saturating_add(steps.len()),
                                retry_boundary_id,
                            )
                            .await?;
                        steps.extend(run.step_executions);
                        decisions.extend(run.decisions);
                        states.extend(run.states);
                        listener_failures.extend(run.listener_failures);
                        preceding = None;
                        if run.status == BatchStatus::Unknown {
                            return Ok(ScopeRun::terminal(
                                BatchStatus::Unknown,
                                ExitStatus::unknown(),
                                run.failure,
                                run.flow_failure,
                                steps,
                                decisions,
                                states,
                                listener_failures,
                            )
                            .with_confirmed_unknown(run.confirmed_unknown));
                        }
                        if run.status == BatchStatus::Failed
                            && blocks_flow_transition(run.flow_failure.as_ref())
                        {
                            return Ok(ScopeRun::terminal(
                                BatchStatus::Failed,
                                ExitStatus::failed(),
                                run.failure,
                                run.flow_failure,
                                steps,
                                decisions,
                                states,
                                listener_failures,
                            ));
                        }
                        if run.status == BatchStatus::Stopped {
                            return Ok(ScopeRun::terminal(
                                BatchStatus::Stopped,
                                ExitStatus::stopped(),
                                None,
                                run.flow_failure,
                                steps,
                                decisions,
                                states,
                                listener_failures,
                            ));
                        }
                        if let Some(failure) = run.failure {
                            source_failure_category = match failure {
                                ScopeFailure::Deferred(category) => category,
                                ScopeFailure::Allocated(summary) => summary.category(),
                            };
                        }
                        let reused = self
                            .reusable_decision(
                                instance_id,
                                split.join(),
                                job.plan.fingerprint(),
                                &run.input_digest,
                                FlowTransitionKind::SplitAggregate,
                            )
                            .await?;
                        (
                            split.join().clone(),
                            run.exit_status,
                            None,
                            FlowTransitionKind::SplitAggregate,
                            run.input_digest,
                            reused.map(|decision| decision.id()),
                            run.flow_failure,
                        )
                    }
                    FlowNode::PartitionedStep(compiled) => {
                        let historical = self.latest_step(instance_id, &node_id).await?;
                        if let Some(history) = historical.as_ref()
                            && history.execution().metadata().status() == BatchStatus::Completed
                            && !compiled.start_controls().allow_start_if_complete()
                        {
                            let digest = step_input_digest(job.plan.fingerprint(), history);
                            let reused = self
                                .reusable_decision(
                                    instance_id,
                                    &node_id,
                                    job.plan.fingerprint(),
                                    &digest,
                                    FlowTransitionKind::StepExit,
                                )
                                .await?;
                            preceding = Some(history.clone());
                            states.push(history.clone());
                            (
                                node_id.clone(),
                                history.execution().metadata().exit_status().clone(),
                                Some(history.execution().id()),
                                FlowTransitionKind::CompletedStepReuse,
                                digest,
                                reused.map(|decision| decision.id()),
                                None,
                            )
                        } else {
                            let binding =
                                job.partitioned_tasklets.get(&node_id).ok_or_else(|| {
                                    FlowRuntimeError::Job(FlowJobError::MissingBinding {
                                        node: node_id.clone(),
                                    })
                                })?;
                            let run = match self
                                .run_partitioned_step(
                                    job,
                                    compiled,
                                    binding,
                                    historical.as_ref(),
                                    instance_id,
                                    execution_id,
                                    attempt,
                                    parameters,
                                    stop_token,
                                    job_scope,
                                )
                                .await
                            {
                                Ok(run) => run,
                                Err(FlowRuntimeError::Repository(
                                    RepositoryError::StartLimitExceeded {
                                        node_id: exhausted_node,
                                        limit,
                                        ..
                                    },
                                )) => {
                                    self.emit_flow_event(&FlowEvent::new(
                                        FlowEventKind::StartLimitExceeded,
                                        job.name.clone(),
                                        instance_id,
                                        execution_id,
                                        attempt,
                                        exhausted_node.clone(),
                                        None,
                                        None,
                                        self.clock.now(),
                                    ));
                                    let failure =
                                        ScopeFailure::Deferred(FailureCategory::IllegalTransition);
                                    return Ok(ScopeRun::terminal(
                                        BatchStatus::Failed,
                                        ExitStatus::failed(),
                                        Some(failure),
                                        Some(FlowFailure::StartLimitExceeded {
                                            node: exhausted_node,
                                            limit,
                                        }),
                                        steps,
                                        decisions,
                                        states,
                                        listener_failures,
                                    ));
                                }
                                Err(error) => return Err(ScopeError::unconfirmed(error)),
                            };
                            listener_failures.extend(run.listener_failures);
                            steps.extend(run.worker_executions);
                            steps.push(run.parent.clone());
                            if run.status == BatchStatus::Stopped {
                                return Ok(ScopeRun::terminal(
                                    BatchStatus::Stopped,
                                    ExitStatus::stopped(),
                                    None,
                                    run.flow_failure,
                                    steps,
                                    decisions,
                                    states,
                                    listener_failures,
                                ));
                            }
                            if let Some(failure) = run.parent.metadata().failure() {
                                source_failure_category = failure.category();
                            }
                            let state = self.latest_step(instance_id, &node_id).await?.ok_or(
                                FlowRuntimeError::Repository(RepositoryError::FlowStateCorrupt),
                            )?;
                            let digest = step_input_digest(job.plan.fingerprint(), &state);
                            preceding = Some(state.clone());
                            states.push(state);
                            (
                                node_id.clone(),
                                run.exit_status,
                                Some(run.parent.id()),
                                FlowTransitionKind::StepExit,
                                digest,
                                None,
                                run.flow_failure,
                            )
                        }
                    }
                    FlowNode::Join(_) | _ => {
                        return Err(ScopeError::confirmed(FlowRuntimeError::Job(
                            FlowJobError::UnsupportedManifest {
                                format: job.plan.manifest_format(),
                            },
                        )));
                    }
                };

                let target = match job.plan.select_target(&transition_node, observed.code()) {
                    Ok(target) => target.clone(),
                    Err(FlowSelectionError::UnmappedExitOutcome { node, code }) => {
                        let failure = ScopeFailure::Deferred(FailureCategory::InvalidDefinition);
                        return Ok(ScopeRun::terminal(
                            BatchStatus::Failed,
                            ExitStatus::failed(),
                            Some(failure),
                            Some(FlowFailure::UnmappedExitOutcome { node, code }),
                            steps,
                            decisions,
                            states,
                            listener_failures,
                        ));
                    }
                    Err(FlowSelectionError::UnknownNode { .. }) => {
                        return Err(ScopeError::confirmed(FlowRuntimeError::Job(
                            FlowJobError::MissingBinding {
                                node: transition_node,
                            },
                        )));
                    }
                    Err(_) => {
                        return Err(ScopeError::confirmed(FlowRuntimeError::Job(
                            FlowJobError::UnsupportedManifest {
                                format: job.plan.manifest_format(),
                            },
                        )));
                    }
                };
                let sequence = decision_sequence_for(&job.plan, &transition_node, decisions.len())?;
                let request = FlowDecisionRequest::new(
                    execution_id,
                    sequence,
                    transition_node.clone(),
                    source_step,
                    kind,
                    observed.code().clone(),
                    target.clone(),
                    *job.plan.fingerprint(),
                    input_digest,
                    reused,
                    self.clock.now(),
                );
                let decision = self.append_decision(&request).await?;
                self.emit_flow_event(&FlowEvent::new(
                    FlowEventKind::DecisionCommitted,
                    job.name.clone(),
                    instance_id,
                    execution_id,
                    attempt,
                    transition_node.clone(),
                    source_step,
                    Some(target.clone()),
                    decision.decided_at(),
                ));
                if kind == FlowTransitionKind::CompletedStepReuse {
                    self.emit_flow_event(&FlowEvent::new(
                        FlowEventKind::CompletedStepReused,
                        job.name.clone(),
                        instance_id,
                        execution_id,
                        attempt,
                        transition_node.clone(),
                        source_step,
                        Some(target.clone()),
                        decision.decided_at(),
                    ));
                }
                decisions.push(decision);

                match target {
                    FlowTarget::Node(next) => {
                        if !scope.contains(&next) {
                            return Err(ScopeError::confirmed(FlowRuntimeError::Job(
                                FlowJobError::UnsupportedManifest {
                                    format: job.plan.manifest_format(),
                                },
                            )));
                        }
                        node_id = next;
                    }
                    FlowTarget::Terminal(terminal) => {
                        let (terminal_status, exit_status, flow_failure) = match terminal {
                            TerminalKind::Complete => {
                                (BatchStatus::Completed, ExitStatus::completed(), None)
                            }
                            TerminalKind::Stop => {
                                (BatchStatus::Stopped, ExitStatus::stopped(), None)
                            }
                            _ => (
                                BatchStatus::Failed,
                                ExitStatus::failed(),
                                Some(source_failure.unwrap_or(FlowFailure::FailTerminal)),
                            ),
                        };
                        let failure = if terminal_status == BatchStatus::Failed {
                            Some(ScopeFailure::Deferred(source_failure_category))
                        } else {
                            None
                        };
                        decisions.sort_by_key(FlowDecision::sequence);
                        return Ok(ScopeRun::terminal(
                            terminal_status,
                            exit_status,
                            failure,
                            flow_failure,
                            steps,
                            decisions,
                            states,
                            listener_failures,
                        ));
                    }
                }
            }
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn prepare_nested_job_link(
        &self,
        job: &FlowJob,
        compiled: &crate::NestedJobNode,
        parent_instance_id: JobInstanceId,
        parent_execution_id: JobExecutionId,
        attempt: ExecutionAttempt,
        parent_parameters: &JobParameters,
    ) -> Result<crate::NestedJobLink, NestedJobPrepareError> {
        if let Some(link) = self
            .read_nested_job_link(parent_execution_id, compiled.id())
            .await?
        {
            return Ok(link);
        }
        if let Some(prior) = self
            .read_latest_nested_job_link(parent_instance_id, compiled.id())
            .await?
        {
            return self
                .continue_nested_job_link(
                    parent_execution_id,
                    compiled.id(),
                    prior.parent_job_execution_id(),
                )
                .await
                .map_err(NestedJobPrepareError::Repository);
        }

        let child_parameters = crate::nested_job_runtime::resolve_nested_job_parameters(
            self.repository,
            job.compiled_plan(),
            compiled,
            parent_instance_id,
            parent_execution_id,
            attempt,
            parent_parameters,
        )
        .await?;
        let request = crate::NestedJobLinkRequest::new(
            parent_instance_id,
            parent_execution_id,
            compiled.id().clone(),
            compiled.child_definition().clone(),
            child_parameters,
            self.clock.now(),
        );
        self.create_nested_job_link(&request)
            .await
            .map_err(NestedJobPrepareError::Repository)
    }

    async fn read_nested_job_link(
        &self,
        parent_execution_id: JobExecutionId,
        node_id: &NodeId,
    ) -> Result<Option<crate::NestedJobLink>, RepositoryError> {
        let mut unit = self.repository.begin().await?;
        let link = unit.nested_job_link(parent_execution_id, node_id).await?;
        unit.rollback().await?;
        Ok(link)
    }

    async fn read_latest_nested_job_link(
        &self,
        parent_instance_id: JobInstanceId,
        node_id: &NodeId,
    ) -> Result<Option<crate::NestedJobLink>, RepositoryError> {
        let mut unit = self.repository.begin().await?;
        let link = unit
            .latest_nested_job_link(parent_instance_id, node_id)
            .await?;
        unit.rollback().await?;
        Ok(link)
    }

    async fn create_nested_job_link(
        &self,
        request: &crate::NestedJobLinkRequest,
    ) -> Result<crate::NestedJobLink, RepositoryError> {
        let mut unit = self.repository.begin().await?;
        let proposed = unit.create_nested_job_link(request).await?;
        match unit.commit().await {
            Ok(()) => Ok(proposed),
            Err(RepositoryError::CommitOutcomeUnknown) => {
                let durable = self
                    .read_nested_job_link(request.parent_job_execution_id(), request.node_id())
                    .await?;
                durable
                    .filter(|link| link == &proposed)
                    .ok_or(RepositoryError::CommitOutcomeUnknown)
            }
            Err(error) => Err(error),
        }
    }

    async fn continue_nested_job_link(
        &self,
        parent_execution_id: JobExecutionId,
        node_id: &NodeId,
        prior_parent_execution_id: JobExecutionId,
    ) -> Result<crate::NestedJobLink, RepositoryError> {
        let mut unit = self.repository.begin().await?;
        let proposed = unit
            .continue_nested_job_link(
                parent_execution_id,
                node_id,
                prior_parent_execution_id,
                self.clock.now(),
            )
            .await?;
        match unit.commit().await {
            Ok(()) => Ok(proposed),
            Err(RepositoryError::CommitOutcomeUnknown) => {
                let durable = self
                    .read_nested_job_link(parent_execution_id, node_id)
                    .await?;
                durable
                    .filter(|link| link == &proposed)
                    .ok_or(RepositoryError::CommitOutcomeUnknown)
            }
            Err(error) => Err(error),
        }
    }

    async fn nested_job_parameters(
        &self,
        parent_execution_id: JobExecutionId,
        node_id: &NodeId,
    ) -> Result<JobParameters, FlowRuntimeError> {
        let mut unit = self.repository.begin().await?;
        let parameters = unit
            .nested_job_parameters(parent_execution_id, node_id)
            .await?;
        unit.rollback().await?;
        Ok(parameters)
    }

    async fn load_job_execution(
        &self,
        execution_id: JobExecutionId,
    ) -> Result<JobExecution, FlowRuntimeError> {
        let mut unit = self.repository.begin().await?;
        let execution = unit
            .get_job_execution(execution_id)
            .await?
            .ok_or(RepositoryError::JobExecutionNotFound { id: execution_id })?;
        unit.rollback().await?;
        Ok(execution)
    }

    async fn observe_nested_job_terminal(
        &self,
        parent_execution_id: JobExecutionId,
        node_id: &NodeId,
    ) -> Result<crate::NestedJobLink, FlowRuntimeError> {
        let mut unit = self.repository.begin().await?;
        let proposed = unit
            .observe_nested_job_terminal(parent_execution_id, node_id, self.clock.now())
            .await?;
        match unit.commit().await {
            Ok(()) => Ok(proposed),
            Err(RepositoryError::CommitOutcomeUnknown) => {
                let durable = self
                    .read_nested_job_link(parent_execution_id, node_id)
                    .await?
                    .filter(|link| link == &proposed)
                    .ok_or(RepositoryError::CommitOutcomeUnknown)?;
                Ok(durable)
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn run_or_observe_nested_job(
        &self,
        job: &FlowJob,
        compiled: &crate::NestedJobNode,
        link: crate::NestedJobLink,
        stop_token: &StopToken,
    ) -> Result<NestedJobDisposition, FlowRuntimeError> {
        if link.terminal().is_some() {
            return Ok(NestedJobDisposition::Terminal(Box::new(link)));
        }
        if link.child_definition() != compiled.child_definition() {
            return Err(RepositoryError::FlowStateCorrupt.into());
        }
        let child_execution = self
            .load_job_execution(link.child_job_execution_id())
            .await?;
        match child_execution.metadata().status() {
            BatchStatus::Starting => {
                let parameters = self
                    .nested_job_parameters(link.parent_job_execution_id(), compiled.id())
                    .await?;
                let binding = job.nested_jobs.get(compiled.id()).ok_or_else(|| {
                    FlowRuntimeError::Job(FlowJobError::MissingBinding {
                        node: compiled.id().clone(),
                    })
                })?;
                match binding {
                    NestedJobBinding::Tasklet(child) => {
                        let mut launcher =
                            crate::JobLauncher::new(self.repository, self.clock, self.ids);
                        if let Some((owner, interval)) = self.execution_control {
                            launcher = launcher.with_execution_control(owner, interval);
                        }
                        if let Some(signal) = self.shutdown_signal {
                            launcher = launcher.with_shutdown_signal(signal);
                        }
                        let report = launcher
                            .launch_precreated(
                                child.as_ref(),
                                &parameters,
                                stop_token,
                                link.child_job_instance_id(),
                                link.child_job_execution_id(),
                            )
                            .await
                            .map_err(nested_launch_error)?;
                        if report.job_execution().metadata().status() == BatchStatus::Unknown {
                            return Ok(NestedJobDisposition::Unresolved(BatchStatus::Unknown));
                        }
                    }
                }
            }
            BatchStatus::Completed | BatchStatus::Failed | BatchStatus::Stopped => {}
            status @ (BatchStatus::Unknown | BatchStatus::Started | BatchStatus::Stopping) => {
                return Ok(NestedJobDisposition::Unresolved(status));
            }
            _ => return Err(RepositoryError::FlowStateCorrupt.into()),
        }

        let child_execution = self
            .load_job_execution(link.child_job_execution_id())
            .await?;
        match child_execution.metadata().status() {
            BatchStatus::Completed | BatchStatus::Failed | BatchStatus::Stopped => self
                .observe_nested_job_terminal(link.parent_job_execution_id(), compiled.id())
                .await
                .map(|link| NestedJobDisposition::Terminal(Box::new(link))),
            status @ (BatchStatus::Unknown | BatchStatus::Started | BatchStatus::Stopping) => {
                Ok(NestedJobDisposition::Unresolved(status))
            }
            _ => Err(RepositoryError::FlowStateCorrupt.into()),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_split(
        &self,
        job: &FlowJob,
        split: &crate::SplitNode,
        tasklets: &BTreeMap<NodeId, TaskletStep>,
        instance_id: JobInstanceId,
        execution_id: JobExecutionId,
        attempt: ExecutionAttempt,
        parameters: &JobParameters,
        parent_stop: &StopToken,
        job_scope: Option<&crate::scope_live::LiveScope>,
        correlation_base: usize,
        retry_boundary_id: Option<crate::FailureId>,
    ) -> Result<SplitRun, ScopeError> {
        let (split_stop_source, split_stop) = crate::StopSource::new();
        if parent_stop.is_stop_requested() {
            split_stop_source.request_stop();
        }

        let mut ordinal_base = correlation_base;
        let mut branch_work = Vec::with_capacity(split.branches().len());
        for (index, branch) in split.branches().iter().enumerate() {
            let scope = job.plan.split_branch_scope(split.id(), index).cloned();
            let base = ordinal_base;
            let span = scope.as_ref().map_or_else(
                || branch.steps().len(),
                |scope| scope_execution_span(&job.plan, scope),
            );
            ordinal_base = ordinal_base.saturating_add(span.max(1));
            branch_work.push((index, base, branch.clone(), scope));
        }
        let branches = futures_util::stream::iter(branch_work.into_iter().map(
            |(index, base, branch, scope)| {
                let split_stop = split_stop.clone();
                async move {
                    self.run_split_branch(
                        job,
                        index,
                        base,
                        branch,
                        scope,
                        tasklets,
                        instance_id,
                        execution_id,
                        attempt,
                        parameters,
                        &split_stop,
                        job_scope,
                        retry_boundary_id,
                    )
                    .await
                }
            },
        ))
        .buffer_unordered(usize::from(split.budget().max_parallel_branches()));
        tokio::pin!(branches);

        let mut joined = Vec::with_capacity(split.branches().len());
        let mut first_error: Option<FlowRuntimeError> = None;
        let mut all_errors_terminal_confirmed = true;
        let mut parent_stop_observed = parent_stop.is_stop_requested();
        loop {
            tokio::select! {
                result = branches.next() => {
                    let Some(result) = result else { break; };
                    match result {
                        Ok(branch) => {
                            if split.failure_policy() == crate::LocalFailurePolicy::CancelSiblings
                                && matches!(branch.status, BatchStatus::Failed | BatchStatus::Unknown)
                            {
                                split_stop_source.request_stop();
                            }
                            joined.push(branch);
                        }
                        Err(scope_error) => {
                            split_stop_source.request_stop();
                            all_errors_terminal_confirmed &= scope_error.terminal_confirmed;
                            first_error = Some(FlowRuntimeError::merge_parallel_error(
                                first_error.take(), scope_error.error,
                            ));
                        }
                    }
                }
                () = parent_stop.cancelled(), if !parent_stop_observed => {
                    parent_stop_observed = true;
                    split_stop_source.request_stop();
                }
            }
        }
        if let Some(error) = first_error {
            joined.sort_by_key(|branch| branch.index);
            let retirement = joined
                .iter()
                .find_map(|branch| match branch.flow_failure.as_ref() {
                    Some(FlowFailure::CustomLeafRetryRetirement { node, error }) => {
                        Some((node.clone(), *error))
                    }
                    _ => None,
                });
            let wrap_retirement = |sibling: FlowRuntimeError| match retirement {
                Some((node, retirement_error)) => FlowRuntimeError::SplitSiblingRetirementFailure {
                    node,
                    error: retirement_error,
                    sibling: Box::new(sibling),
                },
                None => sibling,
            };
            let joined_unknown_diagnostic = joined
                .iter()
                .filter(|branch| branch.confirmed_unknown)
                .find_map(|branch| branch.flow_failure.clone())
                .map(Box::new);
            if error.carries_confirmed_unknown() {
                return Err(ScopeError::unconfirmed(wrap_retirement(
                    error.with_split_unknown_diagnostic(joined_unknown_diagnostic),
                )));
            }
            if joined.iter().any(|branch| branch.confirmed_unknown) {
                return Err(ScopeError::unconfirmed(wrap_retirement(
                    FlowRuntimeError::SplitSiblingUnknown {
                        diagnostic: joined_unknown_diagnostic,
                        sibling: Box::new(error),
                    },
                )));
            }
            if joined
                .iter()
                .any(|branch| branch.status == BatchStatus::Unknown)
            {
                return Err(ScopeError::unconfirmed(wrap_retirement(
                    FlowRuntimeError::SplitSiblingUnresolved {
                        sibling: Box::new(error),
                    },
                )));
            }
            let combined = wrap_retirement(error);
            let confirmed = all_errors_terminal_confirmed && combined.uncertainty_priority() == 0;
            return Err(ScopeError::new(combined, confirmed));
        }
        Self::finish_split_run(job, split, joined).map_err(ScopeError::confirmed)
    }

    fn finish_split_run(
        job: &FlowJob,
        split: &crate::SplitNode,
        mut joined: Vec<SplitBranchRun>,
    ) -> Result<SplitRun, FlowRuntimeError> {
        joined.sort_by_key(|branch| branch.index);
        if joined.len() != split.branches().len() {
            return Err(FlowRuntimeError::Repository(
                RepositoryError::FlowStateCorrupt,
            ));
        }

        let aggregate_status = joined
            .iter()
            .map(|branch| branch.status)
            .max_by_key(|status| split_status_severity(*status))
            .ok_or(FlowRuntimeError::Repository(
                RepositoryError::FlowStateCorrupt,
            ))?;
        let selected = select_split_branch(&joined, aggregate_status).ok_or(
            FlowRuntimeError::Repository(RepositoryError::FlowStateCorrupt),
        )?;
        let exit_status = selected.exit_status.clone();
        let failure = selected.failure;
        let flow_failure = selected.flow_failure.clone();
        let confirmed_unknown = joined.iter().any(|branch| branch.confirmed_unknown);
        let input_digest = split_input_digest(job.plan.fingerprint(), split.join(), &joined);
        let mut step_executions = Vec::new();
        let mut decisions = Vec::new();
        let mut states = Vec::new();
        let mut listener_failures = Vec::new();
        for branch in joined {
            step_executions.extend(branch.step_executions);
            decisions.extend(branch.decisions);
            states.extend(branch.states);
            listener_failures.extend(branch.listener_failures);
        }
        decisions.sort_by_key(FlowDecision::sequence);
        Ok(SplitRun {
            confirmed_unknown,
            status: aggregate_status,
            exit_status,
            failure,
            flow_failure,
            input_digest,
            step_executions,
            decisions,
            states,
            listener_failures,
        })
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn run_split_branch(
        &self,
        job: &FlowJob,
        index: usize,
        ordinal_base: usize,
        branch: crate::SplitBranch,
        scope: Option<CompiledFlowScope>,
        tasklets: &BTreeMap<NodeId, TaskletStep>,
        instance_id: JobInstanceId,
        execution_id: JobExecutionId,
        attempt: ExecutionAttempt,
        parameters: &JobParameters,
        stop: &StopToken,
        job_scope: Option<&crate::scope_live::LiveScope>,
        retry_boundary_id: Option<crate::FailureId>,
    ) -> Result<SplitBranchRun, ScopeError> {
        if let Some(scope) = scope.as_ref() {
            let run = self
                .run_scope(
                    job,
                    scope,
                    tasklets,
                    instance_id,
                    execution_id,
                    attempt,
                    parameters,
                    stop,
                    job_scope,
                    ordinal_base,
                    retry_boundary_id,
                )
                .await?;
            return Ok(SplitBranchRun {
                index,
                confirmed_unknown: run.confirmed_unknown,
                status: run.status,
                exit_status: run.exit_status,
                failure: run.failure,
                flow_failure: run.flow_failure,
                states: run.states,
                step_executions: run.step_executions,
                decisions: run.decisions,
                listener_failures: run.listener_failures,
            });
        }

        let mut durable_states = Vec::with_capacity(branch.steps().len());
        let mut step_executions = Vec::new();
        let mut listener_failures = Vec::new();
        let mut status = BatchStatus::Completed;
        let mut exit_status = ExitStatus::completed();
        let mut failure = None;
        let mut flow_failure = None;

        for (offset, compiled) in branch.steps().iter().enumerate() {
            if stop.is_stop_requested() {
                status = BatchStatus::Stopped;
                exit_status = ExitStatus::stopped();
                break;
            }
            let historical = self.latest_step(instance_id, compiled.id()).await?;
            if let Some(history) = historical
                && history.execution().metadata().status() == BatchStatus::Completed
                && !compiled.start_controls().allow_start_if_complete()
            {
                exit_status = history.execution().metadata().exit_status().clone();
                durable_states.push(history);
                continue;
            }

            let tasklet = tasklets.get(compiled.id()).ok_or_else(|| {
                FlowRuntimeError::Job(FlowJobError::MissingBinding {
                    node: compiled.id().clone(),
                })
            })?;
            let created = match self
                .create_step(
                    execution_id,
                    compiled.step_name(),
                    compiled.id(),
                    compiled.start_controls().start_limit(),
                    compiled.start_controls().restart_policy(),
                )
                .await
            {
                Ok(created) => created,
                Err(FlowRuntimeError::Repository(RepositoryError::StartLimitExceeded {
                    limit,
                    ..
                })) => {
                    self.emit_flow_event(&FlowEvent::new(
                        FlowEventKind::StartLimitExceeded,
                        job.name.clone(),
                        instance_id,
                        execution_id,
                        attempt,
                        compiled.id().clone(),
                        None,
                        None,
                        self.clock.now(),
                    ));
                    status = BatchStatus::Failed;
                    exit_status = ExitStatus::failed();
                    failure = Some(ScopeFailure::Deferred(FailureCategory::IllegalTransition));
                    flow_failure = Some(FlowFailure::StartLimitExceeded {
                        node: compiled.id().clone(),
                        limit,
                    });
                    break;
                }
                Err(error) => return Err(ScopeError::confirmed(error)),
            };
            let correlation = correlation(
                &job.name,
                instance_id,
                execution_id,
                attempt,
                compiled.step_name(),
                created.id(),
                ordinal_base.saturating_add(offset),
            )
            .map_err(ScopeError::unconfirmed)?;
            let run = self
                .run_step(
                    job,
                    compiled.id(),
                    compiled.id(),
                    tasklet,
                    created,
                    parameters,
                    stop,
                    job_scope,
                    &correlation,
                )
                .await
                .map_err(|step_error| step_error.0)?;
            status = status_for_tasklet(run.outcome);
            exit_status = run.exit_status;
            failure = run.failure.map(ScopeFailure::Allocated);
            flow_failure = run.flow_failure;
            listener_failures.extend(run.listener_failures);
            step_executions.push(run.execution);
            let state = match self
                .latest_step(instance_id, compiled.id())
                .await
                .and_then(|state| {
                    state.ok_or(FlowRuntimeError::Repository(
                        RepositoryError::FlowStateCorrupt,
                    ))
                }) {
                Ok(state) => state,
                Err(cause) if status == BatchStatus::Unknown => {
                    return Err(ScopeError::unconfirmed(
                        FlowRuntimeError::ParallelChildUnknown {
                            diagnostic: flow_failure.map(Box::new),
                            cause: Box::new(cause),
                        },
                    ));
                }
                Err(cause) => return Err(ScopeError::confirmed(cause)),
            };
            durable_states.push(state);
            if status != BatchStatus::Completed {
                break;
            }
        }

        Ok(SplitBranchRun {
            index,
            confirmed_unknown: step_executions
                .iter()
                .any(|step| step.metadata().status() == BatchStatus::Unknown),
            status,
            exit_status,
            failure,
            flow_failure,
            states: durable_states,
            step_executions,
            decisions: Vec::new(),
            listener_failures,
        })
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn run_partitioned_step(
        &self,
        job: &FlowJob,
        compiled: &crate::PartitionedStepNode,
        binding: &PartitionedTaskletBinding,
        historical: Option<&FlowStepState>,
        instance_id: JobInstanceId,
        execution_id: JobExecutionId,
        attempt: ExecutionAttempt,
        parameters: &JobParameters,
        parent_stop: &StopToken,
        job_scope: Option<&crate::scope_live::LiveScope>,
    ) -> Result<PartitionRun, FlowRuntimeError> {
        let created = self
            .create_step(
                execution_id,
                compiled.step_name(),
                compiled.id(),
                compiled.start_controls().start_limit(),
                compiled.start_controls().restart_policy(),
            )
            .await?;
        let parent = self.start_step(&created).await?;
        let plan_result: Result<Vec<StepPartition>, FlowRuntimeError> =
            if let Some(history) = historical {
                let source = self.partition_plan(history.execution().id()).await?;
                if source.is_empty() {
                    self.create_partition_plan(
                        binding,
                        compiled,
                        instance_id,
                        parent.id(),
                        job.plan.fingerprint(),
                    )
                    .await
                } else {
                    self.restart_partition_plan(history.execution().id(), parent.id())
                        .await
                }
            } else {
                self.create_partition_plan(
                    binding,
                    compiled,
                    instance_id,
                    parent.id(),
                    job.plan.fingerprint(),
                )
                .await
            };
        let plan = match plan_result {
            Ok(plan) => plan,
            Err(FlowRuntimeError::PartitionerRejected { panicked }) => {
                let failure = self.next_failure_summary(FailureCategory::UserComponent)?;
                let parent = self
                    .finish_step(
                        &parent,
                        TaskletExecutionOutcome::Failed(TaskletFailure::Error),
                        &ExitStatus::failed(),
                        Some(failure),
                        false,
                    )
                    .await?;
                self.emit_flow_event(&FlowEvent::new(
                    FlowEventKind::StepResultCommitted,
                    job.name.clone(),
                    instance_id,
                    execution_id,
                    attempt,
                    compiled.id().clone(),
                    Some(parent.id()),
                    None,
                    self.clock.now(),
                ));
                return Ok(PartitionRun {
                    status: BatchStatus::Failed,
                    exit_status: ExitStatus::failed(),
                    parent,
                    flow_failure: Some(if panicked {
                        FlowFailure::PartitionerPanic
                    } else {
                        FlowFailure::PartitionerError
                    }),
                    worker_executions: Vec::new(),
                    listener_failures: Vec::new(),
                });
            }
            Err(error) => return Err(error),
        };

        if plan
            .iter()
            .any(|partition| partition.status() == BatchStatus::Unknown)
        {
            self.finish_unknown_partition_parent(
                job,
                compiled.id(),
                instance_id,
                execution_id,
                attempt,
                &parent,
                None,
            )
            .await?;
            return Err(FlowRuntimeError::UnresolvedPartitionOutcome {
                step_execution_id: parent.id(),
            });
        }

        let pending = plan
            .into_iter()
            .filter(|partition| partition.status() != BatchStatus::Completed)
            .collect::<Vec<_>>();
        let (partition_stop_source, partition_stop) = crate::StopSource::new();
        if parent_stop.is_stop_requested() {
            partition_stop_source.request_stop();
        }
        let workers = futures_util::stream::iter(pending.into_iter().map(|partition| {
            let partition_stop = partition_stop.clone();
            async move {
                self.run_partition_worker(
                    job,
                    compiled,
                    binding,
                    partition,
                    instance_id,
                    execution_id,
                    attempt,
                    parameters,
                    &partition_stop,
                    job_scope,
                )
                .await
            }
        }))
        .buffer_unordered(usize::from(compiled.budget().max_partition_workers()));
        tokio::pin!(workers);

        let mut joined = Vec::new();
        let mut first_error = None;
        let mut start_limit_failure: Option<(NodeId, StartLimit)> = None;
        let mut parent_stop_observed = parent_stop.is_stop_requested();
        loop {
            tokio::select! {
                result = workers.next() => {
                    let Some(result) = result else { break; };
                    match result {
                        Ok(worker) => {
                            if compiled.failure_policy() == crate::LocalFailurePolicy::CancelSiblings
                                && matches!(worker.partition.status(), BatchStatus::Failed | BatchStatus::Unknown)
                            {
                                partition_stop_source.request_stop();
                            }
                            joined.push(worker);
                        }
                        Err(FlowRuntimeError::Repository(
                            RepositoryError::StartLimitExceeded {
                                node_id,
                                limit,
                                ..
                            },
                        )) => {
                            partition_stop_source.request_stop();
                            let replace = start_limit_failure
                                .as_ref()
                                .is_none_or(|(current, _)| node_id.as_str() < current.as_str());
                            if replace {
                                start_limit_failure = Some((node_id, limit));
                            }
                        }
                        Err(error) => {
                            partition_stop_source.request_stop();
                            first_error = Some(FlowRuntimeError::merge_parallel_error(
                                first_error.take(), error,
                            ));
                        }
                    }
                }
                () = parent_stop.cancelled(), if !parent_stop_observed => {
                    parent_stop_observed = true;
                    partition_stop_source.request_stop();
                }
            }
        }
        let confirmed_unknown = joined
            .iter()
            .any(|worker| worker.partition.status() == BatchStatus::Unknown)
            || first_error
                .as_ref()
                .is_some_and(FlowRuntimeError::carries_confirmed_unknown);

        if confirmed_unknown {
            joined.sort_by(|left, right| left.partition.key().cmp(right.partition.key()));
            let diagnostic = joined
                .iter()
                .filter(|worker| worker.partition.status() == BatchStatus::Unknown)
                .find_map(|worker| worker.flow_failure.clone())
                .map(Box::new)
                .or_else(|| {
                    first_error
                        .as_ref()
                        .and_then(FlowRuntimeError::unknown_diagnostic)
                        .cloned()
                        .map(Box::new)
                });
            if first_error.is_none()
                && let Some((node_id, _)) = start_limit_failure.as_ref()
            {
                self.emit_flow_event(&FlowEvent::new(
                    FlowEventKind::StartLimitExceeded,
                    job.name.clone(),
                    instance_id,
                    execution_id,
                    attempt,
                    node_id.clone(),
                    None,
                    None,
                    self.clock.now(),
                ));
            }
            if let Err(cause) = self
                .finish_unknown_partition_parent(
                    job,
                    compiled.id(),
                    instance_id,
                    execution_id,
                    attempt,
                    &parent,
                    diagnostic.clone(),
                )
                .await
            {
                // A durable child was observed independently of the parent write.
                return Err(match first_error {
                    Some(prior) => FlowRuntimeError::UnknownPartitionFinalization {
                        step_execution_id: parent.id(),
                        prior: Some(Box::new(prior)),
                        diagnostic,
                        cause: Box::new(cause),
                    },
                    None => cause,
                });
            }

            if let Some(cause) = first_error {
                if cause.carries_confirmed_unknown() {
                    return Err(cause.with_partition_unknown_diagnostic(diagnostic));
                }
                return Err(FlowRuntimeError::ParallelChildUnknown {
                    diagnostic,
                    cause: Box::new(cause),
                });
            }

            if let Some((node_id, limit)) = start_limit_failure {
                return Err(FlowRuntimeError::ParallelChildUnknown {
                    diagnostic,
                    cause: Box::new(FlowRuntimeError::Repository(
                        RepositoryError::StartLimitExceeded {
                            instance_id,
                            node_id,
                            limit,
                        },
                    )),
                });
            }

            return Err(match diagnostic {
                Some(diagnostic) => FlowRuntimeError::UnresolvedPartitionOutcomeWithDiagnostic {
                    step_execution_id: parent.id(),
                    diagnostic,
                },
                None => FlowRuntimeError::UnresolvedPartitionOutcome {
                    step_execution_id: parent.id(),
                },
            });
        }

        if let Some(error) = first_error {
            return Err(error);
        }
        if let Some((node, limit)) = start_limit_failure {
            self.emit_flow_event(&FlowEvent::new(
                FlowEventKind::StartLimitExceeded,
                job.name.clone(),
                instance_id,
                execution_id,
                attempt,
                node.clone(),
                None,
                None,
                self.clock.now(),
            ));
            let failure = self.next_failure_summary(FailureCategory::IllegalTransition)?;
            let parent = self
                .finish_step(
                    &parent,
                    TaskletExecutionOutcome::Failed(TaskletFailure::Error),
                    &ExitStatus::failed(),
                    Some(failure),
                    false,
                )
                .await?;
            self.emit_flow_event(&FlowEvent::new(
                FlowEventKind::StepResultCommitted,
                job.name.clone(),
                instance_id,
                execution_id,
                attempt,
                compiled.id().clone(),
                Some(parent.id()),
                None,
                self.clock.now(),
            ));
            joined.sort_by(|left, right| left.partition.key().cmp(right.partition.key()));
            let mut worker_executions = Vec::with_capacity(joined.len());
            let mut listener_failures = Vec::new();
            for worker in joined {
                worker_executions.push(worker.execution);
                listener_failures.extend(worker.listener_failures);
            }
            return Ok(PartitionRun {
                status: BatchStatus::Failed,
                exit_status: ExitStatus::failed(),
                parent,
                flow_failure: Some(FlowFailure::StartLimitExceeded { node, limit }),
                worker_executions,
                listener_failures,
            });
        }

        let durable = self.partition_plan(parent.id()).await?;
        if durable
            .iter()
            .any(|partition| partition.status() == BatchStatus::Unknown)
        {
            self.finish_unknown_partition_parent(
                job,
                compiled.id(),
                instance_id,
                execution_id,
                attempt,
                &parent,
                None,
            )
            .await?;
            return Err(FlowRuntimeError::UnresolvedPartitionOutcome {
                step_execution_id: parent.id(),
            });
        }
        let parent = self
            .aggregate_partition_parent(parent.id(), parent.version())
            .await?;
        self.emit_flow_event(&FlowEvent::new(
            FlowEventKind::StepResultCommitted,
            job.name.clone(),
            instance_id,
            execution_id,
            attempt,
            compiled.id().clone(),
            Some(parent.id()),
            None,
            self.clock.now(),
        ));

        joined.sort_by(|left, right| left.partition.key().cmp(right.partition.key()));
        let selected = joined
            .iter()
            .find(|worker| worker.partition.status() == parent.metadata().status());
        let flow_failure = selected.and_then(|worker| worker.flow_failure.clone());
        let mut worker_executions = Vec::with_capacity(joined.len());
        let mut listener_failures = Vec::new();
        for worker in joined {
            worker_executions.push(worker.execution);
            listener_failures.extend(worker.listener_failures);
        }
        Ok(PartitionRun {
            status: parent.metadata().status(),
            exit_status: parent.metadata().exit_status().clone(),
            parent,
            flow_failure,
            worker_executions,
            listener_failures,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_unknown_partition_parent(
        &self,
        job: &FlowJob,
        node: &NodeId,
        instance_id: JobInstanceId,
        execution_id: JobExecutionId,
        attempt: ExecutionAttempt,
        parent: &StepExecution,
        diagnostic: Option<Box<FlowFailure>>,
    ) -> Result<(), FlowRuntimeError> {
        let committed = self
            .finish_step(
                parent,
                TaskletExecutionOutcome::Unknown,
                &ExitStatus::unknown(),
                None,
                false,
            )
            .await
            .map_err(|cause| FlowRuntimeError::ParallelChildUnknown {
                diagnostic,
                cause: Box::new(cause),
            })?;
        self.emit_flow_event(&FlowEvent::new(
            FlowEventKind::StepResultCommitted,
            job.name.clone(),
            instance_id,
            execution_id,
            attempt,
            node.clone(),
            Some(committed.id()),
            None,
            self.clock.now(),
        ));
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_partition_plan(
        &self,
        binding: &PartitionedTaskletBinding,
        compiled: &crate::PartitionedStepNode,
        instance_id: JobInstanceId,
        parent_id: StepExecutionId,
        fingerprint: &[u8; 32],
    ) -> Result<Vec<StepPartition>, FlowRuntimeError> {
        let request = PartitionPlanRequest {
            plan_fingerprint: fingerprint,
            job_instance_id: instance_id,
            node_id: compiled.id(),
            partition_count: compiled.partition_count(),
        };
        let entries = match catch_unwind(AssertUnwindSafe(|| binding.partitioner.create(request))) {
            Ok(Ok(entries)) => entries,
            Ok(Err(_)) => return Err(FlowRuntimeError::PartitionerRejected { panicked: false }),
            Err(_) => return Err(FlowRuntimeError::PartitionerRejected { panicked: true }),
        };
        if entries.len() != usize::from(compiled.partition_count().get()) {
            return Err(FlowRuntimeError::PartitionerRejected { panicked: false });
        }
        let mut unit = self.repository.begin().await?;
        let created = unit.create_step_partition_plan(parent_id, &entries).await?;
        match unit.commit().await {
            Ok(()) => Ok(created),
            Err(RepositoryError::CommitOutcomeUnknown) => {
                let durable = self.partition_plan(parent_id).await?;
                if durable == created {
                    Ok(durable)
                } else {
                    Err(RepositoryError::CommitOutcomeUnknown.into())
                }
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn restart_partition_plan(
        &self,
        source_parent_id: StepExecutionId,
        target_parent_id: StepExecutionId,
    ) -> Result<Vec<StepPartition>, FlowRuntimeError> {
        let mut unit = self.repository.begin().await?;
        let copied = unit
            .restart_step_partition_plan(source_parent_id, target_parent_id)
            .await?;
        match unit.commit().await {
            Ok(()) => Ok(copied),
            Err(RepositoryError::CommitOutcomeUnknown) => {
                let durable = self.partition_plan(target_parent_id).await?;
                if durable == copied {
                    Ok(durable)
                } else {
                    Err(RepositoryError::CommitOutcomeUnknown.into())
                }
            }
            Err(error) => Err(error.into()),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_partition_worker(
        &self,
        job: &FlowJob,
        compiled: &crate::PartitionedStepNode,
        binding: &PartitionedTaskletBinding,
        partition: StepPartition,
        instance_id: JobInstanceId,
        execution_id: JobExecutionId,
        attempt: ExecutionAttempt,
        parameters: &JobParameters,
        stop: &StopToken,
        job_scope: Option<&crate::scope_live::LiveScope>,
    ) -> Result<PartitionWorkerRun, FlowRuntimeError> {
        let (worker, assigned, worker_node_id) = self
            .create_and_assign_partition_worker(execution_id, compiled, &partition)
            .await?;
        let correlation = correlation(
            &job.name,
            instance_id,
            execution_id,
            attempt,
            compiled.worker().step_name(),
            worker.id(),
            usize::try_from(partition.ordinal()).unwrap_or(usize::MAX),
        )?;

        let run = if stop.is_stop_requested() {
            self.finish_uninvoked_partition_worker(
                worker,
                TaskletExecutionOutcome::Stopped(StopTiming::BeforeStart),
                ExitStatus::stopped(),
                None,
            )
            .await?
        } else {
            let input = PartitionWorkerInput::from_partition(&assigned);
            match catch_unwind(AssertUnwindSafe(|| binding.worker.create(input))) {
                Ok(tasklet_step) if tasklet_step.name() == binding.worker.step_name() => {
                    // A terminal worker step alone does not confirm the
                    // partition result or terminalize the partition parent.
                    self.run_step(
                        job,
                        compiled.worker().id(),
                        &worker_node_id,
                        &tasklet_step,
                        worker,
                        parameters,
                        stop,
                        job_scope,
                        &correlation,
                    )
                    .await
                    .map_err(|step_error| step_error.0.error)?
                }
                Ok(_) | Err(_) => {
                    let failure = self.next_failure_summary(FailureCategory::UserComponent)?;
                    let mut run = self
                        .finish_uninvoked_partition_worker(
                            worker,
                            TaskletExecutionOutcome::Failed(TaskletFailure::Panic),
                            ExitStatus::failed(),
                            Some(failure),
                        )
                        .await?;
                    run.flow_failure = Some(FlowFailure::PartitionFactoryPanic);
                    run
                }
            }
        };
        let completed = match self
            .publish_partition_result(&assigned, run.execution.id())
            .await
        {
            Ok(completed) => completed,
            Err(cause) if run.outcome == TaskletExecutionOutcome::Unknown => {
                return Err(FlowRuntimeError::ParallelChildUnknown {
                    diagnostic: run.flow_failure.map(Box::new),
                    cause: Box::new(cause),
                });
            }
            Err(cause) => return Err(cause),
        };
        Ok(PartitionWorkerRun {
            partition: completed,
            execution: run.execution,
            flow_failure: run.flow_failure,
            listener_failures: run.listener_failures,
        })
    }

    async fn create_and_assign_partition_worker(
        &self,
        execution_id: JobExecutionId,
        compiled: &crate::PartitionedStepNode,
        partition: &StepPartition,
    ) -> Result<(StepExecution, StepPartition, NodeId), FlowRuntimeError> {
        let (worker_name, worker_node_id) = partition_worker_identity(compiled, partition)?;
        let mut unit = self.repository.begin().await?;
        if let Err(error) = self
            .ensure_step_restart_allowed(
                &mut *unit,
                execution_id,
                &worker_node_id,
                compiled.worker().start_controls().restart_policy(),
            )
            .await
        {
            unit.rollback().await?;
            return Err(error);
        }
        let worker = unit
            .create_flow_step_execution(
                execution_id,
                &worker_name,
                &worker_node_id,
                compiled.worker().start_controls().start_limit(),
            )
            .await?;
        let assigned = unit
            .assign_step_partition(partition.id(), partition.version(), worker.id())
            .await?;
        unit.commit().await?;
        Ok((worker, assigned, worker_node_id))
    }

    async fn finish_uninvoked_partition_worker(
        &self,
        worker: StepExecution,
        outcome: TaskletExecutionOutcome,
        exit_status: ExitStatus,
        failure: Option<FailureSummary>,
    ) -> Result<StepRun, FlowRuntimeError> {
        let started = self.start_step(&worker).await?;
        let execution = self
            .finish_step(&started, outcome, &exit_status, failure, false)
            .await?;
        Ok(StepRun {
            execution,
            outcome,
            exit_status,
            failure,
            flow_failure: match outcome {
                TaskletExecutionOutcome::Failed(value) => Some(FlowFailure::Tasklet(value)),
                _ => None,
            },
            listener_failures: Vec::new(),
        })
    }

    async fn publish_partition_result(
        &self,
        partition: &StepPartition,
        worker_id: StepExecutionId,
    ) -> Result<StepPartition, FlowRuntimeError> {
        let mut unit = self.repository.begin().await?;
        let completed = unit
            .complete_step_partition(partition.id(), partition.version(), worker_id)
            .await?;
        match unit.commit().await {
            Ok(()) => Ok(completed),
            Err(RepositoryError::CommitOutcomeUnknown) => {
                let durable = self.partition_plan(partition.step_execution_id()).await?;
                let current = durable
                    .into_iter()
                    .find(|candidate| candidate.id() == partition.id())
                    .ok_or(RepositoryError::PartitionStateCorrupt)?;
                if current == completed {
                    Ok(current)
                } else {
                    Err(RepositoryError::CommitOutcomeUnknown.into())
                }
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn partition_plan(
        &self,
        parent_id: StepExecutionId,
    ) -> Result<Vec<StepPartition>, FlowRuntimeError> {
        let mut unit = self.repository.begin().await?;
        let plan = unit.step_partition_plan(parent_id).await?;
        unit.rollback().await?;
        Ok(plan)
    }

    async fn aggregate_partition_parent(
        &self,
        parent_id: StepExecutionId,
        expected_version: crate::ExecutionVersion,
    ) -> Result<StepExecution, FlowRuntimeError> {
        let mut unit = self.repository.begin().await?;
        let aggregated = unit
            .aggregate_step_partitions(parent_id, expected_version, self.clock.now())
            .await?;
        match unit.commit().await {
            Ok(()) => Ok(aggregated),
            Err(RepositoryError::CommitOutcomeUnknown) => {
                let mut recovery = self.repository.begin().await?;
                let inspected = recovery
                    .aggregate_step_partitions(parent_id, expected_version, self.clock.now())
                    .await?;
                recovery.commit().await?;
                Ok(inspected)
            }
            Err(error) => Err(error.into()),
        }
    }

    fn ensure_accepting(&self) -> Result<(), FlowRuntimeError> {
        self.shutdown_signal.map_or(Ok(()), |signal| {
            signal
                .ensure_accepting()
                .map_err(|_| FlowRuntimeError::ShuttingDown)
        })
    }

    /// Negotiates the plan's capability requirements against the descriptor the
    /// connected adapter publishes.
    ///
    /// This runs before any durable work, so a deployment that cannot provide
    /// what the plan needs is rejected instead of failing part-way through an
    /// execution that has already written lifecycle rows. A requirement is
    /// never downgraded to a weaker guarantee to let the launch proceed.
    fn validate_repository_capabilities(
        &self,
        plan: &CompiledExecutionPlan,
    ) -> Result<(), FlowRuntimeError> {
        let descriptor = self.repository.descriptor();
        for capability in self.required_capabilities(plan) {
            descriptor
                .require(capability)
                .map_err(|_| FlowRuntimeError::UndeclaredCapability {
                    capability,
                    descriptor_version: descriptor.descriptor_version(),
                })?;
        }
        Ok(())
    }

    /// The repository capabilities this launch requires.
    ///
    /// A requirement has two sources and both must be negotiated: the compiled
    /// plan, and this launcher's configuration. Reading only the plan would
    /// miss [`RepositoryCapability::ExecutionOwnership`], which no plan
    /// mentions because it is enabled by
    /// [`with_execution_control`](Self::with_execution_control) rather than
    /// declared by a definition.
    ///
    /// The result is a set, so a capability required by both sources is
    /// negotiated once and the rejection order is deterministic.
    fn required_capabilities(
        &self,
        plan: &CompiledExecutionPlan,
    ) -> BTreeSet<RepositoryCapability> {
        let mut required = plan_capabilities(plan);
        if self.execution_control.is_some() {
            // Durable ownership claims and stop observation run against every
            // execution this launcher starts, so the deployment must provide
            // them before the first of those writes rather than at it.
            required.insert(RepositoryCapability::ExecutionOwnership);
        }
        required
    }

    fn validate_repository_capacity(
        &self,
        plan: &CompiledExecutionPlan,
    ) -> Result<(), FlowRuntimeError> {
        let configured = self.repository.connection_capacity();
        let required = plan
            .nodes()
            .filter_map(|(_, node)| match node {
                FlowNode::Split(split) => Some(split.budget().repository_pool_size()),
                FlowNode::PartitionedStep(partitioned) => {
                    Some(partitioned.budget().repository_pool_size())
                }
                _ => None,
            })
            .max()
            .unwrap_or(1);
        if configured < required {
            return Err(FlowRuntimeError::InsufficientPoolCapacity {
                required,
                configured,
            });
        }
        Ok(())
    }

    fn observe_process_shutdown(&self, stop: &StopToken) {
        if self
            .shutdown_signal
            .is_some_and(crate::ShutdownSignal::is_shutdown_requested)
        {
            stop.request_stop();
        }
    }

    async fn poll_execution_control(
        &self,
        execution_id: JobExecutionId,
        stop: &StopToken,
    ) -> Result<(), FlowRuntimeError> {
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
        tasklet: &dyn crate::Tasklet,
        context: TaskletContext<'_>,
        stop: &StopToken,
    ) -> Result<Result<TaskletOutcome, TaskletFailure>, FlowRuntimeError> {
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

    async fn build_live_scope(
        &self,
        job: &FlowJob,
        scope: ScopeKind,
        instance_id: JobInstanceId,
        execution_id: JobExecutionId,
        attempt: ExecutionAttempt,
        step_owner: Option<crate::scope_runtime::ScopeStepOwner<'_>>,
    ) -> Result<Option<crate::scope_live::LiveScope>, FlowRuntimeError> {
        let components = job
            .plan
            .scoped_components()
            .filter(|component| component.scope() == scope)
            .collect::<Vec<_>>();
        if components.is_empty() {
            return Ok(None);
        }

        let mut inputs = BTreeMap::new();
        for component in components {
            let resolved = match crate::scope_runtime::resolve_scoped_component_inputs(
                self.repository,
                &job.plan,
                component,
                instance_id,
                execution_id,
                attempt,
                step_owner,
            )
            .await
            {
                Ok(resolved) => resolved,
                Err(crate::scope_runtime::ScopeResolutionError::Repository(error)) => {
                    return Err(error.into());
                }
                Err(crate::scope_runtime::ScopeResolutionError::Resolution(failure)) => {
                    return Err(FlowRuntimeError::ScopeResolution {
                        scope,
                        component: component.id().clone(),
                        failure,
                    });
                }
            };
            inputs.insert(component.id().clone(), resolved);
        }

        let registrations = job.scoped_component_registrations(scope);
        crate::scope_live::LiveScope::build(scope, registrations, &inputs)
            .await
            .map(Some)
            .map_err(|failure| FlowRuntimeError::ScopeConstruction {
                scope,
                failure: failure.kind(),
                component: failure.component().cloned(),
                cleanup_failures: failure.cleanup_failures(),
            })
    }

    async fn create_job_execution(
        &self,
        key: &JobInstanceKey,
        job: &FlowJob,
        parameters: &JobParameters,
        upgrade: Option<&crate::DefinitionUpgradeExecution>,
    ) -> Result<(JobInstance, JobExecution, ExecutionAttempt), FlowRuntimeError> {
        let plan = &job.plan;
        let definition = plan.definition_identity();
        let mut unit = self.repository.begin().await?;
        let instance = unit
            .select_or_create_job_instance(key)
            .await?
            .instance()
            .clone();
        let prior_attempt = unit.latest_job_execution(instance.id()).await?;
        let restart_eligible = prior_attempt.as_ref().is_some_and(|execution| {
            matches!(
                execution.metadata().status(),
                BatchStatus::Failed | BatchStatus::Stopped
            )
        });
        if restart_eligible {
            if plan.job_restart_policy() == crate::RestartPolicy::NotRestartable {
                unit.rollback().await?;
                return Err(FlowRuntimeError::NonRestartableJob {
                    instance_id: instance.id(),
                });
            }
            if let Err(error) = self
                .ensure_plan_restart_allowed(&mut *unit, instance.id(), plan)
                .await
            {
                unit.rollback().await?;
                return Err(error);
            }
        }
        // Capture source history before the upgrade inserts transformed target seeds.
        let source_retry_keys = match upgrade {
            Some(upgrade) => {
                collect_upgrade_retry_keys(
                    &mut *unit,
                    instance.id(),
                    prior_attempt.is_some(),
                    upgrade,
                )
                .await?
            }
            None => Vec::new(),
        };
        let expected_upgrade_attempt = if source_retry_keys.is_empty() {
            None
        } else {
            let prior = match &prior_attempt {
                Some(prior) => unit.job_execution_attempt(prior.id()).await?.get(),
                None => 0,
            };
            Some(
                prior
                    .checked_add(1)
                    .ok_or(RepositoryError::DefinitionUpgradeFailed)?,
            )
        };
        let execution = match (upgrade, plan.scoped_components().len() != 0) {
            (Some(upgrade), true) => {
                unit.create_job_execution_with_upgrade_and_parameters(
                    instance.id(),
                    upgrade,
                    parameters,
                )
                .await?
            }
            (Some(upgrade), false) => {
                unit.create_job_execution_with_upgrade(instance.id(), upgrade)
                    .await?
            }
            (None, true) => {
                unit.create_job_execution_with_definition_and_parameters(
                    instance.id(),
                    definition,
                    parameters,
                )
                .await?
            }
            (None, false) => {
                unit.create_job_execution_with_definition(instance.id(), definition)
                    .await?
            }
        };
        // The repository has accepted the exact edge and serialized the launch.
        // Reject a changed source attempt rather than use stale retry keys.
        if let Some(expected) = expected_upgrade_attempt {
            let same_prior = match &prior_attempt {
                Some(prior) => unit.get_job_execution(prior.id()).await?.as_ref() == Some(prior),
                None => true,
            };
            if !same_prior || unit.job_execution_attempt(execution.id()).await?.get() != expected {
                unit.rollback().await?;
                return Err(RepositoryError::DefinitionUpgradeFailed.into());
            }
        }
        if let Some(upgrade) = upgrade
            && let Err(error) =
                ensure_upgrade_retry_scopes_clear(job, upgrade, &source_retry_keys).await
        {
            unit.rollback().await?;
            return Err(error);
        }
        let execution = if let Some((owner, _)) = self.execution_control {
            unit.claim_execution_owner(
                execution.id(),
                execution.version(),
                &owner,
                self.clock.now(),
            )
            .await?
        } else {
            execution
        };
        let attempt = ExecutionAttempt::new(unit.job_execution_attempt(execution.id()).await?);
        match unit.commit().await {
            Ok(()) => {}
            Err(RepositoryError::CommitOutcomeUnknown) if upgrade.is_some() => {
                let mut recovery = self.repository.begin().await?;
                let durable = recovery.get_job_execution(execution.id()).await?;
                let durable_latest = recovery.latest_job_execution(instance.id()).await?;
                recovery.rollback().await?;
                let exact = durable.as_ref() == Some(&execution)
                    && durable_latest.as_ref().map(JobExecution::id) == Some(execution.id());
                if !exact {
                    return Err(RepositoryError::CommitOutcomeUnknown.into());
                }
            }
            Err(error) => return Err(error.into()),
        }
        Ok((instance, execution, attempt))
    }

    async fn ensure_plan_restart_allowed(
        &self,
        unit: &mut dyn crate::RepositoryUnitOfWork,
        instance_id: JobInstanceId,
        plan: &crate::CompiledExecutionPlan,
    ) -> Result<(), FlowRuntimeError> {
        for (_, node) in plan.nodes() {
            match node {
                FlowNode::Step(step) => {
                    self.ensure_prior_step_can_be_reused(
                        unit,
                        instance_id,
                        step.id(),
                        step.start_controls(),
                    )
                    .await?;
                }
                FlowNode::CustomLeaf(custom) => {
                    self.ensure_prior_step_can_be_reused(
                        unit,
                        instance_id,
                        custom.id(),
                        custom.start_controls(),
                    )
                    .await?;
                }
                FlowNode::PartitionedStep(partitioned) => {
                    self.ensure_prior_step_can_be_reused(
                        unit,
                        instance_id,
                        partitioned.id(),
                        partitioned.start_controls(),
                    )
                    .await?;
                }
                FlowNode::Split(split) => {
                    for step in split.branches().iter().flat_map(crate::SplitBranch::steps) {
                        self.ensure_prior_step_can_be_reused(
                            unit,
                            instance_id,
                            step.id(),
                            step.start_controls(),
                        )
                        .await?;
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    async fn ensure_prior_step_can_be_reused(
        &self,
        unit: &mut dyn crate::RepositoryUnitOfWork,
        instance_id: JobInstanceId,
        node_id: &NodeId,
        controls: crate::StartControls,
    ) -> Result<(), FlowRuntimeError> {
        if controls.restart_policy() != crate::RestartPolicy::NotRestartable {
            return Ok(());
        }
        let Some(history) = unit.latest_flow_step(instance_id, node_id).await? else {
            return Ok(());
        };
        let completed = history.execution().metadata().status() == BatchStatus::Completed;
        if completed && !controls.allow_start_if_complete() {
            return Ok(());
        }
        Err(FlowRuntimeError::NonRestartableStep {
            instance_id,
            node_id: node_id.clone(),
        })
    }

    async fn start_job(&self, execution: &JobExecution) -> Result<JobExecution, FlowRuntimeError> {
        let mut unit = self.repository.begin().await?;
        let started = unit
            .transition_job_execution(
                execution.id(),
                execution.version(),
                LifecycleTransition::new(BatchStatus::Started, self.clock.now()),
            )
            .await?;
        unit.commit().await?;
        Ok(started)
    }

    async fn finish_job(
        &self,
        execution: &JobExecution,
        status: BatchStatus,
        failure: Option<FailureSummary>,
    ) -> Result<JobExecution, FlowRuntimeError> {
        let exit = exit_for_status(status);
        let mut unit = self.repository.begin().await?;
        let execution = if self.execution_control.is_some() {
            unit.get_job_execution(execution.id())
                .await?
                .ok_or(RepositoryError::JobExecutionNotFound { id: execution.id() })?
        } else {
            execution.clone()
        };
        let enriched = unit
            .enrich_job_exit_status(execution.id(), execution.version(), &exit)
            .await?;
        let transition = terminal_transition(status, self.clock.now(), failure)?;
        let finished = unit
            .transition_job_execution(enriched.id(), enriched.version(), transition)
            .await?;
        match unit.commit().await {
            Ok(()) => Ok(finished),
            Err(RepositoryError::CommitOutcomeUnknown) => {
                let mut inspection = self
                    .repository
                    .begin()
                    .await
                    .map_err(|error| FlowRuntimeError::from(error).reconciliation())?;
                let durable = inspection
                    .get_job_execution(finished.id())
                    .await
                    .map_err(|error| FlowRuntimeError::from(error).reconciliation())?;
                inspection
                    .rollback()
                    .await
                    .map_err(|error| FlowRuntimeError::from(error).reconciliation())?;
                if durable.as_ref() == Some(&finished) {
                    Ok(finished)
                } else {
                    Err(RepositoryError::CommitOutcomeUnknown.into())
                }
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn create_step(
        &self,
        job_execution_id: JobExecutionId,
        step_name: &StepName,
        node_id: &NodeId,
        limit: StartLimit,
        restart_policy: crate::RestartPolicy,
    ) -> Result<StepExecution, FlowRuntimeError> {
        let mut unit = self.repository.begin().await?;
        if let Err(error) = self
            .ensure_step_restart_allowed(&mut *unit, job_execution_id, node_id, restart_policy)
            .await
        {
            unit.rollback().await?;
            return Err(error);
        }
        let step = unit
            .create_flow_step_execution(job_execution_id, step_name, node_id, limit)
            .await?;
        unit.commit().await?;
        Ok(step)
    }

    async fn ensure_step_restart_allowed(
        &self,
        unit: &mut dyn crate::RepositoryUnitOfWork,
        job_execution_id: JobExecutionId,
        node_id: &NodeId,
        restart_policy: crate::RestartPolicy,
    ) -> Result<(), FlowRuntimeError> {
        if restart_policy != crate::RestartPolicy::NotRestartable {
            return Ok(());
        }
        let current = unit.get_job_execution(job_execution_id).await?.ok_or(
            RepositoryError::JobExecutionNotFound {
                id: job_execution_id,
            },
        )?;
        let instance_id = current.job_instance_id();
        if let Some(previous) = unit.latest_flow_step(instance_id, node_id).await?
            && previous.execution().job_execution_id() != job_execution_id
        {
            return Err(FlowRuntimeError::NonRestartableStep {
                instance_id,
                node_id: node_id.clone(),
            });
        }
        Ok(())
    }

    async fn latest_step(
        &self,
        instance_id: JobInstanceId,
        node_id: &NodeId,
    ) -> Result<Option<FlowStepState>, FlowRuntimeError> {
        let mut unit = self.repository.begin().await?;
        let state = unit.latest_flow_step(instance_id, node_id).await?;
        unit.rollback().await?;
        Ok(state)
    }

    async fn reusable_decision(
        &self,
        instance_id: JobInstanceId,
        node_id: &NodeId,
        fingerprint: &[u8; 32],
        digest: &[u8; 32],
        kind: FlowTransitionKind,
    ) -> Result<Option<FlowDecision>, FlowRuntimeError> {
        let mut unit = self.repository.begin().await?;
        let decision = unit
            .find_reusable_flow_decision(instance_id, node_id, fingerprint, digest, kind)
            .await?;
        unit.rollback().await?;
        Ok(decision)
    }

    async fn append_decision(
        &self,
        request: &FlowDecisionRequest,
    ) -> Result<FlowDecision, FlowRuntimeError> {
        let mut unit = self.repository.begin().await?;
        let decision = unit.append_flow_decision(request).await?;
        unit.commit().await?;
        Ok(decision)
    }

    async fn invoke_custom_leaf_once_with_execution_control(
        &self,
        execution_id: JobExecutionId,
        handler: &dyn crate::CustomLeafHandler,
        tasklet_context: TaskletContext<'_>,
        previous_state: Option<&crate::ExecutionContext>,
        stop: &StopToken,
    ) -> Result<Result<crate::CustomLeafResult, TaskletFailure>, FlowRuntimeError> {
        let context = crate::CustomLeafContext::new(tasklet_context, previous_state);
        if self.execution_control.is_none() && self.shutdown_signal.is_none() {
            return Ok(invoke_custom_leaf(handler, context).await);
        }
        let invocation = invoke_custom_leaf(handler, context);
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

    async fn invoke_custom_leaf_with_fault(
        &self,
        fingerprint: &[u8; 32],
        compiled: &crate::CustomLeafNode,
        registration: &crate::CustomLeafRegistration,
        tasklet_context: TaskletContext<'_>,
        previous_state: Option<&crate::ExecutionContext>,
        stop: &StopToken,
    ) -> Result<CustomLeafInvocation, FlowRuntimeError> {
        let Some(fault) = registration.fault_runtime() else {
            return self
                .invoke_custom_leaf_once_with_execution_control(
                    tasklet_context.job_execution_id(),
                    registration.handler(),
                    tasklet_context,
                    previous_state,
                    stop,
                )
                .await
                .map(CustomLeafInvocation::Handler);
        };
        let (scope, key, legacy_key) = custom_leaf_retry_keys(
            fingerprint,
            tasklet_context.correlation().job_instance_id(),
            compiled,
            previous_state,
        )?;
        loop {
            let retry_ordinal = fault
                .state()
                .custom_leaf_ordinal(scope, key, legacy_key)
                .await
                .map_err(|_| RepositoryError::Unavailable)?
                .unwrap_or(RetryOrdinal::INITIAL);
            let invoked = self
                .invoke_custom_leaf_once_with_execution_control(
                    tasklet_context.job_execution_id(),
                    registration.handler(),
                    tasklet_context,
                    previous_state,
                    stop,
                )
                .await?;
            match invoked {
                // Only durable lifecycle completion or a committed new
                // checkpoint generation may retire this owner's reservation.
                Ok(result) => return Ok(CustomLeafInvocation::Handler(Ok(result))),
                Err(failure) => {
                    let summary = self.next_failure_summary(FailureCategory::UserComponent)?;
                    let descriptor = FaultDescriptor::new(
                        FaultPhase::Process,
                        summary,
                        retry_ordinal,
                        SkipCounts::ZERO,
                        false,
                        fault.delivery_mode(),
                    );
                    match fault.policy().decide(&descriptor, FaultEvidence::NONE) {
                        FaultDecision::Retry { ordinal, delay } => {
                            match fault
                                .state()
                                .reserve_custom_leaf(
                                    scope,
                                    RetryReservation::new(
                                        key,
                                        FaultPhase::Process,
                                        FailureCategory::UserComponent,
                                        ordinal,
                                    ),
                                )
                                .await
                            {
                                Ok(()) => {}
                                Err(error @ crate::FaultStateError::CapacityExhausted { .. }) => {
                                    return Ok(CustomLeafInvocation::ClassifiedFailure {
                                        failure,
                                        summary,
                                        retry_rejection: Some(error),
                                    });
                                }
                                Err(crate::FaultStateError::ReservationCommitUnknown) => {
                                    return Ok(CustomLeafInvocation::Handler(Ok(
                                        crate::CustomLeafResult::new(
                                            TaskletOutcome::CommitOutcomeUnknown,
                                        ),
                                    )));
                                }
                                Err(_) => return Err(RepositoryError::Unavailable.into()),
                            }
                            match fault.sleeper().sleep(delay, stop).await {
                                BackoffOutcome::Elapsed => {}
                                BackoffOutcome::Stopped => {
                                    return Ok(CustomLeafInvocation::Handler(Ok(
                                        crate::CustomLeafResult::new(TaskletOutcome::Stopped),
                                    )));
                                }
                            }
                        }
                        FaultDecision::Stop => {
                            return Ok(CustomLeafInvocation::Handler(Ok(
                                crate::CustomLeafResult::new(TaskletOutcome::Stopped),
                            )));
                        }
                        FaultDecision::Unknown => {
                            return Ok(CustomLeafInvocation::Handler(Ok(
                                crate::CustomLeafResult::new(TaskletOutcome::CommitOutcomeUnknown),
                            )));
                        }
                        _ => {
                            return Ok(CustomLeafInvocation::ClassifiedFailure {
                                failure,
                                summary,
                                retry_rejection: None,
                            });
                        }
                    }
                }
            }
        }
    }

    async fn commit_custom_leaf_state(
        &self,
        instance_id: JobInstanceId,
        node_id: &NodeId,
        step: &StepExecution,
        state: &crate::ExecutionContext,
    ) -> Result<StepExecution, FlowRuntimeError> {
        let mut unit = self.repository.begin().await?;
        let proposed = unit
            .commit_step_execution_context(step.id(), step.version(), state)
            .await?;
        match unit.commit().await {
            Ok(()) => Ok(proposed),
            Err(RepositoryError::CommitOutcomeUnknown) => {
                let durable = self
                    .latest_step(instance_id, node_id)
                    .await
                    .map_err(FlowRuntimeError::reconciliation)?
                    .filter(|durable| {
                        durable.execution() == &proposed && durable.context() == Some(state)
                    })
                    .ok_or(RepositoryError::CommitOutcomeUnknown)?;
                Ok(durable.execution().clone())
            }
            Err(error) => Err(error.into()),
        }
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn run_custom_leaf(
        &self,
        job: &FlowJob,
        fingerprint: &[u8; 32],
        compiled: &crate::CustomLeafNode,
        registration: &crate::CustomLeafRegistration,
        previous_state: Option<&crate::ExecutionContext>,
        created: StepExecution,
        parameters: &JobParameters,
        stop_token: &StopToken,
        job_scope: Option<&crate::scope_live::LiveScope>,
        correlation: &ExecutionCorrelation,
        retry_boundary_id: Option<crate::FailureId>,
    ) -> Result<StepRun, StepRunError> {
        let context = ListenerContext::new(correlation, parameters, stop_token);
        for (index, (_, listener)) in registration.listeners().iter().enumerate() {
            if let Err(kind) = invoke_before_step(listener.as_ref(), context).await {
                let summary = self.next_failure_summary(FailureCategory::UserComponent)?;
                let failure = ListenerFailure::new(ListenerPhase::BeforeStep, index, kind, summary);
                let outcome = if kind == ListenerFailureKind::Panic {
                    TaskletExecutionOutcome::Failed(TaskletFailure::ListenerPanic)
                } else {
                    TaskletExecutionOutcome::Failed(TaskletFailure::ListenerError)
                };
                let execution = self
                    .finish_step(
                        &created,
                        outcome,
                        &ExitStatus::failed(),
                        Some(summary),
                        false,
                    )
                    .await?;
                self.emit_flow_event(&FlowEvent::new(
                    FlowEventKind::StepResultCommitted,
                    correlation.job_name().clone(),
                    correlation.job_instance_id(),
                    correlation.job_execution_id(),
                    correlation.job_attempt(),
                    compiled.id().clone(),
                    Some(execution.id()),
                    None,
                    self.clock.now(),
                ));
                return Ok(StepRun {
                    execution,
                    outcome,
                    exit_status: ExitStatus::failed(),
                    failure: Some(summary),
                    flow_failure: Some(FlowFailure::Listener(match outcome {
                        TaskletExecutionOutcome::Failed(value) => value,
                        _ => TaskletFailure::ListenerError,
                    })),
                    listener_failures: vec![failure],
                });
            }
        }

        let step_owner = crate::scope_runtime::ScopeStepOwner {
            execution_id: created.id(),
            node_id: compiled.id(),
            step_name: compiled.step_name(),
        };
        let mut step_scope = match self
            .build_live_scope(
                job,
                ScopeKind::Step,
                correlation.job_instance_id(),
                created.job_execution_id(),
                correlation.job_attempt(),
                Some(step_owner),
            )
            .await
        {
            Ok(scope) => scope,
            Err(error) if is_scope_assembly_failure(&error) => {
                self.fail_unstarted_scope_step(&created, correlation, compiled.id())
                    .await?;
                return Err(StepRunError(ScopeError::confirmed(error)));
            }
            Err(error) => return Err(error.into()),
        };
        let started = match self.start_step(&created).await {
            Ok(started) => started,
            Err(error) => {
                if let Some(scope) = step_scope.as_mut() {
                    let _ = scope.close().await;
                }
                return Err(error.into());
            }
        };
        let terminal_rollback = AtomicBool::new(false);
        let tasklet_context = TaskletContext::new_for_flow(
            parameters,
            started.job_execution_id(),
            started.id(),
            stop_token,
            correlation,
            &terminal_rollback,
            job_scope,
            step_scope.as_ref(),
        );
        let (invoked, classified_summary, retry_rejection) = match self
            .invoke_custom_leaf_with_fault(
                fingerprint,
                compiled,
                registration,
                tasklet_context,
                previous_state,
                stop_token,
            )
            .await
        {
            Ok(CustomLeafInvocation::Handler(invoked)) => (invoked, None, None),
            Ok(CustomLeafInvocation::ClassifiedFailure {
                failure,
                summary,
                retry_rejection,
            }) => (Err(failure), Some(summary), retry_rejection),
            Err(error) => {
                if let Some(scope) = step_scope.as_mut() {
                    let _ = scope.close().await;
                }
                return Err(error.into());
            }
        };

        let mut candidate_state = None;
        let mut state_failure = false;
        let (mut outcome, mut exit, tasklet_failure) = match invoked {
            Ok(result) => {
                let (tasklet_outcome, state) = result.into_parts();
                if let Some(state) = state {
                    if custom_leaf_state_matches(compiled, &state) {
                        candidate_state = Some(state);
                    } else {
                        state_failure = true;
                    }
                }
                if state_failure && !matches!(tasklet_outcome, TaskletOutcome::CommitOutcomeUnknown)
                {
                    (
                        TaskletExecutionOutcome::Failed(TaskletFailure::Error),
                        ExitStatus::failed(),
                        Some(TaskletFailure::Error),
                    )
                } else {
                    match tasklet_outcome {
                        TaskletOutcome::Completed if !stop_token.is_stop_requested() => (
                            TaskletExecutionOutcome::Completed,
                            ExitStatus::completed(),
                            None,
                        ),
                        TaskletOutcome::CompletedWith(exit) if !stop_token.is_stop_requested() => {
                            (TaskletExecutionOutcome::Completed, exit, None)
                        }
                        TaskletOutcome::Completed
                        | TaskletOutcome::CompletedWith(_)
                        | TaskletOutcome::Stopped => (
                            TaskletExecutionOutcome::Stopped(StopTiming::DuringExecution),
                            ExitStatus::stopped(),
                            None,
                        ),
                        TaskletOutcome::StoppedAfterBlockingWork => (
                            TaskletExecutionOutcome::Stopped(StopTiming::AfterBlockingWork),
                            ExitStatus::stopped(),
                            None,
                        ),
                        TaskletOutcome::CommitOutcomeUnknown => (
                            TaskletExecutionOutcome::Unknown,
                            ExitStatus::unknown(),
                            None,
                        ),
                    }
                }
            }
            Err(failure) => (
                TaskletExecutionOutcome::Failed(failure),
                ExitStatus::failed(),
                Some(failure),
            ),
        };

        let tasklet_summary = match classified_summary
            .map(Ok)
            .or_else(|| {
                tasklet_failure.map(|_| self.next_failure_summary(FailureCategory::UserComponent))
            })
            .transpose()
        {
            Ok(summary) => summary,
            Err(error) => {
                if let Some(scope) = step_scope.as_mut() {
                    let _ = scope.close().await;
                }
                return Err(error.into());
            }
        };
        let unknown_diagnostic = |outcome| {
            (outcome == TaskletExecutionOutcome::Unknown && state_failure).then(|| {
                FlowFailure::CustomLeafState {
                    node: compiled.id().clone(),
                }
            })
        };
        // Retain the old key before a changed context can become durable.
        // Do not stage retirement at all for an uncertain handler outcome.
        let advanced = candidate_state
            .as_ref()
            .is_some_and(|state| Some(state) != previous_state);
        let mut prepared = None;
        if advanced
            && outcome != TaskletExecutionOutcome::Unknown
            && let Some(fault) = registration.fault_runtime()
        {
            let (scope, key, _) = match custom_leaf_retry_keys(
                fingerprint,
                correlation.job_instance_id(),
                compiled,
                previous_state,
            ) {
                Ok(keys) => keys,
                Err(error) => {
                    if let Some(scope) = step_scope.as_mut() {
                        let _ = scope.close().await;
                    }
                    return Err(error.into());
                }
            };
            let Ok(identity) = fault
                .state()
                .custom_leaf_reservation_identity(scope, key)
                .await
            else {
                if let Some(scope) = step_scope.as_mut() {
                    let _ = scope.close().await;
                }
                return Err(RepositoryError::Unavailable.into());
            };
            if let Some(reservation_identity) = identity {
                let (scope, proof) = match custom_leaf_retirement_proof(
                    fingerprint,
                    correlation.job_instance_id(),
                    compiled,
                    previous_state,
                    candidate_state.as_ref(),
                    &started,
                    true,
                    reservation_identity,
                    None,
                ) {
                    Ok(proof) => proof,
                    Err(error) => {
                        if let Some(scope) = step_scope.as_mut() {
                            let _ = scope.close().await;
                        }
                        return Err(error.into());
                    }
                };
                match fault
                    .state()
                    .prepare_custom_leaf_retirement(scope, proof)
                    .await
                {
                    Ok(true) => prepared = Some((scope, proof)),
                    Ok(false) => {}
                    Err(_) => {
                        if let Some(scope) = step_scope.as_mut() {
                            let _ = scope.close().await;
                        }
                        return Err(RepositoryError::Unavailable.into());
                    }
                }
            }
        }
        let mut durable = started;
        if let Some(state) = candidate_state.as_ref() {
            durable = match self
                .commit_custom_leaf_state(
                    correlation.job_instance_id(),
                    compiled.id(),
                    &durable,
                    state,
                )
                .await
            {
                Ok(durable) => durable,
                Err(error) => {
                    if let Some(scope) = step_scope.as_mut() {
                        let _ = scope.close().await;
                    }
                    return Err(error
                        .step_persistence(durable.id(), outcome, unknown_diagnostic(outcome))
                        .into());
                }
            };
        }

        let mut failures = Vec::new();
        let mut missing_listener_diagnostic = false;
        for (index, (_, listener)) in registration.listeners().iter().enumerate().rev() {
            if let Err(kind) = invoke_after_step(listener.as_ref(), context, outcome).await {
                let summary = match self.next_failure_summary(FailureCategory::UserComponent) {
                    Ok(summary) => summary,
                    // Preserve UNKNOWN or an existing step/listener failure
                    // when a secondary diagnostic cannot be allocated.
                    Err(_)
                        if outcome == TaskletExecutionOutcome::Unknown
                            || tasklet_summary.is_some()
                            || !failures.is_empty() =>
                    {
                        missing_listener_diagnostic = true;
                        continue;
                    }
                    Err(error) => {
                        if let Some(scope) = step_scope.as_mut() {
                            let _ = scope.close().await;
                        }
                        return Err(error.into());
                    }
                };
                failures.push(ListenerFailure::new(
                    ListenerPhase::AfterStep,
                    index,
                    kind,
                    summary,
                ));
            }
        }
        if outcome != TaskletExecutionOutcome::Unknown
            && let Some(first) = failures.first()
        {
            outcome = if first.kind() == ListenerFailureKind::Panic {
                TaskletExecutionOutcome::Failed(TaskletFailure::ListenerPanic)
            } else {
                TaskletExecutionOutcome::Failed(TaskletFailure::ListenerError)
            };
            exit = ExitStatus::failed();
        }
        let cleanup = match step_scope.as_mut() {
            Some(scope) => scope.close().await,
            None => crate::scope_live::ScopeCleanupReport::default(),
        };
        let cleanup_is_primary =
            !cleanup.is_clean() && outcome == TaskletExecutionOutcome::Completed;
        let cleanup_summary = cleanup_is_primary
            .then(|| self.next_failure_summary(FailureCategory::UserComponent))
            .transpose()?;
        if cleanup_is_primary {
            outcome = TaskletExecutionOutcome::Failed(TaskletFailure::Error);
            exit = ExitStatus::failed();
        }
        let failure = failures
            .first()
            .map(|failure| failure.summary())
            .or(tasklet_summary)
            .or(cleanup_summary);
        // Seal the intent with the actual post-listener terminal outcome,
        // before its lifecycle transaction. A failed seal cannot authorize
        // either the terminal transition or a reservation deletion.
        let mut sealed = None;
        if outcome != TaskletExecutionOutcome::Unknown
            && (advanced || outcome == TaskletExecutionOutcome::Completed)
            && let Some(fault) = registration.fault_runtime()
        {
            let reservation_identity = if let Some((_, prior)) = prepared {
                Some(prior.reservation_identity)
            } else {
                let (scope, key, _) = custom_leaf_retry_keys(
                    fingerprint,
                    correlation.job_instance_id(),
                    compiled,
                    previous_state,
                )?;
                fault
                    .state()
                    .custom_leaf_reservation_identity(scope, key)
                    .await
                    .map_err(|_| RepositoryError::Unavailable)?
            };
            if let Some(reservation_identity) = reservation_identity {
                let (scope, proof) = custom_leaf_retirement_proof(
                    fingerprint,
                    correlation.job_instance_id(),
                    compiled,
                    previous_state,
                    candidate_state.as_ref().or(previous_state),
                    &durable,
                    false,
                    reservation_identity,
                    Some(status_for_tasklet(outcome)),
                )?;
                if let Some((owner, prior)) = prepared
                    && (owner != scope
                        || crate::CustomLeafRetirement {
                            terminal_status: None,
                            ..proof
                        } != prior)
                {
                    return Err(RepositoryError::FlowStateCorrupt.into());
                }
                let retained = fault
                    .state()
                    .prepare_custom_leaf_retirement(scope, proof)
                    .await
                    .map_err(|_| RepositoryError::Unavailable)?;
                if prepared.is_some() && !retained {
                    return Err(RepositoryError::FlowStateCorrupt.into());
                }
                if retained {
                    sealed = Some((scope, proof));
                }
            }
        }
        let execution = self
            .finish_step(
                &durable,
                outcome,
                &exit,
                failure,
                terminal_rollback.load(Ordering::Acquire),
            )
            .await
            .map_err(|error| {
                error.step_persistence(durable.id(), outcome, unknown_diagnostic(outcome))
            })?;
        self.emit_flow_event(&FlowEvent::new(
            FlowEventKind::StepResultCommitted,
            correlation.job_name().clone(),
            correlation.job_instance_id(),
            correlation.job_execution_id(),
            correlation.job_attempt(),
            compiled.id().clone(),
            Some(execution.id()),
            None,
            self.clock.now(),
        ));
        if missing_listener_diagnostic {
            self.emit_flow_event(&FlowEvent::new(
                FlowEventKind::StepAfterListenerFailed,
                correlation.job_name().clone(),
                correlation.job_instance_id(),
                correlation.job_execution_id(),
                correlation.job_attempt(),
                compiled.id().clone(),
                Some(execution.id()),
                None,
                self.clock.now(),
            ));
        }
        if let Some((scope, proof)) = sealed
            && let Some(fault) = registration.fault_runtime()
        {
            // Re-read the durable context as well as the terminal version.
            // An inherited checkpoint need not be rewritten by the handler.
            let result = match self
                .latest_step(correlation.job_instance_id(), compiled.id())
                .await
            {
                Ok(Some(state)) => match custom_leaf_retry_keys(
                    fingerprint,
                    correlation.job_instance_id(),
                    compiled,
                    state.context(),
                ) {
                    Ok((_, checkpoint_key, _))
                        if checkpoint_key == proof.checkpoint_key
                            && retirement_execution_matches(state.execution(), proof)
                            && state.execution() == &execution =>
                    {
                        fault.state().retire_custom_leaf(scope, proof).await
                    }
                    _ => Err(crate::FaultStateError::StaleReservation),
                },
                Ok(None) => Err(crate::FaultStateError::StaleReservation),
                Err(_) => Err(crate::FaultStateError::Unavailable),
            };
            if let Err(error) = result {
                // The step is already committed. Fail the parent without a
                // flow transition; admission can recover the exact intent
                // before reusing this step or running a new handler.
                let summary = retry_boundary_summary(error, retry_boundary_id)?;
                return Ok(StepRun {
                    execution,
                    outcome,
                    exit_status: exit,
                    failure: Some(summary),
                    flow_failure: Some(FlowFailure::CustomLeafRetryRetirement {
                        node: compiled.id().clone(),
                        error,
                    }),
                    listener_failures: failures,
                });
            }
        }

        let flow_failure = if let Some(error) = retry_rejection {
            Some(FlowFailure::CustomLeafRetryAdmission {
                node: compiled.id().clone(),
                error,
            })
        } else if state_failure && outcome == TaskletExecutionOutcome::Unknown {
            Some(FlowFailure::CustomLeafState {
                node: compiled.id().clone(),
            })
        } else if let Some(first) = failures.first() {
            Some(FlowFailure::Listener(
                if first.kind() == ListenerFailureKind::Panic {
                    TaskletFailure::ListenerPanic
                } else {
                    TaskletFailure::ListenerError
                },
            ))
        } else if state_failure {
            Some(FlowFailure::CustomLeafState {
                node: compiled.id().clone(),
            })
        } else if cleanup_is_primary {
            Some(FlowFailure::ScopedCleanup {
                scope: ScopeKind::Step,
                failures: cleanup.failures().len(),
            })
        } else {
            match outcome {
                TaskletExecutionOutcome::Failed(value) => Some(FlowFailure::Tasklet(value)),
                _ => None,
            }
        };
        let failure = match retry_rejection {
            Some(error) => Some(retry_boundary_summary(error, retry_boundary_id)?),
            None => failure,
        };
        Ok(StepRun {
            execution,
            outcome,
            exit_status: exit,
            failure,
            flow_failure,
            listener_failures: failures,
        })
    }

    #[allow(clippy::too_many_lines)]
    async fn run_step(
        &self,
        job: &FlowJob,
        node_id: &NodeId,
        execution_node_id: &NodeId,
        step: &TaskletStep,
        created: StepExecution,
        parameters: &JobParameters,
        stop_token: &StopToken,
        job_scope: Option<&crate::scope_live::LiveScope>,
        correlation: &ExecutionCorrelation,
    ) -> Result<StepRun, StepRunError> {
        let context = ListenerContext::new(correlation, parameters, stop_token);
        for (index, listener) in step.listeners().iter().enumerate() {
            if let Err(kind) = invoke_before_step(listener.as_ref(), context).await {
                let summary = self.next_failure_summary(FailureCategory::UserComponent)?;
                let failure = ListenerFailure::new(ListenerPhase::BeforeStep, index, kind, summary);
                let outcome = if kind == ListenerFailureKind::Panic {
                    TaskletExecutionOutcome::Failed(TaskletFailure::ListenerPanic)
                } else {
                    TaskletExecutionOutcome::Failed(TaskletFailure::ListenerError)
                };
                let execution = self
                    .finish_step(
                        &created,
                        outcome,
                        &ExitStatus::failed(),
                        Some(summary),
                        false,
                    )
                    .await?;
                self.emit_flow_event(&FlowEvent::new(
                    FlowEventKind::StepResultCommitted,
                    correlation.job_name().clone(),
                    correlation.job_instance_id(),
                    correlation.job_execution_id(),
                    correlation.job_attempt(),
                    node_id.clone(),
                    Some(execution.id()),
                    None,
                    self.clock.now(),
                ));
                return Ok(StepRun {
                    execution,
                    outcome,
                    exit_status: ExitStatus::failed(),
                    failure: Some(summary),
                    flow_failure: Some(FlowFailure::Listener(match outcome {
                        TaskletExecutionOutcome::Failed(value) => value,
                        _ => TaskletFailure::ListenerError,
                    })),
                    listener_failures: vec![failure],
                });
            }
        }

        let step_owner = crate::scope_runtime::ScopeStepOwner {
            execution_id: created.id(),
            node_id,
            step_name: step.name(),
        };
        let mut step_scope = match self
            .build_live_scope(
                job,
                ScopeKind::Step,
                correlation.job_instance_id(),
                created.job_execution_id(),
                correlation.job_attempt(),
                Some(step_owner),
            )
            .await
        {
            Ok(scope) => scope,
            Err(error) if is_scope_assembly_failure(&error) => {
                self.fail_unstarted_scope_step(&created, correlation, node_id)
                    .await?;
                return Err(StepRunError(ScopeError::confirmed(error)));
            }
            Err(error) => return Err(error.into()),
        };
        let started = match self.start_step(&created).await {
            Ok(started) => started,
            Err(error) => {
                if let Some(scope) = step_scope.as_mut() {
                    let _ = scope.close().await;
                }
                return Err(error.into());
            }
        };
        let terminal_rollback = AtomicBool::new(false);
        let tasklet_context = TaskletContext::new_for_flow(
            parameters,
            started.job_execution_id(),
            started.id(),
            stop_token,
            correlation,
            &terminal_rollback,
            job_scope,
            step_scope.as_ref(),
        );
        let repeat_definition =
            repeat_step(&job.plan, node_id).and_then(crate::StepNode::repeat_definition);
        let repeat_invocation = match repeat_definition {
            Some(definition) => {
                let registration = job.repeat_registration(node_id).ok_or_else(|| {
                    FlowRuntimeError::Job(FlowJobError::MissingRepeatBinding {
                        node: node_id.clone(),
                    })
                })?;
                self.invoke_repeat_chain(
                    job,
                    node_id,
                    execution_node_id,
                    definition,
                    registration,
                    step.tasklet(),
                    tasklet_context,
                    stop_token,
                    crate::RepeatLineage::root(),
                )
                .await
            }
            None => self
                .invoke_with_execution_control(
                    correlation.job_execution_id(),
                    step.tasklet(),
                    tasklet_context,
                    stop_token,
                )
                .await
                .map(RepeatInvocation::body),
        };
        let repeat_invocation = match repeat_invocation {
            Ok(invoked) => invoked,
            Err(error) => {
                if let Some(scope) = step_scope.as_mut() {
                    let _ = scope.close().await;
                }
                return Err(error.into());
            }
        };
        let repeat_failure = repeat_invocation.failure;
        let invoked = repeat_invocation.result;
        let (mut outcome, mut exit, tasklet_failure) = match invoked {
            Ok(TaskletOutcome::Completed) if !stop_token.is_stop_requested() => (
                TaskletExecutionOutcome::Completed,
                ExitStatus::completed(),
                None,
            ),
            Ok(TaskletOutcome::CompletedWith(exit)) if !stop_token.is_stop_requested() => {
                (TaskletExecutionOutcome::Completed, exit, None)
            }
            Ok(
                TaskletOutcome::Completed
                | TaskletOutcome::CompletedWith(_)
                | TaskletOutcome::Stopped,
            ) => (
                TaskletExecutionOutcome::Stopped(StopTiming::DuringExecution),
                ExitStatus::stopped(),
                None,
            ),
            Ok(TaskletOutcome::StoppedAfterBlockingWork) => (
                TaskletExecutionOutcome::Stopped(StopTiming::AfterBlockingWork),
                ExitStatus::stopped(),
                None,
            ),
            Ok(TaskletOutcome::CommitOutcomeUnknown) => (
                TaskletExecutionOutcome::Unknown,
                ExitStatus::unknown(),
                None,
            ),
            Err(failure) => (
                TaskletExecutionOutcome::Failed(failure),
                ExitStatus::failed(),
                Some(failure),
            ),
        };
        let tasklet_summary = match tasklet_failure
            .map(|_| self.next_failure_summary(FailureCategory::UserComponent))
            .transpose()
        {
            Ok(summary) => summary,
            Err(error) => {
                if let Some(scope) = step_scope.as_mut() {
                    let _ = scope.close().await;
                }
                return Err(error.into());
            }
        };
        let mut failures = Vec::new();
        let mut missing_listener_diagnostic = false;
        for (index, listener) in step.listeners().iter().enumerate().rev() {
            if let Err(kind) = invoke_after_step(listener.as_ref(), context, outcome).await {
                let summary = match self.next_failure_summary(FailureCategory::UserComponent) {
                    Ok(summary) => summary,
                    // Preserve UNKNOWN or an existing step/listener failure
                    // when a secondary diagnostic cannot be allocated.
                    Err(_)
                        if outcome == TaskletExecutionOutcome::Unknown
                            || tasklet_summary.is_some()
                            || !failures.is_empty() =>
                    {
                        missing_listener_diagnostic = true;
                        continue;
                    }
                    Err(error) => {
                        if let Some(scope) = step_scope.as_mut() {
                            let _ = scope.close().await;
                        }
                        return Err(error.into());
                    }
                };
                failures.push(ListenerFailure::new(
                    ListenerPhase::AfterStep,
                    index,
                    kind,
                    summary,
                ));
            }
        }
        if outcome != TaskletExecutionOutcome::Unknown
            && let Some(first) = failures.first()
        {
            outcome = if first.kind() == ListenerFailureKind::Panic {
                TaskletExecutionOutcome::Failed(TaskletFailure::ListenerPanic)
            } else {
                TaskletExecutionOutcome::Failed(TaskletFailure::ListenerError)
            };
            exit = ExitStatus::failed();
        }
        let cleanup = match step_scope.as_mut() {
            Some(scope) => scope.close().await,
            None => crate::scope_live::ScopeCleanupReport::default(),
        };
        let cleanup_is_primary =
            !cleanup.is_clean() && outcome == TaskletExecutionOutcome::Completed;
        let cleanup_summary = cleanup_is_primary
            .then(|| self.next_failure_summary(FailureCategory::UserComponent))
            .transpose()?;
        if cleanup_is_primary {
            outcome = TaskletExecutionOutcome::Failed(TaskletFailure::Error);
            exit = ExitStatus::failed();
        }
        let failure = failures
            .first()
            .map(|failure| failure.summary())
            .or(tasklet_summary)
            .or(cleanup_summary);
        let unknown_diagnostic = || {
            (outcome == TaskletExecutionOutcome::Unknown)
                .then(|| {
                    repeat_failure.clone().map(|failure| FlowFailure::Repeat {
                        node: node_id.clone(),
                        failure,
                    })
                })
                .flatten()
        };
        let durable = self
            .reload_step(started.id())
            .await
            .map_err(|error| error.step_persistence(started.id(), outcome, unknown_diagnostic()))?;
        let execution = self
            .finish_step(
                &durable,
                outcome,
                &exit,
                failure,
                terminal_rollback.load(Ordering::Acquire),
            )
            .await
            .map_err(|error| error.step_persistence(durable.id(), outcome, unknown_diagnostic()))?;
        self.emit_flow_event(&FlowEvent::new(
            FlowEventKind::StepResultCommitted,
            correlation.job_name().clone(),
            correlation.job_instance_id(),
            correlation.job_execution_id(),
            correlation.job_attempt(),
            node_id.clone(),
            Some(execution.id()),
            None,
            self.clock.now(),
        ));
        if missing_listener_diagnostic {
            self.emit_flow_event(&FlowEvent::new(
                FlowEventKind::StepAfterListenerFailed,
                correlation.job_name().clone(),
                correlation.job_instance_id(),
                correlation.job_execution_id(),
                correlation.job_attempt(),
                node_id.clone(),
                Some(execution.id()),
                None,
                self.clock.now(),
            ));
        }
        Ok(StepRun {
            execution,
            outcome,
            exit_status: exit,
            failure,
            flow_failure: if outcome == TaskletExecutionOutcome::Unknown {
                repeat_failure.map(|failure| FlowFailure::Repeat {
                    node: node_id.clone(),
                    failure,
                })
            } else if cleanup_is_primary {
                Some(FlowFailure::ScopedCleanup {
                    scope: ScopeKind::Step,
                    failures: cleanup.failures().len(),
                })
            } else if !failures.is_empty() {
                match outcome {
                    TaskletExecutionOutcome::Failed(value) => Some(FlowFailure::Listener(value)),
                    _ => None,
                }
            } else if let Some(failure) = repeat_failure {
                Some(FlowFailure::Repeat {
                    node: node_id.clone(),
                    failure,
                })
            } else {
                match outcome {
                    TaskletExecutionOutcome::Failed(value) => Some(FlowFailure::Tasklet(value)),
                    _ => None,
                }
            },
            listener_failures: failures,
        })
    }

    fn invoke_repeat_chain<'b>(
        &'b self,
        job: &'b FlowJob,
        node_id: &'b NodeId,
        execution_node_id: &'b NodeId,
        definition: &'b crate::RepeatDefinition,
        registration: &'b crate::RepeatRuntimeRegistration,
        tasklet: &'b dyn crate::Tasklet,
        tasklet_context: TaskletContext<'b>,
        stop_token: &'b StopToken,
        lineage: crate::RepeatLineage,
    ) -> BoxFuture<'b, Result<RepeatInvocation, FlowRuntimeError>> {
        Box::pin(async move {
            loop {
                if stop_token.is_stop_requested() {
                    return Ok(RepeatInvocation::body(Ok(TaskletOutcome::Stopped)));
                }

                let prior = self
                    .latest_repeat_execution(
                        tasklet_context.correlation().job_instance_id(),
                        execution_node_id,
                        definition.id(),
                        &lineage,
                    )
                    .await?;
                if prior.as_ref().is_some_and(|record| {
                    record.plan_fingerprint() != job.plan.fingerprint()
                        || record.definition_node_id() != node_id
                        || record.lineage() != &lineage
                }) {
                    return Err(RepositoryError::RepeatStateCorrupt.into());
                }
                if prior
                    .as_ref()
                    .is_some_and(|record| record.decision() == crate::RepeatDecision::Complete)
                {
                    return Ok(RepeatInvocation::body(Ok(TaskletOutcome::Completed)));
                }
                let ordinal = match prior.as_ref() {
                    Some(record) => record
                        .ordinal()
                        .checked_next()
                        .ok_or(RepositoryError::RepeatStateCorrupt)?,
                    None => crate::RepeatOrdinal::INITIAL,
                };
                let context = crate::RepeatContext::new(
                    tasklet_context,
                    definition.id(),
                    ordinal,
                    prior.as_ref().map(crate::RepeatExecution::state),
                );

                let mut entered = 0usize;
                let mut callback_failure = None;
                for registered in registration.interceptors() {
                    match crate::repeat_runtime::invoke_repeat_before(
                        registered.interceptor(),
                        context,
                    )
                    .await
                    {
                        Ok(()) => entered += 1,
                        Err(kind) => {
                            callback_failure = Some(crate::RepeatCallbackFailure::interceptor(
                                definition.id(),
                                registered.id(),
                                crate::RepeatCallbackPhase::Before,
                                kind,
                            ));
                            break;
                        }
                    }
                }

                let mut invocation = if let Some(primary) = callback_failure {
                    let failure_kind = primary.kind();
                    RepeatInvocation {
                        result: Err(repeat_callback_tasklet_failure(failure_kind)),
                        failure: Some(crate::RepeatFailure::callback(primary)),
                    }
                } else if stop_token.is_stop_requested() {
                    RepeatInvocation::body(Ok(TaskletOutcome::Stopped))
                } else if let (Some(nested_definition), Some(nested_registration)) =
                    (definition.nested(), registration.nested())
                {
                    let child_lineage = lineage
                        .child(definition.id(), ordinal)
                        .ok_or(RepositoryError::RepeatStateCorrupt)?;
                    self.invoke_repeat_chain(
                        job,
                        node_id,
                        execution_node_id,
                        nested_definition,
                        nested_registration,
                        tasklet,
                        tasklet_context,
                        stop_token,
                        child_lineage,
                    )
                    .await?
                } else {
                    RepeatInvocation::body(
                        self.invoke_with_execution_control(
                            tasklet_context.correlation().job_execution_id(),
                            tasklet,
                            tasklet_context,
                            stop_token,
                        )
                        .await?,
                    )
                };

                let mut accepted = None;
                if invocation.failure.is_none()
                    && matches!(
                        &invocation.result,
                        Ok(TaskletOutcome::Completed | TaskletOutcome::CompletedWith(_))
                    )
                    && !stop_token.is_stop_requested()
                {
                    match crate::repeat_runtime::invoke_repeat_policy(
                        registration.policy().policy(),
                        context,
                    )
                    .await
                    {
                        Ok(outcome) => accepted = Some(outcome),
                        Err(kind) => {
                            let failure =
                                crate::RepeatCallbackFailure::policy(definition.id(), kind);
                            invocation.result = Err(repeat_callback_tasklet_failure(kind));
                            invocation.failure = Some(crate::RepeatFailure::callback(failure));
                        }
                    }
                }

                let unwind_outcome = repeat_invocation_outcome(&invocation.result, stop_token);
                for registered in registration.interceptors()[..entered].iter().rev() {
                    if let Err(kind) = crate::repeat_runtime::invoke_repeat_after(
                        registered.interceptor(),
                        context,
                        unwind_outcome,
                    )
                    .await
                    {
                        let failure = crate::RepeatCallbackFailure::interceptor(
                            definition.id(),
                            registered.id(),
                            crate::RepeatCallbackPhase::After,
                            kind,
                        );
                        if let Some(aggregate) = invocation.failure.as_mut() {
                            aggregate.push_secondary(failure);
                        } else if let Err(body) = &invocation.result {
                            let mut aggregate = crate::RepeatFailure::body(*body);
                            aggregate.push_secondary(failure);
                            invocation.failure = Some(aggregate);
                        } else {
                            if !matches!(
                                &invocation.result,
                                Ok(TaskletOutcome::CommitOutcomeUnknown)
                            ) {
                                invocation.result = Err(repeat_callback_tasklet_failure(kind));
                            }
                            invocation.failure = Some(crate::RepeatFailure::callback(failure));
                        }
                    }
                }

                if let Some(failure) = invocation.failure.as_ref() {
                    if invocation.result.is_ok()
                        && !matches!(&invocation.result, Ok(TaskletOutcome::CommitOutcomeUnknown))
                    {
                        invocation.result = Err(repeat_primary_tasklet_failure(failure));
                    }
                    return Ok(invocation);
                }
                if !matches!(
                    &invocation.result,
                    Ok(TaskletOutcome::Completed | TaskletOutcome::CompletedWith(_))
                ) || stop_token.is_stop_requested()
                {
                    return Ok(invocation);
                }

                let Some(accepted) = accepted else {
                    return Err(RepositoryError::RepeatStateCorrupt.into());
                };
                let body_result = invocation.result;
                let (state, decision) = accepted.into_parts();
                let request = crate::RepeatCommitRequest::new(
                    tasklet_context.correlation().job_instance_id(),
                    execution_node_id.clone(),
                    tasklet_context.step_execution_id(),
                    definition.id().clone(),
                    ordinal,
                    state,
                    decision,
                    *job.plan.fingerprint(),
                )
                .with_definition_node_id(node_id.clone())
                .with_lineage(lineage.clone());
                match self.commit_repeat_iteration(&request).await? {
                    Some(_) if decision == crate::RepeatDecision::Complete => {
                        return Ok(RepeatInvocation::body(body_result));
                    }
                    Some(_) => {}
                    None => {
                        return Ok(RepeatInvocation::body(Ok(
                            TaskletOutcome::CommitOutcomeUnknown,
                        )));
                    }
                }
            }
        })
    }

    async fn latest_repeat_execution(
        &self,
        instance_id: JobInstanceId,
        node_id: &NodeId,
        repeat_id: &crate::RepeatId,
        lineage: &crate::RepeatLineage,
    ) -> Result<Option<crate::RepeatExecution>, FlowRuntimeError> {
        let mut unit = self.repository.begin().await?;
        let repeat = unit
            .latest_repeat_execution_in_lineage(instance_id, node_id, repeat_id, lineage)
            .await?;
        unit.rollback().await?;
        Ok(repeat)
    }

    async fn repeat_execution(
        &self,
        step_execution_id: StepExecutionId,
        repeat_id: &crate::RepeatId,
    ) -> Result<Option<crate::RepeatExecution>, RepositoryError> {
        let mut unit = self.repository.begin().await?;
        let repeat = unit.repeat_execution(step_execution_id, repeat_id).await?;
        unit.rollback().await?;
        Ok(repeat)
    }

    async fn commit_repeat_iteration(
        &self,
        request: &crate::RepeatCommitRequest,
    ) -> Result<Option<crate::RepeatExecution>, FlowRuntimeError> {
        let mut unit = self.repository.begin().await?;
        let proposed = unit.commit_repeat_iteration(request).await?;
        match unit.commit().await {
            Ok(()) => Ok(Some(proposed)),
            Err(RepositoryError::CommitOutcomeUnknown) => {
                let durable = self
                    .repeat_execution(request.step_execution_id(), request.repeat_id())
                    .await?;
                if durable.as_ref() == Some(&proposed) {
                    Ok(durable)
                } else {
                    Ok(None)
                }
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn fail_unstarted_scope_step(
        &self,
        step: &StepExecution,
        correlation: &ExecutionCorrelation,
        node_id: &NodeId,
    ) -> Result<(), FlowRuntimeError> {
        let summary = self.next_failure_summary(FailureCategory::UserComponent)?;
        let execution = self
            .finish_step(
                step,
                TaskletExecutionOutcome::Failed(TaskletFailure::Error),
                &ExitStatus::failed(),
                Some(summary),
                false,
            )
            .await?;
        self.emit_flow_event(&FlowEvent::new(
            FlowEventKind::StepResultCommitted,
            correlation.job_name().clone(),
            correlation.job_instance_id(),
            correlation.job_execution_id(),
            correlation.job_attempt(),
            node_id.clone(),
            Some(execution.id()),
            None,
            self.clock.now(),
        ));
        Ok(())
    }

    async fn start_step(&self, step: &StepExecution) -> Result<StepExecution, FlowRuntimeError> {
        let mut unit = self.repository.begin().await?;
        let started = unit
            .transition_step_execution(
                step.id(),
                step.version(),
                LifecycleTransition::new(BatchStatus::Started, self.clock.now()),
            )
            .await?;
        unit.commit().await?;
        Ok(started)
    }

    async fn reload_step(&self, id: StepExecutionId) -> Result<StepExecution, FlowRuntimeError> {
        let mut unit = self.repository.begin().await?;
        let step = unit
            .get_step_execution(id)
            .await?
            .ok_or(RepositoryError::StepExecutionNotFound { id })?;
        unit.rollback().await?;
        Ok(step)
    }

    async fn finish_step(
        &self,
        step: &StepExecution,
        outcome: TaskletExecutionOutcome,
        exit: &ExitStatus,
        failure: Option<FailureSummary>,
        terminal_rollback: bool,
    ) -> Result<StepExecution, FlowRuntimeError> {
        let status = status_for_tasklet(outcome);
        let mut unit = self.repository.begin().await?;
        let enriched = unit
            .enrich_step_exit_status(step.id(), step.version(), exit)
            .await?;
        let mut transition = terminal_transition(status, self.clock.now(), failure)?;
        if terminal_rollback {
            transition = transition.with_terminal_rollback();
        }
        let finished = unit
            .transition_step_execution(enriched.id(), enriched.version(), transition)
            .await?;
        match unit.commit().await {
            Ok(()) => Ok(finished),
            Err(RepositoryError::CommitOutcomeUnknown) => {
                let durable = self
                    .reload_step(finished.id())
                    .await
                    .map_err(FlowRuntimeError::reconciliation)?;
                if durable == finished {
                    Ok(durable)
                } else {
                    Err(RepositoryError::CommitOutcomeUnknown.into())
                }
            }
            Err(error) => Err(error.into()),
        }
    }

    fn job_failure_summary(
        &self,
        category: FailureCategory,
        reserved: Option<crate::FailureId>,
    ) -> Result<FailureSummary, FlowRuntimeError> {
        match reserved {
            Some(id) => Ok(FailureSummary::new(category, id)),
            None => self.next_failure_summary(category),
        }
    }

    fn next_failure_summary(
        &self,
        category: FailureCategory,
    ) -> Result<FailureSummary, FlowRuntimeError> {
        Ok(FailureSummary::new(
            category,
            self.ids
                .next_failure_id()
                .map_err(RepositoryError::Identifier)?,
        ))
    }

    fn emit_flow_event(&self, event: &FlowEvent) {
        let Some(sink) = self.event_sink else {
            return;
        };
        let _ = catch_unwind(AssertUnwindSafe(|| sink.emit(event)));
    }
}

fn custom_leaf_state_matches(
    compiled: &crate::CustomLeafNode,
    state: &crate::ExecutionContext,
) -> bool {
    if state.schema_id() != compiled.state_schema_id()
        || state.schema_version() != compiled.state_schema_version()
    {
        return false;
    }
    state
        .to_json()
        .ok()
        .and_then(|bytes| {
            crate::ExecutionContext::from_json(&bytes, crate::StateLimits::default()).ok()
        })
        .is_some()
}

fn custom_leaf_retry_keys(
    fingerprint: &[u8; 32],
    instance_id: JobInstanceId,
    compiled: &crate::CustomLeafNode,
    previous_state: Option<&crate::ExecutionContext>,
) -> Result<(crate::RetryKey, crate::RetryKey, crate::RetryKey), FlowRuntimeError> {
    let state_digest = custom_leaf_retry_state_digest(previous_state)?;
    let scope_digest = custom_leaf_retry_scope_digest(fingerprint, instance_id, compiled.id());
    let key = crate::RetryKey::derive(
        &scope_digest,
        compiled.step_name(),
        FaultPhase::Process,
        &state_digest,
        0,
    );
    let legacy_key = crate::RetryKey::derive(
        fingerprint,
        compiled.step_name(),
        FaultPhase::Process,
        &state_digest,
        0,
    );
    Ok((crate::RetryKey::from_bytes(scope_digest), key, legacy_key))
}

// Scope identity is independent of checkpoint schema, step display name,
// and execution attempt. Use the same derivation for upgrade admission.
fn custom_leaf_retry_scope_digest(
    fingerprint: &[u8; 32],
    instance_id: JobInstanceId,
    node_id: &NodeId,
) -> [u8; 32] {
    let mut scope = Sha256::new();
    scope.update(b"oxide-batch.custom-leaf-retry-scope.v1\0");
    hash_field(&mut scope, fingerprint);
    scope.update(instance_id.get().to_be_bytes());
    hash_field(&mut scope, node_id.as_str().as_bytes());
    scope.finalize().into()
}

fn custom_leaf_retry_state_digest(
    state: Option<&crate::ExecutionContext>,
) -> Result<[u8; 32], RepositoryError> {
    match state {
        Some(state) => {
            let bytes = state
                .to_json()
                .map_err(|_| RepositoryError::FlowStateCorrupt)?;
            Ok(Sha256::digest(bytes).into())
        }
        None => Ok([0_u8; 32]),
    }
}

struct UpgradeRetryKeys {
    node: NodeId,
    scope: crate::RetryKey,
    key: crate::RetryKey,
    legacy_key: crate::RetryKey,
}

async fn collect_upgrade_retry_keys(
    unit: &mut dyn crate::RepositoryUnitOfWork,
    instance_id: JobInstanceId,
    has_prior_attempt: bool,
    upgrade: &crate::DefinitionUpgradeExecution,
) -> Result<Vec<UpgradeRetryKeys>, FlowRuntimeError> {
    let edge = upgrade.upgrade();
    let source = edge.from();
    // Only format 4 can declare custom leaves; its canonical node array
    // contains all logical graph nodes, including nested-flow members.
    if source.manifest_format() != oxide_batch_core::MANIFEST_FORMAT_ADVANCED_FLOW {
        return Ok(Vec::new());
    }
    let manifest: Value = serde_json::from_slice(source.canonical_manifest())
        .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
    let nodes = manifest
        .get("nodes")
        .and_then(Value::as_array)
        .ok_or(RepositoryError::DefinitionUpgradeFailed)?;
    let mut keys = Vec::new();
    for declaration in nodes {
        if declaration.get("kind").and_then(Value::as_str) != Some("custom_leaf") {
            continue;
        }
        let policy = declaration
            .get("policy")
            .ok_or(RepositoryError::DefinitionUpgradeFailed)?;
        if policy.is_null() {
            continue;
        }
        let source_node = NodeId::new(
            declaration
                .get("id")
                .and_then(Value::as_str)
                .ok_or(RepositoryError::DefinitionUpgradeFailed)?,
        )
        .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
        let step_name = StepName::new(
            declaration
                .get("step_name")
                .and_then(Value::as_str)
                .ok_or(RepositoryError::DefinitionUpgradeFailed)?,
        )
        .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
        let historical = if has_prior_attempt {
            unit.latest_flow_step(instance_id, &source_node).await?
        } else {
            None
        };
        let state_digest =
            custom_leaf_retry_state_digest(historical.as_ref().and_then(FlowStepState::context))?;
        let scope_digest =
            custom_leaf_retry_scope_digest(source.manifest_digest(), instance_id, &source_node);
        let key = crate::RetryKey::derive(
            &scope_digest,
            &step_name,
            FaultPhase::Process,
            &state_digest,
            0,
        );
        let legacy_key = crate::RetryKey::derive(
            source.manifest_digest(),
            &step_name,
            FaultPhase::Process,
            &state_digest,
            0,
        );
        keys.push(UpgradeRetryKeys {
            node: source_node,
            scope: crate::RetryKey::from_bytes(scope_digest),
            key,
            legacy_key,
        });
    }
    Ok(keys)
}

async fn ensure_upgrade_retry_scopes_clear(
    job: &FlowJob,
    upgrade: &crate::DefinitionUpgradeExecution,
    keys: &[UpgradeRetryKeys],
) -> Result<(), FlowRuntimeError> {
    let edge = upgrade.upgrade();
    for source in keys {
        let blocked = |error| FlowRuntimeError::DefinitionUpgradeRetirementBlocked {
            node: source.node.clone(),
            error,
        };
        // The application must bind the same authoritative fault store
        // across the edge. No store/removed policy cannot prove absence.
        let store = edge
            .node_mapping()
            .get(&source.node)
            .and_then(|target| job.custom_leaves.get(target))
            .and_then(|registration| registration.fault_runtime())
            .ok_or_else(|| blocked(crate::FaultStateError::Unavailable))?
            .state();
        // Inspect all source-owned reservations and the legacy key derived
        // from source history. Legacy key presence never establishes ownership.
        if store
            .has_custom_leaf_reservations(source.scope)
            .await
            .map_err(&blocked)?
            || store
                .custom_leaf_ordinal(source.scope, source.key, source.legacy_key)
                .await
                .map_err(&blocked)?
                .is_some()
        {
            return Err(blocked(crate::FaultStateError::StaleReservation));
        }
    }
    Ok(())
}

fn retry_boundary_summary(
    error: crate::FaultStateError,
    reserved: Option<crate::FailureId>,
) -> Result<FailureSummary, FlowRuntimeError> {
    Ok(FailureSummary::new(
        fault_state_category(error),
        reserved.ok_or(RepositoryError::FlowStateCorrupt)?,
    ))
}

fn fault_state_category(error: crate::FaultStateError) -> FailureCategory {
    match error {
        crate::FaultStateError::Corrupt(_) => FailureCategory::Serialization,
        crate::FaultStateError::StaleReservation => FailureCategory::OptimisticConflict,
        crate::FaultStateError::Unbound => FailureCategory::Invariant,
        crate::FaultStateError::ReservationCommitUnknown => FailureCategory::UnknownCommit,
        crate::FaultStateError::Unavailable | crate::FaultStateError::CapacityExhausted { .. } => {
            FailureCategory::TransientInfrastructure
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn custom_leaf_retirement_proof(
    fingerprint: &[u8; 32],
    instance_id: JobInstanceId,
    compiled: &crate::CustomLeafNode,
    previous_state: Option<&crate::ExecutionContext>,
    candidate_state: Option<&crate::ExecutionContext>,
    step: &StepExecution,
    context_pending: bool,
    reservation_identity: crate::CustomLeafReservationIdentity,
    terminal_status: Option<BatchStatus>,
) -> Result<(crate::RetryKey, crate::CustomLeafRetirement), FlowRuntimeError> {
    let (scope, key, _) =
        custom_leaf_retry_keys(fingerprint, instance_id, compiled, previous_state)?;
    let (_, checkpoint_key, _) =
        custom_leaf_retry_keys(fingerprint, instance_id, compiled, candidate_state)?;
    let mut version = step.version();
    if context_pending {
        version = version.next().map_err(RepositoryError::Lifecycle)?;
    }
    let terminal_version = version
        .next()
        .and_then(crate::ExecutionVersion::next)
        .map_err(RepositoryError::Lifecycle)?;
    Ok((
        scope,
        crate::CustomLeafRetirement {
            key,
            reservation_identity,
            job_execution_id: step.job_execution_id(),
            step_execution_id: step.id(),
            terminal_version,
            checkpoint_key,
            terminal_status,
        },
    ))
}

fn retirement_execution_matches(step: &StepExecution, proof: crate::CustomLeafRetirement) -> bool {
    matches!(
        proof.terminal_status,
        Some(BatchStatus::Completed | BatchStatus::Failed | BatchStatus::Stopped)
    ) && proof.terminal_status == Some(step.metadata().status())
        && proof.job_execution_id == step.job_execution_id()
        && proof.step_execution_id == step.id()
        && proof.terminal_version == step.version()
}

async fn recover_custom_leaf_retirement(
    store: &dyn crate::FaultStateStore,
    scope: crate::RetryKey,
    checkpoint_key: crate::RetryKey,
    historical: Option<&FlowStepState>,
) -> Result<(), crate::FaultStateError> {
    let Some(proof) = store.pending_custom_leaf_retirement(scope).await? else {
        return Ok(());
    };
    if proof.checkpoint_key != checkpoint_key
        || !historical.is_some_and(|state| retirement_execution_matches(state.execution(), proof))
    {
        return Err(crate::FaultStateError::Unavailable);
    }
    store.retire_custom_leaf(scope, proof).await
}

fn partition_worker_identity(
    compiled: &crate::PartitionedStepNode,
    partition: &StepPartition,
) -> Result<(StepName, NodeId), FlowRuntimeError> {
    let token = crate::repository::partition_worker_token(compiled.id(), partition.key());
    let step_name =
        StepName::new(token.clone()).map_err(|_| RepositoryError::PartitionStateCorrupt)?;
    let node_id = NodeId::new(token).map_err(|_| RepositoryError::PartitionStateCorrupt)?;
    Ok((step_name, node_id))
}

struct RepeatInvocation {
    result: Result<TaskletOutcome, TaskletFailure>,
    failure: Option<crate::RepeatFailure>,
}

impl RepeatInvocation {
    fn body(result: Result<TaskletOutcome, TaskletFailure>) -> Self {
        Self {
            result,
            failure: None,
        }
    }
}

fn repeat_callback_tasklet_failure(kind: crate::RepeatCallbackFailureKind) -> TaskletFailure {
    match kind {
        crate::RepeatCallbackFailureKind::Panic => TaskletFailure::Panic,
        crate::RepeatCallbackFailureKind::Error => TaskletFailure::Error,
    }
}

fn repeat_invocation_outcome(
    result: &Result<TaskletOutcome, TaskletFailure>,
    stop: &StopToken,
) -> TaskletExecutionOutcome {
    match result {
        Ok(TaskletOutcome::Completed | TaskletOutcome::CompletedWith(_))
            if !stop.is_stop_requested() =>
        {
            TaskletExecutionOutcome::Completed
        }
        Ok(
            TaskletOutcome::Completed | TaskletOutcome::CompletedWith(_) | TaskletOutcome::Stopped,
        ) => TaskletExecutionOutcome::Stopped(StopTiming::DuringExecution),
        Ok(TaskletOutcome::StoppedAfterBlockingWork) => {
            TaskletExecutionOutcome::Stopped(StopTiming::AfterBlockingWork)
        }
        Ok(TaskletOutcome::CommitOutcomeUnknown) => TaskletExecutionOutcome::Unknown,
        Err(failure) => TaskletExecutionOutcome::Failed(*failure),
    }
}

fn repeat_primary_tasklet_failure(failure: &crate::RepeatFailure) -> TaskletFailure {
    match failure.primary() {
        crate::RepeatFailureCause::Body(body) => *body,
        crate::RepeatFailureCause::Callback(callback) => {
            repeat_callback_tasklet_failure(callback.kind())
        }
    }
}

enum CustomLeafInvocation {
    Handler(Result<crate::CustomLeafResult, TaskletFailure>),
    ClassifiedFailure {
        failure: TaskletFailure,
        summary: FailureSummary,
        retry_rejection: Option<crate::FaultStateError>,
    },
}

struct StepRun {
    execution: StepExecution,
    outcome: TaskletExecutionOutcome,
    exit_status: ExitStatus,
    failure: Option<FailureSummary>,
    flow_failure: Option<FlowFailure>,
    listener_failures: Vec<ListenerFailure>,
}

/// Candidate job diagnostics are allocated only for the selected terminal
/// result. Already allocated step or retry-boundary evidence keeps its ID.
#[derive(Clone, Copy)]
enum ScopeFailure {
    Deferred(FailureCategory),
    Allocated(FailureSummary),
}

struct ScopeRun {
    confirmed_unknown: bool,
    status: BatchStatus,
    exit_status: ExitStatus,
    failure: Option<ScopeFailure>,
    flow_failure: Option<FlowFailure>,
    step_executions: Vec<StepExecution>,
    decisions: Vec<FlowDecision>,
    states: Vec<FlowStepState>,
    listener_failures: Vec<ListenerFailure>,
}

impl ScopeRun {
    #[allow(clippy::too_many_arguments)]
    fn terminal(
        status: BatchStatus,
        exit_status: ExitStatus,
        failure: Option<ScopeFailure>,
        flow_failure: Option<FlowFailure>,
        step_executions: Vec<StepExecution>,
        decisions: Vec<FlowDecision>,
        flow_states: Vec<FlowStepState>,
        listener_failures: Vec<ListenerFailure>,
    ) -> Self {
        Self {
            confirmed_unknown: step_executions
                .iter()
                .any(|step| step.metadata().status() == BatchStatus::Unknown),
            status,
            exit_status,
            failure,
            flow_failure,
            step_executions,
            decisions,
            states: flow_states,
            listener_failures,
        }
    }

    fn with_confirmed_unknown(mut self, confirmed: bool) -> Self {
        self.confirmed_unknown |= confirmed;
        self
    }
}

struct SplitBranchRun {
    index: usize,
    confirmed_unknown: bool,
    status: BatchStatus,
    exit_status: ExitStatus,
    failure: Option<ScopeFailure>,
    flow_failure: Option<FlowFailure>,
    states: Vec<FlowStepState>,
    step_executions: Vec<StepExecution>,
    decisions: Vec<FlowDecision>,
    listener_failures: Vec<ListenerFailure>,
}

struct SplitRun {
    confirmed_unknown: bool,
    status: BatchStatus,
    exit_status: ExitStatus,
    failure: Option<ScopeFailure>,
    flow_failure: Option<FlowFailure>,
    input_digest: [u8; 32],
    step_executions: Vec<StepExecution>,
    decisions: Vec<FlowDecision>,
    states: Vec<FlowStepState>,
    listener_failures: Vec<ListenerFailure>,
}

struct PartitionWorkerRun {
    partition: StepPartition,
    execution: StepExecution,
    flow_failure: Option<FlowFailure>,
    listener_failures: Vec<ListenerFailure>,
}

struct PartitionRun {
    status: BatchStatus,
    exit_status: ExitStatus,
    parent: StepExecution,
    flow_failure: Option<FlowFailure>,
    worker_executions: Vec<StepExecution>,
    listener_failures: Vec<ListenerFailure>,
}

// Branches are supplied in canonical index order. Retain UNKNOWN evidence
// when available; transition-blocking FAILED branches still outrank ordinary
// FAILED branches.
fn select_split_branch(joined: &[SplitBranchRun], status: BatchStatus) -> Option<&SplitBranchRun> {
    let matching = || joined.iter().filter(|branch| branch.status == status);
    if status == BatchStatus::Unknown {
        matching()
            .find(|branch| branch.flow_failure.is_some())
            .or_else(|| matching().next())
    } else {
        matching()
            .find(|branch| blocks_flow_transition(branch.flow_failure.as_ref()))
            .or_else(|| matching().next())
    }
}

fn blocks_flow_transition(failure: Option<&FlowFailure>) -> bool {
    matches!(
        failure,
        Some(
            FlowFailure::CustomLeafRetryAdmission { .. }
                | FlowFailure::CustomLeafRetryRetirement { .. }
        )
    )
}

const fn split_status_severity(status: BatchStatus) -> u8 {
    match status {
        BatchStatus::Completed => 0,
        BatchStatus::Stopped => 1,
        BatchStatus::Failed => 2,
        BatchStatus::Unknown => 3,
        // The non-terminal and abandoned statuses, and any status this build
        // does not know: `BatchStatus` is `#[non_exhaustive]`, and an
        // unrecognized status takes the highest severity so it dominates the
        // aggregate rather than being mistaken for a completed branch.
        _ => 4,
    }
}

fn nested_job_input_digest(
    fingerprint: &[u8; 32],
    node_id: &NodeId,
    link: &crate::NestedJobLink,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"oxide-batch:nested-job-exit:v1");
    hasher.update(fingerprint);
    hasher.update(node_id.as_str().as_bytes());
    hasher.update(link.child_job_instance_id().get().to_le_bytes());
    hasher.update(link.child_job_execution_id().get().to_le_bytes());
    if let Some(terminal) = link.terminal() {
        hasher.update(terminal.status().as_str().as_bytes());
        hasher.update(terminal.exit_status().code().as_str().as_bytes());
    }
    hasher.finalize().into()
}

fn nested_launch_error(error: crate::LaunchError) -> FlowRuntimeError {
    match error {
        crate::LaunchError::Repository(error) => FlowRuntimeError::Repository(error),
        crate::LaunchError::ShuttingDown => FlowRuntimeError::ShuttingDown,
        cause @ (crate::LaunchError::UnknownStepPersistence { .. }
        | crate::LaunchError::UnknownStepJobFinalization { .. }
        | crate::LaunchError::UnknownJobFinalization { .. }
        | crate::LaunchError::CommitReconciliation { .. }) => {
            FlowRuntimeError::NestedLaunchUncertainty {
                cause: Box::new(cause),
            }
        }
        _ => FlowRuntimeError::Repository(RepositoryError::FlowStateCorrupt),
    }
}

fn split_input_digest(
    fingerprint: &[u8; 32],
    join: &NodeId,
    branches: &[SplitBranchRun],
) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"oxide-batch.split-aggregate-input.v1\0");
    hash.update(fingerprint);
    hash_field(&mut hash, join.as_str().as_bytes());
    for branch in branches {
        hash.update(
            u64::try_from(branch.index)
                .unwrap_or(u64::MAX)
                .to_be_bytes(),
        );
        hash_field(&mut hash, branch.status.to_string().as_bytes());
        hash_field(&mut hash, branch.exit_status.code().as_str().as_bytes());
        for state in &branch.states {
            hash.update(step_input_digest(fingerprint, state));
        }
    }
    hash.finalize().into()
}

fn scope_execution_span(plan: &CompiledExecutionPlan, scope: &CompiledFlowScope) -> usize {
    let mut span = 0_usize;
    for node_id in scope.members() {
        let Some(node) = plan.node(node_id) else {
            continue;
        };
        match node {
            FlowNode::Step(_) | FlowNode::CustomLeaf(_) | FlowNode::PartitionedStep(_) => {
                span = span.saturating_add(1);
            }
            FlowNode::Split(split) => {
                for (ordinal, branch) in split.branches().iter().enumerate() {
                    let branch_span = plan.split_branch_scope(split.id(), ordinal).map_or_else(
                        || branch.steps().len(),
                        |child| scope_execution_span(plan, child),
                    );
                    span = span.saturating_add(branch_span.max(1));
                }
            }
            _ => {}
        }
    }
    span
}

fn decision_sequence_for(
    plan: &CompiledExecutionPlan,
    source: &NodeId,
    observed_count: usize,
) -> Result<FlowDecisionSequence, FlowRuntimeError> {
    if matches!(
        plan.manifest_format(),
        oxide_batch_core::MANIFEST_FORMAT_ADVANCED_FLOW
    ) {
        let sequence = plan
            .decision_sequence(source)
            .ok_or(FlowRuntimeError::Repository(
                RepositoryError::FlowStateCorrupt,
            ))?;
        FlowDecisionSequence::new(sequence).map_err(|_| FlowRuntimeError::DecisionSequenceExhausted)
    } else {
        next_sequence(observed_count)
    }
}

fn next_sequence(length: usize) -> Result<FlowDecisionSequence, FlowRuntimeError> {
    let next = u64::try_from(length)
        .ok()
        .and_then(|value| value.checked_add(1))
        .ok_or(FlowRuntimeError::DecisionSequenceExhausted)?;
    // The engine keeps the runtime error its callers already match on; the
    // constructor's own domain error never escapes, because `next` is at
    // least one here.
    FlowDecisionSequence::new(next).map_err(|_| FlowRuntimeError::DecisionSequenceExhausted)
}

fn correlation(
    job_name: &JobName,
    instance_id: JobInstanceId,
    job_execution_id: JobExecutionId,
    attempt: ExecutionAttempt,
    step_name: &StepName,
    step_execution_id: StepExecutionId,
    completed_steps: usize,
) -> Result<ExecutionCorrelation, FlowRuntimeError> {
    let step_attempt = u64::try_from(completed_steps)
        .ok()
        .and_then(|value| value.checked_add(1))
        .and_then(NonZeroU64::new)
        .map(ExecutionAttempt::new)
        .ok_or(FlowRuntimeError::CountExhausted)?;
    Ok(ExecutionCorrelation::new(
        job_name.clone(),
        instance_id,
        job_execution_id,
        attempt,
        step_name.clone(),
        step_execution_id,
        step_attempt,
    ))
}

const fn is_scope_assembly_failure(error: &FlowRuntimeError) -> bool {
    matches!(
        error,
        FlowRuntimeError::ScopeResolution { .. } | FlowRuntimeError::ScopeConstruction { .. }
    )
}

fn status_for_tasklet(outcome: TaskletExecutionOutcome) -> BatchStatus {
    match outcome {
        TaskletExecutionOutcome::Completed => BatchStatus::Completed,
        TaskletExecutionOutcome::Stopped(_) => BatchStatus::Stopped,
        TaskletExecutionOutcome::Failed(_) => BatchStatus::Failed,
        TaskletExecutionOutcome::Unknown => BatchStatus::Unknown,
    }
}

fn exit_for_status(status: BatchStatus) -> ExitStatus {
    match status {
        BatchStatus::Completed => ExitStatus::completed(),
        BatchStatus::Stopped => ExitStatus::stopped(),
        BatchStatus::Unknown => ExitStatus::unknown(),
        _ => ExitStatus::failed(),
    }
}

fn terminal_transition(
    status: BatchStatus,
    at: SystemTime,
    failure: Option<FailureSummary>,
) -> Result<LifecycleTransition, FlowRuntimeError> {
    if status == BatchStatus::Failed {
        let failure = failure.ok_or(FlowRuntimeError::CountExhausted)?;
        Ok(LifecycleTransition::failed(at, failure))
    } else {
        Ok(LifecycleTransition::new(status, at))
    }
}

fn step_input_digest(fingerprint: &[u8; 32], state: &FlowStepState) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"oxide-batch.flow-step-input.v1\0");
    hash.update(fingerprint);
    hash_field(&mut hash, state.node_id().as_str().as_bytes());
    hash.update(state.execution().id().get().to_be_bytes());
    hash.update(state.execution().version().get().to_be_bytes());
    hash_field(
        &mut hash,
        state.execution().metadata().status().to_string().as_bytes(),
    );
    hash_field(
        &mut hash,
        state
            .execution()
            .metadata()
            .exit_status()
            .code()
            .as_str()
            .as_bytes(),
    );
    hash_counts(&mut hash, state.execution().metadata().counts());
    if let Some(context) = state.context()
        && let Ok(bytes) = context.to_json()
    {
        hash.update(Sha256::digest(bytes));
    }
    hash.finalize().into()
}

fn decision_input_digest(
    fingerprint: &[u8; 32],
    node_id: &NodeId,
    revision: &str,
    input_version: u32,
    instance_id: JobInstanceId,
    parameters: &JobParameters,
    preceding: Option<&FlowStepState>,
) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"oxide-batch.decider-input.v1\0");
    hash.update(fingerprint);
    hash_field(&mut hash, node_id.as_str().as_bytes());
    hash_field(&mut hash, revision.as_bytes());
    hash.update(input_version.to_be_bytes());
    hash.update(instance_id.get().to_be_bytes());
    // JobParameters intentionally owns this sensitive canonical projection;
    // only its one-way digest is retained in the flow record.
    hash.update(parameters.flow_input_digest());
    if let Some(state) = preceding {
        hash.update(step_input_digest(fingerprint, state));
    }
    hash.finalize().into()
}

fn hash_field(hash: &mut Sha256, value: &[u8]) {
    let length = u64::try_from(value.len()).unwrap_or(u64::MAX);
    hash.update(length.to_be_bytes());
    hash.update(value);
}

fn hash_counts(hash: &mut Sha256, counts: ExecutionCounts) {
    for count in [
        counts.read(),
        counts.processed(),
        counts.written(),
        counts.filtered(),
        counts.committed(),
        counts.rolled_back(),
    ] {
        hash.update(count.to_be_bytes());
    }
}
