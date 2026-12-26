//! Bounded operator, explorer, and retention service behavior.

#[allow(dead_code)]
#[path = "support/ids.rs"]
mod ids;

#[allow(dead_code, unused_imports)]
#[path = "contract/mod.rs"]
mod contract;

use std::error::Error;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use contract::{ContractClock, ServiceBackend, run_service_contract};
use futures_executor::block_on;
use ids::DeterministicIds;
use oxide_batch::{
    ActorRef, BatchStatus, Clock, ComponentRevision, DefinitionIdentity, DefinitionNodeUpgrade,
    DefinitionRevision, DefinitionStateKind, DefinitionStateTransform, DefinitionStateTransformId,
    DefinitionUpgrade, DefinitionUpgradeExecution, DefinitionUpgradeKey, DefinitionUpgradeRevision,
    ExecutionContext, ExecutionVersion, ExitCode, ExplorerRepository, FailureCategory, FailureId,
    FailureSummary, FlowDecisionRequest, FlowDecisionSequence, FlowGraph, FlowNode, FlowTarget,
    FlowTransitionKind, InMemoryExplorer, InMemoryJobRepository, JobInstanceId, JobInstanceKey,
    JobName, JobOperator, JobParameter, JobParameters, JobRepository, LifecycleTransition,
    MonotonicClock, MonotonicInstant, NodeId, OperationId, OperatorAction, OperatorError,
    OperatorOutcomeClass, OperatorRecordDraft, OperatorRejection, OperatorRequest, OwnerToken,
    ParameterName, ParameterRole, ParameterValue, PartitionKey, PartitionPlanEntry,
    PurgeBatchBound, PurgePlanRequest, ReasonCode, RecoveryDirective, RecoveryProposer,
    RepositoryError, RequestField, RequestFieldError, RetentionError, RetentionService,
    StateLimits, StateSchemaId, StateSchemaVersion, StepComponents, StepDefinitionUpgrade,
    StepName, StepNode, TerminalKind, TerminalStatusSet,
};

#[derive(Debug)]
struct FixedMonotonic;

impl MonotonicClock for FixedMonotonic {
    fn now(&self) -> MonotonicInstant {
        MonotonicInstant::from_duration(Duration::ZERO)
    }
}

fn backend(
    clock: Arc<ContractClock>,
) -> Result<ServiceBackend<InMemoryJobRepository, InMemoryExplorer>, RepositoryError> {
    let first = NonZeroU64::new(1).ok_or(RepositoryError::Unavailable)?;
    let repository = InMemoryJobRepository::new(
        Arc::clone(&clock) as _,
        Arc::new(DeterministicIds::new(first)),
    );
    let explorer = InMemoryExplorer::new(&repository);
    Ok(ServiceBackend {
        repository,
        explorer,
        clock,
    })
}

#[test]
fn shared_service_contract_passes_in_memory() -> Result<(), Box<dyn Error>> {
    block_on(run_service_contract("in-memory", |clock| async move {
        backend(clock)
    }))?;
    Ok(())
}

#[test]
fn every_rejection_class_has_a_distinct_durable_code() {
    // The codes are written to the audit row and read back by the PostgreSQL
    // adapter, so a duplicate or missing code silently reclassifies a
    // recorded rejection.
    assert_eq!(
        OperatorRejection::UnsupportedAction.as_str(),
        "UNSUPPORTED_ACTION"
    );
    let codes = [
        OperatorRejection::OptimisticConflict {
            current: ExecutionVersion::new(1),
        },
        OperatorRejection::InvalidState {
            status: BatchStatus::Started,
        },
        OperatorRejection::InstanceCompleted,
        OperatorRejection::InstanceAbandoned,
        OperatorRejection::IncompatibleDefinition,
        OperatorRejection::RestartWithoutPriorAttempt,
        OperatorRejection::StartLimitExceeded,
        OperatorRejection::UnresolvedRecoveryRequired,
        OperatorRejection::ExecutionNotFound,
        OperatorRejection::InstanceNotFound,
        OperatorRejection::UnsupportedAction,
    ]
    .map(OperatorRejection::as_str);
    let mut unique = codes.to_vec();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(unique.len(), codes.len());
}

#[test]
fn request_envelope_rejects_values_outside_its_closed_sets() {
    assert_eq!(
        ActorRef::new(""),
        Err(RequestFieldError::Empty {
            field: RequestField::ActorRef
        })
    );
    assert_eq!(
        ActorRef::new("operator space"),
        Err(RequestFieldError::InvalidCharacter {
            field: RequestField::ActorRef
        })
    );
    assert_eq!(
        ActorRef::new("a".repeat(129)),
        Err(RequestFieldError::TooLong {
            field: RequestField::ActorRef,
            max_bytes: 128
        })
    );
    assert_eq!(
        ReasonCode::new("lowercase"),
        Err(RequestFieldError::InvalidCharacter {
            field: RequestField::ReasonCode
        })
    );
    assert_eq!(
        OperationId::new("id/with/slash"),
        Err(RequestFieldError::InvalidCharacter {
            field: RequestField::OperationId
        })
    );
    assert!(ActorRef::new("svc:deploy-1@cluster.local").is_ok());
    assert!(ReasonCode::new("OPERATOR_DECISION_1").is_ok());
    assert!(OperationId::new("launch.2026-08-01:001").is_ok());
}

#[test]
fn request_digest_covers_the_target_and_arguments_but_not_the_actor() -> Result<(), Box<dyn Error>>
{
    let key = key("digest")?;
    let definition = definition()?;
    let first = OperatorRequest::launch(
        OperationId::new("digest-1")?,
        ActorRef::new("operator:one")?,
        key.clone(),
        definition.clone(),
    );
    let other_actor = OperatorRequest::launch(
        OperationId::new("digest-1")?,
        ActorRef::new("operator:two")?,
        key.clone(),
        definition.clone(),
    );
    let other_target = OperatorRequest::launch(
        OperationId::new("digest-1")?,
        ActorRef::new("operator:one")?,
        key_named("other", "digest")?,
        definition,
    );
    assert_eq!(first.digest(), other_actor.digest());
    assert_ne!(first.digest(), other_target.digest());
    assert_eq!(first.digest().to_hex().len(), 64);
    Ok(())
}

#[test]
#[allow(
    clippy::too_many_lines,
    reason = "the digest proof keeps every durable compatible-edge identity axis in one named scenario"
)]
fn compatible_restart_digest_binds_the_exact_durable_edge() -> Result<(), Box<dyn Error>> {
    let job = JobName::new("digest-upgrade")?;
    let from = DefinitionIdentity::tasklet(
        &job,
        &StepName::new("source")?,
        DefinitionRevision::new("v1")?,
        &ComponentRevision::new("tasklet-v1")?,
    )?;
    let to = DefinitionIdentity::tasklet(
        &job,
        &StepName::new("target")?,
        DefinitionRevision::new("v2")?,
        &ComponentRevision::new("tasklet-v2")?,
    )?;
    let source = NodeId::new("source")?;
    let target = NodeId::new("target")?;
    let base = DefinitionUpgrade::transformed(
        DefinitionUpgradeKey::new("v1-to-v2")?,
        DefinitionUpgradeRevision::new("edge-v1")?,
        from.clone(),
        to.clone(),
        [DefinitionNodeUpgrade::new(source.clone(), target.clone())],
        [],
    )?;
    let instance_id = JobInstanceId::new(7)?;
    let strict = OperatorRequest::restart(
        OperationId::new("restart-digest")?,
        ActorRef::new("operator:one")?,
        instance_id,
        from.clone(),
    );
    let compatible = OperatorRequest::restart_compatible(
        OperationId::new("restart-digest")?,
        ActorRef::new("operator:one")?,
        instance_id,
        base.clone(),
    );
    assert_ne!(strict.digest(), compatible.digest());

    let changed_key = DefinitionUpgrade::transformed(
        DefinitionUpgradeKey::new("v1-to-v2-other")?,
        DefinitionUpgradeRevision::new("edge-v1")?,
        from.clone(),
        to.clone(),
        [DefinitionNodeUpgrade::new(source.clone(), target.clone())],
        [],
    )?;
    let changed_revision = DefinitionUpgrade::transformed(
        DefinitionUpgradeKey::new("v1-to-v2")?,
        DefinitionUpgradeRevision::new("edge-v2")?,
        from.clone(),
        to.clone(),
        [DefinitionNodeUpgrade::new(source.clone(), target.clone())],
        [],
    )?;
    let from_v0 = DefinitionIdentity::tasklet(
        &job,
        &StepName::new("source")?,
        DefinitionRevision::new("v0")?,
        &ComponentRevision::new("tasklet-v0")?,
    )?;
    let changed_source = DefinitionUpgrade::transformed(
        DefinitionUpgradeKey::new("v1-to-v2")?,
        DefinitionUpgradeRevision::new("edge-v1")?,
        from_v0,
        to.clone(),
        [DefinitionNodeUpgrade::new(source.clone(), target.clone())],
        [],
    )?;
    let to_v3 = DefinitionIdentity::tasklet(
        &job,
        &StepName::new("target-v3")?,
        DefinitionRevision::new("v3")?,
        &ComponentRevision::new("tasklet-v3")?,
    )?;
    let changed_target = DefinitionUpgrade::transformed(
        DefinitionUpgradeKey::new("v1-to-v2")?,
        DefinitionUpgradeRevision::new("edge-v1")?,
        from.clone(),
        to_v3,
        [DefinitionNodeUpgrade::new(
            source.clone(),
            NodeId::new("target-v3")?,
        )],
        [],
    )?;
    for edge in [
        changed_key,
        changed_revision,
        changed_source,
        changed_target,
    ] {
        let changed = OperatorRequest::restart_compatible(
            OperationId::new("restart-digest")?,
            ActorRef::new("operator:one")?,
            instance_id,
            edge,
        );
        assert_ne!(compatible.digest(), changed.digest());
    }

    let legacy_mapping_a = DefinitionUpgrade::new(
        DefinitionUpgradeKey::new("legacy")?,
        from.clone(),
        to.clone(),
        [StepDefinitionUpgrade::new(
            StepName::new("source")?,
            StepName::new("target")?,
        )],
    )?;
    let legacy_mapping_b = DefinitionUpgrade::new(
        DefinitionUpgradeKey::new("legacy")?,
        from.clone(),
        to.clone(),
        [StepDefinitionUpgrade::new(
            StepName::new("source")?,
            StepName::new("target-other")?,
        )],
    )?;
    let original_mapping = OperatorRequest::restart_compatible(
        OperationId::new("restart-digest")?,
        ActorRef::new("operator:one")?,
        instance_id,
        legacy_mapping_a,
    );
    let changed_mapping = OperatorRequest::restart_compatible(
        OperationId::new("restart-digest")?,
        ActorRef::new("operator:one")?,
        instance_id,
        legacy_mapping_b,
    );
    assert_ne!(original_mapping.digest(), changed_mapping.digest());

    let transform = |revision: &str| -> Result<DefinitionStateTransform, Box<dyn Error>> {
        Ok(DefinitionStateTransform::new(
            source.clone(),
            target.clone(),
            DefinitionStateKind::Checkpoint,
            DefinitionStateTransformId::new("reader-checkpoint")?,
            StateSchemaId::new("reader.position")?,
            StateSchemaVersion::new(1)?,
            StateSchemaId::new("reader.position")?,
            StateSchemaVersion::new(2)?,
            DefinitionUpgradeRevision::new(revision)?,
        ))
    };
    let transform_edge = DefinitionUpgrade::transformed(
        DefinitionUpgradeKey::new("with-transform")?,
        DefinitionUpgradeRevision::new("edge-v1")?,
        from.clone(),
        to.clone(),
        [DefinitionNodeUpgrade::new(source.clone(), target.clone())],
        [transform("transform-v1")?],
    )?;
    let changed_transform_edge = DefinitionUpgrade::transformed(
        DefinitionUpgradeKey::new("with-transform")?,
        DefinitionUpgradeRevision::new("edge-v1")?,
        from,
        to,
        [DefinitionNodeUpgrade::new(source.clone(), target.clone())],
        [transform("transform-v2")?],
    )?;
    let transform_request = OperatorRequest::restart_compatible(
        OperationId::new("restart-digest")?,
        ActorRef::new("operator:one")?,
        instance_id,
        transform_edge,
    );
    let changed_transform_request = OperatorRequest::restart_compatible(
        OperationId::new("restart-digest")?,
        ActorRef::new("operator:one")?,
        instance_id,
        changed_transform_edge,
    );
    assert_ne!(
        transform_request.digest(),
        changed_transform_request.digest()
    );
    Ok(())
}

#[test]
#[allow(
    clippy::too_many_lines,
    reason = "the first-apply, no-mutation rejection, exact upgrade, and replay observations form one operator scenario"
)]
fn compatible_restart_requires_exact_live_execution_and_replays_without_code()
-> Result<(), Box<dyn Error>> {
    let clock = Arc::new(ContractClock::new(1_700_000_000_000));
    let first_id = NonZeroU64::new(1).ok_or(RepositoryError::Unavailable)?;
    let repository = InMemoryJobRepository::new(
        Arc::clone(&clock) as _,
        Arc::new(DeterministicIds::new(first_id)),
    );
    let job = JobName::new("operator_upgrade")?;
    let key = key_named(job.as_str(), "compatible")?;
    let from = DefinitionIdentity::tasklet(
        &job,
        &StepName::new("source")?,
        DefinitionRevision::new("v1")?,
        &ComponentRevision::new("tasklet-v1")?,
    )?;
    let to = DefinitionIdentity::tasklet(
        &job,
        &StepName::new("target")?,
        DefinitionRevision::new("v2")?,
        &ComponentRevision::new("tasklet-v2")?,
    )?;
    let upgrade = DefinitionUpgrade::transformed(
        DefinitionUpgradeKey::new("v1-to-v2")?,
        DefinitionUpgradeRevision::new("edge-v1")?,
        from.clone(),
        to.clone(),
        [DefinitionNodeUpgrade::new(
            NodeId::new("source")?,
            NodeId::new("target")?,
        )],
        [],
    )?;
    let live = DefinitionUpgradeExecution::new(upgrade.clone(), [])?;

    let mut setup = block_on(repository.begin())?;
    block_on(setup.register_definition_upgrade(&job, &upgrade))?;
    let instance = block_on(setup.select_or_create_job_instance(&key))?
        .instance()
        .clone();
    let first = block_on(setup.create_job_execution_with_definition(instance.id(), &from))?;
    block_on(setup.commit())?;

    let mut fail = block_on(repository.begin())?;
    block_on(fail.transition_job_execution(
        first.id(),
        first.version(),
        LifecycleTransition::failed(
            clock.now(),
            FailureSummary::new(FailureCategory::UserComponent, FailureId::new(81)?),
        ),
    ))?;
    block_on(fail.commit())?;

    let request = OperatorRequest::restart_compatible(
        OperationId::new("compatible-restart")?,
        ActorRef::new("operator:one")?,
        instance.id(),
        upgrade.clone(),
    );
    let operator = JobOperator::new(repository.clone(), Arc::clone(&clock) as _);

    assert_eq!(
        block_on(operator.execute(&request)),
        Err(OperatorError::DefinitionUpgradeExecutionRequired)
    );
    let mismatched = DefinitionUpgradeExecution::new(
        DefinitionUpgrade::transformed(
            DefinitionUpgradeKey::new("different-edge")?,
            DefinitionUpgradeRevision::new("edge-v1")?,
            from,
            to,
            [DefinitionNodeUpgrade::new(
                NodeId::new("source")?,
                NodeId::new("target")?,
            )],
            [],
        )?,
        [],
    )?;
    assert_eq!(
        block_on(operator.execute_with_upgrade(&request, &mismatched)),
        Err(OperatorError::DefinitionUpgradeExecutionMismatch)
    );

    let mut untouched = block_on(repository.begin())?;
    let untouched_latest = block_on(untouched.latest_job_execution(instance.id()))?
        .ok_or(RepositoryError::Unavailable)?;
    assert_eq!(untouched_latest.id(), first.id());
    assert_eq!(
        block_on(untouched.job_execution_attempt(untouched_latest.id()))?.get(),
        1
    );
    assert!(
        block_on(
            untouched.find_operator_request(OperatorAction::Restart, request.operation_id(),)
        )?
        .is_none()
    );
    block_on(untouched.rollback())?;

    let applied = block_on(operator.execute_with_upgrade(&request, &live))?;
    assert_eq!(applied.class(), OperatorOutcomeClass::Applied);
    assert_eq!(applied.record().prior_status(), Some(BatchStatus::Failed));
    assert_eq!(
        applied.record().result_status(),
        Some(BatchStatus::Starting)
    );
    assert!(applied.execution().is_some());

    let replayed = block_on(operator.execute(&request))?;
    assert_eq!(replayed.class(), OperatorOutcomeClass::Replayed);
    assert!(replayed.execution().is_none());

    let mut inspect = block_on(repository.begin())?;
    let latest = block_on(inspect.latest_job_execution(instance.id()))?
        .ok_or(RepositoryError::Unavailable)?;
    assert_eq!(
        block_on(inspect.job_execution_attempt(latest.id()))?.get(),
        2
    );
    assert!(
        block_on(inspect.find_operator_request(OperatorAction::Restart, request.operation_id(),))?
            .is_some()
    );
    block_on(inspect.rollback())?;
    Ok(())
}

#[test]
fn ambiguous_operator_commit_reports_unknown_outcome() -> Result<(), Box<dyn Error>> {
    let clock = Arc::new(ContractClock::new(1_700_000_000_000));
    let first = NonZeroU64::new(1).ok_or(RepositoryError::Unavailable)?;
    let repository = FaultingRepository::new(
        InMemoryJobRepository::new(
            Arc::clone(&clock) as _,
            Arc::new(DeterministicIds::new(first)),
        ),
        Fault::AmbiguousCommit,
    );
    let operator = JobOperator::new(repository, clock as _);
    let request = OperatorRequest::launch(
        OperationId::new("ambiguous")?,
        ActorRef::new("operator:one")?,
        key("ambiguous")?,
        definition()?,
    );
    assert_eq!(
        block_on(operator.execute(&request)),
        Err(OperatorError::OperationOutcomeUnknown)
    );
    Ok(())
}

#[test]
fn a_duplicate_operation_identifier_replays_rather_than_reporting_a_conflict()
-> Result<(), Box<dyn Error>> {
    let clock = Arc::new(ContractClock::new(1_700_000_000_000));
    let first = NonZeroU64::new(1).ok_or(RepositoryError::Unavailable)?;
    let inner = InMemoryJobRepository::new(
        Arc::clone(&clock) as _,
        Arc::new(DeterministicIds::new(first)),
    );
    let request = OperatorRequest::launch(
        OperationId::new("racing-launch")?,
        ActorRef::new("operator:one")?,
        key("racing")?,
        definition()?,
    );

    // A concurrent caller commits the audit row for this operation identifier
    // while this caller sits between its replay probe and its own append. Only
    // the row is seeded: the winner's effect belongs to a transaction this test
    // does not need to reproduce.
    let seeded = OperatorRecordDraft::from_durable(
        OperatorAction::Launch,
        request.operation_id().clone(),
        ActorRef::new("operator:two")?,
        None,
        *request.digest(),
        None,
        None,
        None,
        None,
        None,
        OperatorOutcomeClass::Applied,
        None,
        clock.now(),
    );
    let mut seed = block_on(inner.begin())?;
    let winner = block_on(seed.append_operator_request(&seeded))?;
    block_on(seed.commit())?;

    // The probe misses the seeded row, so the effect applies and the audit
    // append collides on the operation identifier. The service must roll back
    // and return the recorded outcome rather than surfacing the collision.
    let loser = JobOperator::new(
        FaultingRepository::new(inner.clone(), Fault::MissedReplayProbe),
        Arc::clone(&clock) as _,
    );
    let replayed = block_on(loser.execute(&request))?;
    assert_eq!(replayed.class(), OperatorOutcomeClass::Replayed);
    assert_eq!(replayed.record().id(), winner.id());
    assert_eq!(replayed.record().digest(), request.digest());

    // The rolled-back effect left no instance behind.
    let mut audit = block_on(inner.begin())?;
    let instance = block_on(audit.find_job_instance(&key("racing")?))?;
    block_on(audit.rollback())?;
    assert!(instance.is_none());
    Ok(())
}

#[test]
fn a_recover_request_carries_the_failure_its_disposition_requires() -> Result<(), Box<dyn Error>> {
    let clock = Arc::new(ContractClock::new(1_700_000_000_000));
    let first = NonZeroU64::new(1).ok_or(RepositoryError::Unavailable)?;
    let repository = InMemoryJobRepository::new(
        Arc::clone(&clock) as _,
        Arc::new(DeterministicIds::new(first)),
    );

    let mut create = block_on(repository.begin())?;
    let instance = block_on(create.select_or_create_job_instance(&key("recover")?))?
        .instance()
        .clone();
    let execution = block_on(create.create_job_execution(instance.id()))?;
    block_on(create.commit())?;

    let mut stall = block_on(repository.begin())?;
    let _ambiguous = block_on(stall.transition_job_execution(
        execution.id(),
        execution.version(),
        LifecycleTransition::new(BatchStatus::Unknown, clock.now()),
    ))?;
    block_on(stall.commit())?;

    let proposer = RecoveryProposer::new(
        InMemoryExplorer::new(&repository),
        Arc::clone(&clock) as _,
        Arc::new(FixedMonotonic),
        OwnerToken::from_bytes([7; 16]),
    );
    let proposal = block_on(proposer.propose(execution.id()))?;

    let failure = FailureSummary::new(FailureCategory::PermanentInfrastructure, FailureId::new(7)?);
    let rejected = OperatorRequest::recover(
        OperationId::new("recover-rejected")?,
        ActorRef::new("operator:one")?,
        ReasonCode::new("COMMIT_INSPECTED_NOT_DURABLE")?,
        RecoveryDirective::MarkFailed(failure),
        &proposal,
    );
    let operator = JobOperator::new(repository, Arc::clone(&clock) as _);
    let rejected = block_on(operator.execute(&rejected))?;
    assert_eq!(rejected.class(), OperatorOutcomeClass::Rejected);
    assert_eq!(
        rejected.record().rejection(),
        Some(OperatorRejection::UnresolvedRecoveryRequired)
    );

    let request = OperatorRequest::recover(
        OperationId::new("recover-1")?,
        ActorRef::new("operator:one")?,
        ReasonCode::new("UNKNOWN_EFFECT")?,
        RecoveryDirective::MarkFailed(failure),
        &proposal,
    );
    let outcome = block_on(operator.execute(&request))?;
    assert_eq!(outcome.class(), OperatorOutcomeClass::Applied);
    assert_eq!(outcome.record().result_status(), Some(BatchStatus::Failed));
    assert_eq!(outcome.record().prior_status(), Some(BatchStatus::Unknown));

    // The two dispositions are distinct requests, and an abandoning directive
    // carries no failure for the digest to cover.
    let abandoning = OperatorRequest::recover(
        OperationId::new("recover-1")?,
        ActorRef::new("operator:one")?,
        ReasonCode::new("COMMIT_INSPECTED_NOT_DURABLE")?,
        RecoveryDirective::Abandon,
        &proposal,
    );
    assert_ne!(request.digest(), abandoning.digest());
    assert_eq!(RecoveryDirective::Abandon.failure(), None);
    assert_eq!(
        RecoveryDirective::MarkFailed(failure).failure(),
        Some(failure)
    );
    Ok(())
}

fn key(discriminator: &str) -> Result<JobInstanceKey, Box<dyn Error>> {
    key_named("services_job", discriminator)
}

fn key_named(job: &str, discriminator: &str) -> Result<JobInstanceKey, Box<dyn Error>> {
    let mut parameters = JobParameters::new();
    parameters.insert(
        ParameterName::new("run")?,
        JobParameter::new(
            ParameterValue::string(discriminator)?,
            ParameterRole::Identifying,
        ),
    )?;
    Ok(JobInstanceKey::new(JobName::new(job)?, &parameters))
}

fn definition() -> Result<DefinitionIdentity, Box<dyn Error>> {
    Ok(DefinitionIdentity::tasklet(
        &JobName::new("services_job")?,
        &StepName::new("only")?,
        DefinitionRevision::new("v1")?,
        &ComponentRevision::new("tasklet-1")?,
    )?)
}

/// The single deterministic fault a wrapped repository injects.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Fault {
    /// Every commit reports an unknown outcome.
    AmbiguousCommit,
    /// The first replay probe misses a record that is durably present.
    ///
    /// This reproduces the window between the probe and the append in which a
    /// concurrent caller records the same operation identifier first.
    MissedReplayProbe,
}

/// A repository that injects one deterministic fault into the in-memory one.
#[derive(Clone)]
struct FaultingRepository {
    inner: InMemoryJobRepository,
    fault: Fault,
    probes: Arc<AtomicUsize>,
}

impl FaultingRepository {
    fn new(inner: InMemoryJobRepository, fault: Fault) -> Self {
        Self {
            inner,
            fault,
            probes: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl oxide_batch::JobRepository for FaultingRepository {
    fn connection_capacity(&self) -> u32 {
        self.inner.connection_capacity()
    }

    fn begin<'a>(
        &'a self,
    ) -> oxide_batch::BoxFuture<
        'a,
        Result<Box<dyn oxide_batch::RepositoryUnitOfWork + 'a>, RepositoryError>,
    > {
        Box::pin(async move {
            let unit = self.inner.begin().await?;
            Ok(Box::new(FaultingUnit {
                inner: unit,
                fault: self.fault,
                probes: Arc::clone(&self.probes),
            }) as Box<dyn oxide_batch::RepositoryUnitOfWork>)
        })
    }
}

struct FaultingUnit<'a> {
    inner: Box<dyn oxide_batch::RepositoryUnitOfWork + 'a>,
    fault: Fault,
    probes: Arc<AtomicUsize>,
}

impl oxide_batch::RepositoryUnitOfWork for FaultingUnit<'_> {
    fn register_definition_upgrade<'a>(
        &'a mut self,
        job_name: &'a JobName,
        upgrade: &'a oxide_batch::DefinitionUpgrade,
    ) -> oxide_batch::BoxFuture<'a, Result<(), RepositoryError>> {
        self.inner.register_definition_upgrade(job_name, upgrade)
    }

    fn select_or_create_job_instance<'a>(
        &'a mut self,
        key: &'a JobInstanceKey,
    ) -> oxide_batch::BoxFuture<'a, Result<oxide_batch::JobInstanceSelection, RepositoryError>>
    {
        self.inner.select_or_create_job_instance(key)
    }

    fn create_job_execution(
        &mut self,
        job_instance_id: oxide_batch::JobInstanceId,
    ) -> oxide_batch::BoxFuture<'_, Result<oxide_batch::JobExecution, RepositoryError>> {
        self.inner.create_job_execution(job_instance_id)
    }

    fn create_job_execution_with_definition<'a>(
        &'a mut self,
        job_instance_id: oxide_batch::JobInstanceId,
        definition: &'a DefinitionIdentity,
    ) -> oxide_batch::BoxFuture<'a, Result<oxide_batch::JobExecution, RepositoryError>> {
        self.inner
            .create_job_execution_with_definition(job_instance_id, definition)
    }

    fn create_step_execution<'a>(
        &'a mut self,
        job_execution_id: oxide_batch::JobExecutionId,
        step_name: &'a StepName,
    ) -> oxide_batch::BoxFuture<'a, Result<oxide_batch::StepExecution, RepositoryError>> {
        self.inner
            .create_step_execution(job_execution_id, step_name)
    }

    fn transition_job_execution(
        &mut self,
        id: oxide_batch::JobExecutionId,
        expected_version: oxide_batch::ExecutionVersion,
        transition: oxide_batch::LifecycleTransition,
    ) -> oxide_batch::BoxFuture<'_, Result<oxide_batch::JobExecution, RepositoryError>> {
        self.inner
            .transition_job_execution(id, expected_version, transition)
    }

    fn enrich_job_exit_status<'a>(
        &'a mut self,
        id: oxide_batch::JobExecutionId,
        expected_version: oxide_batch::ExecutionVersion,
        exit_status: &'a oxide_batch::ExitStatus,
    ) -> oxide_batch::BoxFuture<'a, Result<oxide_batch::JobExecution, RepositoryError>> {
        self.inner
            .enrich_job_exit_status(id, expected_version, exit_status)
    }

    fn transition_step_execution(
        &mut self,
        id: oxide_batch::StepExecutionId,
        expected_version: oxide_batch::ExecutionVersion,
        transition: oxide_batch::LifecycleTransition,
    ) -> oxide_batch::BoxFuture<'_, Result<oxide_batch::StepExecution, RepositoryError>> {
        self.inner
            .transition_step_execution(id, expected_version, transition)
    }

    fn enrich_step_exit_status<'a>(
        &'a mut self,
        id: oxide_batch::StepExecutionId,
        expected_version: oxide_batch::ExecutionVersion,
        exit_status: &'a oxide_batch::ExitStatus,
    ) -> oxide_batch::BoxFuture<'a, Result<oxide_batch::StepExecution, RepositoryError>> {
        self.inner
            .enrich_step_exit_status(id, expected_version, exit_status)
    }

    fn find_job_instance<'a>(
        &'a mut self,
        key: &'a JobInstanceKey,
    ) -> oxide_batch::BoxFuture<'a, Result<Option<oxide_batch::JobInstance>, RepositoryError>> {
        self.inner.find_job_instance(key)
    }

    fn get_job_instance(
        &mut self,
        id: oxide_batch::JobInstanceId,
    ) -> oxide_batch::BoxFuture<'_, Result<Option<oxide_batch::JobInstance>, RepositoryError>> {
        self.inner.get_job_instance(id)
    }

    fn get_job_execution(
        &mut self,
        id: oxide_batch::JobExecutionId,
    ) -> oxide_batch::BoxFuture<'_, Result<Option<oxide_batch::JobExecution>, RepositoryError>>
    {
        self.inner.get_job_execution(id)
    }

    fn get_step_execution(
        &mut self,
        id: oxide_batch::StepExecutionId,
    ) -> oxide_batch::BoxFuture<'_, Result<Option<oxide_batch::StepExecution>, RepositoryError>>
    {
        self.inner.get_step_execution(id)
    }

    fn recover_job_execution<'a>(
        &'a mut self,
        id: oxide_batch::JobExecutionId,
        request: &'a oxide_batch::RecoveryRequest,
    ) -> oxide_batch::BoxFuture<'a, Result<oxide_batch::RecoveryResult, RepositoryError>> {
        self.inner.recover_job_execution(id, request)
    }

    fn recovery_decision(
        &mut self,
        id: oxide_batch::JobExecutionId,
    ) -> oxide_batch::BoxFuture<'_, Result<Option<oxide_batch::RecoveryDecision>, RepositoryError>>
    {
        self.inner.recovery_decision(id)
    }

    fn find_operator_request<'a>(
        &'a mut self,
        action: oxide_batch::OperatorAction,
        operation_id: &'a OperationId,
    ) -> oxide_batch::BoxFuture<'a, Result<Option<oxide_batch::OperatorRecord>, RepositoryError>>
    {
        if self.fault == Fault::MissedReplayProbe && self.probes.fetch_add(1, Ordering::SeqCst) == 0
        {
            return Box::pin(async { Ok(None) });
        }
        self.inner.find_operator_request(action, operation_id)
    }

    fn append_operator_request<'a>(
        &'a mut self,
        draft: &'a oxide_batch::OperatorRecordDraft,
    ) -> oxide_batch::BoxFuture<'a, Result<oxide_batch::OperatorRecord, RepositoryError>> {
        self.inner.append_operator_request(draft)
    }

    fn latest_job_execution(
        &mut self,
        job_instance_id: oxide_batch::JobInstanceId,
    ) -> oxide_batch::BoxFuture<'_, Result<Option<oxide_batch::JobExecution>, RepositoryError>>
    {
        self.inner.latest_job_execution(job_instance_id)
    }

    fn job_execution_attempt(
        &mut self,
        job_execution_id: oxide_batch::JobExecutionId,
    ) -> oxide_batch::BoxFuture<'_, Result<std::num::NonZeroU64, RepositoryError>> {
        self.inner.job_execution_attempt(job_execution_id)
    }

    fn flow_step_execution<'a>(
        &'a mut self,
        job_execution_id: oxide_batch::JobExecutionId,
        node_id: &'a oxide_batch::NodeId,
    ) -> oxide_batch::BoxFuture<'a, Result<Option<oxide_batch::StepExecution>, RepositoryError>>
    {
        self.inner.flow_step_execution(job_execution_id, node_id)
    }

    fn get_flow_decision(
        &mut self,
        id: oxide_batch::FlowDecisionId,
    ) -> oxide_batch::BoxFuture<'_, Result<Option<oxide_batch::FlowDecision>, RepositoryError>>
    {
        self.inner.get_flow_decision(id)
    }

    fn fork_source_step_states(
        &mut self,
        source_execution_id: oxide_batch::JobExecutionId,
    ) -> oxide_batch::BoxFuture<'_, Result<Vec<oxide_batch::FlowStepState>, RepositoryError>> {
        self.inner.fork_source_step_states(source_execution_id)
    }

    fn commit<'a>(self: Box<Self>) -> oxide_batch::BoxFuture<'a, Result<(), RepositoryError>>
    where
        Self: 'a,
    {
        if self.fault == Fault::AmbiguousCommit {
            return Box::pin(async { Err(RepositoryError::CommitOutcomeUnknown) });
        }
        self.inner.commit()
    }

    fn rollback<'a>(self: Box<Self>) -> oxide_batch::BoxFuture<'a, Result<(), RepositoryError>>
    where
        Self: 'a,
    {
        self.inner.rollback()
    }
}

#[test]
fn memory_purge_age_uses_stored_update_time_matching_projection() -> Result<(), Box<dyn Error>> {
    let clock = Arc::new(ContractClock::new(1_700_000_000_000));
    let first_id = NonZeroU64::new(1).ok_or(RepositoryError::Unavailable)?;
    let repository = InMemoryJobRepository::new(
        Arc::clone(&clock) as _,
        Arc::new(DeterministicIds::new(first_id)),
    );
    let explorer = InMemoryExplorer::new(&repository);
    let retention = RetentionService::new(repository.clone(), Arc::clone(&clock) as _);
    let job = JobName::new("memory_purge_stop_age")?;
    let key = key_named(job.as_str(), "stop-age")?;
    let definition = DefinitionIdentity::tasklet(
        &job,
        &StepName::new("only")?,
        DefinitionRevision::new("v1")?,
        &ComponentRevision::new("tasklet-v1")?,
    )?;

    let mut setup = block_on(repository.begin())?;
    let instance = block_on(setup.select_or_create_job_instance(&key))?
        .instance()
        .clone();
    let created = block_on(setup.create_job_execution_with_definition(instance.id(), &definition))?;
    let started = block_on(setup.transition_job_execution(
        created.id(),
        created.version(),
        LifecycleTransition::new(BatchStatus::Started, clock.now()),
    ))?;
    let completed = block_on(setup.transition_job_execution(
        started.id(),
        started.version(),
        LifecycleTransition::new(BatchStatus::Completed, clock.now()),
    ))?;
    block_on(setup.commit())?;

    // Advance past minimum_age and capture an eligible purge plan.
    clock.advance(Duration::from_hours(2));
    let request = PurgePlanRequest::new(
        job,
        TerminalStatusSet::all(),
        Duration::from_hours(1),
        PurgeBatchBound::new(10)?,
    )?;
    let plan = block_on(retention.plan_purge(&request))?;
    assert_eq!(plan.candidates().len(), 1);
    assert_eq!(plan.candidates()[0].job_execution_id(), completed.id());

    // Direct request_execution_stop advances execution_updated_at (projection time).
    let stop_time = clock.now();
    let actor = ActorRef::new("operator:one")?;
    let mut stop_unit = block_on(repository.begin())?;
    block_on(stop_unit.request_execution_stop(
        completed.id(),
        completed.version(),
        &actor,
        stop_time,
    ))?;
    block_on(stop_unit.commit())?;

    let projection =
        block_on(explorer.execution(completed.id()))?.ok_or(RepositoryError::Unavailable)?;
    assert_eq!(projection.updated_at(), stop_time);

    // Survey and apply must both agree with the projection's updated_at.
    let resampled = block_on(retention.plan_purge(&request))?;
    assert_eq!(resampled.candidates(), []);

    let apply_result = block_on(retention.apply_purge(
        OperationId::new("stop-age-apply")?,
        actor,
        ReasonCode::new("AGE_CHECK")?,
        &plan,
    ));
    assert!(matches!(
        apply_result,
        Err(RetentionError::RetentionPlanStale)
    ));
    assert!(block_on(explorer.execution(completed.id()))?.is_some());
    Ok(())
}

#[test]
fn memory_backdated_stop_request_preserves_later_update_time() -> Result<(), Box<dyn Error>> {
    let clock = Arc::new(ContractClock::new(1_700_000_000_000));
    let first_id = NonZeroU64::new(1).ok_or(RepositoryError::Unavailable)?;
    let repository = InMemoryJobRepository::new(
        Arc::clone(&clock) as _,
        Arc::new(DeterministicIds::new(first_id)),
    );
    let explorer = InMemoryExplorer::new(&repository);
    let retention = RetentionService::new(repository.clone(), Arc::clone(&clock) as _);
    let job = JobName::new("memory_backdated_stop_age")?;
    let key = key_named(job.as_str(), "backdated")?;
    let definition = DefinitionIdentity::tasklet(
        &job,
        &StepName::new("only")?,
        DefinitionRevision::new("v1")?,
        &ComponentRevision::new("tasklet-v1")?,
    )?;

    let t0 = clock.now();
    let completed_at = t0 + Duration::from_mins(100);
    let backdated_stop = t0 + Duration::from_mins(10);
    let mut setup = block_on(repository.begin())?;
    let instance = block_on(setup.select_or_create_job_instance(&key))?
        .instance()
        .clone();
    let created = block_on(setup.create_job_execution_with_definition(instance.id(), &definition))?;
    let started = block_on(setup.transition_job_execution(
        created.id(),
        created.version(),
        LifecycleTransition::new(BatchStatus::Started, completed_at),
    ))?;
    let completed = block_on(setup.transition_job_execution(
        started.id(),
        started.version(),
        LifecycleTransition::new(BatchStatus::Completed, completed_at),
    ))?;
    block_on(setup.commit())?;

    let actor = ActorRef::new("operator:one")?;
    let mut stop_unit = block_on(repository.begin())?;
    block_on(stop_unit.request_execution_stop(
        completed.id(),
        completed.version(),
        &actor,
        backdated_stop,
    ))?;
    block_on(stop_unit.commit())?;

    let projection =
        block_on(explorer.execution(completed.id()))?.ok_or(RepositoryError::Unavailable)?;
    assert_eq!(projection.updated_at(), completed_at);

    // At t0 + 150m with minimum_age = 60m, only 50m elapsed since completion
    // (whereas 140m would have elapsed since the backdated stop request).
    clock.advance(Duration::from_mins(150));
    let request = PurgePlanRequest::new(
        job,
        TerminalStatusSet::all(),
        Duration::from_hours(1),
        PurgeBatchBound::new(10)?,
    )?;
    let survey = block_on(retention.plan_purge(&request))?;
    assert_eq!(survey.candidates(), []);

    let crafted = oxide_batch::PurgePlan::new(
        request,
        oxide_batch::PurgeSurvey::new(
            vec![oxide_batch::PurgeCandidate::new(
                instance.id(),
                completed.id(),
                completed.version(),
            )],
            oxide_batch::PurgeCounts::default(),
        ),
    );
    let apply_result = block_on(retention.apply_purge(
        OperationId::new("backdated-stop-apply")?,
        actor,
        ReasonCode::new("AGE_CHECK")?,
        &crafted,
    ));
    assert!(matches!(
        apply_result,
        Err(RetentionError::RetentionPlanStale)
    ));
    assert!(block_on(explorer.execution(completed.id()))?.is_some());
    Ok(())
}

#[test]
fn memory_purge_survey_handles_long_blocked_restart_chain_linearly() -> Result<(), Box<dyn Error>> {
    let clock = Arc::new(ContractClock::new(1_700_000_000_000));
    let first_id = NonZeroU64::new(1).ok_or(RepositoryError::Unavailable)?;
    let repository = InMemoryJobRepository::new(
        Arc::clone(&clock) as _,
        Arc::new(DeterministicIds::new(first_id)),
    );
    let retention = RetentionService::new(repository.clone(), Arc::clone(&clock) as _);
    let job = JobName::new("memory_long_chain_purge")?;
    let chain_key = key_named(job.as_str(), "chain")?;
    let other_key = key_named(job.as_str(), "standalone")?;
    let definition = DefinitionIdentity::tasklet(
        &job,
        &StepName::new("only")?,
        DefinitionRevision::new("v1")?,
        &ComponentRevision::new("tasklet-v1")?,
    )?;

    let old_time = clock.now();
    let mut setup = block_on(repository.begin())?;
    let chain_instance = block_on(setup.select_or_create_job_instance(&chain_key))?
        .instance()
        .clone();
    for _ in 0..249 {
        let exec =
            block_on(setup.create_job_execution_with_definition(chain_instance.id(), &definition))?;
        let started = block_on(setup.transition_job_execution(
            exec.id(),
            exec.version(),
            LifecycleTransition::new(BatchStatus::Started, old_time),
        ))?;
        block_on(setup.transition_job_execution(
            started.id(),
            started.version(),
            LifecycleTransition::new(BatchStatus::Stopped, old_time),
        ))?;
    }
    let other_instance = block_on(setup.select_or_create_job_instance(&other_key))?
        .instance()
        .clone();
    let other_exec =
        block_on(setup.create_job_execution_with_definition(other_instance.id(), &definition))?;
    let other_started = block_on(setup.transition_job_execution(
        other_exec.id(),
        other_exec.version(),
        LifecycleTransition::new(BatchStatus::Started, old_time),
    ))?;
    let other_completed = block_on(setup.transition_job_execution(
        other_started.id(),
        other_started.version(),
        LifecycleTransition::new(BatchStatus::Completed, old_time),
    ))?;
    block_on(setup.commit())?;

    // Advance past minimum_age, then add a fresh 250th Stopped attempt on the chain.
    clock.advance(Duration::from_hours(2));
    let mut latest_unit = block_on(repository.begin())?;
    let tail = block_on(
        latest_unit.create_job_execution_with_definition(chain_instance.id(), &definition),
    )?;
    let tail_started = block_on(latest_unit.transition_job_execution(
        tail.id(),
        tail.version(),
        LifecycleTransition::new(BatchStatus::Started, clock.now()),
    ))?;
    block_on(latest_unit.transition_job_execution(
        tail_started.id(),
        tail_started.version(),
        LifecycleTransition::new(BatchStatus::Stopped, clock.now()),
    ))?;
    block_on(latest_unit.commit())?;

    let request = PurgePlanRequest::new(
        job,
        TerminalStatusSet::all(),
        Duration::from_hours(1),
        PurgeBatchBound::new(10)?,
    )?;
    let plan = block_on(retention.plan_purge(&request))?;
    assert_eq!(plan.candidates().len(), 1);
    assert_eq!(
        plan.candidates()[0].job_execution_id(),
        other_completed.id()
    );
    Ok(())
}

#[test]
fn memory_flow_decision_citing_later_execution_step_protects_from_purge_and_cycles()
-> Result<(), Box<dyn Error>> {
    let clock = Arc::new(ContractClock::new(1_700_000_000_000));
    let first_id = NonZeroU64::new(1).ok_or(RepositoryError::Unavailable)?;
    let repository = InMemoryJobRepository::new(
        Arc::clone(&clock) as _,
        Arc::new(DeterministicIds::new(first_id)),
    );
    let retention = RetentionService::new(repository.clone(), Arc::clone(&clock) as _);
    let job = JobName::new("memory_flow_step_citation")?;
    let node = NodeId::new("only")?;
    let step_name = StepName::new("only")?;
    let compiled = FlowGraph::new(node.clone())
        .with_node(FlowNode::step(StepNode::new(
            node.clone(),
            step_name.clone(),
            StepComponents::Tasklet(ComponentRevision::new("tasklet-v1")?),
        )))
        .with_sequence(node.clone(), FlowTarget::Terminal(TerminalKind::Complete))?
        .compile(&job, DefinitionRevision::new("v1")?)?;
    let definition = compiled.definition_identity().clone();
    let fingerprint = *compiled.fingerprint();
    let t0 = clock.now();

    // Case 1 (cycle): E1 (Failed) -> E2 (Completed, step S2) plus E1-owned
    // flow decision citing S2.
    let key_cyc = key_named(job.as_str(), "cyclic")?;
    let key_free = key_named(job.as_str(), "free")?;
    let key_na = key_named(job.as_str(), "nonatomic")?;
    let mut setup = block_on(repository.begin())?;
    let inst_cyc = block_on(setup.select_or_create_job_instance(&key_cyc))?
        .instance()
        .clone();
    let e1 = block_on(setup.create_job_execution_with_definition(inst_cyc.id(), &definition))?;
    let e1 = block_on(setup.transition_job_execution(
        e1.id(),
        e1.version(),
        LifecycleTransition::new(BatchStatus::Started, t0),
    ))?;
    let e1 = block_on(setup.transition_job_execution(
        e1.id(),
        e1.version(),
        LifecycleTransition::failed(
            t0,
            FailureSummary::new(FailureCategory::UserComponent, FailureId::new(1)?),
        ),
    ))?;
    let e2 = block_on(setup.create_job_execution_with_definition(inst_cyc.id(), &definition))?;
    let s2 = block_on(setup.create_step_execution(e2.id(), &step_name))?;
    let s2 = block_on(setup.transition_step_execution(
        s2.id(),
        s2.version(),
        LifecycleTransition::new(BatchStatus::Started, t0),
    ))?;
    let s2 = block_on(setup.transition_step_execution(
        s2.id(),
        s2.version(),
        LifecycleTransition::new(BatchStatus::Completed, t0),
    ))?;
    let e2 = block_on(setup.transition_job_execution(
        e2.id(),
        e2.version(),
        LifecycleTransition::new(BatchStatus::Started, t0),
    ))?;
    let e2 = block_on(setup.transition_job_execution(
        e2.id(),
        e2.version(),
        LifecycleTransition::new(BatchStatus::Completed, t0),
    ))?;
    let cyc_decision = FlowDecisionRequest::new(
        e1.id(),
        FlowDecisionSequence::new(1)?,
        node.clone(),
        Some(s2.id()),
        FlowTransitionKind::StepExit,
        ExitCode::new("COMPLETED")?,
        FlowTarget::Terminal(TerminalKind::Complete),
        fingerprint,
        [1_u8; 32],
        None,
        t0,
    );
    block_on(setup.append_flow_decision(&cyc_decision))?;

    // Standalone eligible E3 (Completed) with same-execution decision citing S3.
    let inst_free = block_on(setup.select_or_create_job_instance(&key_free))?
        .instance()
        .clone();
    let e3 = block_on(setup.create_job_execution_with_definition(inst_free.id(), &definition))?;
    let s3 = block_on(setup.create_step_execution(e3.id(), &step_name))?;
    let s3 = block_on(setup.transition_step_execution(
        s3.id(),
        s3.version(),
        LifecycleTransition::new(BatchStatus::Started, t0),
    ))?;
    let s3 = block_on(setup.transition_step_execution(
        s3.id(),
        s3.version(),
        LifecycleTransition::new(BatchStatus::Completed, t0),
    ))?;
    let e3 = block_on(setup.transition_job_execution(
        e3.id(),
        e3.version(),
        LifecycleTransition::new(BatchStatus::Started, t0),
    ))?;
    let e3 = block_on(setup.transition_job_execution(
        e3.id(),
        e3.version(),
        LifecycleTransition::new(BatchStatus::Completed, t0),
    ))?;
    let self_decision = FlowDecisionRequest::new(
        e3.id(),
        FlowDecisionSequence::new(1)?,
        node.clone(),
        Some(s3.id()),
        FlowTransitionKind::StepExit,
        ExitCode::new("COMPLETED")?,
        FlowTarget::Terminal(TerminalKind::Complete),
        fingerprint,
        [2_u8; 32],
        None,
        t0,
    );
    block_on(setup.append_flow_decision(&self_decision))?;

    // Case 2 (non-atomic): E4 (Stopped, step S4) -> E5 (Stopped) with E5 citing S4.
    let inst_na = block_on(setup.select_or_create_job_instance(&key_na))?
        .instance()
        .clone();
    let e4 = block_on(setup.create_job_execution_with_definition(inst_na.id(), &definition))?;
    let s4 = block_on(setup.create_step_execution(e4.id(), &step_name))?;
    let s4 = block_on(setup.transition_step_execution(
        s4.id(),
        s4.version(),
        LifecycleTransition::new(BatchStatus::Started, t0),
    ))?;
    let s4 = block_on(setup.transition_step_execution(
        s4.id(),
        s4.version(),
        LifecycleTransition::new(BatchStatus::Stopped, t0),
    ))?;
    let e4 = block_on(setup.transition_job_execution(
        e4.id(),
        e4.version(),
        LifecycleTransition::new(BatchStatus::Started, t0),
    ))?;
    let e4 = block_on(setup.transition_job_execution(
        e4.id(),
        e4.version(),
        LifecycleTransition::new(BatchStatus::Stopped, t0),
    ))?;
    let e5 = block_on(setup.create_job_execution_with_definition(inst_na.id(), &definition))?;
    let e5 = block_on(setup.transition_job_execution(
        e5.id(),
        e5.version(),
        LifecycleTransition::new(BatchStatus::Started, t0),
    ))?;
    let e5 = block_on(setup.transition_job_execution(
        e5.id(),
        e5.version(),
        LifecycleTransition::new(BatchStatus::Stopped, t0),
    ))?;
    let na_decision = FlowDecisionRequest::new(
        e5.id(),
        FlowDecisionSequence::new(1)?,
        node,
        Some(s4.id()),
        FlowTransitionKind::StepExit,
        ExitCode::new("COMPLETED")?,
        FlowTarget::Terminal(TerminalKind::Complete),
        fingerprint,
        [3_u8; 32],
        None,
        t0,
    );
    block_on(setup.append_flow_decision(&na_decision))?;
    block_on(setup.commit())?;

    clock.advance(Duration::from_hours(2));
    let req_ten = PurgePlanRequest::new(
        job.clone(),
        TerminalStatusSet::all(),
        Duration::from_hours(1),
        PurgeBatchBound::new(10)?,
    )?;
    // Cyclic {E1, E2} and cited-source E4 must be excluded; {E3, E5} selected.
    let plan = block_on(retention.plan_purge(&req_ten))?;
    let planned_ids = plan
        .candidates()
        .iter()
        .map(oxide_batch::PurgeCandidate::job_execution_id)
        .collect::<Vec<_>>();
    assert_eq!(planned_ids.len(), 2, "got {planned_ids:?}");
    assert!(planned_ids.contains(&e3.id()));
    assert!(planned_ids.contains(&e5.id()));
    assert!(!planned_ids.contains(&e1.id()));
    assert!(!planned_ids.contains(&e2.id()));
    assert!(!planned_ids.contains(&e4.id()));

    // Crafted stale plans targeting [E2], [E1, E2], or [E4] alone must fail closed.
    let actor = ActorRef::new("operator:flow-cite")?;
    let reason = ReasonCode::new("FLOW_CITE")?;
    for (op, candidates) in [
        (
            "flow-cite-e2",
            vec![oxide_batch::PurgeCandidate::new(
                inst_cyc.id(),
                e2.id(),
                e2.version(),
            )],
        ),
        (
            "flow-cite-cyc",
            vec![
                oxide_batch::PurgeCandidate::new(inst_cyc.id(), e1.id(), e1.version()),
                oxide_batch::PurgeCandidate::new(inst_cyc.id(), e2.id(), e2.version()),
            ],
        ),
        (
            "flow-cite-e4",
            vec![oxide_batch::PurgeCandidate::new(
                inst_na.id(),
                e4.id(),
                e4.version(),
            )],
        ),
    ] {
        let crafted = oxide_batch::PurgePlan::new(
            req_ten.clone(),
            oxide_batch::PurgeSurvey::new(candidates, oxide_batch::PurgeCounts::default()),
        );
        let result = block_on(retention.apply_purge(
            OperationId::new(op)?,
            actor.clone(),
            reason.clone(),
            &crafted,
        ));
        assert!(
            matches!(result, Err(RetentionError::RetentionPlanStale)),
            "{op}: expected RetentionPlanStale, got {result:?}"
        );
    }

    // Applying the valid plan removes E3 + E5 cleanly; E1, E2, S2, E4, S4 survive.
    let report =
        block_on(retention.apply_purge(OperationId::new("flow-cite-ok")?, actor, reason, &plan))?;
    assert_eq!(report.counts().job_executions(), 2);
    let mut verify = block_on(repository.begin())?;
    assert!(block_on(verify.get_job_execution(e1.id()))?.is_some());
    assert!(block_on(verify.get_job_execution(e2.id()))?.is_some());
    assert!(block_on(verify.get_step_execution(s2.id()))?.is_some());
    assert!(block_on(verify.get_job_execution(e4.id()))?.is_some());
    assert!(block_on(verify.get_step_execution(s4.id()))?.is_some());
    block_on(verify.rollback())?;
    Ok(())
}

#[test]
fn memory_purge_clears_surviving_flow_decision_reuse_citation() -> Result<(), Box<dyn Error>> {
    let clock = Arc::new(ContractClock::new(1_700_000_000_000));
    let first_id = NonZeroU64::new(1).ok_or(RepositoryError::Unavailable)?;
    let repository = InMemoryJobRepository::new(
        Arc::clone(&clock) as _,
        Arc::new(DeterministicIds::new(first_id)),
    );
    let retention = RetentionService::new(repository.clone(), Arc::clone(&clock) as _);
    let job = JobName::new("memory_flow_reuse_clear")?;
    let node = NodeId::new("only")?;
    let step_name = StepName::new("only")?;
    let compiled = FlowGraph::new(node.clone())
        .with_node(FlowNode::step(StepNode::new(
            node.clone(),
            step_name.clone(),
            StepComponents::Tasklet(ComponentRevision::new("tasklet-v1")?),
        )))
        .with_sequence(node.clone(), FlowTarget::Terminal(TerminalKind::Complete))?
        .compile(&job, DefinitionRevision::new("v1")?)?;
    let definition = compiled.definition_identity().clone();
    let fingerprint = *compiled.fingerprint();
    let t0 = clock.now();

    let key = key_named(job.as_str(), "reuse-clear")?;
    let mut setup = block_on(repository.begin())?;
    let instance = block_on(setup.select_or_create_job_instance(&key))?
        .instance()
        .clone();
    let e1 = block_on(setup.create_job_execution_with_definition(instance.id(), &definition))?;
    let s1 = block_on(setup.create_step_execution(e1.id(), &step_name))?;
    let s1 = block_on(setup.transition_step_execution(
        s1.id(),
        s1.version(),
        LifecycleTransition::new(BatchStatus::Started, t0),
    ))?;
    let s1 = block_on(setup.transition_step_execution(
        s1.id(),
        s1.version(),
        LifecycleTransition::new(BatchStatus::Completed, t0),
    ))?;
    let e1 = block_on(setup.transition_job_execution(
        e1.id(),
        e1.version(),
        LifecycleTransition::new(BatchStatus::Started, t0),
    ))?;
    let e1 = block_on(setup.transition_job_execution(
        e1.id(),
        e1.version(),
        LifecycleTransition::new(BatchStatus::Stopped, t0),
    ))?;
    let e2 = block_on(setup.create_job_execution_with_definition(instance.id(), &definition))?;
    let s2 = block_on(setup.create_step_execution(e2.id(), &step_name))?;
    let s2 = block_on(setup.transition_step_execution(
        s2.id(),
        s2.version(),
        LifecycleTransition::new(BatchStatus::Started, t0),
    ))?;
    let s2 = block_on(setup.transition_step_execution(
        s2.id(),
        s2.version(),
        LifecycleTransition::new(BatchStatus::Completed, t0),
    ))?;
    let e2 = block_on(setup.transition_job_execution(
        e2.id(),
        e2.version(),
        LifecycleTransition::new(BatchStatus::Started, t0),
    ))?;
    let e2 = block_on(setup.transition_job_execution(
        e2.id(),
        e2.version(),
        LifecycleTransition::new(BatchStatus::Stopped, t0),
    ))?;
    let d2_req = FlowDecisionRequest::new(
        e2.id(),
        FlowDecisionSequence::new(1)?,
        node.clone(),
        Some(s2.id()),
        FlowTransitionKind::StepExit,
        ExitCode::new("COMPLETED")?,
        FlowTarget::Terminal(TerminalKind::Complete),
        fingerprint,
        [4_u8; 32],
        None,
        t0,
    );
    let d2 = block_on(setup.append_flow_decision(&d2_req))?;
    let d1_req = FlowDecisionRequest::new(
        e1.id(),
        FlowDecisionSequence::new(1)?,
        node,
        Some(s1.id()),
        FlowTransitionKind::CompletedStepReuse,
        ExitCode::new("COMPLETED")?,
        FlowTarget::Terminal(TerminalKind::Complete),
        fingerprint,
        [4_u8; 32],
        Some(d2.id()),
        t0,
    );
    let d1 = block_on(setup.append_flow_decision(&d1_req))?;
    block_on(setup.commit())?;

    clock.advance(Duration::from_hours(2));
    let req = PurgePlanRequest::new(
        job,
        TerminalStatusSet::all(),
        Duration::from_hours(1),
        PurgeBatchBound::new(1)?,
    )?;
    let plan = block_on(retention.plan_purge(&req))?;
    assert_eq!(plan.candidates().len(), 1);
    assert_eq!(plan.candidates()[0].job_execution_id(), e2.id());
    block_on(retention.apply_purge(
        OperationId::new("flow-reuse-clear")?,
        ActorRef::new("operator:reuse")?,
        ReasonCode::new("REUSE_CLEAR")?,
        &plan,
    ))?;

    let mut verify = block_on(repository.begin())?;
    assert!(block_on(verify.get_flow_decision(d2.id()))?.is_none());
    let surviving =
        block_on(verify.get_flow_decision(d1.id()))?.ok_or(RepositoryError::Unavailable)?;
    assert_eq!(surviving.reused_decision_id(), None);
    block_on(verify.rollback())?;
    Ok(())
}

#[test]
fn memory_restart_step_partition_plan_rejects_source_not_preceding_target()
-> Result<(), Box<dyn Error>> {
    let clock = Arc::new(ContractClock::new(1_700_000_000_000));
    let first_id = NonZeroU64::new(1).ok_or(RepositoryError::Unavailable)?;
    let repository = InMemoryJobRepository::new(
        Arc::clone(&clock) as _,
        Arc::new(DeterministicIds::new(first_id)),
    );
    let job = JobName::new("memory_partition_order")?;
    let step_name = StepName::new("only")?;
    let definition = DefinitionIdentity::tasklet(
        &job,
        &step_name,
        DefinitionRevision::new("v1")?,
        &ComponentRevision::new("tasklet-v1")?,
    )?;
    let key = key_named(job.as_str(), "order")?;
    let t0 = clock.now();
    let context_bytes = serde_json::to_vec(&serde_json::json!({
        "format": "oxide-batch.execution-context",
        "format_version": 1,
        "schema": "partition.state",
        "schema_version": 1,
        "payload": { "cursor": "alpha" }
    }))?;
    let context = ExecutionContext::from_json(&context_bytes, StateLimits::default())?;
    let entry = PartitionPlanEntry::new(PartitionKey::new("p0")?, context)?;

    let mut unit = block_on(repository.begin())?;
    let instance = block_on(unit.select_or_create_job_instance(&key))?
        .instance()
        .clone();
    let e1 = block_on(unit.create_job_execution_with_definition(instance.id(), &definition))?;
    let s1 = block_on(unit.create_step_execution(e1.id(), &step_name))?;
    let s1 = block_on(unit.transition_step_execution(
        s1.id(),
        s1.version(),
        LifecycleTransition::new(BatchStatus::Started, t0),
    ))?;
    let e1 = block_on(unit.transition_job_execution(
        e1.id(),
        e1.version(),
        LifecycleTransition::new(BatchStatus::Started, t0),
    ))?;
    let _e1 = block_on(unit.transition_job_execution(
        e1.id(),
        e1.version(),
        LifecycleTransition::new(BatchStatus::Stopped, t0),
    ))?;

    let e2 = block_on(unit.create_job_execution_with_definition(instance.id(), &definition))?;
    let s2 = block_on(unit.create_step_execution(e2.id(), &step_name))?;
    let s2 = block_on(unit.transition_step_execution(
        s2.id(),
        s2.version(),
        LifecycleTransition::new(BatchStatus::Started, t0),
    ))?;
    block_on(unit.create_step_partition_plan(s2.id(), std::slice::from_ref(&entry)))?;
    let _s2 = block_on(unit.transition_step_execution(
        s2.id(),
        s2.version(),
        LifecycleTransition::new(BatchStatus::Stopped, t0),
    ))?;
    let e2 = block_on(unit.transition_job_execution(
        e2.id(),
        e2.version(),
        LifecycleTransition::new(BatchStatus::Started, t0),
    ))?;
    let _e2 = block_on(unit.transition_job_execution(
        e2.id(),
        e2.version(),
        LifecycleTransition::new(BatchStatus::Stopped, t0),
    ))?;

    // Copying later attempt S2 into earlier attempt S1 must fail closed.
    let err = block_on(unit.restart_step_partition_plan(s2.id(), s1.id()));
    assert_eq!(err, Err(RepositoryError::PartitionStateCorrupt));
    block_on(unit.rollback())?;
    Ok(())
}
