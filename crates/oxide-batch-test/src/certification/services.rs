//! Operator, explorer, and retention contract cases shared by every backend.
//!
//! The cases below are the named M4 scenarios for `REPO-EXPLORE-001`,
//! `REPO-OPERATOR-001`, `REPO-RETENTION-001`, and the M4 `LIFE-ABANDON-001`
//! and `LIFE-STOP-001` slices. They observe only the public service surface,
//! so an adapter cannot pass them by exposing durable internals.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use oxide_batch::{
    ActorRef, BatchStatus, Clock, ComponentRevision, CursorError, DefinitionIdentity,
    DefinitionRevision, ExecutionVersion, ExplorerError, ExplorerRepository, FailureCategory,
    FailureId, FailureSummary, JobExecution, JobExecutionId, JobExplorer, JobInstanceId,
    JobInstanceKey, JobName, JobOperator, JobParameter, JobParameters, JobRepository,
    LifecycleTransition, OperationId, OperatorError, OperatorOutcomeClass, OperatorRejection,
    OperatorRequest, PageRequest, PageSize, ParameterName, ParameterRole, ParameterValue,
    PurgeBatchBound, PurgeCandidate, PurgePlan, PurgePlanRequest, PurgeSurvey, ReasonCode,
    RepositoryError, RetentionOutcome, RetentionService, StepName, TerminalStatusSet,
};

use super::{RepositoryContractFailure, ensure};

/// A deterministic, explicitly advanced facade clock.
pub struct ContractClock {
    millis: AtomicU64,
}

impl ContractClock {
    /// Starts the clock at a fixed instant after the epoch.
    #[must_use]
    pub const fn new(millis: u64) -> Self {
        Self {
            millis: AtomicU64::new(millis),
        }
    }

    /// Advances the clock by an explicit duration.
    pub fn advance(&self, step: Duration) {
        let millis = u64::try_from(step.as_millis()).unwrap_or(u64::MAX);
        self.millis.fetch_add(millis, Ordering::Relaxed);
    }

    /// Moves the clock backward by an explicit duration (saturating at epoch).
    pub fn regress(&self, step: Duration) {
        let millis = u64::try_from(step.as_millis()).unwrap_or(u64::MAX);
        let _ = self
            .millis
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                Some(current.saturating_sub(millis))
            });
    }
}

impl Clock for ContractClock {
    fn now(&self) -> SystemTime {
        UNIX_EPOCH + Duration::from_millis(self.millis.load(Ordering::Relaxed))
    }
}

/// One backend under test and the clock that drives it.
pub struct ServiceBackend<R, S> {
    /// The metadata repository the operator and retention services bind to.
    pub repository: R,
    /// The bounded read port the explorer binds to.
    pub explorer: S,
    /// The facade clock shared by the backend and the test.
    pub clock: Arc<ContractClock>,
}

/// Runs the bounded explorer-query capability contract.
///
/// Explorer certification seeds only mandatory core repository state; it does
/// not require operator-audit or any other optional repository capability.
/// Adapters may omit this group when they do not claim the corresponding
/// explorer surface; unsupported reads remain fail-closed at the port.
///
/// # Errors
///
/// Returns [`RepositoryContractFailure`] when any explorer case differs from
/// the accepted public semantics.
pub async fn run_explorer_contract<R, S, F, Fut>(
    backend: &'static str,
    mut factory: F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    keyset_traversal_returns_each_row_once(backend, &mut factory).await?;
    rows_created_after_traversal_start_are_not_returned(backend, &mut factory).await?;
    cursor_rejects_a_different_query_or_filter(backend, &mut factory).await?;
    corrupt_cursor_checksum_is_rejected(backend, &mut factory).await?;
    page_and_response_bounds_are_enforced(backend, &mut factory).await?;
    projection_excludes_parameter_and_context_values(backend, &mut factory).await
}

/// Runs operator idempotency and lifecycle-control capability contracts.
///
/// This group covers audited operation identity, stale compare-and-swap,
/// abandon/restart behavior, and durable stop control.
///
/// # Errors
///
/// Returns [`RepositoryContractFailure`] when any operator/control case differs
/// from the accepted public semantics.
pub async fn run_operator_control_contract<R, S, F, Fut>(
    backend: &'static str,
    mut factory: F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    replayed_operation_id_returns_the_recorded_outcome(backend, &mut factory).await?;
    operation_id_reuse_with_a_different_digest_is_rejected(backend, &mut factory).await?;
    operator_request_and_effect_commit_together(backend, &mut factory).await?;
    rejected_action_is_audited_without_an_effect(backend, &mut factory).await?;
    stale_expected_version_loses_the_compare_and_swap(backend, &mut factory).await?;
    abandon_requires_a_stopped_failed_or_recovered_execution(backend, &mut factory).await?;
    repeat_abandon_changes_nothing(backend, &mut factory).await?;
    abandoned_execution_rejects_restart(backend, &mut factory).await?;
    stop_on_a_stopping_or_terminal_execution_changes_nothing(backend, &mut factory).await
}

/// Runs retention/hold/purge capability contracts.
///
/// Adapters that do not declare retention purge should not run this group.
///
/// # Errors
///
/// Returns [`RepositoryContractFailure`] when any retention case differs from
/// the accepted public semantics.
pub async fn run_retention_contract<R, S, F, Fut>(
    backend: &'static str,
    mut factory: F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    held_instance_is_never_purged(backend, &mut factory).await?;
    running_stopping_or_unknown_execution_is_never_purged(backend, &mut factory).await?;
    stale_plan_digest_rejects_apply_without_deleting(backend, &mut factory).await?;
    purge_deletes_in_instance_owned_order_within_batch_bounds(backend, &mut factory).await?;
    interrupted_purge_leaves_completed_batches_durable(backend, &mut factory).await?;
    age_regression_rejects_stale_plan_without_deleting(backend, &mut factory).await?;
    mismatched_job_or_instance_binding_rejects_apply_without_deleting(backend, &mut factory)
        .await?;
    retained_restart_successor_prevents_predecessor_purge_without_starving_bounded_batch(
        backend,
        &mut factory,
    )
    .await
}

/// Runs every service contract group used by the in-memory and `PostgreSQL`
/// reference adapters.
///
/// This aggregate is a full-capability equivalence/control suite, not the
/// minimum portable adapter contract.
///
/// # Errors
///
/// Returns [`RepositoryContractFailure`] when any included case differs from
/// the accepted public semantics.
pub async fn run_full_service_contract<R, S, F, Fut>(
    backend: &'static str,
    mut factory: F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    keyset_traversal_returns_each_row_once(backend, &mut factory).await?;
    rows_created_after_traversal_start_are_not_returned(backend, &mut factory).await?;
    cursor_rejects_a_different_query_or_filter(backend, &mut factory).await?;
    corrupt_cursor_checksum_is_rejected(backend, &mut factory).await?;
    page_and_response_bounds_are_enforced(backend, &mut factory).await?;
    projection_excludes_parameter_and_context_values(backend, &mut factory).await?;
    replayed_operation_id_returns_the_recorded_outcome(backend, &mut factory).await?;
    operation_id_reuse_with_a_different_digest_is_rejected(backend, &mut factory).await?;
    operator_request_and_effect_commit_together(backend, &mut factory).await?;
    rejected_action_is_audited_without_an_effect(backend, &mut factory).await?;
    stale_expected_version_loses_the_compare_and_swap(backend, &mut factory).await?;
    abandon_requires_a_stopped_failed_or_recovered_execution(backend, &mut factory).await?;
    repeat_abandon_changes_nothing(backend, &mut factory).await?;
    abandoned_execution_rejects_restart(backend, &mut factory).await?;
    stop_on_a_stopping_or_terminal_execution_changes_nothing(backend, &mut factory).await?;
    held_instance_is_never_purged(backend, &mut factory).await?;
    running_stopping_or_unknown_execution_is_never_purged(backend, &mut factory).await?;
    stale_plan_digest_rejects_apply_without_deleting(backend, &mut factory).await?;
    purge_deletes_in_instance_owned_order_within_batch_bounds(backend, &mut factory).await?;
    interrupted_purge_leaves_completed_batches_durable(backend, &mut factory).await?;
    age_regression_rejects_stale_plan_without_deleting(backend, &mut factory).await?;
    mismatched_job_or_instance_binding_rejects_apply_without_deleting(backend, &mut factory)
        .await?;
    retained_restart_successor_prevents_predecessor_purge_without_starving_bounded_batch(
        backend,
        &mut factory,
    )
    .await
}

const JOB: &str = "service_contract_job";
const OTHER_JOB: &str = "service_contract_other_job";
const SENTINEL: &str = "sentinel-parameter-value";

type CaseResult<T> = Result<T, RepositoryContractFailure>;

/// Builds a fresh case-scoped error mapper for any displayable failure.
macro_rules! at {
    ($backend:expr, $case:expr) => {
        |error| RepositoryContractFailure::new($backend, $case, error.to_string())
    };
}

struct Fixture<R, S> {
    repository: R,
    operator: JobOperator<R>,
    retention: RetentionService<R>,
    explorer: JobExplorer<S>,
    clock: Arc<ContractClock>,
}

async fn fixture<R, S, F, Fut>(
    backend: &'static str,
    case: &'static str,
    factory: &mut F,
) -> CaseResult<Fixture<R, S>>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    let clock = Arc::new(ContractClock::new(1_700_000_000_000));
    let backend_under_test = factory(Arc::clone(&clock))
        .await
        .map_err(at!(backend, case))?;
    let repository = backend_under_test.repository;
    Ok(Fixture {
        operator: JobOperator::new(
            repository.clone(),
            Arc::clone(&backend_under_test.clock) as _,
        ),
        retention: RetentionService::new(
            repository.clone(),
            Arc::clone(&backend_under_test.clock) as _,
        ),
        explorer: JobExplorer::new(backend_under_test.explorer),
        clock: backend_under_test.clock,
        repository,
    })
}

fn instance_key(
    job: &str,
    discriminator: &str,
) -> Result<JobInstanceKey, Box<dyn std::error::Error>> {
    let mut parameters = JobParameters::new();
    parameters.insert(
        ParameterName::new("run")?,
        JobParameter::new(
            ParameterValue::string(discriminator)?,
            ParameterRole::Identifying,
        ),
    )?;
    parameters.insert(
        ParameterName::new("secret")?,
        JobParameter::new(
            ParameterValue::string(SENTINEL)?,
            ParameterRole::NonIdentifying,
        ),
    )?;
    Ok(JobInstanceKey::new(JobName::new(job)?, &parameters))
}

fn definition(job: &str) -> Result<DefinitionIdentity, Box<dyn std::error::Error>> {
    Ok(DefinitionIdentity::tasklet(
        &JobName::new(job)?,
        &StepName::new("only")?,
        DefinitionRevision::new("v1")?,
        &ComponentRevision::new("tasklet-1")?,
    )?)
}

fn actor() -> Result<ActorRef, Box<dyn std::error::Error>> {
    Ok(ActorRef::new("operator:contract")?)
}

fn reason() -> Result<ReasonCode, Box<dyn std::error::Error>> {
    Ok(ReasonCode::new("CONTRACT_CASE")?)
}

async fn launch<R, S>(
    fixture: &Fixture<R, S>,
    job: &str,
    discriminator: &str,
    operation: &str,
) -> Result<JobExecution, Box<dyn std::error::Error>>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
{
    let request = OperatorRequest::launch(
        OperationId::new(operation)?,
        actor()?,
        instance_key(job, discriminator)?,
        definition(job)?,
    );
    let outcome = fixture.operator.execute(&request).await?;
    outcome
        .execution()
        .cloned()
        .ok_or_else(|| String::from("launch produced no execution").into())
}

async fn seed_core_launch<R, S>(
    fixture: &Fixture<R, S>,
    job: &str,
    discriminator: &str,
) -> Result<JobExecution, Box<dyn std::error::Error>>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
{
    let key = instance_key(job, discriminator)?;
    let definition = definition(job)?;
    let mut unit = fixture.repository.begin().await?;
    let instance = unit
        .select_or_create_job_instance(&key)
        .await?
        .instance()
        .clone();
    let execution = unit
        .create_job_execution_with_definition(instance.id(), &definition)
        .await?;
    unit.commit().await?;
    Ok(execution)
}

async fn transition<R, S>(
    fixture: &Fixture<R, S>,
    execution: &JobExecution,
    target: BatchStatus,
) -> Result<JobExecution, Box<dyn std::error::Error>>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
{
    let at = fixture.clock.now();
    let requested = if target == BatchStatus::Failed {
        LifecycleTransition::failed(
            at,
            FailureSummary::new(FailureCategory::UserComponent, FailureId::new(1)?),
        )
    } else {
        LifecycleTransition::new(target, at)
    };
    let mut unit = fixture.repository.begin().await?;
    let moved = unit
        .transition_job_execution(execution.id(), execution.version(), requested)
        .await?;
    unit.commit().await?;
    Ok(moved)
}

async fn finish<R, S>(
    fixture: &Fixture<R, S>,
    execution: &JobExecution,
    target: BatchStatus,
) -> Result<JobExecution, Box<dyn std::error::Error>>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
{
    let started = transition(fixture, execution, BatchStatus::Started).await?;
    transition(fixture, &started, target).await
}

async fn keyset_traversal_returns_each_row_once<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "keyset_traversal_returns_each_row_once";
    let fixture = fixture(backend, CASE, factory).await?;
    let mut expected = Vec::new();
    for index in 0..5 {
        let execution = seed_core_launch(&fixture, JOB, &format!("traversal-{index}"))
            .await
            .map_err(at!(backend, CASE))?;
        expected.push(execution.job_instance_id());
    }
    let observed = traverse_instances(&fixture, JOB, 2)
        .await
        .map_err(at!(backend, CASE))?;
    expected.sort_unstable();
    let mut sorted = observed.clone();
    sorted.sort_unstable();
    sorted.dedup();
    ensure(
        sorted == expected,
        backend,
        CASE,
        "traversal did not return every row exactly once",
    )?;
    ensure(
        observed.len() == sorted.len(),
        backend,
        CASE,
        "traversal repeated a row",
    )
}

async fn traverse_instances<R, S>(
    fixture: &Fixture<R, S>,
    job: &str,
    page_size: u16,
) -> Result<Vec<JobInstanceId>, Box<dyn std::error::Error>>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
{
    let name = JobName::new(job)?;
    let size = PageSize::new(page_size)?;
    let mut request = PageRequest::first(size);
    let mut observed = Vec::new();
    loop {
        let page = fixture.explorer.list_instances(&name, &request).await?;
        for row in page.rows() {
            observed.push(row.id());
        }
        match page.next_cursor() {
            Some(cursor) => request = PageRequest::resume(size, cursor.clone()),
            None => break,
        }
    }
    Ok(observed)
}

async fn rows_created_after_traversal_start_are_not_returned<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "rows_created_after_traversal_start_are_not_returned";
    let fixture = fixture(backend, CASE, factory).await?;
    for index in 0..3 {
        seed_core_launch(&fixture, JOB, &format!("ceiling-{index}"))
            .await
            .map_err(at!(backend, CASE))?;
    }
    let name = JobName::new(JOB).map_err(at!(backend, CASE))?;
    let size = PageSize::new(2).map_err(at!(backend, CASE))?;
    let first = fixture
        .explorer
        .list_instances(&name, &PageRequest::first(size))
        .await
        .map_err(at!(backend, CASE))?;
    let cursor = first
        .next_cursor()
        .cloned()
        .ok_or_else(|| String::from("first page carried no cursor"))
        .map_err(at!(backend, CASE))?;
    let late = seed_core_launch(&fixture, JOB, "ceiling-late")
        .await
        .map_err(at!(backend, CASE))?;
    let second = fixture
        .explorer
        .list_instances(&name, &PageRequest::resume(size, cursor))
        .await
        .map_err(at!(backend, CASE))?;
    let returned = second
        .rows()
        .iter()
        .any(|row| row.id() == late.job_instance_id());
    ensure(
        !returned,
        backend,
        CASE,
        "a row created after the traversal started was returned",
    )
}

async fn cursor_rejects_a_different_query_or_filter<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "cursor_rejects_a_different_query_or_filter";
    let fixture = fixture(backend, CASE, factory).await?;
    for index in 0..3 {
        seed_core_launch(&fixture, JOB, &format!("mismatch-{index}"))
            .await
            .map_err(at!(backend, CASE))?;
    }
    seed_core_launch(&fixture, OTHER_JOB, "mismatch-other")
        .await
        .map_err(at!(backend, CASE))?;
    let name = JobName::new(JOB).map_err(at!(backend, CASE))?;
    let other = JobName::new(OTHER_JOB).map_err(at!(backend, CASE))?;
    let size = PageSize::new(2).map_err(at!(backend, CASE))?;
    let page = fixture
        .explorer
        .list_instances(&name, &PageRequest::first(size))
        .await
        .map_err(at!(backend, CASE))?;
    let cursor = page
        .next_cursor()
        .cloned()
        .ok_or_else(|| String::from("first page carried no cursor"))
        .map_err(at!(backend, CASE))?;
    let filtered = fixture
        .explorer
        .list_instances(&other, &PageRequest::resume(size, cursor.clone()))
        .await;
    ensure(
        matches!(
            filtered,
            Err(ExplorerError::Cursor(CursorError::CursorQueryMismatch))
        ),
        backend,
        CASE,
        "a cursor from another filter was accepted",
    )?;
    let resized = PageSize::new(3).map_err(at!(backend, CASE))?;
    let sized = fixture
        .explorer
        .list_instances(&name, &PageRequest::resume(resized, cursor))
        .await;
    ensure(
        matches!(
            sized,
            Err(ExplorerError::Cursor(CursorError::CursorQueryMismatch))
        ),
        backend,
        CASE,
        "a cursor from another page size was accepted",
    )
}

async fn corrupt_cursor_checksum_is_rejected<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "corrupt_cursor_checksum_is_rejected";
    let fixture = fixture(backend, CASE, factory).await?;
    for index in 0..3 {
        seed_core_launch(&fixture, JOB, &format!("corrupt-{index}"))
            .await
            .map_err(at!(backend, CASE))?;
    }
    let name = JobName::new(JOB).map_err(at!(backend, CASE))?;
    let size = PageSize::new(2).map_err(at!(backend, CASE))?;
    let page = fixture
        .explorer
        .list_instances(&name, &PageRequest::first(size))
        .await
        .map_err(at!(backend, CASE))?;
    let cursor = page
        .next_cursor()
        .ok_or_else(|| String::from("first page carried no cursor"))
        .map_err(at!(backend, CASE))?;
    let mut bytes = cursor.as_bytes().to_vec();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    let corrupt = oxide_batch::Cursor::from_bytes(bytes).map_err(at!(backend, CASE))?;
    let rejected = fixture
        .explorer
        .list_instances(&name, &PageRequest::resume(size, corrupt))
        .await;
    ensure(
        matches!(
            rejected,
            Err(ExplorerError::Cursor(CursorError::CursorInvalid))
        ),
        backend,
        CASE,
        "a cursor with a broken checksum was accepted",
    )
}

async fn page_and_response_bounds_are_enforced<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "page_and_response_bounds_are_enforced";
    let fixture = fixture(backend, CASE, factory).await?;
    ensure(
        matches!(
            PageSize::new(0),
            Err(ExplorerError::PageSizeOutOfRange { requested: 0 })
        ),
        backend,
        CASE,
        "a zero page size was accepted",
    )?;
    ensure(
        matches!(
            PageSize::new(oxide_batch::MAX_PAGE_SIZE + 1),
            Err(ExplorerError::PageSizeOutOfRange { .. })
        ),
        backend,
        CASE,
        "an oversized page size was accepted",
    )?;
    for index in 0..3 {
        seed_core_launch(&fixture, JOB, &format!("bounds-{index}"))
            .await
            .map_err(at!(backend, CASE))?;
    }
    let name = JobName::new(JOB).map_err(at!(backend, CASE))?;
    let size = PageSize::new(2).map_err(at!(backend, CASE))?;
    let page = fixture
        .explorer
        .list_instances(&name, &PageRequest::first(size))
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        page.rows().len() <= 2,
        backend,
        CASE,
        "a page exceeded its requested row bound",
    )
}

async fn projection_excludes_parameter_and_context_values<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "projection_excludes_parameter_and_context_values";
    let fixture = fixture(backend, CASE, factory).await?;
    let execution = seed_core_launch(&fixture, JOB, SENTINEL)
        .await
        .map_err(at!(backend, CASE))?;
    let name = JobName::new(JOB).map_err(at!(backend, CASE))?;
    let size = PageSize::new(10).map_err(at!(backend, CASE))?;
    let instances = fixture
        .explorer
        .list_instances(&name, &PageRequest::first(size))
        .await
        .map_err(at!(backend, CASE))?;
    let rendered = format!("{:?}", instances.rows());
    ensure(
        !rendered.contains(SENTINEL),
        backend,
        CASE,
        "an instance projection exposed a parameter value",
    )?;
    let projection = fixture
        .explorer
        .get_execution(execution.id())
        .await
        .map_err(at!(backend, CASE))?
        .ok_or_else(|| String::from("execution projection was absent"))
        .map_err(at!(backend, CASE))?;
    ensure(
        !format!("{projection:?}").contains(SENTINEL),
        backend,
        CASE,
        "an execution projection exposed a parameter value",
    )?;
    let names = instances
        .rows()
        .iter()
        .flat_map(|row| row.parameters().iter())
        .map(|parameter| parameter.name().as_str().to_owned())
        .collect::<Vec<_>>();
    ensure(
        names.iter().all(|value| value != SENTINEL),
        backend,
        CASE,
        "a parameter descriptor carried a value",
    )
}

async fn replayed_operation_id_returns_the_recorded_outcome<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "replayed_operation_id_returns_the_recorded_outcome";
    let fixture = fixture(backend, CASE, factory).await?;
    let request = OperatorRequest::launch(
        OperationId::new("replay-1").map_err(at!(backend, CASE))?,
        actor().map_err(at!(backend, CASE))?,
        instance_key(JOB, "replay").map_err(at!(backend, CASE))?,
        definition(JOB).map_err(at!(backend, CASE))?,
    );
    let first = fixture
        .operator
        .execute(&request)
        .await
        .map_err(at!(backend, CASE))?;
    let second = fixture
        .operator
        .execute(&request)
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        first.class() == OperatorOutcomeClass::Applied,
        backend,
        CASE,
        "the first launch was not applied",
    )?;
    ensure(
        second.class() == OperatorOutcomeClass::Replayed,
        backend,
        CASE,
        "the replayed operation identifier repeated the effect",
    )?;
    ensure(
        second.record().id() == first.record().id(),
        backend,
        CASE,
        "the replay returned a different audit record",
    )?;
    ensure(
        !second.changed_state(),
        backend,
        CASE,
        "the replay reported a durable change",
    )?;
    let instance = first
        .record()
        .job_instance_id()
        .ok_or_else(|| String::from("the launch recorded no instance"))
        .map_err(at!(backend, CASE))?;
    let size = PageSize::new(10).map_err(at!(backend, CASE))?;
    let executions = fixture
        .explorer
        .list_executions(instance, &PageRequest::first(size))
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        executions.rows().len() == 1,
        backend,
        CASE,
        "the replay created a second execution",
    )
}

async fn operation_id_reuse_with_a_different_digest_is_rejected<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "operation_id_reuse_with_a_different_digest_is_rejected";
    let fixture = fixture(backend, CASE, factory).await?;
    launch(&fixture, JOB, "conflict-a", "conflict")
        .await
        .map_err(at!(backend, CASE))?;
    let other = OperatorRequest::launch(
        OperationId::new("conflict").map_err(at!(backend, CASE))?,
        actor().map_err(at!(backend, CASE))?,
        instance_key(JOB, "conflict-b").map_err(at!(backend, CASE))?,
        definition(JOB).map_err(at!(backend, CASE))?,
    );
    let rejected = fixture.operator.execute(&other).await;
    ensure(
        matches!(rejected, Err(OperatorError::OperationIdConflict { .. })),
        backend,
        CASE,
        "a reused operation identifier with a different request was accepted",
    )
}

async fn operator_request_and_effect_commit_together<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "operator_request_and_effect_commit_together";
    let fixture = fixture(backend, CASE, factory).await?;
    let execution = launch(&fixture, JOB, "audited", "audited")
        .await
        .map_err(at!(backend, CASE))?;
    let size = PageSize::new(10).map_err(at!(backend, CASE))?;
    let audit = fixture
        .explorer
        .list_operator_requests(execution.id(), &PageRequest::first(size))
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        audit.rows().len() == 1,
        backend,
        CASE,
        "the applied effect did not commit exactly one audit row",
    )?;
    let record = audit
        .rows()
        .first()
        .ok_or_else(|| String::from("audit row was absent"))
        .map_err(at!(backend, CASE))?;
    ensure(
        record.outcome() == OperatorOutcomeClass::Applied
            && record.job_execution_id() == Some(execution.id())
            && record.result_status() == Some(BatchStatus::Starting),
        backend,
        CASE,
        "the audit row did not describe its effect",
    )
}

async fn rejected_action_is_audited_without_an_effect<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "rejected_action_is_audited_without_an_effect";
    let fixture = fixture(backend, CASE, factory).await?;
    let execution = launch(&fixture, JOB, "rejected", "rejected-launch")
        .await
        .map_err(at!(backend, CASE))?;
    let request = OperatorRequest::abandon(
        OperationId::new("rejected-abandon").map_err(at!(backend, CASE))?,
        actor().map_err(at!(backend, CASE))?,
        reason().map_err(at!(backend, CASE))?,
        execution.id(),
        execution.version(),
    );
    let outcome = fixture
        .operator
        .execute(&request)
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        outcome.class() == OperatorOutcomeClass::Rejected
            && matches!(
                outcome.rejection(),
                Some(OperatorRejection::InvalidState {
                    status: BatchStatus::Starting
                })
            ),
        backend,
        CASE,
        "abandoning a starting execution was not rejected",
    )?;
    let observed = fixture
        .explorer
        .get_execution(execution.id())
        .await
        .map_err(at!(backend, CASE))?
        .ok_or_else(|| String::from("execution projection was absent"))
        .map_err(at!(backend, CASE))?;
    ensure(
        observed.status() == BatchStatus::Starting && observed.version() == execution.version(),
        backend,
        CASE,
        "a rejected action changed durable state",
    )?;
    let size = PageSize::new(10).map_err(at!(backend, CASE))?;
    let audit = fixture
        .explorer
        .list_operator_requests(execution.id(), &PageRequest::first(size))
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        audit
            .rows()
            .iter()
            .any(|record| record.outcome() == OperatorOutcomeClass::Rejected),
        backend,
        CASE,
        "a rejected action was not audited",
    )
}

async fn stale_expected_version_loses_the_compare_and_swap<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "stale_expected_version_loses_the_compare_and_swap";
    let fixture = fixture(backend, CASE, factory).await?;
    let execution = launch(&fixture, JOB, "stale", "stale-launch")
        .await
        .map_err(at!(backend, CASE))?;
    let failed = finish(&fixture, &execution, BatchStatus::Failed)
        .await
        .map_err(at!(backend, CASE))?;
    let request = OperatorRequest::abandon(
        OperationId::new("stale-abandon").map_err(at!(backend, CASE))?,
        actor().map_err(at!(backend, CASE))?,
        reason().map_err(at!(backend, CASE))?,
        failed.id(),
        ExecutionVersion::new(failed.version().get().saturating_sub(1)),
    );
    let outcome = fixture
        .operator
        .execute(&request)
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        matches!(
            outcome.rejection(),
            Some(OperatorRejection::OptimisticConflict { .. })
        ),
        backend,
        CASE,
        "a stale expected version won its compare-and-swap",
    )?;
    let observed = fixture
        .explorer
        .get_execution(failed.id())
        .await
        .map_err(at!(backend, CASE))?
        .ok_or_else(|| String::from("execution projection was absent"))
        .map_err(at!(backend, CASE))?;
    ensure(
        observed.status() == BatchStatus::Failed,
        backend,
        CASE,
        "a losing compare-and-swap changed the execution",
    )
}

async fn abandon_requires_a_stopped_failed_or_recovered_execution<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "abandon_requires_a_stopped_failed_or_recovered_execution";
    let fixture = fixture(backend, CASE, factory).await?;
    let running = launch(&fixture, JOB, "abandon-running", "abandon-running")
        .await
        .map_err(at!(backend, CASE))?;
    let started = transition(&fixture, &running, BatchStatus::Started)
        .await
        .map_err(at!(backend, CASE))?;
    let rejected = abandon(&fixture, &started, "abandon-active")
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        rejected.class() == OperatorOutcomeClass::Rejected,
        backend,
        CASE,
        "an active execution was abandoned",
    )?;
    let stoppable = launch(&fixture, JOB, "abandon-stopped", "abandon-stopped")
        .await
        .map_err(at!(backend, CASE))?;
    let stopped = finish(&fixture, &stoppable, BatchStatus::Stopped)
        .await
        .map_err(at!(backend, CASE))?;
    let accepted = abandon(&fixture, &stopped, "abandon-ok")
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        accepted.class() == OperatorOutcomeClass::Applied
            && accepted.record().prior_status() == Some(BatchStatus::Stopped)
            && accepted.record().result_status() == Some(BatchStatus::Abandoned)
            && accepted.record().actor().as_str() == actor().map_err(at!(backend, CASE))?.as_str()
            && accepted.record().reason().map(ReasonCode::as_str) == Some("CONTRACT_CASE"),
        backend,
        CASE,
        "abandon did not record actor, reason, and prior state",
    )
}

async fn abandon<R, S>(
    fixture: &Fixture<R, S>,
    execution: &JobExecution,
    operation: &str,
) -> Result<oxide_batch::OperatorOutcome, Box<dyn std::error::Error>>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
{
    let request = OperatorRequest::abandon(
        OperationId::new(operation)?,
        actor()?,
        reason()?,
        execution.id(),
        execution.version(),
    );
    Ok(fixture.operator.execute(&request).await?)
}

async fn repeat_abandon_changes_nothing<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "repeat_abandon_changes_nothing";
    let fixture = fixture(backend, CASE, factory).await?;
    let execution = launch(&fixture, JOB, "repeat", "repeat-launch")
        .await
        .map_err(at!(backend, CASE))?;
    let failed = finish(&fixture, &execution, BatchStatus::Failed)
        .await
        .map_err(at!(backend, CASE))?;
    let first = abandon(&fixture, &failed, "repeat-abandon-1")
        .await
        .map_err(at!(backend, CASE))?;
    let abandoned = first
        .execution()
        .cloned()
        .ok_or_else(|| String::from("abandon returned no execution"))
        .map_err(at!(backend, CASE))?;
    let second = abandon(&fixture, &abandoned, "repeat-abandon-2")
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        second.class() == OperatorOutcomeClass::Applied && !second.changed_state(),
        backend,
        CASE,
        "a repeated abandon changed durable state",
    )?;
    let observed = fixture
        .explorer
        .get_execution(abandoned.id())
        .await
        .map_err(at!(backend, CASE))?
        .ok_or_else(|| String::from("execution projection was absent"))
        .map_err(at!(backend, CASE))?;
    ensure(
        observed.version() == abandoned.version(),
        backend,
        CASE,
        "a repeated abandon advanced the optimistic version",
    )
}

async fn abandoned_execution_rejects_restart<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "abandoned_execution_rejects_restart";
    let fixture = fixture(backend, CASE, factory).await?;
    let execution = launch(&fixture, JOB, "no-restart", "no-restart-launch")
        .await
        .map_err(at!(backend, CASE))?;
    let failed = finish(&fixture, &execution, BatchStatus::Failed)
        .await
        .map_err(at!(backend, CASE))?;
    abandon(&fixture, &failed, "no-restart-abandon")
        .await
        .map_err(at!(backend, CASE))?;
    let restart = OperatorRequest::restart(
        OperationId::new("no-restart-restart").map_err(at!(backend, CASE))?,
        actor().map_err(at!(backend, CASE))?,
        failed.job_instance_id(),
        definition(JOB).map_err(at!(backend, CASE))?,
    );
    let outcome = fixture
        .operator
        .execute(&restart)
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        outcome.class() == OperatorOutcomeClass::Rejected,
        backend,
        CASE,
        "an abandoned execution accepted a restart",
    )
}

async fn stop_on_a_stopping_or_terminal_execution_changes_nothing<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "stop_on_a_stopping_or_terminal_execution_changes_nothing";
    let fixture = fixture(backend, CASE, factory).await?;
    let execution = launch(&fixture, JOB, "stop", "stop-launch")
        .await
        .map_err(at!(backend, CASE))?;
    let started = transition(&fixture, &execution, BatchStatus::Started)
        .await
        .map_err(at!(backend, CASE))?;
    let stopping = transition(&fixture, &started, BatchStatus::Stopping)
        .await
        .map_err(at!(backend, CASE))?;
    let request = OperatorRequest::stop(
        OperationId::new("stop-repeat").map_err(at!(backend, CASE))?,
        actor().map_err(at!(backend, CASE))?,
        stopping.id(),
        stopping.version(),
    );
    let outcome = fixture
        .operator
        .execute(&request)
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        outcome.class() == OperatorOutcomeClass::Applied && !outcome.changed_state(),
        backend,
        CASE,
        "a stop request on a stopping execution changed durable state",
    )?;
    let observed = fixture
        .explorer
        .get_execution(stopping.id())
        .await
        .map_err(at!(backend, CASE))?
        .ok_or_else(|| String::from("execution projection was absent"))
        .map_err(at!(backend, CASE))?;
    ensure(
        observed.status() == BatchStatus::Stopping
            && observed.version() == stopping.version()
            && observed.stop_requested_at().is_none(),
        backend,
        CASE,
        "a repeated stop recorded a durable request",
    )
}

fn purge_request(job: &str) -> Result<PurgePlanRequest, Box<dyn std::error::Error>> {
    Ok(PurgePlanRequest::new(
        JobName::new(job)?,
        TerminalStatusSet::all(),
        Duration::from_hours(1),
        PurgeBatchBound::new(10)?,
    )?)
}

async fn held_instance_is_never_purged<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "held_instance_is_never_purged";
    let fixture = fixture(backend, CASE, factory).await?;
    let execution = launch(&fixture, JOB, "held", "held-launch")
        .await
        .map_err(at!(backend, CASE))?;
    finish(&fixture, &execution, BatchStatus::Completed)
        .await
        .map_err(at!(backend, CASE))?;
    let report = fixture
        .retention
        .place_hold(
            OperationId::new("held-hold").map_err(at!(backend, CASE))?,
            actor().map_err(at!(backend, CASE))?,
            reason().map_err(at!(backend, CASE))?,
            execution.job_instance_id(),
        )
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        report.outcome() == RetentionOutcome::Applied && report.hold().is_some(),
        backend,
        CASE,
        "the hold was not applied",
    )?;
    fixture.clock.advance(Duration::from_hours(2));
    let plan = fixture
        .retention
        .plan_purge(&purge_request(JOB).map_err(at!(backend, CASE))?)
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        plan.candidates()
            .iter()
            .all(|candidate| candidate.job_instance_id() != execution.job_instance_id()),
        backend,
        CASE,
        "a held instance was planned for purge",
    )
}

async fn running_stopping_or_unknown_execution_is_never_purged<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "running_stopping_or_unknown_execution_is_never_purged";
    let fixture = fixture(backend, CASE, factory).await?;
    let execution = launch(&fixture, JOB, "active", "active-launch")
        .await
        .map_err(at!(backend, CASE))?;
    transition(&fixture, &execution, BatchStatus::Started)
        .await
        .map_err(at!(backend, CASE))?;
    fixture.clock.advance(Duration::from_hours(2));
    let plan = fixture
        .retention
        .plan_purge(&purge_request(JOB).map_err(at!(backend, CASE))?)
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        plan.is_empty(),
        backend,
        CASE,
        "an unresolved instance was planned for purge",
    )
}

async fn stale_plan_digest_rejects_apply_without_deleting<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "stale_plan_digest_rejects_apply_without_deleting";
    let fixture = fixture(backend, CASE, factory).await?;
    let execution = launch(&fixture, JOB, "stale-plan", "stale-plan-launch")
        .await
        .map_err(at!(backend, CASE))?;
    let failed = finish(&fixture, &execution, BatchStatus::Failed)
        .await
        .map_err(at!(backend, CASE))?;
    fixture.clock.advance(Duration::from_hours(2));
    let plan = fixture
        .retention
        .plan_purge(&purge_request(JOB).map_err(at!(backend, CASE))?)
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        !plan.is_empty(),
        backend,
        CASE,
        "the plan observed no candidate",
    )?;
    abandon(&fixture, &failed, "stale-plan-abandon")
        .await
        .map_err(at!(backend, CASE))?;
    let applied = fixture
        .retention
        .apply_purge(
            OperationId::new("stale-plan-apply").map_err(at!(backend, CASE))?,
            actor().map_err(at!(backend, CASE))?,
            reason().map_err(at!(backend, CASE))?,
            &plan,
        )
        .await;
    ensure(
        matches!(
            applied,
            Err(oxide_batch::RetentionError::RetentionPlanStale)
        ),
        backend,
        CASE,
        "a stale plan was applied",
    )?;
    let observed = fixture
        .explorer
        .get_execution(failed.id())
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        observed.is_some(),
        backend,
        CASE,
        "a stale plan deleted an execution",
    )
}

async fn purge_deletes_in_instance_owned_order_within_batch_bounds<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "purge_deletes_in_instance_owned_order_within_batch_bounds";
    let fixture = fixture(backend, CASE, factory).await?;
    let mut executions = Vec::new();
    for index in 0..2 {
        let execution = launch(
            &fixture,
            JOB,
            &format!("purge-{index}"),
            &format!("purge-{index}"),
        )
        .await
        .map_err(at!(backend, CASE))?;
        finish(&fixture, &execution, BatchStatus::Completed)
            .await
            .map_err(at!(backend, CASE))?;
        executions.push(execution);
    }
    fixture.clock.advance(Duration::from_hours(2));
    let plan = fixture
        .retention
        .plan_purge(&purge_request(JOB).map_err(at!(backend, CASE))?)
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        plan.candidates().len() == 2 && plan.counts().job_executions() == 2,
        backend,
        CASE,
        "the plan did not observe both candidates",
    )?;
    let report = fixture
        .retention
        .apply_purge(
            OperationId::new("purge-apply").map_err(at!(backend, CASE))?,
            actor().map_err(at!(backend, CASE))?,
            reason().map_err(at!(backend, CASE))?,
            &plan,
        )
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        report.outcome() == RetentionOutcome::Applied
            && report.counts().job_executions() == 2
            && report.counts().job_instances() == 2
            && report.record().plan_digest() == Some(plan.digest()),
        backend,
        CASE,
        "the applied batch did not delete its planned rows",
    )?;
    for execution in &executions {
        let observed = fixture
            .explorer
            .get_execution(execution.id())
            .await
            .map_err(at!(backend, CASE))?;
        ensure(
            observed.is_none(),
            backend,
            CASE,
            "a purged execution remained readable",
        )?;
    }
    Ok(())
}

async fn interrupted_purge_leaves_completed_batches_durable<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "interrupted_purge_leaves_completed_batches_durable";
    let fixture = fixture(backend, CASE, factory).await?;
    for index in 0..2 {
        let execution = launch(
            &fixture,
            JOB,
            &format!("batch-{index}"),
            &format!("batch-{index}"),
        )
        .await
        .map_err(at!(backend, CASE))?;
        finish(&fixture, &execution, BatchStatus::Completed)
            .await
            .map_err(at!(backend, CASE))?;
    }
    fixture.clock.advance(Duration::from_hours(2));
    let bounded = PurgePlanRequest::new(
        JobName::new(JOB).map_err(at!(backend, CASE))?,
        TerminalStatusSet::all(),
        Duration::from_hours(1),
        PurgeBatchBound::new(1).map_err(at!(backend, CASE))?,
    )
    .map_err(at!(backend, CASE))?;
    let first = fixture
        .retention
        .plan_purge(&bounded)
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        first.candidates().len() == 1,
        backend,
        CASE,
        "the batch bound did not limit the plan",
    )?;
    let purged = first
        .candidates()
        .first()
        .map(PurgeCandidate::job_execution_id)
        .ok_or_else(|| String::from("the plan observed no candidate"))
        .map_err(at!(backend, CASE))?;
    fixture
        .retention
        .apply_purge(
            OperationId::new("batch-apply-1").map_err(at!(backend, CASE))?,
            actor().map_err(at!(backend, CASE))?,
            reason().map_err(at!(backend, CASE))?,
            &first,
        )
        .await
        .map_err(at!(backend, CASE))?;
    let second = fixture
        .retention
        .plan_purge(&bounded)
        .await
        .map_err(at!(backend, CASE))?;
    let remaining = second
        .candidates()
        .first()
        .map(PurgeCandidate::job_execution_id)
        .ok_or_else(|| String::from("the second plan observed no candidate"))
        .map_err(at!(backend, CASE))?;
    ensure(
        remaining != purged,
        backend,
        CASE,
        "a completed batch was replanned",
    )?;
    let gone: Option<JobExecutionId> = fixture
        .explorer
        .get_execution(purged)
        .await
        .map_err(at!(backend, CASE))?
        .map(|projection| projection.id());
    ensure(
        gone.is_none(),
        backend,
        CASE,
        "an interrupted run rolled a completed batch back",
    )
}

async fn age_regression_rejects_stale_plan_without_deleting<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "age_regression_rejects_stale_plan_without_deleting";
    let fixture = fixture(backend, CASE, factory).await?;
    let mut executions = Vec::new();
    for index in 0..2 {
        let execution = launch(
            &fixture,
            JOB,
            &format!("age-regress-{index}"),
            &format!("age-regress-launch-{index}"),
        )
        .await
        .map_err(at!(backend, CASE))?;
        finish(&fixture, &execution, BatchStatus::Completed)
            .await
            .map_err(at!(backend, CASE))?;
        executions.push(execution);
    }
    fixture.clock.advance(Duration::from_hours(2));
    let request = purge_request(JOB).map_err(at!(backend, CASE))?;
    let plan = fixture
        .retention
        .plan_purge(&request)
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        plan.candidates().len() == 2,
        backend,
        CASE,
        "the plan did not observe both age-eligible candidates",
    )?;
    fixture.clock.regress(Duration::from_mins(90));
    let fresh = fixture
        .retention
        .plan_purge(&request)
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        fresh.is_empty(),
        backend,
        CASE,
        "a regressed clock still planned rows below minimum age",
    )?;
    let applied = fixture
        .retention
        .apply_purge(
            OperationId::new("age-regress-apply").map_err(at!(backend, CASE))?,
            actor().map_err(at!(backend, CASE))?,
            reason().map_err(at!(backend, CASE))?,
            &plan,
        )
        .await;
    ensure(
        matches!(
            applied,
            Err(oxide_batch::RetentionError::RetentionPlanStale)
        ),
        backend,
        CASE,
        "apply_purge did not reject a plan whose candidates fell below minimum age",
    )?;
    for execution in &executions {
        let observed = fixture
            .explorer
            .get_execution(execution.id())
            .await
            .map_err(at!(backend, CASE))?;
        ensure(
            observed.is_some(),
            backend,
            CASE,
            "a stale age-regressed plan deleted an execution",
        )?;
    }
    // Regress below UNIX_EPOCH + minimum_age (cutoff precedes UNIX_EPOCH).
    // Must yield an empty survey and RetentionPlanStale on apply, never Unavailable.
    fixture.clock.regress(Duration::from_secs(
        fixture
            .clock
            .now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or(Duration::ZERO)
            .as_secs()
            .saturating_sub(30 * 60),
    ));
    let pre_epoch_survey = fixture
        .retention
        .plan_purge(&request)
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        pre_epoch_survey.is_empty(),
        backend,
        CASE,
        "pre-epoch cutoff should yield an empty purge plan",
    )?;
    let pre_epoch_apply = fixture
        .retention
        .apply_purge(
            OperationId::new("age-regress-pre-epoch").map_err(at!(backend, CASE))?,
            actor().map_err(at!(backend, CASE))?,
            reason().map_err(at!(backend, CASE))?,
            &plan,
        )
        .await;
    ensure(
        matches!(
            pre_epoch_apply,
            Err(oxide_batch::RetentionError::RetentionPlanStale)
        ),
        backend,
        CASE,
        "pre-epoch cutoff apply should reject with RetentionPlanStale",
    )?;
    Ok(())
}

async fn mismatched_job_or_instance_binding_rejects_apply_without_deleting<R, S, F, Fut>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str = "mismatched_job_or_instance_binding_rejects_apply_without_deleting";
    let fixture = fixture(backend, CASE, factory).await?;
    let first = launch(&fixture, JOB, "bind-1", "bind-launch-1")
        .await
        .map_err(at!(backend, CASE))?;
    let first = finish(&fixture, &first, BatchStatus::Completed)
        .await
        .map_err(at!(backend, CASE))?;
    // Create `second` under the same JOB so `wrong_instance` isolates instance
    // mismatch and `over_batch` isolates batch-bound enforcement independently
    // from `wrong_job`.
    let second = launch(&fixture, JOB, "bind-2", "bind-launch-2")
        .await
        .map_err(at!(backend, CASE))?;
    let second = finish(&fixture, &second, BatchStatus::Completed)
        .await
        .map_err(at!(backend, CASE))?;
    fixture.clock.advance(Duration::from_hours(2));

    let wrong_job = PurgePlan::new(
        purge_request(OTHER_JOB).map_err(at!(backend, CASE))?,
        PurgeSurvey::new(
            vec![PurgeCandidate::new(
                first.job_instance_id(),
                first.id(),
                first.version(),
            )],
            oxide_batch::PurgeCounts::default(),
        ),
    );
    let wrong_job_result = fixture
        .retention
        .apply_purge(
            OperationId::new("bind-apply-wrong-job").map_err(at!(backend, CASE))?,
            actor().map_err(at!(backend, CASE))?,
            reason().map_err(at!(backend, CASE))?,
            &wrong_job,
        )
        .await;
    ensure(
        matches!(
            wrong_job_result,
            Err(oxide_batch::RetentionError::RetentionPlanStale)
        ),
        backend,
        CASE,
        "apply_purge accepted a candidate belonging to a different job name",
    )?;

    let wrong_instance = PurgePlan::new(
        purge_request(JOB).map_err(at!(backend, CASE))?,
        PurgeSurvey::new(
            vec![PurgeCandidate::new(
                second.job_instance_id(),
                first.id(),
                first.version(),
            )],
            oxide_batch::PurgeCounts::default(),
        ),
    );
    let wrong_instance_result = fixture
        .retention
        .apply_purge(
            OperationId::new("bind-apply-wrong-instance").map_err(at!(backend, CASE))?,
            actor().map_err(at!(backend, CASE))?,
            reason().map_err(at!(backend, CASE))?,
            &wrong_instance,
        )
        .await;
    ensure(
        matches!(
            wrong_instance_result,
            Err(oxide_batch::RetentionError::RetentionPlanStale)
        ),
        backend,
        CASE,
        "apply_purge accepted a candidate carrying the wrong job_instance_id",
    )?;

    let duplicate = PurgePlan::new(
        purge_request(JOB).map_err(at!(backend, CASE))?,
        PurgeSurvey::new(
            vec![
                PurgeCandidate::new(first.job_instance_id(), first.id(), first.version()),
                PurgeCandidate::new(first.job_instance_id(), first.id(), first.version()),
            ],
            oxide_batch::PurgeCounts::default(),
        ),
    );
    let duplicate_result = fixture
        .retention
        .apply_purge(
            OperationId::new("bind-apply-duplicate").map_err(at!(backend, CASE))?,
            actor().map_err(at!(backend, CASE))?,
            reason().map_err(at!(backend, CASE))?,
            &duplicate,
        )
        .await;
    ensure(
        matches!(
            duplicate_result,
            Err(oxide_batch::RetentionError::RetentionPlanStale)
        ),
        backend,
        CASE,
        "apply_purge accepted duplicate candidates in one plan",
    )?;

    let over_batch_request = PurgePlanRequest::new(
        JobName::new(JOB).map_err(at!(backend, CASE))?,
        TerminalStatusSet::all(),
        Duration::from_hours(1),
        PurgeBatchBound::new(1).map_err(at!(backend, CASE))?,
    )
    .map_err(at!(backend, CASE))?;
    let over_batch = PurgePlan::new(
        over_batch_request,
        PurgeSurvey::new(
            vec![
                PurgeCandidate::new(first.job_instance_id(), first.id(), first.version()),
                PurgeCandidate::new(second.job_instance_id(), second.id(), second.version()),
            ],
            oxide_batch::PurgeCounts::default(),
        ),
    );
    let over_batch_result = fixture
        .retention
        .apply_purge(
            OperationId::new("bind-apply-over-batch").map_err(at!(backend, CASE))?,
            actor().map_err(at!(backend, CASE))?,
            reason().map_err(at!(backend, CASE))?,
            &over_batch,
        )
        .await;
    ensure(
        matches!(
            over_batch_result,
            Err(oxide_batch::RetentionError::RetentionPlanStale)
        ),
        backend,
        CASE,
        "apply_purge accepted more candidates than request.batch()",
    )?;

    for execution in [&first, &second] {
        ensure(
            fixture
                .explorer
                .get_execution(execution.id())
                .await
                .map_err(at!(backend, CASE))?
                .is_some(),
            backend,
            CASE,
            "a rejected crafted plan deleted an execution",
        )?;
    }
    Ok(())
}

async fn retained_restart_successor_prevents_predecessor_purge_without_starving_bounded_batch<
    R,
    S,
    F,
    Fut,
>(
    backend: &'static str,
    factory: &mut F,
) -> Result<(), RepositoryContractFailure>
where
    R: JobRepository + Clone,
    S: ExplorerRepository,
    F: FnMut(Arc<ContractClock>) -> Fut,
    Fut: Future<Output = Result<ServiceBackend<R, S>, RepositoryError>>,
{
    const CASE: &str =
        "retained_restart_successor_prevents_predecessor_purge_without_starving_bounded_batch";
    let fixture = fixture(backend, CASE, factory).await?;
    let e1 = launch(&fixture, JOB, "lineage-1", "lineage-launch-1")
        .await
        .map_err(at!(backend, CASE))?;
    let e1 = finish(&fixture, &e1, BatchStatus::Failed)
        .await
        .map_err(at!(backend, CASE))?;
    let e3 = launch(&fixture, JOB, "lineage-2", "lineage-launch-3")
        .await
        .map_err(at!(backend, CASE))?;
    let e3 = finish(&fixture, &e3, BatchStatus::Completed)
        .await
        .map_err(at!(backend, CASE))?;

    fixture.clock.advance(Duration::from_hours(2));
    // Restart attempt E2 on instance 1 is fresh (age 0) and therefore retained.
    let restart = OperatorRequest::restart(
        OperationId::new("lineage-restart-2").map_err(at!(backend, CASE))?,
        actor().map_err(at!(backend, CASE))?,
        e1.job_instance_id(),
        definition(JOB).map_err(at!(backend, CASE))?,
    );
    let e2 = fixture
        .operator
        .execute(&restart)
        .await
        .map_err(at!(backend, CASE))?
        .execution()
        .cloned()
        .ok_or_else(|| String::from("restart produced no execution"))
        .map_err(at!(backend, CASE))?;
    let e2 = finish(&fixture, &e2, BatchStatus::Completed)
        .await
        .map_err(at!(backend, CASE))?;

    let bounded = PurgePlanRequest::new(
        JobName::new(JOB).map_err(at!(backend, CASE))?,
        TerminalStatusSet::all(),
        Duration::from_hours(1),
        PurgeBatchBound::new(1).map_err(at!(backend, CASE))?,
    )
    .map_err(at!(backend, CASE))?;

    let first_plan = fixture
        .retention
        .plan_purge(&bounded)
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        first_plan.candidates().len() == 1
            && first_plan.candidates()[0].job_execution_id() == e3.id(),
        backend,
        CASE,
        "bounded plan did not skip protected restart predecessor to select eligible E3",
    )?;
    let report = fixture
        .retention
        .apply_purge(
            OperationId::new("lineage-apply-e3").map_err(at!(backend, CASE))?,
            actor().map_err(at!(backend, CASE))?,
            reason().map_err(at!(backend, CASE))?,
            &first_plan,
        )
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        report.counts().job_executions() == 1 && report.counts().job_instances() == 1,
        backend,
        CASE,
        "purging E3 did not delete its execution and instance",
    )?;

    // Crafted plan targeting predecessor E1 while E2 survives must fail closed.
    let crafted_e1 = PurgePlan::new(
        bounded.clone(),
        PurgeSurvey::new(
            vec![PurgeCandidate::new(
                e1.job_instance_id(),
                e1.id(),
                e1.version(),
            )],
            oxide_batch::PurgeCounts::default(),
        ),
    );
    let crafted_result = fixture
        .retention
        .apply_purge(
            OperationId::new("lineage-apply-e1-blocked").map_err(at!(backend, CASE))?,
            actor().map_err(at!(backend, CASE))?,
            reason().map_err(at!(backend, CASE))?,
            &crafted_e1,
        )
        .await;
    ensure(
        matches!(
            crafted_result,
            Err(oxide_batch::RetentionError::RetentionPlanStale)
        ),
        backend,
        CASE,
        "apply_purge deleted a restart predecessor while its successor survived",
    )?;
    ensure(
        fixture
            .explorer
            .get_execution(e1.id())
            .await
            .map_err(at!(backend, CASE))?
            .is_some()
            && fixture
                .explorer
                .get_execution(e2.id())
                .await
                .map_err(at!(backend, CASE))?
                .is_some(),
        backend,
        CASE,
        "E1 or E2 did not survive predecessor rejection",
    )?;

    // Once E2 also ages past minimum_age:
    // 1. A Completed-only request must NOT purge E2 while Failed E1 survives
    //    (that would resurrect Instance 1 as restartable Failed).
    fixture.clock.advance(Duration::from_hours(2));
    let completed_only = PurgePlanRequest::new(
        JobName::new(JOB).map_err(at!(backend, CASE))?,
        TerminalStatusSet::new([BatchStatus::Completed]).map_err(at!(backend, CASE))?,
        Duration::from_hours(1),
        PurgeBatchBound::new(10).map_err(at!(backend, CASE))?,
    )
    .map_err(at!(backend, CASE))?;
    let completed_only_plan = fixture
        .retention
        .plan_purge(&completed_only)
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        completed_only_plan.is_empty(),
        backend,
        CASE,
        "Completed-only plan must not delete E2 while Failed E1 survives",
    )?;
    let crafted_e2 = PurgePlan::new(
        completed_only,
        PurgeSurvey::new(
            vec![PurgeCandidate::new(
                e2.job_instance_id(),
                e2.id(),
                e2.version(),
            )],
            oxide_batch::PurgeCounts::default(),
        ),
    );
    let crafted_e2_result = fixture
        .retention
        .apply_purge(
            OperationId::new("lineage-apply-e2-blocked").map_err(at!(backend, CASE))?,
            actor().map_err(at!(backend, CASE))?,
            reason().map_err(at!(backend, CASE))?,
            &crafted_e2,
        )
        .await;
    ensure(
        matches!(
            crafted_e2_result,
            Err(oxide_batch::RetentionError::RetentionPlanStale)
        ),
        backend,
        CASE,
        "apply_purge deleted Completed leaf E2 while Failed predecessor E1 survived",
    )?;
    let restart_rejected = fixture
        .operator
        .execute(&OperatorRequest::restart(
            OperationId::new("lineage-restart-rejected-1").map_err(at!(backend, CASE))?,
            actor().map_err(at!(backend, CASE))?,
            e1.job_instance_id(),
            definition(JOB).map_err(at!(backend, CASE))?,
        ))
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        restart_rejected.class() == OperatorOutcomeClass::Rejected,
        backend,
        CASE,
        "completed instance must remain non-restartable after blocked leaf purge",
    )?;

    // 2. With batch = 1 and an eligible standalone E4, the 2-row [E1, E2] chain
    //    is skipped atomically so E4 is not starved.
    let e4 = launch(&fixture, JOB, "lineage-4", "lineage-launch-4")
        .await
        .map_err(at!(backend, CASE))?;
    let e4 = finish(&fixture, &e4, BatchStatus::Completed)
        .await
        .map_err(at!(backend, CASE))?;
    fixture.clock.advance(Duration::from_hours(2));
    let second_plan = fixture
        .retention
        .plan_purge(&bounded)
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        second_plan.candidates().len() == 1
            && second_plan.candidates()[0].job_execution_id() == e4.id(),
        backend,
        CASE,
        "batch=1 must skip atomic [E1, E2] chain and select eligible E4",
    )?;
    let second_report = fixture
        .retention
        .apply_purge(
            OperationId::new("lineage-apply-e4").map_err(at!(backend, CASE))?,
            actor().map_err(at!(backend, CASE))?,
            reason().map_err(at!(backend, CASE))?,
            &second_plan,
        )
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        second_report.counts().job_executions() == 1 && second_report.counts().job_instances() == 1,
        backend,
        CASE,
        "purging E4 should remove its execution and instance",
    )?;
    let restart_still_rejected = fixture
        .operator
        .execute(&OperatorRequest::restart(
            OperationId::new("lineage-restart-rejected-2").map_err(at!(backend, CASE))?,
            actor().map_err(at!(backend, CASE))?,
            e1.job_instance_id(),
            definition(JOB).map_err(at!(backend, CASE))?,
        ))
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        restart_still_rejected.class() == OperatorOutcomeClass::Rejected,
        backend,
        CASE,
        "completed instance must remain non-restartable while [E1, E2] is skipped",
    )?;

    // 3. With batch = 2, the entire [E1, E2] chain is purged atomically (leaf-first)
    //    together with instance 1.
    let batch_two = PurgePlanRequest::new(
        JobName::new(JOB).map_err(at!(backend, CASE))?,
        TerminalStatusSet::all(),
        Duration::from_hours(1),
        PurgeBatchBound::new(2).map_err(at!(backend, CASE))?,
    )
    .map_err(at!(backend, CASE))?;
    let third_plan = fixture
        .retention
        .plan_purge(&batch_two)
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        third_plan.candidates().len() == 2
            && third_plan
                .candidates()
                .iter()
                .any(|c| c.job_execution_id() == e1.id())
            && third_plan
                .candidates()
                .iter()
                .any(|c| c.job_execution_id() == e2.id()),
        backend,
        CASE,
        "batch=2 plan did not select the complete [E1, E2] restart chain",
    )?;
    let third_report = fixture
        .retention
        .apply_purge(
            OperationId::new("lineage-apply-chain-final").map_err(at!(backend, CASE))?,
            actor().map_err(at!(backend, CASE))?,
            reason().map_err(at!(backend, CASE))?,
            &third_plan,
        )
        .await
        .map_err(at!(backend, CASE))?;
    ensure(
        third_report.counts().job_executions() == 2 && third_report.counts().job_instances() == 1,
        backend,
        CASE,
        "purging [E1, E2] atomically did not delete both executions and instance 1",
    )
}
