//! Copy to the CLI integration test directory as described in spike 0005.
//! Run only against an empty, disposable local database. The PostgreSQL
//! case migrates the database and purges its own fixture.
//! The final assertions describe required behavior.

mod support;

use std::error::Error;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use oxide_batch::{
    ActorRef, BatchStatus, Clock, ExplorerRepository, InMemoryExplorer, InMemoryJobRepository,
    JobExecutionId, JobExplorer, JobInstanceId, JobInstanceKey, JobName, JobOperator,
    JobParameters, JobRepository, LifecycleTransition, OperationId, PostgresConfig,
    PostgresExplorer, PostgresJobRepository, PostgresMigrator, PurgeBatchBound, PurgePlan,
    PurgePlanRequest, ReasonCode, RetentionAction, RetentionError, RetentionOutcome,
    RetentionRecord, RetentionService, SequentialIdGenerator, TerminalStatusSet, TlsMode,
};
use oxide_batch_cli::{DefinitionCatalog, ExitCategory, NoSchema, Services, dispatch, prepare};
use support::{TestHost, test_identity, words};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[derive(Debug, Default)]
struct Elapsed(AtomicU64);

impl Clock for Elapsed {
    fn now(&self) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(self.0.load(Ordering::Relaxed))
    }
}

#[tokio::test]
async fn memory_receipt() -> Result<()> {
    let clock = Arc::new(Elapsed::default());
    let repo = InMemoryJobRepository::new(
        clock.clone(),
        Arc::new(SequentialIdGenerator::new(NonZeroU64::MIN)),
    );
    let explorer = InMemoryExplorer::new(&repo);
    exercise(repo, explorer, clock).await
}

#[tokio::test]
async fn postgres_receipt() -> Result<()> {
    let socket = std::env::var("OB_SPIKE_SOCKET")?;
    assert!(socket.starts_with('/') && !socket.contains(['?', '#', '&', '%']));
    let database = std::env::var("OB_SPIKE_DB")?;
    let suffix = database
        .strip_prefix("ob_spike_")
        .ok_or("expected a dedicated spike database")?;
    assert!(suffix.len() == 32 && suffix.bytes().all(|b| b.is_ascii_hexdigit()));
    let config = PostgresConfig::new(format!("postgresql:///{database}?host={socket}"))?
        .with_tls_mode(TlsMode::Plaintext);
    PostgresMigrator::migrate(&config).await?;
    let clock = Arc::new(Elapsed::default());
    let repo = PostgresJobRepository::connect(config, clock.clone()).await?;
    let explorer = PostgresExplorer::new(repo.clone());
    exercise(repo, explorer, clock).await
}

async fn invoke<R: JobRepository, S: ExplorerRepository>(
    services: &Services<R, S>,
    host: &mut TestHost,
    line: &str,
) -> ExitCategory {
    let mut plan = match prepare(host, &words(line)) {
        Ok(plan) => plan,
        Err(category) => return category,
    };
    dispatch(
        host,
        &mut plan,
        services,
        &DefinitionCatalog::new(),
        std::future::pending(),
    )
    .await
}

async fn seed<R: JobRepository>(
    repo: &R,
    clock: &Elapsed,
) -> Result<(JobName, JobInstanceId, JobExecutionId)> {
    let job = JobName::new("replay_probe")?;
    let mut unit = repo.begin().await?;
    let key = JobInstanceKey::new(job.clone(), &JobParameters::new());
    let id = unit
        .select_or_create_job_instance(&key)
        .await?
        .instance()
        .id();
    let definition = test_identity(job.as_str());
    let mut execution = unit
        .create_job_execution_with_definition(id, &definition)
        .await?;
    for status in [BatchStatus::Started, BatchStatus::Completed] {
        execution = unit
            .transition_job_execution(
                execution.id(),
                execution.version(),
                LifecycleTransition::new(status, clock.now()),
            )
            .await?;
    }
    unit.commit().await?;
    clock.0.store(7200, Ordering::Relaxed);

    Ok((job, id, execution.id()))
}

async fn hold_then_release<R: JobRepository>(
    service: &RetentionService<R>,
    id: JobInstanceId,
) -> Result<[RetentionRecord; 2]> {
    let actor = ActorRef::new("ops")?;
    let reason = ReasonCode::new("CLEANUP")?;
    let hold = service
        .place_hold(OperationId::new("hold")?, actor.clone(), reason.clone(), id)
        .await?;
    let release = service
        .release_hold(OperationId::new("release")?, actor, reason, id)
        .await?;
    for (report, action) in [
        (&hold, RetentionAction::Hold),
        (&release, RetentionAction::ReleaseHold),
    ] {
        assert_eq!(report.outcome(), RetentionOutcome::Applied);
        assert_eq!(report.record().action(), action);
        assert_eq!(report.record().job_instance_id(), Some(id));
    }
    Ok([hold.record().clone(), release.record().clone()])
}

// Return the observed target so the final assertion can report both
// detachment failures alongside the independent purge failures.
async fn replay_target<R: JobRepository>(
    service: &RetentionService<R>,
    id: JobInstanceId,
    before: &RetentionRecord,
) -> Result<Option<JobInstanceId>> {
    let mut read = service.repository().begin().await?;
    let stored = read
        .find_retention_action(before.action(), before.operation_id())
        .await?;
    read.rollback().await?;
    let stored = stored.ok_or("missing instance action after purge")?;
    let op = before.operation_id().clone();
    let actor = before.actor().clone();
    let reason = before.reason().clone();
    let replay = match before.action() {
        RetentionAction::Hold => service.place_hold(op, actor, reason, id).await?,
        RetentionAction::ReleaseHold => service.release_hold(op, actor, reason, id).await?,
        _ => return Err("expected hold or release".into()),
    };
    assert_eq!(replay.outcome(), RetentionOutcome::Replayed);
    assert!(replay.hold().is_none());
    assert_eq!(replay.record(), &stored);
    assert_eq!(stored.id(), before.id());
    assert_eq!(stored.applied_at(), before.applied_at());
    assert_eq!(stored.counts(), before.counts());
    assert_eq!(stored.outcome(), before.outcome());
    assert_eq!(stored.action(), before.action());
    assert_eq!(stored.operation_id(), before.operation_id());
    assert_eq!(stored.actor(), before.actor());
    assert_eq!(stored.reason(), before.reason());
    let mut check = service.repository().begin().await?;
    let instance = check.get_job_instance(id).await?;
    check.rollback().await?;
    assert!(instance.is_none(), "replay recreated the purged instance");
    Ok(replay.record().job_instance_id())
}

async fn plans<R: JobRepository>(
    service: &RetentionService<R>,
    job: JobName,
) -> Result<(PurgePlan, PurgePlan)> {
    let request = PurgePlanRequest::new(
        job,
        TerminalStatusSet::all(),
        Duration::from_hours(1),
        PurgeBatchBound::default(),
    )?;
    let original = service.plan_purge(&request).await?;
    assert_eq!(original.candidates().len(), 1);

    let plus_ms = PurgePlanRequest::new(
        request.job_name().clone(),
        request.statuses().clone(),
        request.minimum_age() + Duration::from_millis(1),
        request.batch(),
    )?;
    let other_age = service.plan_purge(&plus_ms).await?;
    assert_eq!(original.candidates(), other_age.candidates());
    eprintln!(
        "equal plan digests at +1ms = {}",
        original.digest() == other_age.digest()
    );

    Ok((original, other_age))
}

async fn mismatches_rejected<R: JobRepository>(
    service: &RetentionService<R>,
    id: JobInstanceId,
    original: &PurgePlan,
    other_age: &PurgePlan,
) -> Result<bool> {
    let op = OperationId::new("purge")?;
    let actor = ActorRef::new("ops")?;
    let reason = ReasonCode::new("CLEANUP")?;
    let hold = OperationId::new("hold")?;
    let another_id = JobInstanceId::new(id.get().checked_add(1).ok_or("instance ID overflow")?)?;
    let mismatches = [
        (
            "actor",
            service
                .apply_purge(
                    op.clone(),
                    ActorRef::new("other")?,
                    reason.clone(),
                    original,
                )
                .await,
        ),
        (
            "reason",
            service
                .apply_purge(
                    op.clone(),
                    actor.clone(),
                    ReasonCode::new("LEGAL")?,
                    original,
                )
                .await,
        ),
        (
            "age",
            service
                .apply_purge(op.clone(), actor.clone(), reason.clone(), other_age)
                .await,
        ),
        (
            "hold target",
            service
                .place_hold(hold, actor.clone(), reason.clone(), another_id)
                .await,
        ),
        (
            "release target",
            service
                .release_hold(
                    OperationId::new("release")?,
                    actor.clone(),
                    reason.clone(),
                    another_id,
                )
                .await,
        ),
    ];
    for (field, result) in &mismatches {
        eprintln!(
            "changed {field} = {:?}",
            result.as_ref().map(oxide_batch::RetentionReport::outcome)
        );
    }
    Ok(mismatches
        .into_iter()
        .all(|(_, result)| matches!(result, Err(RetentionError::OperationIdConflict { .. }))))
}

async fn exercise<R: JobRepository + Clone, S: ExplorerRepository + Clone>(
    repo: R,
    explorer: S,
    clock: Arc<Elapsed>,
) -> Result<()> {
    let (job, id, execution_id) = seed(&repo, &clock).await?;
    let service = RetentionService::new(repo.clone(), clock.clone());
    let [hold, release] = hold_then_release(&service, id).await?;
    let (original, other_age) = plans(&service, job).await?;
    let actor = ActorRef::new("ops")?;
    let reason = ReasonCode::new("CLEANUP")?;
    let services = || {
        Services::new(
            JobOperator::new(repo.clone(), clock.clone()),
            RetentionService::new(repo.clone(), clock.clone()),
            JobExplorer::new(explorer.clone()),
            Box::new(NoSchema),
        )
    };
    let line = format!(
        "retention apply --job replay_probe --older-than 1h --plan-digest {} \
        --actor ops --reason CLEANUP --operation-id purge --yes --output json",
        original.digest_hex()
    );
    let mut broken = TestHost::new().with_stdout_capacity(0);
    assert_eq!(
        invoke(&services(), &mut broken, &line).await,
        ExitCategory::OutputFailure
    );
    assert_eq!(broken.writes, 1);

    // Confirm a committed nonempty effect independently of the lost output.
    let op = OperationId::new("purge")?;
    let mut read = repo.begin().await?;
    assert!(read.get_job_execution(execution_id).await?.is_none());
    let receipt = read
        .find_retention_action(RetentionAction::ApplyPurge, &op)
        .await?
        .ok_or("missing purge")?;
    assert!(read.get_job_instance(id).await?.is_none());
    read.rollback().await?;
    let hold_target = replay_target(&service, id, &hold).await?;
    let release_target = replay_target(&service, id, &release).await?;
    assert_eq!(receipt.counts().job_executions(), 1);
    assert_eq!(receipt.plan_digest(), Some(original.digest()));
    let exact = service
        .apply_purge(op.clone(), actor.clone(), reason.clone(), &original)
        .await?;
    assert_eq!(exact.outcome(), RetentionOutcome::Replayed);
    assert_eq!(exact.record(), &receipt);
    let empty = service.plan_purge(original.request()).await?;
    assert!(empty.is_empty());
    assert_ne!(empty.digest(), original.digest());

    let mut retry = TestHost::new();
    let category = invoke(&services(), &mut retry, &line).await;
    if category == ExitCategory::OptimisticConflict {
        assert_eq!(retry.envelope()["diagnostics"][0]["code"], "PLAN_STALE");
    }
    let rejected = mismatches_rejected(&service, id, &original, &other_age).await?;
    let changed = service.apply_purge(op, actor, reason, &empty).await;
    let conflict = matches!(changed, Err(RetentionError::OperationIdConflict { .. }));
    let mut fresh = TestHost::new();
    assert_eq!(
        invoke(
            &services(),
            &mut fresh,
            &line.replace("--operation-id purge", "--operation-id new")
        )
        .await,
        ExitCategory::OptimisticConflict
    );
    let mut dry = TestHost::new();
    assert_eq!(
        invoke(&services(), &mut dry, &format!("{line} --dry-run")).await,
        ExitCategory::OptimisticConflict
    );
    eprintln!(
        "hold detached = {}, release detached = {}, changed plan = {:?}, CLI retry = {category:?}",
        hold_target.is_none(),
        release_target.is_none(),
        changed
            .as_ref()
            .map(|r| (r.outcome(), r.counts().job_executions()))
    );
    assert_eq!(
        (conflict, category, hold_target, release_target),
        (true, ExitCategory::Success, None, None),
        "changed plan conflict, identical CLI retry, replayed hold and release targets"
    );
    assert!(rejected);
    let result = &retry.envelope()["data"];
    assert_eq!(result["outcome"], "REPLAYED");
    assert_eq!(result["record"]["action_id"], receipt.id().get());
    assert_eq!(result["counts"]["job_executions"], 1);
    Ok(())
}
