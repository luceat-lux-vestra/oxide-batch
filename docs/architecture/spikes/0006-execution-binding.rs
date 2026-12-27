//! Spike 0006. Copy into the facade integration tests on the documented base.
//! The `PostgreSQL` case migrates and writes to a disposable local database.
//! The final assertions describe the required behavior, not the observed bugs.

use std::error::Error;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use oxide_batch::{
    Clock, ComponentRevision, DefinitionIdentity, DefinitionNodeUpgrade, DefinitionRevision,
    DefinitionUpgrade, DefinitionUpgradeExecution, DefinitionUpgradeKey, DefinitionUpgradeRevision,
    FailureCategory, FailureId, FailureSummary, InMemoryJobRepository, JobInstanceId,
    JobInstanceKey, JobName, JobParameter, JobParameters, JobRepository, LifecycleTransition,
    NodeId, ParameterName, ParameterRole, ParameterValue, PostgresConfig, PostgresJobRepository,
    PostgresMigrator, RepositoryError, SequentialIdGenerator, StepName, TlsMode,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

struct FixedClock;

impl Clock for FixedClock {
    fn now(&self) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(100)
    }
}

#[tokio::test]
async fn memory_binding() -> Result<()> {
    let repo = InMemoryJobRepository::new(
        Arc::new(FixedClock),
        Arc::new(SequentialIdGenerator::new(NonZeroU64::MIN)),
    );
    exercise(&repo).await
}

#[tokio::test]
async fn postgres_binding() -> Result<()> {
    let socket = std::env::var("OB_SPIKE_SOCKET")?;
    assert!(
        socket.starts_with('/')
            && socket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_./-".contains(&b))
    );
    let database = std::env::var("OB_SPIKE_DB")?;
    let suffix = database
        .strip_prefix("ob_spike_")
        .ok_or("expected a disposable spike database")?;
    assert!(suffix.len() == 32 && suffix.bytes().all(|b| b.is_ascii_hexdigit()));
    let config = PostgresConfig::new(format!("postgresql:///{database}?host={socket}"))?
        .with_tls_mode(TlsMode::Plaintext);
    PostgresMigrator::migrate(&config).await?;
    let repo = PostgresJobRepository::connect(config, Arc::new(FixedClock)).await?;
    exercise(&repo).await
}

async fn instance(repo: &impl JobRepository, job: &JobName, value: &str) -> Result<JobInstanceId> {
    let parameters = JobParameters::try_from_iter([(
        ParameterName::new("case")?,
        JobParameter::new(ParameterValue::string(value)?, ParameterRole::Identifying),
    )])?;
    let mut unit = repo.begin().await?;
    let selection = unit
        .select_or_create_job_instance(&JobInstanceKey::new(job.clone(), &parameters))
        .await?;
    assert!(selection.was_created(), "use a fresh repository");
    let id = selection.instance().id();
    unit.commit().await?;
    Ok(id)
}

async fn exercise(repo: &impl JobRepository) -> Result<()> {
    let job = JobName::new("binding_probe")?;
    let step = StepName::new("load")?;
    let definition = |revision: &str, component: &str| -> Result<DefinitionIdentity> {
        Ok(DefinitionIdentity::tasklet(
            &job,
            &step,
            DefinitionRevision::new(revision)?,
            &ComponentRevision::new(component)?,
        )?)
    };
    let a = definition("r1", "A")?;
    let b = definition("r2", "B")?;
    let relabeled = definition("r3", "A")?;
    let drift = definition("r1", "B")?;
    assert_ne!(a.manifest_digest(), b.manifest_digest());
    assert_eq!(a.canonical_manifest(), relabeled.canonical_manifest());
    assert_eq!(b.canonical_manifest(), drift.canonical_manifest());

    let first = instance(repo, &job, "restart").await?;
    let second = instance(repo, &job, "other").await?;
    let third = instance(repo, &job, "drift").await?;
    let fourth = instance(repo, &job, "upgrade").await?;
    let mut setup = repo.begin().await?;
    let source = setup
        .create_job_execution_with_definition(first, &a)
        .await?;
    setup
        .transition_job_execution(
            source.id(),
            source.version(),
            LifecycleTransition::failed(
                FixedClock.now(),
                FailureSummary::new(FailureCategory::UserComponent, FailureId::new(1)?),
            ),
        )
        .await?;
    let other = setup
        .create_job_execution_with_definition(second, &b)
        .await?;
    setup.commit().await?;

    let mut restart = repo.begin().await?;
    let next = restart
        .create_job_execution_with_definition(first, &relabeled)
        .await?;
    restart.commit().await?;
    let mut read = repo.begin().await?;
    assert_eq!(read.scope_execution_definition(source.id()).await?, a);
    assert_eq!(read.scope_execution_definition(other.id()).await?, b);
    assert_eq!(read.job_execution_attempt(next.id()).await?.get(), 2);
    let stored = read.scope_execution_definition(next.id()).await?;
    assert_eq!(stored.canonical_manifest(), a.canonical_manifest());
    read.rollback().await?;

    // Observe both negative cases independently. Never commit an unexpected admission.
    let mut collision = repo.begin().await?;
    let rejected_drift = match collision
        .create_job_execution_with_definition(third, &drift)
        .await
    {
        Err(RepositoryError::DefinitionDrift { job_name, revision }) => {
            assert_eq!((&job_name, &revision), (&job, drift.revision()));
            true
        }
        Ok(attempt) => {
            let bound = collision.scope_execution_definition(attempt.id()).await?;
            eprintln!("drift staged as {}", bound.revision().as_str());
            false
        }
        Err(error) => return Err(error.into()),
    };
    collision.rollback().await?;

    let rejected_upgrade = reject_first_upgrade(repo, &job, fourth, a, b).await?;

    let mut verify = repo.begin().await?;
    for id in [third, fourth] {
        assert!(verify.latest_job_execution(id).await?.is_none());
    }
    verify.rollback().await?;
    assert_eq!(
        (stored.revision().as_str(), rejected_drift, rejected_upgrade),
        ("r3", true, true),
        "restart revision, drift rejected, first-launch upgrade rejected",
    );
    Ok(())
}

async fn reject_first_upgrade(
    repo: &impl JobRepository,
    job: &JobName,
    target: JobInstanceId,
    a: DefinitionIdentity,
    b: DefinitionIdentity,
) -> Result<bool> {
    let edge = DefinitionUpgrade::transformed(
        DefinitionUpgradeKey::new("a-to-b")?,
        DefinitionUpgradeRevision::new("edge-v1")?,
        a,
        b,
        [DefinitionNodeUpgrade::new(
            NodeId::new("load")?,
            NodeId::new("load")?,
        )],
        [],
    )?;
    let selected = DefinitionUpgradeExecution::new(edge.clone(), [])?;
    let mut register = repo.begin().await?;
    register.register_definition_upgrade(job, &edge).await?;
    register.commit().await?;
    let mut fresh = repo.begin().await?;
    let rejected_upgrade = match fresh
        .create_job_execution_with_upgrade(target, &selected)
        .await
    {
        Err(RepositoryError::IncompatibleDefinition { instance_id }) => {
            assert_eq!(instance_id, target);
            true
        }
        Ok(_) => false,
        Err(error) => return Err(error.into()),
    };
    fresh.rollback().await?;
    Ok(rejected_upgrade)
}
