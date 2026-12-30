//! `PostgreSQL` repository contracts.

#![cfg(feature = "postgres")]

#[allow(dead_code, unused_imports)]
#[path = "contract/mod.rs"]
mod contract;
mod security;

use std::collections::VecDeque;
use std::error::Error;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use contract::{
    CheckpointContextBackend, ServiceBackend, run_checkpoint_context_restart_contract,
    run_repository_contract, run_runnable_core_repository_contract, run_service_contract,
};
use oxide_batch::{
    ActorRef, BackoffPolicy, BatchStatus, BoxFuture, BusinessStatement, BusinessValue,
    CaCertificate, Checkpoint, ChunkCommitReceipt, ChunkCompletion, ChunkCompletionContext,
    ChunkCompletionError, ChunkCompletionOutcome, ChunkComponentRevisions, ChunkCount, ChunkCounts,
    ChunkDeliveryMode, ChunkExecutionOutcome, ChunkFaultProgress, ChunkJob, ChunkRestartContract,
    ChunkSize, ChunkStep, ChunkTransactionContext, ChunkTransactionError, ChunkTransactionManager,
    ClassifierRevision, Clock, CodecId, CodecVersion, ComponentRevision, ComponentStateEnvelope,
    ComponentStreamIdentity, DefaultComponentCodec, DefinitionArtifactId, DefinitionIdentity,
    DefinitionNodeUpgrade, DefinitionRegistration, DefinitionRegistry, DefinitionRevision,
    DefinitionStateKind, DefinitionStateTransform, DefinitionStateTransformError,
    DefinitionStateTransformId, DefinitionStateTransformer, DefinitionUpgrade,
    DefinitionUpgradeExecution, DefinitionUpgradeKey, DefinitionUpgradeRevision, ExecutionContext,
    ExitCode, FailureCategory, FailureId, FailureSummary, FaultAction, FaultClassifier, FaultPhase,
    FaultPolicy, FaultRule, FaultStateError, FaultStateFormatError, FaultStateStore,
    FlowDecisionRequest, FlowDecisionSequence, FlowGraph, FlowNode, FlowTarget, FlowTransitionKind,
    ItemProcessor, ItemReader, ItemWriter, JobInstanceKey, JobLauncher, JobName, JobParameter,
    JobParameters, JobRepository, LifecycleTransition, NodeId, OperationId, ParameterName,
    ParameterRole, ParameterValue, PartitionKey, PartitionPlanEntry, PostgresChunkStateError,
    PostgresChunkStateProvider, PostgresChunkTransactionManager, PostgresConfig,
    PostgresConfigError, PostgresExplorer, PostgresFaultState, PostgresJobRepository,
    PostgresMigrator, ProcessContext, ProcessOutcome, ProcessorError, PurgeBatchBound,
    PurgeCandidate, PurgeCounts, PurgePlan, PurgePlanRequest, PurgeSurvey, ReadContext,
    ReadOutcome, ReaderError, ReasonCode, RecoveryRequest, RepeatCommitRequest, RepeatDecision,
    RepeatDefinition, RepeatId, RepeatOrdinal, RepeatPolicyConfiguration, RepeatPolicyDefinition,
    RepeatPolicyKind, RepeatStateSchema, RepositoryError, RestartabilityDeclaration,
    RetentionAction, RetentionError, RetentionOutcome, RetentionRecordDraft, RetentionService,
    RetryKey, RetryLimit, RetryOrdinal, RetryReservation, RetryStateLimit, ScopeKind,
    ScopedComponentId, SequentialIdGenerator, SkipCounts, SkipLimit, StartLimit, StateCodecError,
    StateLimits, StateSchemaId, StateSchemaVersion, StepComponents, StepExecutionId, StepName,
    StepNode, StopSource, TerminalKind, TerminalStatusSet, TlsMode, VersionedStateCodec,
    WriteContext, WriteOutcome, WriterError,
};
use oxide_batch_repository::{ScopeResolutionProvenance, ScopeResolutionSource};
use sqlx::postgres::PgPoolOptions;

#[derive(Clone, Copy)]
struct FixedClock(SystemTime);

impl Clock for FixedClock {
    fn now(&self) -> SystemTime {
        self.0
    }
}

#[derive(Clone)]
struct AtomicClock(Arc<std::sync::atomic::AtomicU64>);

impl AtomicClock {
    fn new(at: SystemTime) -> Self {
        let millis = u64::try_from(
            at.duration_since(UNIX_EPOCH)
                .unwrap_or(Duration::ZERO)
                .as_millis(),
        )
        .unwrap_or(u64::MAX);
        Self(Arc::new(std::sync::atomic::AtomicU64::new(millis)))
    }

    fn set(&self, at: SystemTime) {
        let millis = u64::try_from(
            at.duration_since(UNIX_EPOCH)
                .unwrap_or(Duration::ZERO)
                .as_millis(),
        )
        .unwrap_or(u64::MAX);
        self.0.store(millis, std::sync::atomic::Ordering::Release);
    }
}

impl Clock for AtomicClock {
    fn now(&self) -> SystemTime {
        UNIX_EPOCH + Duration::from_millis(self.0.load(std::sync::atomic::Ordering::Acquire))
    }
}

fn runtime_url() -> Option<String> {
    std::env::var("OXIDEBATCH_POSTGRES_TEST_URL").ok()
}

fn migrator_url() -> Option<String> {
    std::env::var("OXIDEBATCH_POSTGRES_MIGRATOR_TEST_URL").ok()
}

fn admin_url() -> Option<String> {
    std::env::var("OXIDEBATCH_POSTGRES_ADMIN_TEST_URL")
        .ok()
        .or_else(migrator_url)
}

fn plaintext_config(url: String) -> Result<PostgresConfig, PostgresConfigError> {
    Ok(PostgresConfig::new(url)?.with_tls_mode(TlsMode::Plaintext))
}

async fn remove_contract_rows(url: &str) -> Result<(), sqlx::Error> {
    let pool = PgPoolOptions::new().max_connections(1).connect(url).await?;
    for statement in [
        "DELETE FROM oxide_batch.ob_step_partition WHERE step_execution_id IN (\
         SELECT step.id FROM oxide_batch.ob_step_execution step \
         JOIN oxide_batch.ob_job_execution execution ON execution.id = step.job_execution_id \
         JOIN oxide_batch.ob_job_instance instance ON instance.id = execution.job_instance_id \
         WHERE instance.job_name = 'repository_contract_job')",
        "DELETE FROM oxide_batch.ob_recovery_decision WHERE job_execution_id IN (\
         SELECT execution.id FROM oxide_batch.ob_job_execution execution \
         JOIN oxide_batch.ob_job_instance instance ON instance.id = execution.job_instance_id \
         WHERE instance.job_name = 'repository_contract_job')",
        "DELETE FROM oxide_batch.ob_flow_decision WHERE job_execution_id IN (\
         SELECT execution.id FROM oxide_batch.ob_job_execution execution \
         JOIN oxide_batch.ob_job_instance instance ON instance.id = execution.job_instance_id \
         WHERE instance.job_name = 'repository_contract_job')",
        "DELETE FROM oxide_batch.ob_step_execution WHERE job_execution_id IN (\
         SELECT execution.id FROM oxide_batch.ob_job_execution execution \
         JOIN oxide_batch.ob_job_instance instance ON instance.id = execution.job_instance_id \
         WHERE instance.job_name = 'repository_contract_job')",
        "DELETE FROM oxide_batch.ob_job_execution WHERE job_instance_id IN (\
         SELECT id FROM oxide_batch.ob_job_instance \
         WHERE job_name = 'repository_contract_job')",
        "DELETE FROM oxide_batch.ob_job_instance \
         WHERE job_name = 'repository_contract_job'",
        "DELETE FROM oxide_batch.ob_definition_upgrade WHERE from_definition_id IN (\
         SELECT id FROM oxide_batch.ob_job_definition \
         WHERE job_name = 'repository_contract_job')",
        "DELETE FROM oxide_batch.ob_job_definition \
         WHERE job_name = 'repository_contract_job'",
    ] {
        sqlx::query(statement).execute(&pool).await?;
    }
    pool.close().await;
    Ok(())
}

async fn remove_job_rows(url: &str, job_name: &str) -> Result<(), sqlx::Error> {
    let pool = PgPoolOptions::new().max_connections(1).connect(url).await?;
    sqlx::query(
        "DELETE FROM oxide_batch.ob_scope_resolution_provenance WHERE owner_job_execution_id IN (\
         SELECT execution.id FROM oxide_batch.ob_job_execution execution \
         JOIN oxide_batch.ob_job_instance instance ON instance.id = execution.job_instance_id \
         WHERE instance.job_name = $1)",
    )
    .bind(job_name)
    .execute(&pool)
    .await?;
    sqlx::query(
        "DELETE FROM oxide_batch.ob_recovery_decision WHERE job_execution_id IN (\
         SELECT execution.id FROM oxide_batch.ob_job_execution execution \
         JOIN oxide_batch.ob_job_instance instance ON instance.id = execution.job_instance_id \
         WHERE instance.job_name = $1)",
    )
    .bind(job_name)
    .execute(&pool)
    .await?;
    sqlx::query(
        "DELETE FROM oxide_batch.ob_component_state WHERE step_execution_id IN (\
         SELECT step.id FROM oxide_batch.ob_step_execution step \
         JOIN oxide_batch.ob_job_execution execution ON execution.id = step.job_execution_id \
         JOIN oxide_batch.ob_job_instance instance ON instance.id = execution.job_instance_id \
         WHERE instance.job_name = $1)",
    )
    .bind(job_name)
    .execute(&pool)
    .await?;
    sqlx::query(
        "DELETE FROM oxide_batch.ob_repeat_execution WHERE step_execution_id IN (\
         SELECT step.id FROM oxide_batch.ob_step_execution step \
         JOIN oxide_batch.ob_job_execution execution ON execution.id = step.job_execution_id \
         JOIN oxide_batch.ob_job_instance instance ON instance.id = execution.job_instance_id \
         WHERE instance.job_name = $1)",
    )
    .bind(job_name)
    .execute(&pool)
    .await?;
    sqlx::query(
        "DELETE FROM oxide_batch.ob_step_execution WHERE job_execution_id IN (\
         SELECT execution.id FROM oxide_batch.ob_job_execution execution \
         JOIN oxide_batch.ob_job_instance instance ON instance.id = execution.job_instance_id \
         WHERE instance.job_name = $1)",
    )
    .bind(job_name)
    .execute(&pool)
    .await?;
    sqlx::query(
        "DELETE FROM oxide_batch.ob_job_execution WHERE job_instance_id IN (\
         SELECT id FROM oxide_batch.ob_job_instance WHERE job_name = $1)",
    )
    .bind(job_name)
    .execute(&pool)
    .await?;
    sqlx::query("DELETE FROM oxide_batch.ob_job_instance WHERE job_name = $1")
        .bind(job_name)
        .execute(&pool)
        .await?;
    sqlx::query(
        "DELETE FROM oxide_batch.ob_definition_upgrade WHERE from_definition_id IN (\
         SELECT id FROM oxide_batch.ob_job_definition WHERE job_name = $1)",
    )
    .bind(job_name)
    .execute(&pool)
    .await?;
    sqlx::query("DELETE FROM oxide_batch.ob_job_definition WHERE job_name = $1")
        .bind(job_name)
        .execute(&pool)
        .await?;
    pool.close().await;
    Ok(())
}

async fn prepare_business_fixture(url: &str) -> Result<(), sqlx::Error> {
    let pool = PgPoolOptions::new().max_connections(1).connect(url).await?;
    let schema_exists: bool =
        sqlx::query_scalar("SELECT to_regnamespace('oxide_batch_business') IS NOT NULL")
            .fetch_one(&pool)
            .await?;
    if !schema_exists {
        sqlx::query("CREATE SCHEMA oxide_batch_business")
            .execute(&pool)
            .await?;
    }
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS oxide_batch_business.chunk_output (\
         job_name text NOT NULL, item bigint NOT NULL, \
         PRIMARY KEY (job_name, item))",
    )
    .execute(&pool)
    .await?;
    sqlx::query(
        "DELETE FROM oxide_batch_business.chunk_output \
         WHERE job_name LIKE 'postgres_chunk_%'",
    )
    .execute(&pool)
    .await?;
    pool.close().await;
    Ok(())
}

#[test]
fn configuration_bounds_and_diagnostics_are_safe() -> Result<(), Box<dyn Error>> {
    let secret_url = "postgres://runtime:do-not-disclose@db.internal/metadata";
    let secret_ca = b"private-ca-contents".to_vec();
    let config = PostgresConfig::new(secret_url)?.with_tls_mode(TlsMode::VerifyFull {
        ca_certificate: Some(CaCertificate::new(secret_ca.clone())?),
    });
    let diagnostic = format!("{config:?}");
    assert!(!diagnostic.contains(secret_url));
    assert!(!diagnostic.contains("do-not-disclose"));
    assert!(!diagnostic.contains("private-ca-contents"));

    assert_eq!(
        PostgresConfig::new(secret_url)?.with_pool_size(0).err(),
        Some(PostgresConfigError::PoolSize)
    );
    assert_eq!(
        PostgresConfig::new(secret_url)?
            .with_lock_timeout(Duration::from_secs(31))
            .err(),
        Some(PostgresConfigError::LockExceedsStatement)
    );
    assert_eq!(
        PostgresConfig::new("postgres://runtime@localhost/db?sslmode=disable").err(),
        Some(PostgresConfigError::TlsOptionInConnectionString)
    );
    assert_eq!(
        CaCertificate::new(Vec::new()).err(),
        Some(PostgresConfigError::EmptyCaCertificate)
    );
    assert_eq!(PostgresMigrator::supported_schema_version(), 12);
    Ok(())
}

#[test]
fn definition_registry_is_exact_immutable_and_artifact_aware_on_postgres()
-> Result<(), Box<dyn Error>> {
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        const JOB: &str = "definition_registry_contract_job";
        remove_job_rows(&url, JOB).await?;
        let repository = PostgresJobRepository::connect(
            plaintext_config(url.clone())?,
            Arc::new(FixedClock(UNIX_EPOCH + Duration::from_secs(200))),
        )
        .await?;
        let registry = DefinitionRegistry::new(repository.clone());
        let job_name = JobName::new(JOB)?;
        let step_name = StepName::new("only")?;
        let revision = DefinitionRevision::new("v1")?;
        let definition = DefinitionIdentity::tasklet(
            &job_name,
            &step_name,
            revision.clone(),
            &ComponentRevision::new("component-v1")?,
        )?;
        let registration =
            DefinitionRegistration::new(definition, DefinitionArtifactId::new("artifact-v1")?)?;

        let first = registry.register(&registration).await?;
        let replay = registry.register(&registration).await?;
        assert_eq!(first, replay);
        assert_eq!(
            registry.resolve(&job_name, &revision).await?,
            Some(registration.clone())
        );
        assert!(
            registry
                .resolve(&job_name, &DefinitionRevision::new("missing")?)
                .await?
                .is_none()
        );

        let artifact_drift = DefinitionRegistration::new(
            registration.definition().clone(),
            DefinitionArtifactId::new("artifact-v2")?,
        )?;
        assert_eq!(
            registry.register(&artifact_drift).await,
            Err(RepositoryError::DefinitionArtifactDrift {
                job_name: job_name.clone(),
                revision: revision.clone(),
            })
        );

        let manifest_drift = DefinitionRegistration::new(
            DefinitionIdentity::tasklet(
                &job_name,
                &step_name,
                revision.clone(),
                &ComponentRevision::new("component-v2")?,
            )?,
            DefinitionArtifactId::new("artifact-v1")?,
        )?;
        assert_eq!(
            registry.register(&manifest_drift).await,
            Err(RepositoryError::DefinitionDrift {
                job_name: job_name.clone(),
                revision,
            })
        );

        repository.close().await?;
        remove_job_rows(&url, JOB).await?;
        Ok::<(), Box<dyn Error>>(())
    })?;
    Ok(())
}

#[test]
fn definition_registry_concurrent_artifact_binding_has_one_durable_winner()
-> Result<(), Box<dyn Error>> {
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        const JOB: &str = "definition_registry_concurrent_job";
        remove_job_rows(&url, JOB).await?;
        let repository = PostgresJobRepository::connect(
            plaintext_config(url.clone())?,
            Arc::new(FixedClock(UNIX_EPOCH + Duration::from_secs(201))),
        )
        .await?;
        let registry = DefinitionRegistry::new(repository.clone());
        let job_name = JobName::new(JOB)?;
        let revision = DefinitionRevision::new("v1")?;
        let definition = DefinitionIdentity::tasklet(
            &job_name,
            &StepName::new("only")?,
            revision.clone(),
            &ComponentRevision::new("component-v1")?,
        )?;
        let left = DefinitionRegistration::new(
            definition.clone(),
            DefinitionArtifactId::new("artifact-left")?,
        )?;
        let right =
            DefinitionRegistration::new(definition, DefinitionArtifactId::new("artifact-right")?)?;

        let (left_result, right_result) =
            tokio::join!(registry.register(&left), registry.register(&right));
        let winner = match (&left_result, &right_result) {
            (Ok(_), Err(RepositoryError::DefinitionArtifactDrift { .. })) => &left,
            (Err(RepositoryError::DefinitionArtifactDrift { .. }), Ok(_)) => &right,
            _ => {
                return Err(
                    "concurrent registry bind did not yield one winner and one drift".into(),
                );
            }
        };
        assert_eq!(
            registry.resolve(&job_name, &revision).await?,
            Some(winner.clone())
        );

        repository.close().await?;
        remove_job_rows(&url, JOB).await?;
        Ok::<(), Box<dyn Error>>(())
    })?;
    Ok(())
}

#[test]
fn shared_runnable_core_repository_contract_passes_on_postgres() -> Result<(), Box<dyn Error>> {
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        run_runnable_core_repository_contract("postgres-runnable-core", |clock| {
            let url = url.clone();
            async move {
                remove_contract_rows(&url)
                    .await
                    .map_err(|_| RepositoryError::Unavailable)?;
                PostgresJobRepository::connect(
                    plaintext_config(url).map_err(|_| RepositoryError::Unavailable)?,
                    clock,
                )
                .await
                .map_err(|_| RepositoryError::Unavailable)
            }
        })
        .await?;
        remove_contract_rows(&url).await?;
        Ok::<(), Box<dyn Error>>(())
    })?;
    Ok(())
}

#[test]
fn shared_checkpoint_context_restart_contract_passes_on_postgres() -> Result<(), Box<dyn Error>> {
    const CONTRACT_JOB: &str = "repository_checkpoint_context_contract_job";

    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        run_checkpoint_context_restart_contract(
            "postgres-checkpoint-context",
            |clock, checkpoint, context| {
                let url = url.clone();
                async move {
                    remove_job_rows(&url, CONTRACT_JOB)
                        .await
                        .map_err(|_| RepositoryError::Unavailable)?;
                    let repository = PostgresJobRepository::connect(
                        plaintext_config(url).map_err(|_| RepositoryError::Unavailable)?,
                        clock as Arc<dyn Clock>,
                    )
                    .await
                    .map_err(|_| RepositoryError::Unavailable)?;
                    let state_provider: Arc<dyn PostgresChunkStateProvider> =
                        Arc::new(move |_, _| {
                            Ok(ChunkCommitReceipt::new(checkpoint.clone(), context.clone()))
                        });
                    let transactions =
                        PostgresChunkTransactionManager::new(repository.clone(), state_provider);
                    Ok(CheckpointContextBackend {
                        repository,
                        transactions,
                    })
                }
            },
        )
        .await?;
        remove_job_rows(&url, CONTRACT_JOB).await?;
        Ok::<(), Box<dyn Error>>(())
    })?;
    Ok(())
}

#[test]
fn shared_repository_contract_passes_on_postgres() -> Result<(), Box<dyn Error>> {
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        run_repository_contract("postgres", || {
            let url = url.clone();
            async move {
                remove_contract_rows(&url)
                    .await
                    .map_err(|_| RepositoryError::Unavailable)?;
                PostgresJobRepository::connect(
                    plaintext_config(url).map_err(|_| RepositoryError::Unavailable)?,
                    Arc::new(FixedClock(UNIX_EPOCH)),
                )
                .await
                .map_err(|_| RepositoryError::Unavailable)
            }
        })
        .await?;
        remove_contract_rows(&url).await?;
        Ok::<(), Box<dyn Error>>(())
    })?;
    Ok(())
}

async fn remove_service_rows(url: &str) -> Result<(), sqlx::Error> {
    let pool = PgPoolOptions::new().max_connections(1).connect(url).await?;
    for job_name in ["service_contract_job", "service_contract_other_job"] {
        for statement in [
            "DELETE FROM oxide_batch.ob_operator_request WHERE job_instance_id IN (\
             SELECT id FROM oxide_batch.ob_job_instance WHERE job_name = $1) \
             OR job_execution_id IN (\
             SELECT execution.id FROM oxide_batch.ob_job_execution execution \
             JOIN oxide_batch.ob_job_instance instance \
               ON instance.id = execution.job_instance_id WHERE instance.job_name = $1)",
            "UPDATE oxide_batch.ob_retention_action SET job_instance_id = NULL \
             WHERE job_instance_id IN (\
             SELECT id FROM oxide_batch.ob_job_instance WHERE job_name = $1)",
            "DELETE FROM oxide_batch.ob_step_partition WHERE step_execution_id IN (\
             SELECT step.id FROM oxide_batch.ob_step_execution step \
             JOIN oxide_batch.ob_job_execution execution ON execution.id = step.job_execution_id \
             JOIN oxide_batch.ob_job_instance instance \
               ON instance.id = execution.job_instance_id WHERE instance.job_name = $1)",
            "DELETE FROM oxide_batch.ob_flow_decision WHERE job_execution_id IN (\
             SELECT execution.id FROM oxide_batch.ob_job_execution execution \
             JOIN oxide_batch.ob_job_instance instance \
               ON instance.id = execution.job_instance_id WHERE instance.job_name = $1)",
            "DELETE FROM oxide_batch.ob_recovery_decision WHERE job_execution_id IN (\
             SELECT execution.id FROM oxide_batch.ob_job_execution execution \
             JOIN oxide_batch.ob_job_instance instance \
               ON instance.id = execution.job_instance_id WHERE instance.job_name = $1)",
            "DELETE FROM oxide_batch.ob_step_execution WHERE job_execution_id IN (\
             SELECT execution.id FROM oxide_batch.ob_job_execution execution \
             JOIN oxide_batch.ob_job_instance instance \
               ON instance.id = execution.job_instance_id WHERE instance.job_name = $1)",
            "UPDATE oxide_batch.ob_job_execution SET restart_of_execution_id = NULL \
             WHERE job_instance_id IN (\
             SELECT id FROM oxide_batch.ob_job_instance WHERE job_name = $1)",
            "DELETE FROM oxide_batch.ob_job_execution WHERE job_instance_id IN (\
             SELECT id FROM oxide_batch.ob_job_instance WHERE job_name = $1)",
            "DELETE FROM oxide_batch.ob_job_instance WHERE job_name = $1",
            "DELETE FROM oxide_batch.ob_definition_upgrade WHERE from_definition_id IN (\
             SELECT id FROM oxide_batch.ob_job_definition WHERE job_name = $1)",
            "DELETE FROM oxide_batch.ob_job_definition WHERE job_name = $1",
        ] {
            sqlx::query(statement).bind(job_name).execute(&pool).await?;
        }
    }
    sqlx::query(
        "DELETE FROM oxide_batch.ob_retention_action \
         WHERE operation_id LIKE 'age-regress-%' \
            OR operation_id LIKE 'bind-apply-%' \
            OR operation_id LIKE 'lineage-apply-%' \
            OR operation_id LIKE 'held-hold' \
            OR operation_id LIKE 'stale-plan-apply' \
            OR operation_id LIKE 'purge-apply' \
            OR operation_id LIKE 'batch-apply-%'",
    )
    .execute(&pool)
    .await?;
    pool.close().await;
    Ok(())
}

#[test]
fn shared_service_contract_passes_on_postgres() -> Result<(), Box<dyn Error>> {
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        run_service_contract("postgres", |clock| {
            let url = url.clone();
            async move {
                remove_service_rows(&url)
                    .await
                    .map_err(|_| RepositoryError::Unavailable)?;
                let repository = PostgresJobRepository::connect(
                    plaintext_config(url).map_err(|_| RepositoryError::Unavailable)?,
                    Arc::clone(&clock) as Arc<dyn Clock>,
                )
                .await?;
                let explorer = PostgresExplorer::new(repository.clone());
                Ok(ServiceBackend {
                    repository,
                    explorer,
                    clock,
                })
            }
        })
        .await?;
        remove_service_rows(&url).await?;
        Ok::<(), Box<dyn Error>>(())
    })?;
    Ok(())
}

#[test]
fn concurrent_launch_creates_single_instance() -> Result<(), Box<dyn Error>> {
    const CONTENDERS: usize = 8;

    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        remove_contract_rows(&url).await?;
        let repository = PostgresJobRepository::connect(
            plaintext_config(url.clone())?,
            Arc::new(FixedClock(UNIX_EPOCH + Duration::from_secs(100))),
        )
        .await?;
        let barrier = Arc::new(tokio::sync::Barrier::new(CONTENDERS));
        let key = JobInstanceKey::new(
            JobName::new("repository_contract_job")?,
            &JobParameters::new(),
        );
        let mut handles = Vec::with_capacity(CONTENDERS);
        for _ in 0..CONTENDERS {
            let repository = repository.clone();
            let barrier = Arc::clone(&barrier);
            let key = key.clone();
            handles.push(tokio::spawn(async move {
                let mut unit = repository.begin().await?;
                barrier.wait().await;
                let instance = unit
                    .select_or_create_job_instance(&key)
                    .await?
                    .instance()
                    .clone();
                unit.create_job_execution(instance.id()).await?;
                unit.commit().await
            }));
        }
        let mut committed = 0;
        let mut active_rejections = 0;
        for handle in handles {
            match handle.await? {
                Ok(()) => committed += 1,
                Err(RepositoryError::ExecutionAlreadyActive { .. }) => active_rejections += 1,
                Err(error) => return Err(error.into()),
            }
        }
        assert_eq!(committed, 1);
        assert_eq!(active_rejections, CONTENDERS - 1);

        let mut inspection = repository.begin().await?;
        let instance = inspection
            .find_job_instance(&key)
            .await?
            .ok_or("canonical instance was not committed")?;
        let latest = inspection
            .latest_job_execution(instance.id())
            .await?
            .ok_or("canonical execution missing")?;
        assert_eq!(
            inspection.job_execution_attempt(latest.id()).await?.get(),
            1
        );
        inspection.rollback().await?;
        repository.close().await?;
        remove_contract_rows(&url).await?;
        Ok::<(), Box<dyn Error>>(())
    })
}

#[test]
fn migration_is_idempotent_when_migrator_fixture_is_available() -> Result<(), Box<dyn Error>> {
    let Some(url) = std::env::var("OXIDEBATCH_POSTGRES_MIGRATOR_TEST_URL").ok() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_MIGRATOR_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let config = plaintext_config(url)?;
    runtime.block_on(PostgresMigrator::migrate(&config))?;
    runtime.block_on(PostgresMigrator::migrate(&config))?;
    Ok(())
}

#[test]
fn newer_schema_is_rejected_without_guessing_compatibility() -> Result<(), Box<dyn Error>> {
    let Some(url) = std::env::var("OXIDEBATCH_POSTGRES_MIGRATOR_TEST_URL").ok() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_MIGRATOR_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await?;
        let supported = PostgresMigrator::supported_schema_version();
        let newer = supported + 1;
        sqlx::query("UPDATE oxide_batch.ob_schema_version SET version = $1")
            .bind(i32::try_from(newer)?)
            .execute(&pool)
            .await?;
        let result = PostgresJobRepository::connect(
            plaintext_config(url.clone())?,
            Arc::new(FixedClock(UNIX_EPOCH)),
        )
        .await;
        sqlx::query("UPDATE oxide_batch.ob_schema_version SET version = $1")
            .bind(i32::try_from(supported)?)
            .execute(&pool)
            .await?;
        pool.close().await;
        let Err(error) = result else {
            return Err("newer schema was accepted".into());
        };
        assert_eq!(
            error,
            RepositoryError::NewerSchema {
                current: newer,
                supported,
            }
        );
        Ok::<(), Box<dyn Error>>(())
    })
}

#[test]
fn disconnect_during_commit_never_guesses_outcome() -> Result<(), Box<dyn Error>> {
    let Some(runtime_url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let Some(admin_url) = admin_url() else {
        eprintln!(
            "skipped: neither OXIDEBATCH_POSTGRES_ADMIN_TEST_URL nor \
             OXIDEBATCH_POSTGRES_MIGRATOR_TEST_URL is set"
        );
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        remove_contract_rows(&runtime_url).await?;
        let repository = PostgresJobRepository::connect(
            plaintext_config(runtime_url.clone())?,
            Arc::new(FixedClock(UNIX_EPOCH + Duration::from_secs(100))),
        )
        .await?;
        let mut unit = repository.begin().await?;
        let key = JobInstanceKey::new(
            JobName::new("repository_contract_job")?,
            &JobParameters::new(),
        );
        unit.select_or_create_job_instance(&key).await?;

        let admin = PgPoolOptions::new()
            .max_connections(1)
            .connect(&admin_url)
            .await?;
        let terminated: bool = sqlx::query_scalar(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
             WHERE application_name = 'oxide-batch' \
             AND state = 'idle in transaction' \
             ORDER BY backend_start LIMIT 1",
        )
        .fetch_one(&admin)
        .await?;
        assert!(terminated);
        assert_eq!(
            unit.commit().await,
            Err(RepositoryError::CommitOutcomeUnknown)
        );

        let inspection = repository.begin().await?;
        inspection.rollback().await?;
        repository.close().await?;
        admin.close().await;
        remove_contract_rows(&runtime_url).await?;
        Ok::<(), Box<dyn Error>>(())
    })
}

struct ChunkReader {
    items: VecDeque<i64>,
}

impl ItemReader<i64> for ChunkReader {
    async fn read(&mut self, _context: ReadContext<'_>) -> Result<ReadOutcome<i64>, ReaderError> {
        std::future::ready(()).await;
        let item = self.items.pop_front();
        Ok(item.map_or(ReadOutcome::EndOfInput, ReadOutcome::Item))
    }
}

struct IdentityProcessor;

impl ItemProcessor<i64, i64> for IdentityProcessor {
    async fn process(
        &self,
        item: &i64,
        _context: ProcessContext<'_>,
    ) -> Result<ProcessOutcome<i64>, ProcessorError> {
        std::future::ready(()).await;
        Ok(ProcessOutcome::Item(*item))
    }
}

struct EnlistedWriter {
    job_name: &'static str,
    fail_after_write: bool,
}

impl ItemWriter<i64> for EnlistedWriter {
    async fn write<'a>(
        &'a self,
        items: &'a [i64],
        mut context: WriteContext<'a>,
    ) -> Result<WriteOutcome, WriterError> {
        let transaction = context.transaction().ok_or_else(WriterError::new)?;
        for item in items {
            let values = [
                BusinessValue::text(self.job_name),
                BusinessValue::i64(*item),
            ];
            transaction
                .execute(BusinessStatement::new(
                    "INSERT INTO oxide_batch_business.chunk_output \
                     (job_name, item) VALUES ($1, $2)",
                    &values,
                ))
                .await
                .map_err(WriterError::from_error)?;
        }
        if self.fail_after_write {
            return Err(WriterError::new());
        }
        Ok(WriteOutcome::Written)
    }
}

struct TestCompletion {
    fail: bool,
}

impl ChunkCompletion for TestCompletion {
    fn after_commit<'a>(
        &'a self,
        _context: ChunkCompletionContext<'a>,
    ) -> BoxFuture<'a, Result<ChunkCompletionOutcome, ChunkCompletionError>> {
        if self.fail {
            Box::pin(async { Err(ChunkCompletionError::new()) })
        } else {
            Box::pin(async { Ok(ChunkCompletionOutcome::Acknowledged) })
        }
    }
}

fn chunk_checkpoint(position: u64) -> Result<Checkpoint, Box<dyn Error>> {
    let bytes = serde_json::to_vec(&serde_json::json!({
        "format": "oxide-batch.checkpoint",
        "format_version": 1,
        "schema": "postgres.chunk.position",
        "schema_version": 1,
        "payload": {"position": position},
    }))?;
    Ok(Checkpoint::from_json(&bytes, StateLimits::default())?)
}

fn chunk_context() -> Result<ExecutionContext, Box<dyn Error>> {
    Ok(ExecutionContext::from_json(
        br#"{"format":"oxide-batch.execution-context","format_version":1,"schema":"postgres.chunk.context","schema_version":1,"payload":{"source":"fixture"}}"#,
        StateLimits::default(),
    )?)
}

fn postgres_chunk_transactions(
    repository: &PostgresJobRepository,
) -> PostgresChunkTransactionManager {
    let provider: Arc<dyn PostgresChunkStateProvider> = Arc::new(
        |committed: oxide_batch::ExecutionCounts, chunk: ChunkCounts| {
            let position = committed
                .read()
                .checked_add(chunk.read().get())
                .ok_or_else(PostgresChunkStateError::new)?;
            let checkpoint =
                chunk_checkpoint(position).map_err(|_| PostgresChunkStateError::new())?;
            let context = chunk_context().map_err(|_| PostgresChunkStateError::new())?;
            Ok(ChunkCommitReceipt::new(checkpoint, context))
        },
    );
    PostgresChunkTransactionManager::new(repository.clone(), provider)
}

async fn business_items(url: &str, job_name: &str) -> Result<Vec<i64>, sqlx::Error> {
    let pool = PgPoolOptions::new().max_connections(1).connect(url).await?;
    let items = sqlx::query_scalar(
        "SELECT item FROM oxide_batch_business.chunk_output \
         WHERE job_name = $1 ORDER BY item",
    )
    .bind(job_name)
    .fetch_all(&pool)
    .await?;
    pool.close().await;
    Ok(items)
}

async fn launch_postgres_chunk(
    repository: &PostgresJobRepository,
    job_name: &'static str,
    fail_after_write: bool,
    fail_completion: bool,
) -> Result<
    (
        oxide_batch::ChunkLaunchReport,
        PostgresChunkTransactionManager,
    ),
    Box<dyn Error>,
> {
    let transactions = postgres_chunk_transactions(repository);
    let step = ChunkStep::new(
        StepName::new("import")?,
        ChunkSize::new(2)?,
        ChunkReader {
            items: VecDeque::from([10, 20, 30]),
        },
        IdentityProcessor,
        EnlistedWriter {
            job_name,
            fail_after_write,
        },
        Arc::new(transactions.clone()),
        Arc::new(TestCompletion {
            fail: fail_completion,
        }),
    );
    let mut job = ChunkJob::new(
        JobName::new(job_name)?,
        step,
        DefinitionRevision::new("postgres-fixture-v1")?,
        &ChunkComponentRevisions::new(
            ComponentRevision::new("reader-v1")?,
            ComponentRevision::new("processor-v1")?,
            ComponentRevision::new("writer-v1")?,
            ComponentRevision::new("checkpoint-v1")?,
            ChunkRestartContract::new(
                StateSchemaId::new("postgres.chunk.position")?,
                StateSchemaVersion::new(1)?,
                StateSchemaId::new("postgres.chunk.context")?,
                StateSchemaVersion::new(1)?,
                ChunkDeliveryMode::AtomicSameResource,
            ),
        ),
    )?;
    let clock = FixedClock(UNIX_EPOCH + Duration::from_secs(500));
    let ids = SequentialIdGenerator::new(NonZeroU64::MIN);
    let launcher = JobLauncher::new(repository, &clock, &ids);
    let (_source, token) = StopSource::new();
    let report = launcher
        .launch_chunk(&mut job, &JobParameters::new(), &token)
        .await?;
    Ok((report, transactions))
}

struct CompatibleComponentCodec {
    schema: StateSchemaId,
    version: StateSchemaVersion,
}

impl VersionedStateCodec<u64> for CompatibleComponentCodec {
    fn schema_id(&self) -> &StateSchemaId {
        &self.schema
    }

    fn current_version(&self) -> StateSchemaVersion {
        self.version
    }

    fn encode(&self, value: &u64) -> Result<Vec<u8>, StateCodecError> {
        serde_json::to_vec(&serde_json::json!({ "value": value }))
            .map_err(|_| StateCodecError::InvalidPayload)
    }

    fn decode(&self, payload: &[u8]) -> Result<u64, StateCodecError> {
        serde_json::from_slice::<serde_json::Value>(payload)
            .map_err(|_| StateCodecError::InvalidPayload)?
            .get("value")
            .and_then(serde_json::Value::as_u64)
            .ok_or(StateCodecError::InvalidPayload)
    }
}

fn compatible_component_codec(
    version: u32,
) -> Result<DefaultComponentCodec<CompatibleComponentCodec>, Box<dyn Error>> {
    Ok(DefaultComponentCodec::new(
        CompatibleComponentCodec {
            schema: StateSchemaId::new("postgres.upgrade.component")?,
            version: StateSchemaVersion::new(version)?,
        },
        CodecId::new("postgres.upgrade.component-codec")?,
        CodecVersion::new(1)?,
        RestartabilityDeclaration::Restartable,
    ))
}

fn compatible_component_state(value: u64) -> Result<ComponentStateEnvelope, Box<dyn Error>> {
    Ok(ComponentStateEnvelope::encode(
        ComponentStreamIdentity::new("upgrade.stream")?,
        &value,
        &compatible_component_codec(1)?,
        StateLimits::default(),
    )?)
}

fn compatible_repeat_state(version: u32, value: u64) -> Result<ExecutionContext, Box<dyn Error>> {
    let bytes = serde_json::to_vec(&serde_json::json!({
        "format": "oxide-batch.execution-context",
        "format_version": 1,
        "schema": "postgres.upgrade.repeat",
        "schema_version": version,
        "payload": { "value": value },
    }))?;
    Ok(ExecutionContext::from_json(&bytes, StateLimits::default())?)
}

fn compatible_upgrade_failure(_payload: &[u8]) -> Result<Vec<u8>, DefinitionStateTransformError> {
    Err(DefinitionStateTransformError::TransformFailed)
}

fn compatible_cross_family_payload(
    payload: &[u8],
) -> Result<Vec<u8>, DefinitionStateTransformError> {
    let mut value: serde_json::Value = serde_json::from_slice(payload)
        .map_err(|_| DefinitionStateTransformError::InvalidSource)?;
    let object = value
        .as_object_mut()
        .ok_or(DefinitionStateTransformError::InvalidSource)?;
    if let Some(position) = object.get("position").and_then(serde_json::Value::as_u64) {
        object.insert("position".to_owned(), serde_json::json!(position + 100));
    } else if let Some(current) = object.get("value").and_then(serde_json::Value::as_u64) {
        object.insert("value".to_owned(), serde_json::json!(current + 1));
    } else if object.contains_key("source") {
        object.insert("upgraded".to_owned(), serde_json::json!(true));
    } else {
        return Err(DefinitionStateTransformError::InvalidSource);
    }
    serde_json::to_vec(&value).map_err(|_| DefinitionStateTransformError::TransformFailed)
}

fn compatible_cross_family_plan(
    job_name: &JobName,
    revision: &str,
    node: &str,
    step: &str,
    schema_version: u32,
) -> Result<oxide_batch::CompiledExecutionPlan, Box<dyn Error>> {
    let node = NodeId::new(node)?;
    let revisions = ChunkComponentRevisions::new(
        ComponentRevision::new(format!("reader-{revision}"))?,
        ComponentRevision::new(format!("processor-{revision}"))?,
        ComponentRevision::new(format!("writer-{revision}"))?,
        ComponentRevision::new(format!("checkpoint-{revision}"))?,
        ChunkRestartContract::new(
            StateSchemaId::new("postgres.chunk.position")?,
            StateSchemaVersion::new(schema_version)?,
            StateSchemaId::new("postgres.chunk.context")?,
            StateSchemaVersion::new(schema_version)?,
            ChunkDeliveryMode::AtomicSameResource,
        ),
    );
    let repeat = RepeatDefinition::new(
        RepeatId::new("window")?,
        RepeatPolicyDefinition::new(
            RepeatPolicyKind::new("bounded-count")?,
            ComponentRevision::new(format!("repeat-policy-{revision}"))?,
            RepeatPolicyConfiguration::new("limit-3")?,
        ),
        Vec::new(),
        RepeatStateSchema::new(
            StateSchemaId::new("postgres.upgrade.repeat")?,
            StateSchemaVersion::new(schema_version)?,
        ),
    )?;
    let step = StepNode::new(
        node.clone(),
        StepName::new(step)?,
        StepComponents::Chunk {
            size: ChunkSize::new(2)?,
            revisions: Box::new(revisions),
        },
    )
    .with_repeat_definition(repeat);
    Ok(FlowGraph::new(node.clone())
        .with_node(FlowNode::step(step))
        .with_sequence(node, FlowTarget::Terminal(TerminalKind::Complete))?
        .compile(job_name, DefinitionRevision::new(revision)?)?)
}

#[test]
#[allow(
    clippy::too_many_lines,
    reason = "the cross-family upgrade proof keeps source authority, transform, and target observations contiguous"
)]
fn compatible_restart_transforms_cross_family_state_on_postgres() -> Result<(), Box<dyn Error>> {
    let Some(runtime_url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        const JOB: &str = "postgres_compatible_cross_family";
        remove_job_rows(&runtime_url, JOB).await?;
        let repository = PostgresJobRepository::connect(
            plaintext_config(runtime_url.clone())?,
            Arc::new(FixedClock(UNIX_EPOCH + Duration::from_secs(680))),
        )
        .await?;
        let job_name = JobName::new(JOB)?;
        let source_node = NodeId::new("work-v1")?;
        let target_node = NodeId::new("work-v2")?;
        let source_step_name = StepName::new("work-v1")?;
        let target_step_name = StepName::new("work-v2")?;
        let source_plan = compatible_cross_family_plan(&job_name, "v1", "work-v1", "work-v1", 1)?;
        let target_plan = compatible_cross_family_plan(&job_name, "v2", "work-v2", "work-v2", 2)?;
        let key = JobInstanceKey::new(job_name.clone(), &JobParameters::new());

        let mut create = repository.begin().await?;
        let instance = create
            .select_or_create_job_instance(&key)
            .await?
            .instance()
            .clone();
        let source_job = create
            .create_job_execution_with_definition(instance.id(), source_plan.definition_identity())
            .await?;
        let source_step = create
            .create_flow_step_execution(
                source_job.id(),
                &source_step_name,
                &source_node,
                StartLimit::UNRESTRICTED,
            )
            .await?;
        create.commit().await?;

        let at = UNIX_EPOCH + Duration::from_secs(681);
        let mut start = repository.begin().await?;
        start
            .transition_job_execution(
                source_job.id(),
                source_job.version(),
                LifecycleTransition::new(BatchStatus::Started, at),
            )
            .await?;
        start
            .transition_step_execution(
                source_step.id(),
                source_step.version(),
                LifecycleTransition::new(BatchStatus::Started, at),
            )
            .await?;
        start.commit().await?;

        let manager = postgres_chunk_transactions(&repository);
        let source_scope = ChunkTransactionContext::new(source_job.id(), source_step.id());
        let mut chunk = manager.begin_for(source_scope).await?;
        let one = ChunkCount::new(1);
        chunk
            .commit_with_component_state(
                ChunkCounts::new(one, one, one, ChunkCount::ZERO)?,
                ChunkFaultProgress::NONE,
                &[compatible_component_state(41)?],
            )
            .await?;
        let committed = manager.load_committed_state(source_scope).await?;

        let mut durable = repository.begin().await?;
        let provenance = ScopeResolutionProvenance::new(
            ScopeKind::Step,
            ScopedComponentId::new("client")?,
            ParameterName::new("source")?,
            source_job.id(),
            Some(source_step.id()),
            ScopeResolutionSource::step_context(
                source_node.clone(),
                Some(source_step.id()),
                Some(committed.step_execution().version()),
                StateSchemaId::new("postgres.chunk.context")?,
                StateSchemaVersion::new(1)?,
                vec![String::from("source")],
            )?,
        )?;
        durable
            .store_scope_resolution_provenance(std::slice::from_ref(&provenance))
            .await?;
        durable
            .commit_repeat_iteration(&RepeatCommitRequest::new(
                instance.id(),
                source_node.clone(),
                source_step.id(),
                RepeatId::new("window")?,
                RepeatOrdinal::INITIAL,
                compatible_repeat_state(1, 7)?,
                RepeatDecision::Continue,
                *source_plan.fingerprint(),
            ))
            .await?;
        durable.commit().await?;

        let mut fail = repository.begin().await?;
        let current_step = fail
            .get_step_execution(source_step.id())
            .await?
            .ok_or("source step missing before failure")?;
        let current_job = fail
            .get_job_execution(source_job.id())
            .await?
            .ok_or("source job missing before failure")?;
        fail.transition_step_execution(
            current_step.id(),
            current_step.version(),
            LifecycleTransition::failed(
                UNIX_EPOCH + Duration::from_secs(682),
                FailureSummary::new(FailureCategory::UserComponent, FailureId::new(951)?),
            ),
        )
        .await?;
        fail.transition_job_execution(
            current_job.id(),
            current_job.version(),
            LifecycleTransition::failed(
                UNIX_EPOCH + Duration::from_secs(682),
                FailureSummary::new(FailureCategory::UserComponent, FailureId::new(952)?),
            ),
        )
        .await?;
        fail.commit().await?;

        let transform_revision = DefinitionUpgradeRevision::new("cross-family-v1")?;
        let edge = DefinitionUpgrade::transformed(
            DefinitionUpgradeKey::new("cross-family-v1-to-v2")?,
            DefinitionUpgradeRevision::new("edge-v1")?,
            source_plan.definition_identity().clone(),
            target_plan.definition_identity().clone(),
            [DefinitionNodeUpgrade::new(
                source_node.clone(),
                target_node.clone(),
            )],
            [
                DefinitionStateTransform::new(
                    source_node.clone(),
                    target_node.clone(),
                    DefinitionStateKind::Checkpoint,
                    DefinitionStateTransformId::new("checkpoint")?,
                    StateSchemaId::new("postgres.chunk.position")?,
                    StateSchemaVersion::new(1)?,
                    StateSchemaId::new("postgres.chunk.position")?,
                    StateSchemaVersion::new(2)?,
                    transform_revision.clone(),
                ),
                DefinitionStateTransform::new(
                    source_node.clone(),
                    target_node.clone(),
                    DefinitionStateKind::ExecutionContext,
                    DefinitionStateTransformId::new("context")?,
                    StateSchemaId::new("postgres.chunk.context")?,
                    StateSchemaVersion::new(1)?,
                    StateSchemaId::new("postgres.chunk.context")?,
                    StateSchemaVersion::new(2)?,
                    transform_revision.clone(),
                ),
                DefinitionStateTransform::new(
                    source_node.clone(),
                    target_node.clone(),
                    DefinitionStateKind::ComponentState,
                    DefinitionStateTransformId::new("upgrade.stream")?,
                    StateSchemaId::new("postgres.upgrade.component")?,
                    StateSchemaVersion::new(1)?,
                    StateSchemaId::new("postgres.upgrade.component")?,
                    StateSchemaVersion::new(2)?,
                    transform_revision.clone(),
                ),
                DefinitionStateTransform::new(
                    source_node.clone(),
                    target_node.clone(),
                    DefinitionStateKind::Repeat,
                    DefinitionStateTransformId::new("window")?,
                    StateSchemaId::new("postgres.upgrade.repeat")?,
                    StateSchemaVersion::new(1)?,
                    StateSchemaId::new("postgres.upgrade.repeat")?,
                    StateSchemaVersion::new(2)?,
                    transform_revision.clone(),
                ),
            ],
        )?;
        let rejected_selected = DefinitionUpgradeExecution::new(
            edge.clone(),
            [DefinitionStateTransformer::new(
                transform_revision.clone(),
                compatible_upgrade_failure,
            )],
        )?;
        let selected = DefinitionUpgradeExecution::new(
            edge.clone(),
            [DefinitionStateTransformer::new(
                transform_revision,
                compatible_cross_family_payload,
            )],
        )?;
        let mut register = repository.begin().await?;
        register
            .register_definition_upgrade(&job_name, &edge)
            .await?;
        register.commit().await?;

        let mut rejected = repository.begin().await?;
        assert_eq!(
            rejected
                .create_job_execution_with_upgrade(instance.id(), &rejected_selected)
                .await,
            Err(RepositoryError::DefinitionUpgradeFailed),
        );
        rejected.rollback().await?;

        let mut unchanged = repository.begin().await?;
        let unchanged_latest = unchanged
            .latest_job_execution(instance.id())
            .await?
            .ok_or("source execution disappeared after failed transform")?;
        assert_eq!(
            unchanged
                .job_execution_attempt(unchanged_latest.id())
                .await?
                .get(),
            1,
            "a failed transform must not create a partial target attempt",
        );
        let repeat_before_success = unchanged
            .latest_repeat_execution(instance.id(), &source_node, &RepeatId::new("window")?)
            .await?
            .ok_or("source repeat state disappeared after rejected upgrade")?;
        assert_eq!(repeat_before_success.step_execution_id(), source_step.id());
        assert_eq!(repeat_before_success.state().schema_version().get(), 1);
        unchanged.rollback().await?;
        let source_after_rejection = manager.load_committed_state(source_scope).await?;
        assert_eq!(
            source_after_rejection.checkpoint().schema_version().get(),
            1
        );
        assert_eq!(
            manager
                .inherited_component_state(source_scope)
                .await?
                .first()
                .ok_or("source component state disappeared after rejected upgrade")?
                .decode(&compatible_component_codec(1)?)?,
            41,
        );

        let mut restart = repository.begin().await?;
        let target_job = restart
            .create_job_execution_with_upgrade(instance.id(), &selected)
            .await?;
        let target_step = restart
            .create_flow_step_execution(
                target_job.id(),
                &target_step_name,
                &target_node,
                StartLimit::UNRESTRICTED,
            )
            .await?;
        restart.commit().await?;

        let target_scope = ChunkTransactionContext::new(target_job.id(), target_step.id());
        let transformed = manager.load_committed_state(target_scope).await?;
        assert_eq!(transformed.checkpoint().schema_version().get(), 2);
        assert_eq!(transformed.execution_context().schema_version().get(), 2);
        let checkpoint_payload: serde_json::Value =
            serde_json::from_slice(&transformed.checkpoint().payload_json()?)?;
        assert_eq!(
            checkpoint_payload
                .get("position")
                .and_then(serde_json::Value::as_u64),
            Some(101)
        );
        let context_payload: serde_json::Value =
            serde_json::from_slice(&transformed.execution_context().payload_json()?)?;
        assert_eq!(
            context_payload
                .get("upgraded")
                .and_then(serde_json::Value::as_bool),
            Some(true)
        );

        let components = manager.inherited_component_state(target_scope).await?;
        assert_eq!(components.len(), 1);
        assert_eq!(components[0].namespace().as_str(), "upgrade.stream");
        assert_eq!(components[0].schema_version().get(), 2);
        assert_eq!(components[0].decode(&compatible_component_codec(2)?)?, 42);

        let mut inspect = repository.begin().await?;
        let repeat = inspect
            .latest_repeat_execution(instance.id(), &target_node, &RepeatId::new("window")?)
            .await?
            .ok_or("transformed repeat state missing")?;
        assert_eq!(repeat.step_execution_id(), target_step.id());
        assert_eq!(repeat.definition_node_id(), &target_node);
        assert_eq!(repeat.state().schema_version().get(), 2);
        assert_eq!(repeat.plan_fingerprint(), target_plan.fingerprint());
        let repeat_payload: serde_json::Value =
            serde_json::from_slice(&repeat.state().payload_json()?)?;
        assert_eq!(
            repeat_payload
                .get("value")
                .and_then(serde_json::Value::as_u64),
            Some(8)
        );

        let scope = inspect
            .scope_resolution_provenance(
                ScopeKind::Step,
                &ScopedComponentId::new("client")?,
                target_job.id(),
                Some(target_step.id()),
            )
            .await?;
        assert_eq!(scope.len(), 1);
        assert_eq!(scope[0].owner_job_execution_id(), target_job.id());
        assert_eq!(scope[0].owner_step_execution_id(), Some(target_step.id()));
        match scope[0].source() {
            ScopeResolutionSource::StepContext {
                node,
                step_execution_id,
                schema,
                schema_version,
                ..
            } => {
                assert_eq!(node, &target_node);
                assert_eq!(*step_execution_id, Some(target_step.id()));
                assert_eq!(schema.as_str(), "postgres.chunk.context");
                assert_eq!(schema_version.get(), 2);
            }
            _ => {
                return Err(std::io::Error::other("unexpected transformed scope source").into());
            }
        }
        inspect.rollback().await?;

        repository.close().await?;
        remove_job_rows(&runtime_url, JOB).await?;
        Ok::<(), Box<dyn Error>>(())
    })
}

#[test]
#[allow(
    clippy::too_many_lines,
    reason = "the end-to-end restart scenario keeps transactional phases and evidence contiguous"
)]
fn durable_restart_requires_compatible_definition_and_inherits_checkpoint()
-> Result<(), Box<dyn Error>> {
    let Some(runtime_url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        const JOB: &str = "postgres_durable_restart";
        remove_job_rows(&runtime_url, JOB).await?;
        let repository = PostgresJobRepository::connect(
            plaintext_config(runtime_url.clone())?,
            Arc::new(FixedClock(UNIX_EPOCH + Duration::from_secs(700))),
        )
        .await?;
        let job_name = JobName::new(JOB)?;
        let source_step = StepName::new("import-v1")?;
        let target_step = StepName::new("import-v2")?;
        let restart_contract = || -> Result<ChunkRestartContract, Box<dyn Error>> {
            Ok(ChunkRestartContract::new(
                StateSchemaId::new("postgres.chunk.position")?,
                StateSchemaVersion::new(1)?,
                StateSchemaId::new("postgres.chunk.context")?,
                StateSchemaVersion::new(1)?,
                ChunkDeliveryMode::AtomicSameResource,
            ))
        };
        let v1 = DefinitionIdentity::chunk(
            &job_name,
            &source_step,
            ChunkSize::new(2)?,
            DefinitionRevision::new("v1")?,
            &ChunkComponentRevisions::new(
                ComponentRevision::new("reader-v1")?,
                ComponentRevision::new("processor-v1")?,
                ComponentRevision::new("writer-v1")?,
                ComponentRevision::new("checkpoint-codec-v1")?,
                restart_contract()?,
            ),
        )?;
        let v2 = DefinitionIdentity::chunk(
            &job_name,
            &target_step,
            ChunkSize::new(2)?,
            DefinitionRevision::new("v2")?,
            &ChunkComponentRevisions::new(
                ComponentRevision::new("reader-v2-compatible")?,
                ComponentRevision::new("processor-v2-compatible")?,
                ComponentRevision::new("writer-v2-compatible")?,
                ComponentRevision::new("checkpoint-codec-v1")?,
                restart_contract()?,
            ),
        )?;
        let drifted_v1 = DefinitionIdentity::chunk(
            &job_name,
            &source_step,
            ChunkSize::new(2)?,
            DefinitionRevision::new("v1")?,
            &ChunkComponentRevisions::new(
                ComponentRevision::new("reader-v1-drifted")?,
                ComponentRevision::new("processor-v1")?,
                ComponentRevision::new("writer-v1")?,
                ComponentRevision::new("checkpoint-codec-v1")?,
                restart_contract()?,
            ),
        )?;
        let key = JobInstanceKey::new(job_name.clone(), &JobParameters::new());

        let mut create = repository.begin().await?;
        let instance = create
            .select_or_create_job_instance(&key)
            .await?
            .instance()
            .clone();
        let first = create
            .create_job_execution_with_definition(instance.id(), &v1)
            .await?;
        let first_step = create
            .create_step_execution(first.id(), &source_step)
            .await?;
        create.commit().await?;

        let started_at = UNIX_EPOCH + Duration::from_secs(701);
        let mut start = repository.begin().await?;
        let started_job = start
            .transition_job_execution(
                first.id(),
                first.version(),
                LifecycleTransition::new(BatchStatus::Started, started_at),
            )
            .await?;
        start
            .transition_step_execution(
                first_step.id(),
                first_step.version(),
                LifecycleTransition::new(BatchStatus::Started, started_at),
            )
            .await?;
        start.commit().await?;

        let manager = postgres_chunk_transactions(&repository);
        let scope = ChunkTransactionContext::new(first.id(), first_step.id());
        let mut chunk = manager.begin_for(scope).await?;
        chunk
            .commit(
                ChunkCounts::new(
                    ChunkCount::new(2),
                    ChunkCount::new(2),
                    ChunkCount::new(2),
                    ChunkCount::ZERO,
                )?,
                ChunkFaultProgress::NONE,
            )
            .await?;
        let committed = manager.load_committed_state(scope).await?;
        assert_eq!(committed.checkpoint(), &chunk_checkpoint(2)?);

        let failed_at = UNIX_EPOCH + Duration::from_secs(702);
        let mut fail = repository.begin().await?;
        fail.transition_step_execution(
            first_step.id(),
            committed.step_execution().version(),
            LifecycleTransition::failed(
                failed_at,
                FailureSummary::new(FailureCategory::UserComponent, FailureId::new(901)?),
            ),
        )
        .await?;
        fail.transition_job_execution(
            first.id(),
            started_job.version(),
            LifecycleTransition::failed(
                failed_at,
                FailureSummary::new(FailureCategory::UserComponent, FailureId::new(902)?),
            ),
        )
        .await?;
        fail.commit().await?;

        let mut incompatible = repository.begin().await?;
        assert_eq!(
            incompatible
                .create_job_execution_with_definition(instance.id(), &drifted_v1)
                .await,
            Err(RepositoryError::DefinitionDrift {
                job_name: job_name.clone(),
                revision: DefinitionRevision::new("v1")?,
            })
        );
        incompatible.rollback().await?;

        let mut incompatible = repository.begin().await?;
        assert_eq!(
            incompatible
                .create_job_execution_with_definition(instance.id(), &v2)
                .await,
            Err(RepositoryError::IncompatibleDefinition {
                instance_id: instance.id(),
            })
        );
        incompatible.rollback().await?;

        let upgrade = DefinitionUpgrade::transformed(
            DefinitionUpgradeKey::new("v1-to-v2")?,
            DefinitionUpgradeRevision::new("edge-v1")?,
            v1,
            v2.clone(),
            [DefinitionNodeUpgrade::new(
                NodeId::new(source_step.as_str())?,
                NodeId::new(target_step.as_str())?,
            )],
            [],
        )?;
        let selected = DefinitionUpgradeExecution::new(upgrade.clone(), [])?;
        let mut register = repository.begin().await?;
        register
            .register_definition_upgrade(&job_name, &upgrade)
            .await?;
        register.commit().await?;

        let mut restart = repository.begin().await?;
        let second = restart
            .create_job_execution_with_upgrade(instance.id(), &selected)
            .await?;
        let second_step = restart
            .create_step_execution(second.id(), &target_step)
            .await?;
        restart.commit().await?;
        assert_ne!(first.id(), second.id());
        assert_ne!(first_step.id(), second_step.id());

        let resumed = manager
            .load_committed_state(ChunkTransactionContext::new(second.id(), second_step.id()))
            .await?;
        assert_eq!(resumed.checkpoint(), &chunk_checkpoint(2)?);
        assert_eq!(resumed.execution_context(), &chunk_context()?);
        assert_eq!(resumed.step_execution().metadata().counts().committed(), 1);

        repository.close().await?;
        remove_job_rows(&runtime_url, JOB).await?;
        Ok::<(), Box<dyn Error>>(())
    })
}

async fn stop_execution_at(
    repository: &PostgresJobRepository,
    execution_id: oxide_batch::JobExecutionId,
    at: SystemTime,
) -> Result<(), RepositoryError> {
    let mut unit = repository.begin().await?;
    let execution = unit
        .get_job_execution(execution_id)
        .await?
        .ok_or(RepositoryError::JobExecutionNotFound { id: execution_id })?;
    let started = unit
        .transition_job_execution(
            execution.id(),
            execution.version(),
            LifecycleTransition::new(BatchStatus::Started, at),
        )
        .await?;
    unit.transition_job_execution(
        started.id(),
        started.version(),
        LifecycleTransition::new(BatchStatus::Stopped, at),
    )
    .await?;
    unit.commit().await
}

#[test]
fn retention_excludes_execution_referenced_by_scope_provenance() -> Result<(), Box<dyn Error>> {
    let Some(runtime_url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        const JOB: &str = "postgres_scope_provenance_retention";
        let created_at = UNIX_EPOCH + Duration::from_hours(2);
        remove_job_rows(&runtime_url, JOB).await?;
        let repository = PostgresJobRepository::connect(
            plaintext_config(runtime_url.clone())?,
            Arc::new(FixedClock(created_at)),
        )
        .await?;
        let job_name = JobName::new(JOB)?;
        let step_name = StepName::new("only")?;
        let definition = DefinitionIdentity::tasklet(
            &job_name,
            &step_name,
            DefinitionRevision::new("v1")?,
            &ComponentRevision::new("component-v1")?,
        )?;
        let tenant = ParameterName::new("tenant")?;
        let mut parameters = JobParameters::new();
        parameters.insert(
            tenant.clone(),
            JobParameter::new(
                ParameterValue::string("stable")?,
                ParameterRole::Identifying,
            ),
        )?;
        let key = JobInstanceKey::new(job_name.clone(), &parameters);

        let mut first_unit = repository.begin().await?;
        let instance = first_unit
            .select_or_create_job_instance(&key)
            .await?
            .instance()
            .clone();
        let first = first_unit
            .create_job_execution_with_definition_and_parameters(
                instance.id(),
                &definition,
                &parameters,
            )
            .await?;
        let provenance = ScopeResolutionProvenance::new(
            ScopeKind::Job,
            ScopedComponentId::new("client")?,
            tenant.clone(),
            first.id(),
            None,
            ScopeResolutionSource::JobParameter {
                job_execution_id: first.id(),
                parameter: tenant,
            },
        )?;
        first_unit
            .store_scope_resolution_provenance(std::slice::from_ref(&provenance))
            .await?;
        first_unit.commit().await?;
        stop_execution_at(&repository, first.id(), created_at).await?;

        let mut restart = repository.begin().await?;
        let second = restart
            .create_job_execution_with_definition_and_parameters(
                instance.id(),
                &definition,
                &parameters,
            )
            .await?;
        restart.commit().await?;
        stop_execution_at(&repository, second.id(), created_at).await?;
        repository.close().await?;

        let later = created_at + Duration::from_hours(2);
        let repository = PostgresJobRepository::connect(
            plaintext_config(runtime_url.clone())?,
            Arc::new(FixedClock(later)),
        )
        .await?;
        let request = PurgePlanRequest::new(
            job_name,
            TerminalStatusSet::new([BatchStatus::Stopped])?,
            Duration::from_hours(1),
            PurgeBatchBound::new(10)?,
        )?;
        let mut survey_unit = repository.begin().await?;
        let survey = survey_unit.purge_survey(&request).await?;
        survey_unit.rollback().await?;

        assert!(
            survey
                .candidates()
                .iter()
                .all(|candidate| candidate.job_execution_id() != first.id()),
            "a surviving restart provenance source must not be purgeable",
        );
        assert!(
            survey
                .candidates()
                .iter()
                .any(|candidate| candidate.job_execution_id() == second.id()),
            "the provenance owner remains independently purgeable",
        );

        repository.close().await?;
        remove_job_rows(&runtime_url, JOB).await?;
        Ok::<(), Box<dyn Error>>(())
    })
}

#[test]
fn compatible_restart_with_scope_resolution_provenance_fails_closed() -> Result<(), Box<dyn Error>>
{
    let Some(runtime_url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        const JOB: &str = "postgres_scope_provenance_compatible_restart";
        remove_job_rows(&runtime_url, JOB).await?;
        let repository = PostgresJobRepository::connect(
            plaintext_config(runtime_url.clone())?,
            Arc::new(FixedClock(UNIX_EPOCH + Duration::from_secs(750))),
        )
        .await?;
        let job_name = JobName::new(JOB)?;
        let step_name = StepName::new("only")?;
        let v1 = DefinitionIdentity::tasklet(
            &job_name,
            &step_name,
            DefinitionRevision::new("v1")?,
            &ComponentRevision::new("component-v1")?,
        )?;
        let v2 = DefinitionIdentity::tasklet(
            &job_name,
            &step_name,
            DefinitionRevision::new("v2")?,
            &ComponentRevision::new("component-v2")?,
        )?;
        let tenant = ParameterName::new("tenant")?;
        let mut parameters = JobParameters::new();
        parameters.insert(
            tenant.clone(),
            JobParameter::new(
                ParameterValue::string("stable")?,
                ParameterRole::Identifying,
            ),
        )?;
        let key = JobInstanceKey::new(job_name.clone(), &parameters);

        let mut create = repository.begin().await?;
        let instance = create
            .select_or_create_job_instance(&key)
            .await?
            .instance()
            .clone();
        let first = create
            .create_job_execution_with_definition_and_parameters(instance.id(), &v1, &parameters)
            .await?;
        let provenance = ScopeResolutionProvenance::new(
            ScopeKind::Job,
            ScopedComponentId::new("client")?,
            tenant.clone(),
            first.id(),
            None,
            ScopeResolutionSource::JobParameter {
                job_execution_id: first.id(),
                parameter: tenant,
            },
        )?;
        create
            .store_scope_resolution_provenance(std::slice::from_ref(&provenance))
            .await?;
        create.commit().await?;

        let at = first.metadata().timestamps().created_at();
        let mut stop = repository.begin().await?;
        let started = stop
            .transition_job_execution(
                first.id(),
                first.version(),
                LifecycleTransition::new(BatchStatus::Started, at),
            )
            .await?;
        stop.transition_job_execution(
            started.id(),
            started.version(),
            LifecycleTransition::new(BatchStatus::Stopped, at),
        )
        .await?;
        stop.commit().await?;

        let upgrade = DefinitionUpgrade::transformed(
            DefinitionUpgradeKey::new("scope-v1-to-v2")?,
            DefinitionUpgradeRevision::new("scope-edge-v1")?,
            v1,
            v2.clone(),
            [DefinitionNodeUpgrade::new(
                NodeId::new(step_name.as_str())?,
                NodeId::new(step_name.as_str())?,
            )],
            [],
        )?;
        let selected = DefinitionUpgradeExecution::new(upgrade.clone(), [])?;
        let mut register = repository.begin().await?;
        register
            .register_definition_upgrade(&job_name, &upgrade)
            .await?;
        register.commit().await?;

        let mut strict = repository.begin().await?;
        assert_eq!(
            strict
                .create_job_execution_with_definition_and_parameters(
                    instance.id(),
                    &v2,
                    &parameters,
                )
                .await,
            Err(RepositoryError::IncompatibleDefinition {
                instance_id: instance.id(),
            }),
            "a registered compatible edge never weakens the strict restart path",
        );
        strict.rollback().await?;

        let mut restart = repository.begin().await?;
        let second = restart
            .create_job_execution_with_upgrade_and_parameters(instance.id(), &selected, &parameters)
            .await?;
        let remapped = restart
            .scope_resolution_provenance(
                ScopeKind::Job,
                &ScopedComponentId::new("client")?,
                second.id(),
                None,
            )
            .await?;
        assert_eq!(remapped.len(), 1);
        assert_eq!(remapped[0].owner_job_execution_id(), second.id());
        restart.commit().await?;

        repository.close().await?;
        remove_job_rows(&runtime_url, JOB).await?;
        Ok::<(), Box<dyn Error>>(())
    })
}

#[test]
fn unknown_execution_requires_audited_postgres_recovery() -> Result<(), Box<dyn Error>> {
    let Some(runtime_url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        const JOB: &str = "postgres_explicit_recovery";
        remove_job_rows(&runtime_url, JOB).await?;
        let repository = PostgresJobRepository::connect(
            plaintext_config(runtime_url.clone())?,
            Arc::new(FixedClock(UNIX_EPOCH + Duration::from_secs(800))),
        )
        .await?;
        let key = JobInstanceKey::new(JobName::new(JOB)?, &JobParameters::new());
        let mut create = repository.begin().await?;
        let instance = create
            .select_or_create_job_instance(&key)
            .await?
            .instance()
            .clone();
        let execution = create.create_job_execution(instance.id()).await?;
        let step = create
            .create_step_execution(execution.id(), &StepName::new("import")?)
            .await?;
        let unknown_step = create
            .create_step_execution(execution.id(), &StepName::new("ambiguous-child")?)
            .await?;
        let completed_step = create
            .create_step_execution(execution.id(), &StepName::new("already-complete")?)
            .await?;
        create.commit().await?;
        let mut mark_unknown = repository.begin().await?;
        let started_step = mark_unknown
            .transition_step_execution(
                step.id(),
                step.version(),
                LifecycleTransition::new(
                    BatchStatus::Started,
                    UNIX_EPOCH + Duration::from_secs(800),
                ),
            )
            .await?;
        let unknown_started = mark_unknown
            .transition_step_execution(
                unknown_step.id(),
                unknown_step.version(),
                LifecycleTransition::new(
                    BatchStatus::Started,
                    UNIX_EPOCH + Duration::from_secs(800),
                ),
            )
            .await?;
        let ambiguous_child = mark_unknown
            .transition_step_execution(
                unknown_step.id(),
                unknown_started.version(),
                LifecycleTransition::new(
                    BatchStatus::Unknown,
                    UNIX_EPOCH + Duration::from_secs(800),
                ),
            )
            .await?;
        let completed_started = mark_unknown
            .transition_step_execution(
                completed_step.id(),
                completed_step.version(),
                LifecycleTransition::new(
                    BatchStatus::Started,
                    UNIX_EPOCH + Duration::from_secs(800),
                ),
            )
            .await?;
        let completed_child = mark_unknown
            .transition_step_execution(
                completed_step.id(),
                completed_started.version(),
                LifecycleTransition::new(
                    BatchStatus::Completed,
                    UNIX_EPOCH + Duration::from_secs(800),
                ),
            )
            .await?;
        let unknown = mark_unknown
            .transition_job_execution(
                execution.id(),
                execution.version(),
                LifecycleTransition::new(
                    BatchStatus::Unknown,
                    UNIX_EPOCH + Duration::from_secs(800),
                ),
            )
            .await?;
        mark_unknown.commit().await?;

        let request = RecoveryRequest::mark_failed(
            unknown.version(),
            "DURABLE_INSPECTION_COMPLETE",
            "operator-correlation-7",
            [7; 32],
            FailureCategory::PermanentInfrastructure,
            FailureId::new(903)?,
        )?;
        let mut recover = repository.begin().await?;
        let recovered = recover
            .recover_job_execution(execution.id(), &request)
            .await?;
        recover.commit().await?;
        assert_eq!(
            recovered.execution().metadata().status(),
            BatchStatus::Failed
        );

        let mut child_inspection = repository.begin().await?;
        let recovered_step = child_inspection
            .get_step_execution(step.id())
            .await?
            .ok_or("recovered child step was not found")?;
        assert_eq!(recovered_step.metadata().status(), BatchStatus::Failed);
        assert_eq!(
            recovered_step.metadata().timestamps().ended_at(),
            Some(UNIX_EPOCH + Duration::from_secs(800))
        );
        assert_eq!(recovered_step.version(), started_step.version().next()?);
        assert_eq!(recovered_step.metadata().failure(), request.failure());
        let recovered_unknown = child_inspection
            .get_step_execution(unknown_step.id())
            .await?
            .ok_or("recovered UNKNOWN child step was not found")?;
        assert_eq!(recovered_unknown.metadata().status(), BatchStatus::Failed);
        assert_eq!(
            recovered_unknown.metadata().timestamps().ended_at(),
            Some(UNIX_EPOCH + Duration::from_secs(800))
        );
        assert_eq!(
            recovered_unknown.version(),
            ambiguous_child.version().next()?
        );
        assert_eq!(recovered_unknown.metadata().failure(), request.failure());
        let preserved_completed = child_inspection
            .get_step_execution(completed_step.id())
            .await?
            .ok_or("completed child step was not found")?;
        assert_eq!(
            preserved_completed.metadata().status(),
            BatchStatus::Completed
        );
        assert_eq!(preserved_completed.version(), completed_child.version());
        assert_eq!(
            preserved_completed.metadata().timestamps().ended_at(),
            completed_child.metadata().timestamps().ended_at()
        );
        child_inspection.rollback().await?;

        let mut inspect = repository.begin().await?;
        assert_eq!(
            inspect.recovery_decision(execution.id()).await?,
            Some(recovered.decision().clone())
        );
        let restarted = inspect.create_job_execution(instance.id()).await?;
        inspect.commit().await?;
        assert_ne!(restarted.id(), execution.id());

        repository.close().await?;
        remove_job_rows(&runtime_url, JOB).await?;
        Ok::<(), Box<dyn Error>>(())
    })
}

#[test]
fn committed_chunk_advances_checkpoint() -> Result<(), Box<dyn Error>> {
    let Some(runtime_url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let Some(migrator_url) = migrator_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_MIGRATOR_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        prepare_business_fixture(&migrator_url).await?;
        for job_name in [
            "postgres_chunk_commit",
            "postgres_chunk_rollback",
            "postgres_chunk_ack_failure",
        ] {
            remove_job_rows(&runtime_url, job_name).await?;
        }
        let repository = PostgresJobRepository::connect(
            plaintext_config(runtime_url.clone())?,
            Arc::new(FixedClock(UNIX_EPOCH + Duration::from_secs(500))),
        )
        .await?;

        let (committed, manager) =
            launch_postgres_chunk(&repository, "postgres_chunk_commit", false, false).await?;
        assert_eq!(
            committed.chunk().ok_or("chunk report missing")?.outcome(),
            ChunkExecutionOutcome::Completed
        );
        let committed_scope = ChunkTransactionContext::new(
            committed.launch().job_execution().id(),
            committed.launch().step_execution().id(),
        );
        let durable = manager.load_committed_state(committed_scope).await?;
        assert_eq!(
            durable.step_execution().metadata().counts(),
            oxide_batch::ExecutionCounts::new(3, 3, 3, 0, 2, 0)
        );
        assert_eq!(durable.checkpoint(), &chunk_checkpoint(3)?);
        assert_eq!(
            business_items(&runtime_url, "postgres_chunk_commit").await?,
            [10, 20, 30]
        );

        let (rolled_back, manager) =
            launch_postgres_chunk(&repository, "postgres_chunk_rollback", true, false).await?;
        assert!(matches!(
            rolled_back.chunk().ok_or("chunk report missing")?.outcome(),
            ChunkExecutionOutcome::Failed(_)
        ));
        let rolled_back_scope = ChunkTransactionContext::new(
            rolled_back.launch().job_execution().id(),
            rolled_back.launch().step_execution().id(),
        );
        let durable = manager.load_committed_state(rolled_back_scope).await?;
        assert_eq!(
            durable.step_execution().metadata().counts(),
            oxide_batch::ExecutionCounts::new(0, 0, 0, 0, 0, 1)
        );
        assert_ne!(durable.checkpoint(), &chunk_checkpoint(2)?);
        assert_eq!(
            business_items(&runtime_url, "postgres_chunk_rollback")
                .await?
                .len(),
            0
        );

        let (ack_failed, manager) =
            launch_postgres_chunk(&repository, "postgres_chunk_ack_failure", false, true).await?;
        assert!(matches!(
            ack_failed.chunk().ok_or("chunk report missing")?.outcome(),
            ChunkExecutionOutcome::Failed(_)
        ));
        let ack_scope = ChunkTransactionContext::new(
            ack_failed.launch().job_execution().id(),
            ack_failed.launch().step_execution().id(),
        );
        let durable = manager.load_committed_state(ack_scope).await?;
        assert_eq!(durable.checkpoint(), &chunk_checkpoint(2)?);
        assert_eq!(durable.step_execution().metadata().counts().committed(), 1);
        assert_eq!(
            business_items(&runtime_url, "postgres_chunk_ack_failure").await?,
            [10, 20]
        );

        repository.close().await?;
        Ok::<(), Box<dyn Error>>(())
    })
}

#[test]
fn writer_failure_rolls_back_business_and_checkpoint() -> Result<(), Box<dyn Error>> {
    let Some(runtime_url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let Some(migrator_url) = migrator_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_MIGRATOR_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        const JOB: &str = "postgres_writer_failure";
        prepare_business_fixture(&migrator_url).await?;
        remove_job_rows(&runtime_url, JOB).await?;
        let repository = PostgresJobRepository::connect(
            plaintext_config(runtime_url.clone())?,
            Arc::new(FixedClock(UNIX_EPOCH + Duration::from_secs(500))),
        )
        .await?;

        let (report, manager) = launch_postgres_chunk(&repository, JOB, true, false).await?;
        assert!(matches!(
            report.chunk().ok_or("chunk report missing")?.outcome(),
            ChunkExecutionOutcome::Failed(_)
        ));
        let scope = ChunkTransactionContext::new(
            report.launch().job_execution().id(),
            report.launch().step_execution().id(),
        );
        let durable = manager.load_committed_state(scope).await?;
        assert_eq!(
            durable.step_execution().metadata().counts(),
            oxide_batch::ExecutionCounts::new(0, 0, 0, 0, 0, 1)
        );
        assert_ne!(durable.checkpoint(), &chunk_checkpoint(2)?);
        assert_eq!(business_items(&runtime_url, JOB).await?.len(), 0);

        repository.close().await?;
        remove_job_rows(&runtime_url, JOB).await?;
        Ok::<(), Box<dyn Error>>(())
    })
}

async fn create_started_chunk_scope(
    repository: &PostgresJobRepository,
    job_name: &str,
) -> Result<ChunkTransactionContext, Box<dyn Error>> {
    let key = JobInstanceKey::new(JobName::new(job_name)?, &JobParameters::new());
    let mut create = repository.begin().await?;
    let instance = create
        .select_or_create_job_instance(&key)
        .await?
        .instance()
        .clone();
    let job = create.create_job_execution(instance.id()).await?;
    let step = create
        .create_step_execution(job.id(), &StepName::new("import")?)
        .await?;
    create.commit().await?;

    let now = UNIX_EPOCH + Duration::from_secs(700);
    let mut start = repository.begin().await?;
    start
        .transition_job_execution(
            job.id(),
            job.version(),
            LifecycleTransition::new(BatchStatus::Started, now),
        )
        .await?;
    start
        .transition_step_execution(
            step.id(),
            step.version(),
            LifecycleTransition::new(BatchStatus::Started, now),
        )
        .await?;
    start.commit().await?;
    Ok(ChunkTransactionContext::new(job.id(), step.id()))
}

#[test]
fn optimistic_conflict_has_one_winner() -> Result<(), Box<dyn Error>> {
    let Some(runtime_url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let Some(migrator_url) = migrator_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_MIGRATOR_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        const JOB: &str = "postgres_chunk_conflict";
        prepare_business_fixture(&migrator_url).await?;
        remove_job_rows(&runtime_url, JOB).await?;
        let repository = PostgresJobRepository::connect(
            plaintext_config(runtime_url.clone())?,
            Arc::new(FixedClock(UNIX_EPOCH + Duration::from_secs(700))),
        )
        .await?;
        let scope = create_started_chunk_scope(&repository, JOB).await?;
        let manager = postgres_chunk_transactions(&repository);
        let mut winner = manager.begin_for(scope).await?;
        let mut loser = manager.begin_for(scope).await?;
        let winner_values = [BusinessValue::text(JOB), BusinessValue::i64(1)];
        winner
            .business_transaction()
            .ok_or("winner was not enlisted")?
            .execute(BusinessStatement::new(
                "INSERT INTO oxide_batch_business.chunk_output \
                 (job_name, item) VALUES ($1, $2)",
                &winner_values,
            ))
            .await?;
        let loser_values = [BusinessValue::text(JOB), BusinessValue::i64(2)];
        loser
            .business_transaction()
            .ok_or("loser was not enlisted")?
            .execute(BusinessStatement::new(
                "INSERT INTO oxide_batch_business.chunk_output \
                 (job_name, item) VALUES ($1, $2)",
                &loser_values,
            ))
            .await?;
        let counts = ChunkCounts::new(
            ChunkCount::new(1),
            ChunkCount::new(1),
            ChunkCount::new(1),
            ChunkCount::ZERO,
        )?;
        winner.commit(counts, ChunkFaultProgress::NONE).await?;
        assert_eq!(
            loser.commit(counts, ChunkFaultProgress::NONE).await,
            Err(ChunkTransactionError::NotCommitted)
        );
        assert_eq!(business_items(&runtime_url, JOB).await?, [1]);
        let durable = manager.load_committed_state(scope).await?;
        assert_eq!(durable.step_execution().metadata().counts().committed(), 1);
        repository.close().await?;
        Ok::<(), Box<dyn Error>>(())
    })
}

#[test]
fn postgres_chunk_disconnect_is_known_not_committed_before_commit() -> Result<(), Box<dyn Error>> {
    let Some(runtime_url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let Some(migrator_url) = migrator_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_MIGRATOR_TEST_URL is not set");
        return Ok(());
    };
    let Some(admin_url) = admin_url() else {
        eprintln!(
            "skipped: neither OXIDEBATCH_POSTGRES_ADMIN_TEST_URL nor \
             OXIDEBATCH_POSTGRES_MIGRATOR_TEST_URL is set"
        );
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        const JOB: &str = "postgres_chunk_disconnect";
        prepare_business_fixture(&migrator_url).await?;
        remove_job_rows(&runtime_url, JOB).await?;
        let repository = PostgresJobRepository::connect(
            plaintext_config(runtime_url.clone())?,
            Arc::new(FixedClock(UNIX_EPOCH + Duration::from_secs(700))),
        )
        .await?;
        let scope = create_started_chunk_scope(&repository, JOB).await?;
        let manager = postgres_chunk_transactions(&repository);
        let mut transaction = manager.begin_for(scope).await?;
        let values = [BusinessValue::text(JOB), BusinessValue::i64(1)];
        transaction
            .business_transaction()
            .ok_or("transaction was not enlisted")?
            .execute(BusinessStatement::new(
                "INSERT INTO oxide_batch_business.chunk_output \
                 (job_name, item) VALUES ($1, $2)",
                &values,
            ))
            .await?;

        let admin = PgPoolOptions::new()
            .max_connections(1)
            .connect(&admin_url)
            .await?;
        let terminated: bool = sqlx::query_scalar(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
             WHERE application_name = 'oxide-batch' \
             AND state = 'idle in transaction' \
             ORDER BY backend_start DESC LIMIT 1",
        )
        .fetch_one(&admin)
        .await?;
        assert!(terminated);
        let counts = ChunkCounts::new(
            ChunkCount::new(1),
            ChunkCount::new(1),
            ChunkCount::new(1),
            ChunkCount::ZERO,
        )?;
        assert_eq!(
            transaction.commit(counts, ChunkFaultProgress::NONE).await,
            Err(ChunkTransactionError::NotCommitted)
        );
        assert_eq!(business_items(&runtime_url, JOB).await?.len(), 0);
        let durable = manager.load_committed_state(scope).await?;
        assert_eq!(
            durable.step_execution().metadata().counts(),
            oxide_batch::ExecutionCounts::default()
        );
        admin.close().await;
        repository.close().await?;
        Ok::<(), Box<dyn Error>>(())
    })
}

/// Builds the bounded policy the durable fault-state fixture installs.
fn fault_policy() -> Result<FaultPolicy, Box<dyn Error>> {
    Ok(FaultPolicy::new(
        FaultClassifier::new(
            ClassifierRevision::new("postgres_fault_v1")?,
            [FaultRule::new(
                FaultPhase::Write,
                FailureCategory::Timeout,
                FaultAction::retry(),
            )?],
        )?,
        RetryLimit::new(3)?,
        RetryStateLimit::new(8)?,
        SkipLimit::new(4),
        BackoffPolicy::none(),
    )?)
}

/// Creates and starts one chunk step at `started_at`.
///
/// The instant must not precede the repository clock, because the clock stamps
/// `created_at` and the lifecycle rejects a start before creation.
async fn started_chunk_step(
    repository: &PostgresJobRepository,
    job_name: &JobName,
    step_name: &StepName,
    started_at: SystemTime,
) -> Result<ChunkTransactionContext, Box<dyn Error>> {
    let key = JobInstanceKey::new(job_name.clone(), &JobParameters::new());
    let mut create = repository.begin().await?;
    let instance = create
        .select_or_create_job_instance(&key)
        .await?
        .instance()
        .clone();
    let execution = create.create_job_execution(instance.id()).await?;
    let step = create
        .create_step_execution(execution.id(), step_name)
        .await?;
    create.commit().await?;

    let mut start = repository.begin().await?;
    start
        .transition_job_execution(
            execution.id(),
            execution.version(),
            LifecycleTransition::new(BatchStatus::Started, started_at),
        )
        .await?;
    start
        .transition_step_execution(
            step.id(),
            step.version(),
            LifecycleTransition::new(BatchStatus::Started, started_at),
        )
        .await?;
    start.commit().await?;
    Ok(ChunkTransactionContext::new(execution.id(), step.id()))
}

async fn step_counters(
    url: &str,
    step: StepExecutionId,
) -> Result<(i64, i64, i64, i64), sqlx::Error> {
    let pool = PgPoolOptions::new().max_connections(1).connect(url).await?;
    let row: (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT write_retry_count, rollback_count, process_skip_count, no_rollback_count \
         FROM oxide_batch.ob_step_execution WHERE id = $1",
    )
    .bind(i64::try_from(step.get()).unwrap_or(i64::MAX))
    .fetch_one(&pool)
    .await?;
    pool.close().await;
    Ok(row)
}

#[test]
fn retry_reservation_is_a_durable_compare_and_swap() -> Result<(), Box<dyn Error>> {
    const JOB: &str = "postgres_fault_reservation_job";

    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        remove_job_rows(&url, JOB).await?;
        let repository = PostgresJobRepository::connect(
            plaintext_config(url.clone())?,
            Arc::new(FixedClock(UNIX_EPOCH + Duration::from_secs(910))),
        )
        .await?;
        let job_name = JobName::new(JOB)?;
        let step_name = StepName::new("import")?;
        let scope = started_chunk_step(
            &repository,
            &job_name,
            &step_name,
            UNIX_EPOCH + Duration::from_secs(910),
        )
        .await?;
        let policy = fault_policy()?;

        let state = PostgresFaultState::new(repository.clone(), &policy);
        state.bind(scope).await?;
        let key = RetryKey::from_bytes([7; 32]);
        assert_eq!(state.reserved_ordinal(key).await?, None);
        assert_eq!(state.unresolved().await?, 0);

        state
            .reserve(RetryReservation::new(
                key,
                FaultPhase::Write,
                FailureCategory::Timeout,
                RetryOrdinal::new(1)?,
            ))
            .await?;

        // The same ordinal is never spent twice, even by a writer that still
        // believes the initial call failed.
        assert_eq!(
            state
                .reserve(RetryReservation::new(
                    key,
                    FaultPhase::Write,
                    FailureCategory::Timeout,
                    RetryOrdinal::new(1)?,
                ))
                .await,
            Err(FaultStateError::StaleReservation)
        );

        // A new process inherits the reserved ordinal instead of restarting the
        // retry budget.
        let restarted = PostgresFaultState::new(repository.clone(), &policy);
        restarted.bind(scope).await?;
        assert_eq!(
            restarted.reserved_ordinal(key).await?,
            Some(RetryOrdinal::new(1)?)
        );
        assert_eq!(restarted.unresolved().await?, 1);
        restarted
            .reserve(RetryReservation::new(
                key,
                FaultPhase::Write,
                FailureCategory::Timeout,
                RetryOrdinal::new(2)?,
            ))
            .await?;

        let (write_retries, rollbacks, _, _) =
            step_counters(&url, scope.step_execution_id()).await?;
        assert_eq!(write_retries, 2);
        assert_eq!(rollbacks, 2);

        // An unbound store cannot read or write any step.
        let unbound = PostgresFaultState::new(repository.clone(), &policy);
        assert_eq!(unbound.unresolved().await, Err(FaultStateError::Unbound));

        repository.close().await?;
        remove_job_rows(&url, JOB).await?;
        Ok::<(), Box<dyn Error>>(())
    })?;
    Ok(())
}

#[test]
fn skips_counters_and_fault_state_commit_with_the_chunk() -> Result<(), Box<dyn Error>> {
    const JOB: &str = "postgres_fault_commit_job";

    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        remove_job_rows(&url, JOB).await?;
        let repository = PostgresJobRepository::connect(
            plaintext_config(url.clone())?,
            Arc::new(FixedClock(UNIX_EPOCH + Duration::from_secs(920))),
        )
        .await?;
        let job_name = JobName::new(JOB)?;
        let step_name = StepName::new("import")?;
        let scope = started_chunk_step(
            &repository,
            &job_name,
            &step_name,
            UNIX_EPOCH + Duration::from_secs(920),
        )
        .await?;
        let policy = fault_policy()?;

        let state = PostgresFaultState::new(repository.clone(), &policy);
        state.bind(scope).await?;
        let key = RetryKey::from_bytes([11; 32]);
        state
            .reserve(RetryReservation::new(
                key,
                FaultPhase::Write,
                FailureCategory::Timeout,
                RetryOrdinal::new(1)?,
            ))
            .await?;
        assert_eq!(state.unresolved().await?, 1);

        let manager = postgres_chunk_transactions(&repository);
        let mut rolled_back = manager.begin_for(scope).await?;
        rolled_back.rollback().await?;
        // A rolled-back attempt leaves the reservation and every counter alone.
        assert_eq!(state.unresolved().await?, 1);
        let (_, _, skips, no_rollbacks) = step_counters(&url, scope.step_execution_id()).await?;
        assert_eq!((skips, no_rollbacks), (0, 0));

        let mut chunk = manager.begin_for(scope).await?;
        chunk
            .commit(
                ChunkCounts::new(
                    ChunkCount::new(2),
                    ChunkCount::new(1),
                    ChunkCount::new(1),
                    ChunkCount::ZERO,
                )?,
                ChunkFaultProgress::new(SkipCounts::new(0, 1, 0), 1),
            )
            .await?;

        let (_, _, skips, no_rollbacks) = step_counters(&url, scope.step_execution_id()).await?;
        assert_eq!((skips, no_rollbacks), (1, 1));
        // The commit that advanced the checkpoint superseded the whole retry
        // generation, so no key survives to be spent again.
        assert_eq!(state.unresolved().await?, 0);
        assert_eq!(state.reserved_ordinal(key).await?, None);

        let committed = manager.load_committed_state(scope).await?;
        assert_eq!(committed.fault_progress().skips().process(), 1);
        assert_eq!(committed.fault_progress().no_rollbacks(), 1);
        assert_eq!(committed.fault_progress().retries().write(), 1);
        assert_eq!(committed.fault_state().len(), 0);

        let inherited = manager.inherited_progress(scope).await?;
        assert_eq!(inherited.read_ordinal(), 2);
        assert_eq!(inherited.fault().skips().process(), 1);
        assert_eq!(inherited.fault().no_rollbacks(), 1);

        repository.close().await?;
        remove_job_rows(&url, JOB).await?;
        Ok::<(), Box<dyn Error>>(())
    })?;
    Ok(())
}

#[test]
fn corrupt_fault_state_fails_before_component_work() -> Result<(), Box<dyn Error>> {
    const JOB: &str = "postgres_fault_corruption_job";

    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        remove_job_rows(&url, JOB).await?;
        let repository = PostgresJobRepository::connect(
            plaintext_config(url.clone())?,
            Arc::new(FixedClock(UNIX_EPOCH + Duration::from_secs(930))),
        )
        .await?;
        let job_name = JobName::new(JOB)?;
        let step_name = StepName::new("import")?;
        let scope = started_chunk_step(
            &repository,
            &job_name,
            &step_name,
            UNIX_EPOCH + Duration::from_secs(930),
        )
        .await?;
        let policy = fault_policy()?;

        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await?;
        let step_id = i64::try_from(scope.step_execution_id().get())?;
        sqlx::query(
            "UPDATE oxide_batch.ob_step_execution \
             SET fault_state_checksum = decode(repeat('ee', 32), 'hex') WHERE id = $1",
        )
        .bind(step_id)
        .execute(&pool)
        .await?;

        let state = PostgresFaultState::new(repository.clone(), &policy);
        assert_eq!(
            state.bind(scope).await,
            Err(FaultStateError::Corrupt(
                FaultStateFormatError::ChecksumMismatch
            ))
        );
        let manager = postgres_chunk_transactions(&repository);
        assert!(manager.load_committed_state(scope).await.is_err());
        assert_eq!(
            manager.inherited_progress(scope).await,
            Err(ChunkTransactionError::NotCommitted)
        );

        // A newer fault-state schema is unsupported rather than guessed.
        sqlx::query(
            "UPDATE oxide_batch.ob_step_execution \
             SET fault_state_checksum = decode($2, 'hex'), fault_state_schema_version = 2 \
             WHERE id = $1",
        )
        .bind(step_id)
        .bind("a491114819e0d3bd8b7ca004dc0636f95b45e2fcb1a67ddb5726beaea12f9922")
        .execute(&pool)
        .await?;
        assert!(manager.inherited_progress(scope).await.is_err());
        pool.close().await;

        repository.close().await?;
        remove_job_rows(&url, JOB).await?;
        Ok::<(), Box<dyn Error>>(())
    })?;
    Ok(())
}

/// Finds the backend PID holding a lock on `ob_job_instance` whose query
/// contains `query_fragment`.
///
/// Assumes `--test-threads=1` (matching `.github/workflows/ci.yml` and
/// `newer_schema_is_rejected_without_guessing_compatibility`) because
/// `PostgresConfig` pins `application_name("oxide-batch")`.
async fn find_instance_lock_blocker_pid(
    pool: &sqlx::PgPool,
    query_fragment: &str,
) -> Result<i32, Box<dyn Error>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let pid: Option<i32> = sqlx::query_scalar(
            "SELECT activity.pid \
             FROM pg_stat_activity activity \
             JOIN pg_locks lock ON lock.pid = activity.pid \
             WHERE activity.datname = current_database() \
               AND activity.pid <> pg_backend_pid() \
               AND activity.backend_type = 'client backend' \
               AND activity.state = 'idle in transaction' \
               AND lock.granted \
               AND lock.relation = 'oxide_batch.ob_job_instance'::regclass \
               AND lock.mode IN ('RowShareLock', 'RowExclusiveLock') \
               AND activity.query LIKE '%' || $1 || '%' \
             LIMIT 1",
        )
        .bind(query_fragment)
        .fetch_optional(pool)
        .await?;
        if let Some(pid) = pid {
            return Ok(pid);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("timed out finding blocker pid matching {query_fragment}").into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_for_lock_waiter(
    pool: &sqlx::PgPool,
    blocker_pid: i32,
    query_fragment: &str,
) -> Result<(), Box<dyn Error>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
               SELECT 1 FROM pg_stat_activity activity \
               JOIN pg_locks lock ON lock.pid = activity.pid \
               WHERE activity.datname = current_database() \
                 AND activity.pid <> pg_backend_pid() \
                 AND activity.wait_event_type = 'Lock' \
                 AND NOT lock.granted \
                 AND (lock.locktype = 'transactionid' \
                   OR lock.relation = 'oxide_batch.ob_job_instance'::regclass \
                   OR lock.relation = 'oxide_batch.ob_job_execution'::regclass) \
                 AND activity.query LIKE '%' || $1 || '%' \
                 AND $2 = ANY(pg_blocking_pids(activity.pid)) \
             )",
        )
        .bind(query_fragment)
        .bind(blocker_pid)
        .fetch_one(pool)
        .await?;
        if waiting {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for lock waiter matching {query_fragment} blocked by {blocker_pid}"
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn cleanup_retention_754_rows(
    pool: &sqlx::PgPool,
    job_names: &[&str],
    op_prefix: &str,
) -> Result<(), sqlx::Error> {
    for job_name in job_names {
        sqlx::query(
            "DELETE FROM oxide_batch.ob_nested_job_link \
             WHERE parent_job_instance_id IN ( \
               SELECT id FROM oxide_batch.ob_job_instance WHERE job_name = $1) \
                OR child_job_instance_id IN ( \
               SELECT id FROM oxide_batch.ob_job_instance WHERE job_name = $1)",
        )
        .bind(job_name)
        .execute(pool)
        .await?;
        sqlx::query(
            "UPDATE oxide_batch.ob_retention_action SET job_instance_id = NULL \
             WHERE job_instance_id IN ( \
               SELECT id FROM oxide_batch.ob_job_instance WHERE job_name = $1)",
        )
        .bind(job_name)
        .execute(pool)
        .await?;
        sqlx::query(
            "UPDATE oxide_batch.ob_job_execution SET restart_of_execution_id = NULL \
             WHERE job_instance_id IN ( \
               SELECT id FROM oxide_batch.ob_job_instance WHERE job_name = $1)",
        )
        .bind(job_name)
        .execute(pool)
        .await?;
    }
    for job_name in job_names {
        let has_fork: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
               SELECT 1 FROM oxide_batch.ob_job_fork_lineage l \
               LEFT JOIN oxide_batch.ob_job_instance ti ON ti.id = l.target_job_instance_id \
               LEFT JOIN oxide_batch.ob_job_execution se ON se.id = l.source_job_execution_id \
               LEFT JOIN oxide_batch.ob_job_instance si ON si.id = se.job_instance_id \
               WHERE ti.job_name = $1 OR si.job_name = $1)",
        )
        .bind(job_name)
        .fetch_one(pool)
        .await?;
        if has_fork {
            continue;
        }
        for stmt in [
            "DELETE FROM oxide_batch.ob_flow_decision \
             WHERE job_execution_id IN ( \
               SELECT execution.id FROM oxide_batch.ob_job_execution execution \
               JOIN oxide_batch.ob_job_instance instance ON instance.id = execution.job_instance_id \
               WHERE instance.job_name = $1)",
            "DELETE FROM oxide_batch.ob_scope_resolution_provenance \
             WHERE owner_job_execution_id IN ( \
               SELECT execution.id FROM oxide_batch.ob_job_execution execution \
               JOIN oxide_batch.ob_job_instance instance ON instance.id = execution.job_instance_id \
               WHERE instance.job_name = $1)",
            "DELETE FROM oxide_batch.ob_step_partition \
             WHERE step_execution_id IN ( \
               SELECT step.id FROM oxide_batch.ob_step_execution step \
               JOIN oxide_batch.ob_job_execution execution ON execution.id = step.job_execution_id \
               JOIN oxide_batch.ob_job_instance instance ON instance.id = execution.job_instance_id \
               WHERE instance.job_name = $1)",
            "DELETE FROM oxide_batch.ob_step_execution WHERE job_execution_id IN ( \
               SELECT execution.id FROM oxide_batch.ob_job_execution execution \
               JOIN oxide_batch.ob_job_instance instance ON instance.id = execution.job_instance_id \
               WHERE instance.job_name = $1)",
            "DELETE FROM oxide_batch.ob_job_execution WHERE job_instance_id IN ( \
               SELECT id FROM oxide_batch.ob_job_instance WHERE job_name = $1)",
            "DELETE FROM oxide_batch.ob_job_instance WHERE job_name = $1",
            "DELETE FROM oxide_batch.ob_job_definition WHERE job_name = $1",
        ] {
            sqlx::query(stmt).bind(job_name).execute(pool).await?;
        }
    }
    sqlx::query("DELETE FROM oxide_batch.ob_retention_action WHERE operation_id LIKE $1 || '%'")
        .bind(op_prefix)
        .execute(pool)
        .await?;
    Ok(())
}

async fn seed_completed_execution_at(
    repository: &PostgresJobRepository,
    job: &str,
    run_key: &str,
    at: SystemTime,
) -> Result<(oxide_batch::JobInstance, oxide_batch::JobExecution), Box<dyn Error>> {
    let mut parameters = JobParameters::new();
    parameters.insert(
        ParameterName::new("run")?,
        JobParameter::new(ParameterValue::string(run_key)?, ParameterRole::Identifying),
    )?;
    let key = JobInstanceKey::new(JobName::new(job)?, &parameters);
    let definition = DefinitionIdentity::tasklet(
        &JobName::new(job)?,
        &StepName::new("only")?,
        DefinitionRevision::new("v1")?,
        &ComponentRevision::new("tasklet-1")?,
    )?;
    let mut unit = repository.begin().await?;
    let instance = unit
        .select_or_create_job_instance(&key)
        .await?
        .instance()
        .clone();
    let created = unit
        .create_job_execution_with_definition(instance.id(), &definition)
        .await?;
    let started = unit
        .transition_job_execution(
            created.id(),
            created.version(),
            LifecycleTransition::new(BatchStatus::Started, at),
        )
        .await?;
    let completed = unit
        .transition_job_execution(
            started.id(),
            started.version(),
            LifecycleTransition::new(BatchStatus::Completed, at),
        )
        .await?;
    unit.commit().await?;
    Ok((instance, completed))
}

#[test]
fn shared_service_contract_passes_on_postgres_retention_hold_first_serializes_and_rejects_purge()
-> Result<(), Box<dyn Error>> {
    const JOB: &str = "pg_754_hold_first";
    const OP_PREFIX: &str = "pg754-hf-";
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await?;
        cleanup_retention_754_rows(&pool, &[JOB], OP_PREFIX).await?;

        let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let t1 = t0 + Duration::from_hours(2);
        let seed_repo = PostgresJobRepository::connect(
            plaintext_config(url.clone())?,
            Arc::new(FixedClock(t0)),
        )
        .await?;
        let (instance, execution) = seed_completed_execution_at(&seed_repo, JOB, "r1", t0).await?;
        seed_repo.close().await?;

        let repo = PostgresJobRepository::connect(
            plaintext_config(url.clone())?
                .with_pool_size(4)?
                .with_lock_timeout(Duration::from_secs(10))?,
            Arc::new(FixedClock(t1)),
        )
        .await?;
        let retention = RetentionService::new(repo.clone(), Arc::new(FixedClock(t1)));
        let request = PurgePlanRequest::new(
            JobName::new(JOB)?,
            TerminalStatusSet::all(),
            Duration::from_hours(1),
            PurgeBatchBound::new(10)?,
        )?;
        let plan = retention.plan_purge(&request).await?;
        assert_eq!(plan.candidates().len(), 1);

        let actor = ActorRef::new("operator:754")?;
        let reason = ReasonCode::new("HOLD_FIRST")?;
        let hold_op = OperationId::new("pg754-hf-hold")?;
        let purge_op = OperationId::new("pg754-hf-purge")?;

        // Hold transaction locks ob_job_instance row first.
        let mut hold_unit = repo.begin().await?;
        hold_unit
            .place_instance_hold(instance.id(), &actor, &reason, t1)
            .await?;
        let hold_blocker_pid =
            find_instance_lock_blocker_pid(&pool, "UPDATE oxide_batch.ob_job_instance").await?;

        let retention_task = retention.clone();
        let plan_task = plan.clone();
        let actor_task = actor.clone();
        let reason_task = reason.clone();
        let purge_op_task = purge_op.clone();
        let purge_handle = tokio::spawn(async move {
            retention_task
                .apply_purge(purge_op_task, actor_task, reason_task, &plan_task)
                .await
        });

        wait_for_lock_waiter(&pool, hold_blocker_pid, "ob_job_instance WHERE id = ANY").await?;

        let hold_draft = RetentionRecordDraft::instance_action(
            RetentionAction::Hold,
            hold_op.clone(),
            actor,
            reason,
            instance.id(),
            t1,
        );
        hold_unit.append_retention_action(&hold_draft).await?;
        hold_unit.commit().await?;

        let purge_result = purge_handle.await?;
        assert!(
            matches!(purge_result, Err(RetentionError::RetentionPlanStale)),
            "expected RetentionPlanStale after hold-first commit, got {purge_result:?}"
        );

        let exec_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM oxide_batch.ob_job_execution WHERE id = $1)",
        )
        .bind(i64::try_from(execution.id().get())?)
        .fetch_one(&pool)
        .await?;
        assert!(
            exec_exists,
            "execution must survive hold-first serialization"
        );
        let hold_actor: Option<String> =
            sqlx::query_scalar("SELECT hold_actor FROM oxide_batch.ob_job_instance WHERE id = $1")
                .bind(i64::try_from(instance.id().get())?)
                .fetch_one(&pool)
                .await?;
        assert_eq!(hold_actor.as_deref(), Some("operator:754"));
        let hold_audits: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM oxide_batch.ob_retention_action \
             WHERE action = 'HOLD' AND operation_id = $1",
        )
        .bind(hold_op.as_str())
        .fetch_one(&pool)
        .await?;
        let purge_audits: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM oxide_batch.ob_retention_action \
             WHERE action = 'APPLY_PURGE' AND operation_id = $1",
        )
        .bind(purge_op.as_str())
        .fetch_one(&pool)
        .await?;
        assert_eq!((hold_audits, purge_audits), (1, 0));

        repo.close().await?;
        cleanup_retention_754_rows(&pool, &[JOB], OP_PREFIX).await?;
        pool.close().await;
        Ok::<(), Box<dyn Error>>(())
    })
}

#[test]
fn shared_service_contract_passes_on_postgres_retention_purge_first_serializes_and_hold_observes_result()
-> Result<(), Box<dyn Error>> {
    const JOB: &str = "pg_754_purge_first";
    const OP_PREFIX: &str = "pg754-pf-";
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await?;
        cleanup_retention_754_rows(&pool, &[JOB], OP_PREFIX).await?;

        let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let t1 = t0 + Duration::from_hours(2);
        let seed_repo = PostgresJobRepository::connect(
            plaintext_config(url.clone())?,
            Arc::new(FixedClock(t0)),
        )
        .await?;
        let (instance_a, exec_a) = seed_completed_execution_at(&seed_repo, JOB, "a", t0).await?;

        let mut params_b = JobParameters::new();
        params_b.insert(
            ParameterName::new("run")?,
            JobParameter::new(ParameterValue::string("b")?, ParameterRole::Identifying),
        )?;
        let key_b = JobInstanceKey::new(JobName::new(JOB)?, &params_b);
        let def_b = DefinitionIdentity::tasklet(
            &JobName::new(JOB)?,
            &StepName::new("only")?,
            DefinitionRevision::new("v1")?,
            &ComponentRevision::new("tasklet-1")?,
        )?;
        let mut unit_b = seed_repo.begin().await?;
        let instance_b = unit_b
            .select_or_create_job_instance(&key_b)
            .await?
            .instance()
            .clone();
        let e1 = unit_b
            .create_job_execution_with_definition(instance_b.id(), &def_b)
            .await?;
        let e1 = unit_b
            .transition_job_execution(
                e1.id(),
                e1.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let e1 = unit_b
            .transition_job_execution(
                e1.id(),
                e1.version(),
                LifecycleTransition::new(BatchStatus::Stopped, t0),
            )
            .await?;
        let e2 = unit_b
            .create_job_execution_with_definition(instance_b.id(), &def_b)
            .await?;
        let e2 = unit_b
            .transition_job_execution(
                e2.id(),
                e2.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let e2 = unit_b
            .transition_job_execution(
                e2.id(),
                e2.version(),
                LifecycleTransition::new(BatchStatus::Stopped, t0),
            )
            .await?;
        unit_b.commit().await?;
        seed_repo.close().await?;

        let repo = PostgresJobRepository::connect(
            plaintext_config(url.clone())?
                .with_pool_size(4)?
                .with_lock_timeout(Duration::from_secs(10))?,
            Arc::new(FixedClock(t1)),
        )
        .await?;
        let retention = RetentionService::new(repo.clone(), Arc::new(FixedClock(t1)));
        let actor = ActorRef::new("operator:754")?;
        let reason = ReasonCode::new("PURGE_FIRST")?;
        let req_all = PurgePlanRequest::new(
            JobName::new(JOB)?,
            TerminalStatusSet::all(),
            Duration::from_hours(1),
            PurgeBatchBound::new(10)?,
        )?;

        // Case A: purge-first deletes instance A; waiting hold observes JobInstanceNotFound.
        let plan_a = PurgePlan::new(
            req_all.clone(),
            PurgeSurvey::new(
                vec![PurgeCandidate::new(
                    instance_a.id(),
                    exec_a.id(),
                    exec_a.version(),
                )],
                PurgeCounts::default(),
            ),
        );
        let mut purge_unit_a = repo.begin().await?;
        let counts_a = purge_unit_a.apply_purge(&plan_a).await?;
        assert_eq!(
            (counts_a.job_executions(), counts_a.job_instances()),
            (1, 1)
        );
        let first_blocker_pid =
            find_instance_lock_blocker_pid(&pool, "RELEASE SAVEPOINT oxide_batch_apply_purge")
                .await?;

        let retention_a = retention.clone();
        let actor_a = actor.clone();
        let reason_a = reason.clone();
        let hold_op_a = OperationId::new("pg754-pf-hold-a")?;
        let hold_a_id = instance_a.id();
        let hold_handle_a = tokio::spawn(async move {
            retention_a
                .place_hold(hold_op_a, actor_a, reason_a, hold_a_id)
                .await
        });
        wait_for_lock_waiter(
            &pool,
            first_blocker_pid,
            "UPDATE oxide_batch.ob_job_instance",
        )
        .await?;
        purge_unit_a
            .append_retention_action(&RetentionRecordDraft::purge(
                OperationId::new("pg754-pf-purge-a")?,
                actor.clone(),
                reason.clone(),
                *plan_a.digest(),
                counts_a,
                plan_a.request().batch(),
                t1,
            ))
            .await?;
        purge_unit_a.commit().await?;

        let hold_res_a = hold_handle_a.await?;
        assert_eq!(
            hold_res_a,
            Err(RetentionError::Repository(
                RepositoryError::JobInstanceNotFound {
                    id: instance_a.id()
                }
            ))
        );
        let hold_a_audits: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM oxide_batch.ob_retention_action \
             WHERE action = 'HOLD' AND operation_id = 'pg754-pf-hold-a'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(hold_a_audits, 0);

        // Case B intentionally uses `Stopped -> Stopped` because
        // partial-instance purge of `Failed -> Completed` is forbidden by the
        // non-resurrection invariant (covered on Postgres by
        // `shared_service_contract_passes_on_postgres`).
        // Case B: purge-first deletes leaf E2; waiting hold succeeds on surviving instance B.
        let plan_b = PurgePlan::new(
            req_all,
            PurgeSurvey::new(
                vec![PurgeCandidate::new(instance_b.id(), e2.id(), e2.version())],
                PurgeCounts::default(),
            ),
        );
        let mut purge_unit_b = repo.begin().await?;
        let counts_b = purge_unit_b.apply_purge(&plan_b).await?;
        assert_eq!(
            (counts_b.job_executions(), counts_b.job_instances()),
            (1, 0)
        );
        let second_blocker_pid =
            find_instance_lock_blocker_pid(&pool, "RELEASE SAVEPOINT oxide_batch_apply_purge")
                .await?;

        let retention_b = retention.clone();
        let actor_b = actor.clone();
        let reason_b = reason.clone();
        let hold_op_b = OperationId::new("pg754-pf-hold-b")?;
        let surviving_instance_id = instance_b.id();
        let hold_handle_b = tokio::spawn(async move {
            retention_b
                .place_hold(hold_op_b, actor_b, reason_b, surviving_instance_id)
                .await
        });
        wait_for_lock_waiter(
            &pool,
            second_blocker_pid,
            "UPDATE oxide_batch.ob_job_instance",
        )
        .await?;
        purge_unit_b
            .append_retention_action(&RetentionRecordDraft::purge(
                OperationId::new("pg754-pf-purge-b")?,
                actor,
                reason,
                *plan_b.digest(),
                counts_b,
                plan_b.request().batch(),
                t1,
            ))
            .await?;
        purge_unit_b.commit().await?;

        let hold_report_b = hold_handle_b.await??;
        assert_eq!(hold_report_b.outcome(), RetentionOutcome::Applied);
        let e1_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM oxide_batch.ob_job_execution WHERE id = $1)",
        )
        .bind(i64::try_from(e1.id().get())?)
        .fetch_one(&pool)
        .await?;
        let e2_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM oxide_batch.ob_job_execution WHERE id = $1)",
        )
        .bind(i64::try_from(e2.id().get())?)
        .fetch_one(&pool)
        .await?;
        assert!(e1_exists && !e2_exists);
        let hold_b_actor: Option<String> =
            sqlx::query_scalar("SELECT hold_actor FROM oxide_batch.ob_job_instance WHERE id = $1")
                .bind(i64::try_from(instance_b.id().get())?)
                .fetch_one(&pool)
                .await?;
        assert_eq!(hold_b_actor.as_deref(), Some("operator:754"));

        repo.close().await?;
        cleanup_retention_754_rows(&pool, &[JOB], OP_PREFIX).await?;
        pool.close().await;
        Ok::<(), Box<dyn Error>>(())
    })
}

#[test]
fn shared_service_contract_passes_on_postgres_retention_preserves_fork_and_nested_lineage_without_starvation()
-> Result<(), Box<dyn Error>> {
    let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let job_owned = format!("pg_754_lin_{nonce}");
    let parent_job_owned = format!("pg_754_lin_par_{nonce}");
    let op_prefix = format!("pg754-lin-{nonce}-");
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await?;

        let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let t1 = t0 + Duration::from_hours(2);
        let seed_repo = PostgresJobRepository::connect(
            plaintext_config(url.clone())?,
            Arc::new(FixedClock(t0)),
        )
        .await?;
        let (fork_src_inst, fork_src_exec) =
            seed_completed_execution_at(&seed_repo, &job_owned, "fork-src", t0).await?;
        let (fork_tgt_inst, fork_tgt_exec) =
            seed_completed_execution_at(&seed_repo, &job_owned, "fork-tgt", t0).await?;
        let (nested_child_inst, nested_child_exec) =
            seed_completed_execution_at(&seed_repo, &job_owned, "nested-child", t0).await?;
        let (_free_inst, free_exec) =
            seed_completed_execution_at(&seed_repo, &job_owned, "free", t0).await?;
        let (parent_inst, parent_exec) =
            seed_completed_execution_at(&seed_repo, &parent_job_owned, "parent", t0).await?;
        seed_repo.close().await?;

        let def_id: i64 = sqlx::query_scalar(
            "SELECT definition_id FROM oxide_batch.ob_job_execution WHERE id = $1",
        )
        .bind(i64::try_from(fork_tgt_exec.id().get())?)
        .fetch_one(&pool)
        .await?;
        let fork_op = format!("{op_prefix}fork");
        sqlx::query(
            "INSERT INTO oxide_batch.ob_job_fork_lineage \
             (operation_id, source_job_execution_id, source_execution_version, \
              source_definition_digest, source_state_digest, target_definition_id, \
              target_job_instance_id, target_job_execution_id, target_parameters_digest) \
             VALUES ($1, $2, $3, decode(repeat('aa', 32), 'hex'), decode(repeat('bb', 32), 'hex'), \
                     $4, $5, $6, decode(repeat('cc', 32), 'hex'))",
        )
        .bind(&fork_op)
        .bind(i64::try_from(fork_src_exec.id().get())?)
        .bind(i64::try_from(fork_src_exec.version().get())?)
        .bind(def_id)
        .bind(i64::try_from(fork_tgt_inst.id().get())?)
        .bind(i64::try_from(fork_tgt_exec.id().get())?)
        .execute(&pool)
        .await?;

        sqlx::query(
            "INSERT INTO oxide_batch.ob_nested_job_link \
             (parent_job_instance_id, parent_job_execution_id, node_id, \
              child_definition_id, child_job_instance_id, child_job_execution_id, linked_at) \
             VALUES ($1, $2, 'child-node', $3, $4, $5, CURRENT_TIMESTAMP)",
        )
        .bind(i64::try_from(parent_inst.id().get())?)
        .bind(i64::try_from(parent_exec.id().get())?)
        .bind(def_id)
        .bind(i64::try_from(nested_child_inst.id().get())?)
        .bind(i64::try_from(nested_child_exec.id().get())?)
        .execute(&pool)
        .await?;

        let repo = PostgresJobRepository::connect(
            plaintext_config(url.clone())?,
            Arc::new(FixedClock(t1)),
        )
        .await?;
        let retention = RetentionService::new(repo.clone(), Arc::new(FixedClock(t1)));
        let bounded = PurgePlanRequest::new(
            JobName::new(job_owned.clone())?,
            TerminalStatusSet::all(),
            Duration::from_hours(1),
            PurgeBatchBound::new(1)?,
        )?;
        let plan = retention.plan_purge(&bounded).await?;
        assert_eq!(plan.candidates().len(), 1);
        assert_eq!(
            plan.candidates()[0].job_execution_id(),
            free_exec.id(),
            "bounded purge plan must skip fork- and nested-protected executions and select free_exec"
        );

        let actor = ActorRef::new("operator:754")?;
        let reason = ReasonCode::new("LINEAGE_PROTECT")?;
        for (label, inst, exec) in [
            ("fork-src", fork_src_inst.id(), &fork_src_exec),
            ("fork-tgt", fork_tgt_inst.id(), &fork_tgt_exec),
            ("nested-child", nested_child_inst.id(), &nested_child_exec),
        ] {
            let crafted = PurgePlan::new(
                bounded.clone(),
                PurgeSurvey::new(
                    vec![PurgeCandidate::new(inst, exec.id(), exec.version())],
                    PurgeCounts::default(),
                ),
            );
            let res = retention
                .apply_purge(
                    OperationId::new(format!("pg754l-{nonce}-{label}"))?,
                    actor.clone(),
                    reason.clone(),
                    &crafted,
                )
                .await;
            assert!(
                matches!(res, Err(RetentionError::RetentionPlanStale)),
                "crafted purge targeting {label} must fail with RetentionPlanStale, got {res:?}"
            );
        }

        repo.close().await?;
        pool.close().await;
        Ok::<(), Box<dyn Error>>(())
    })
}

#[test]
fn shared_service_contract_passes_on_postgres_retention_least_privilege_role_applies_purge()
-> Result<(), Box<dyn Error>> {
    const DATABASE: &str = "oxide_batch_754_retention_priv";
    const JOB: &str = "pg_754_least_priv";
    let Some(admin) = security::admin_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_ADMIN_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let roles = [
            "oxide_batch_m5_runtime",
            "oxide_batch_m5_explorer",
            "oxide_batch_m5_operator",
            "oxide_batch_m5_retention",
        ];
        security::recreate_database(&admin, DATABASE).await?;
        let database = security::with_database(&admin, DATABASE)?;
        security::apply_script(&database, &security::fixtures().join("roles.sql")).await?;
        PostgresMigrator::migrate(&security::fixture_config(database.clone())?).await?;
        security::apply_script(&database, &security::fixtures().join("grants.sql")).await?;

        let password = format!("pg754_priv_{}", std::process::id());
        for role in roles {
            security::run_statement(
                &database,
                format!("ALTER ROLE {role} PASSWORD '{password}'"),
            )
            .await?;
        }

        let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let t1 = t0 + Duration::from_hours(2);
        let runtime_role_url = security::with_role(&database, "oxide_batch_m5_runtime", &password)?;
        let runtime_repo = PostgresJobRepository::connect(
            plaintext_config(runtime_role_url)?,
            Arc::new(FixedClock(t0)),
        )
        .await?;
        // Seed the oversized atomic Stopped (step S1) -> Completed chain FIRST
        // (lower job_instance_id than `purged_exec`) with internal scope
        // provenance referencing both E1 (JobParameter) and S1 (StepContext)
        // so batch=1 genuinely proves skipping an earlier oversized chain and
        // owner-first wave deletion cascades provenance under
        // `oxide_batch_m5_retention` with no extra grants.
        let tenant = ParameterName::new("tenant")?;
        let mut chain_params = JobParameters::new();
        chain_params.insert(
            tenant.clone(),
            JobParameter::new(
                ParameterValue::string("chain-priv")?,
                ParameterRole::Identifying,
            ),
        )?;
        let chain_key = JobInstanceKey::new(JobName::new(JOB)?, &chain_params);
        let chain_def = DefinitionIdentity::tasklet(
            &JobName::new(JOB)?,
            &StepName::new("only")?,
            DefinitionRevision::new("v1")?,
            &ComponentRevision::new("tasklet-1")?,
        )?;
        let mut chain_unit = runtime_repo.begin().await?;
        let chain_inst = chain_unit
            .select_or_create_job_instance(&chain_key)
            .await?
            .instance()
            .clone();
        let chain_e1 = chain_unit
            .create_job_execution_with_definition_and_parameters(
                chain_inst.id(),
                &chain_def,
                &chain_params,
            )
            .await?;
        let chain_step = chain_unit
            .create_step_execution(chain_e1.id(), &StepName::new("only")?)
            .await?;
        let chain_step = chain_unit
            .transition_step_execution(
                chain_step.id(),
                chain_step.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let chain_step = chain_unit
            .transition_step_execution(
                chain_step.id(),
                chain_step.version(),
                LifecycleTransition::new(BatchStatus::Stopped, t0),
            )
            .await?;
        let chain_e1 = chain_unit
            .transition_job_execution(
                chain_e1.id(),
                chain_e1.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let chain_e1 = chain_unit
            .transition_job_execution(
                chain_e1.id(),
                chain_e1.version(),
                LifecycleTransition::new(BatchStatus::Stopped, t0),
            )
            .await?;
        let chain_e2 = chain_unit
            .create_job_execution_with_definition_and_parameters(
                chain_inst.id(),
                &chain_def,
                &chain_params,
            )
            .await?;
        let prov_param = ScopeResolutionProvenance::new(
            ScopeKind::Job,
            ScopedComponentId::new("client")?,
            tenant.clone(),
            chain_e2.id(),
            None,
            ScopeResolutionSource::JobParameter {
                job_execution_id: chain_e1.id(),
                parameter: tenant,
            },
        )?;
        let prov_step = ScopeResolutionProvenance::new(
            ScopeKind::Job,
            ScopedComponentId::new("client")?,
            ParameterName::new("from_step")?,
            chain_e2.id(),
            None,
            ScopeResolutionSource::StepContext {
                node: NodeId::new("only")?,
                step_execution_id: Some(chain_step.id()),
                execution_version: Some(chain_step.version()),
                schema: StateSchemaId::new("test.scope")?,
                schema_version: StateSchemaVersion::new(1)?,
                path: vec![String::from("value")],
            },
        )?;
        chain_unit
            .store_scope_resolution_provenance(&[prov_param, prov_step])
            .await?;
        let chain_e2 = chain_unit
            .transition_job_execution(
                chain_e2.id(),
                chain_e2.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let chain_e2 = chain_unit
            .transition_job_execution(
                chain_e2.id(),
                chain_e2.version(),
                LifecycleTransition::new(BatchStatus::Completed, t0),
            )
            .await?;
        chain_unit.commit().await?;

        let (purged_inst, purged_exec) =
            seed_completed_execution_at(&runtime_repo, JOB, "purge-me", t0).await?;
        assert!(chain_inst.id() < purged_inst.id());
        let (held_inst, _held_exec) =
            seed_completed_execution_at(&runtime_repo, JOB, "hold-me", t0).await?;
        runtime_repo.close().await?;

        let retention_role_url =
            security::with_role(&database, "oxide_batch_m5_retention", &password)?;
        let retention_repo = PostgresJobRepository::connect(
            plaintext_config(retention_role_url)?,
            Arc::new(FixedClock(t1)),
        )
        .await?;
        let retention = RetentionService::new(retention_repo.clone(), Arc::new(FixedClock(t1)));
        let actor = ActorRef::new("operator:754-priv")?;
        let reason = ReasonCode::new("LEAST_PRIV")?;

        // 1. Place hold on `held_inst` as least-privilege retention role.
        let hold_report = retention
            .place_hold(
                OperationId::new("pg754-priv-hold")?,
                actor.clone(),
                reason.clone(),
                held_inst.id(),
            )
            .await?;
        assert_eq!(hold_report.outcome(), RetentionOutcome::Applied);

        // 2. With batch = 1, oversized atomic [chain_e1, chain_e2] is skipped
        //    so `purged_exec` is still selected and deleted without starvation.
        let req_one = PurgePlanRequest::new(
            JobName::new(JOB)?,
            TerminalStatusSet::all(),
            Duration::from_hours(1),
            PurgeBatchBound::new(1)?,
        )?;
        let plan_one = retention.plan_purge(&req_one).await?;
        assert_eq!(plan_one.candidates().len(), 1);
        assert_eq!(
            plan_one.candidates()[0].job_execution_id(),
            purged_exec.id()
        );
        let apply_one = retention
            .apply_purge(
                OperationId::new("pg754-priv-apply-1")?,
                actor.clone(),
                reason.clone(),
                &plan_one,
            )
            .await?;
        assert_eq!(apply_one.outcome(), RetentionOutcome::Applied);
        assert_eq!(apply_one.counts().job_executions(), 1);
        assert_eq!(apply_one.counts().job_instances(), 1);

        // 3. With batch = 10, atomic [chain_e1, chain_e2] is selected and
        //    purged owner-first (cascading provenance before deleting S1/E1).
        let request = PurgePlanRequest::new(
            JobName::new(JOB)?,
            TerminalStatusSet::all(),
            Duration::from_hours(1),
            PurgeBatchBound::new(10)?,
        )?;
        let plan = retention.plan_purge(&request).await?;
        assert_eq!(plan.candidates().len(), 2);
        assert!(
            plan.candidates()
                .iter()
                .any(|c| c.job_execution_id() == chain_e1.id())
        );
        assert!(
            plan.candidates()
                .iter()
                .any(|c| c.job_execution_id() == chain_e2.id())
        );
        let apply_report = retention
            .apply_purge(
                OperationId::new("pg754-priv-apply-2")?,
                actor,
                reason,
                &plan,
            )
            .await?;
        assert_eq!(apply_report.outcome(), RetentionOutcome::Applied);
        assert_eq!(apply_report.counts().step_executions(), 1);
        assert_eq!(apply_report.counts().job_executions(), 2);
        assert_eq!(apply_report.counts().job_instances(), 1);

        retention_repo.close().await?;
        security::drop_database(&admin, DATABASE).await?;
        for role in roles {
            security::run_statement(&admin, format!("DROP ROLE IF EXISTS {role}")).await?;
        }
        Ok::<(), Box<dyn Error>>(())
    })
}

#[test]
fn shared_service_contract_passes_on_postgres_retention_execution_lock_wait_clock_regression_rejects_stale()
-> Result<(), Box<dyn Error>> {
    const JOB: &str = "pg_754_exec_lock_clock";
    const OP_PREFIX: &str = "pg754-elc-";
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await?;
        cleanup_retention_754_rows(&pool, &[JOB], OP_PREFIX).await?;

        let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let t1 = t0 + Duration::from_hours(2);
        let t_regressed = t0 + Duration::from_mins(30);
        let clock = AtomicClock::new(t1);

        let seed_repo = PostgresJobRepository::connect(
            plaintext_config(url.clone())?,
            Arc::new(FixedClock(t0)),
        )
        .await?;
        let mut parameters = JobParameters::new();
        parameters.insert(
            ParameterName::new("run")?,
            JobParameter::new(ParameterValue::string("lock-clock")?, ParameterRole::Identifying),
        )?;
        let key = JobInstanceKey::new(JobName::new(JOB)?, &parameters);
        let definition = DefinitionIdentity::tasklet(
            &JobName::new(JOB)?,
            &StepName::new("only")?,
            DefinitionRevision::new("v1")?,
            &ComponentRevision::new("tasklet-1")?,
        )?;
        let mut unit = seed_repo.begin().await?;
        let instance = unit
            .select_or_create_job_instance(&key)
            .await?
            .instance()
            .clone();
        let exec = unit
            .create_job_execution_with_definition(instance.id(), &definition)
            .await?;
        let step = unit
            .create_step_execution(exec.id(), &StepName::new("only")?)
            .await?;
        let step = unit
            .transition_step_execution(
                step.id(),
                step.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let step = unit
            .transition_step_execution(
                step.id(),
                step.version(),
                LifecycleTransition::new(BatchStatus::Completed, t0),
            )
            .await?;
        let exec = unit
            .transition_job_execution(
                exec.id(),
                exec.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let exec = unit
            .transition_job_execution(
                exec.id(),
                exec.version(),
                LifecycleTransition::new(BatchStatus::Completed, t0),
            )
            .await?;
        unit.commit().await?;
        seed_repo.close().await?;

        let repo = PostgresJobRepository::connect(
            plaintext_config(url.clone())?
                .with_pool_size(4)?
                .with_lock_timeout(Duration::from_secs(10))?,
            Arc::new(clock.clone()),
        )
        .await?;
        let retention = RetentionService::new(repo.clone(), Arc::new(clock.clone()));
        let req = PurgePlanRequest::new(
            JobName::new(JOB)?,
            TerminalStatusSet::all(),
            Duration::from_hours(1),
            PurgeBatchBound::new(10)?,
        )?;
        let plan = retention.plan_purge(&req).await?;
        assert_eq!(plan.candidates().len(), 1);
        assert_eq!(plan.candidates()[0].job_execution_id(), exec.id());

        // Hold a row lock ONLY on `ob_job_execution` (not `ob_job_instance`).
        let mut locker = pool.begin().await?;
        let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *locker)
            .await?;
        sqlx::query("SELECT id FROM oxide_batch.ob_job_execution WHERE id = $1 FOR UPDATE")
            .bind(i64::try_from(exec.id().get())?)
            .fetch_one(&mut *locker)
            .await?;

        let retention_task = retention.clone();
        let plan_task = plan.clone();
        let apply_op = OperationId::new("pg754-elc-apply")?;
        let apply_actor = ActorRef::new("operator:754-elc")?;
        let apply_reason = ReasonCode::new("CLOCK_REGRESS")?;
        let purge_handle = tokio::spawn(async move {
            retention_task
                .apply_purge(apply_op, apply_actor, apply_reason, &plan_task)
                .await
        });

        wait_for_lock_waiter(&pool, blocker_pid, "DELETE FROM oxide_batch.ob_job_execution")
            .await?;
        clock.set(t_regressed);
        locker.rollback().await?;

        let purge_result = purge_handle.await?;
        assert!(
            matches!(purge_result, Err(RetentionError::RetentionPlanStale)),
            "expected RetentionPlanStale after clock regression during execution lock wait, got {purge_result:?}"
        );

        let exec_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM oxide_batch.ob_job_execution WHERE id = $1)",
        )
        .bind(i64::try_from(exec.id().get())?)
        .fetch_one(&pool)
        .await?;
        let step_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM oxide_batch.ob_step_execution WHERE id = $1)",
        )
        .bind(i64::try_from(step.id().get())?)
        .fetch_one(&pool)
        .await?;
        let inst_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM oxide_batch.ob_job_instance WHERE id = $1)",
        )
        .bind(i64::try_from(instance.id().get())?)
        .fetch_one(&pool)
        .await?;
        assert!(
            exec_exists && step_exists && inst_exists,
            "rolled-back purge must preserve execution, step, and instance rows"
        );

        // Direct RepositoryUnitOfWork caller: even if the caller commits after
        // apply_purge returns RetentionPlanStale, the savepoint rollback keeps
        // execution, step, and instance rows intact.
        clock.set(t1);
        let mut locker_uow = pool.begin().await?;
        let blocker_uow_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *locker_uow)
            .await?;
        sqlx::query("SELECT id FROM oxide_batch.ob_job_execution WHERE id = $1 FOR UPDATE")
            .bind(i64::try_from(exec.id().get())?)
            .fetch_one(&mut *locker_uow)
            .await?;

        let repo_uow = repo.clone();
        let plan_uow = plan.clone();
        let uow_handle = tokio::spawn(async move {
            let mut unit = repo_uow.begin().await?;
            let result = unit.apply_purge(&plan_uow).await;
            let commit_result = unit.commit().await;
            Ok::<_, RepositoryError>((result, commit_result))
        });

        wait_for_lock_waiter(
            &pool,
            blocker_uow_pid,
            "DELETE FROM oxide_batch.ob_job_execution",
        )
        .await?;
        clock.set(t_regressed);
        locker_uow.rollback().await?;

        let (apply_err, commit_ok) = uow_handle.await??;
        assert!(
            matches!(apply_err, Err(RepositoryError::RetentionPlanStale)),
            "expected direct uow RetentionPlanStale, got {apply_err:?}"
        );
        commit_ok?;

        let exec_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM oxide_batch.ob_job_execution WHERE id = $1)",
        )
        .bind(i64::try_from(exec.id().get())?)
        .fetch_one(&pool)
        .await?;
        let step_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM oxide_batch.ob_step_execution WHERE id = $1)",
        )
        .bind(i64::try_from(step.id().get())?)
        .fetch_one(&pool)
        .await?;
        let inst_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM oxide_batch.ob_job_instance WHERE id = $1)",
        )
        .bind(i64::try_from(instance.id().get())?)
        .fetch_one(&pool)
        .await?;
        assert!(
            exec_exists && step_exists && inst_exists,
            "committing unit after RetentionPlanStale must preserve execution, step, and instance rows"
        );

        // Once the clock is eligible again, a fresh apply_purge commits cleanly.
        clock.set(t1);
        let mut ok_unit = repo.begin().await?;
        let ok_counts = ok_unit.apply_purge(&plan).await?;
        ok_unit.commit().await?;
        assert_eq!(ok_counts.job_executions(), 1);
        assert_eq!(ok_counts.step_executions(), 1);
        assert_eq!(ok_counts.job_instances(), 1);

        repo.close().await?;
        cleanup_retention_754_rows(&pool, &[JOB], OP_PREFIX).await?;
        pool.close().await;
        Ok::<(), Box<dyn Error>>(())
    })
}

#[test]
fn shared_service_contract_passes_on_postgres_retention_excludes_cyclic_provenance_without_starvation()
-> Result<(), Box<dyn Error>> {
    const JOB: &str = "pg_754_cyclic_prov";
    const OP_PREFIX: &str = "pg754-cyc-";
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await?;
        cleanup_retention_754_rows(&pool, &[JOB], OP_PREFIX).await?;

        let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let t1 = t0 + Duration::from_hours(2);
        let seed_repo = PostgresJobRepository::connect(
            plaintext_config(url.clone())?,
            Arc::new(FixedClock(t0)),
        )
        .await?;
        let job_name = JobName::new(JOB)?;
        let def = DefinitionIdentity::tasklet(
            &job_name,
            &StepName::new("only")?,
            DefinitionRevision::new("v1")?,
            &ComponentRevision::new("tasklet-1")?,
        )?;
        let tenant = ParameterName::new("tenant")?;

        // Instance A: Failed E1 restarted to Completed E2, plus E1-owned
        // provenance citing E2 (cyclic delete dependency).
        let mut params_a = JobParameters::new();
        params_a.insert(
            tenant.clone(),
            JobParameter::new(
                ParameterValue::string("cyclic-a")?,
                ParameterRole::Identifying,
            ),
        )?;
        let key_a = JobInstanceKey::new(job_name.clone(), &params_a);
        let mut unit = seed_repo.begin().await?;
        let inst_a = unit
            .select_or_create_job_instance(&key_a)
            .await?
            .instance()
            .clone();
        let e1 = unit
            .create_job_execution_with_definition_and_parameters(inst_a.id(), &def, &params_a)
            .await?;
        let e1 = unit
            .transition_job_execution(
                e1.id(),
                e1.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let e1 = unit
            .transition_job_execution(
                e1.id(),
                e1.version(),
                LifecycleTransition::failed(
                    t0,
                    FailureSummary::new(FailureCategory::UserComponent, FailureId::new(1)?),
                ),
            )
            .await?;
        let e2 = unit
            .create_job_execution_with_definition_and_parameters(inst_a.id(), &def, &params_a)
            .await?;
        let e2 = unit
            .transition_job_execution(
                e2.id(),
                e2.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let e2 = unit
            .transition_job_execution(
                e2.id(),
                e2.version(),
                LifecycleTransition::new(BatchStatus::Completed, t0),
            )
            .await?;
        let cyclic_prov = ScopeResolutionProvenance::new(
            ScopeKind::Job,
            ScopedComponentId::new("client")?,
            tenant.clone(),
            e1.id(),
            None,
            ScopeResolutionSource::JobParameter {
                job_execution_id: e2.id(),
                parameter: tenant.clone(),
            },
        )?;
        unit.store_scope_resolution_provenance(&[cyclic_prov])
            .await?;
        unit.commit().await?;

        // Instance B: standalone Completed E3.
        let (_inst_b, e3) = seed_completed_execution_at(&seed_repo, JOB, "free-e3", t0).await?;

        // Instance C: Completed E4 with valid self-owned provenance.
        let mut params_c = JobParameters::new();
        params_c.insert(
            tenant.clone(),
            JobParameter::new(
                ParameterValue::string("self-prov-e4")?,
                ParameterRole::Identifying,
            ),
        )?;
        let key_c = JobInstanceKey::new(job_name.clone(), &params_c);
        let mut unit_c = seed_repo.begin().await?;
        let inst_c = unit_c
            .select_or_create_job_instance(&key_c)
            .await?
            .instance()
            .clone();
        let e4 = unit_c
            .create_job_execution_with_definition_and_parameters(inst_c.id(), &def, &params_c)
            .await?;
        let e4 = unit_c
            .transition_job_execution(
                e4.id(),
                e4.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let e4 = unit_c
            .transition_job_execution(
                e4.id(),
                e4.version(),
                LifecycleTransition::new(BatchStatus::Completed, t0),
            )
            .await?;
        let self_prov = ScopeResolutionProvenance::new(
            ScopeKind::Job,
            ScopedComponentId::new("client")?,
            tenant.clone(),
            e4.id(),
            None,
            ScopeResolutionSource::JobParameter {
                job_execution_id: e4.id(),
                parameter: tenant,
            },
        )?;
        unit_c
            .store_scope_resolution_provenance(&[self_prov])
            .await?;
        unit_c.commit().await?;
        seed_repo.close().await?;

        let repo = PostgresJobRepository::connect(
            plaintext_config(url.clone())?,
            Arc::new(FixedClock(t1)),
        )
        .await?;
        let retention = RetentionService::new(repo.clone(), Arc::new(FixedClock(t1)));
        let req = PurgePlanRequest::new(
            job_name,
            TerminalStatusSet::all(),
            Duration::from_hours(1),
            PurgeBatchBound::new(10)?,
        )?;
        let plan = retention.plan_purge(&req).await?;
        let planned_ids = plan
            .candidates()
            .iter()
            .map(PurgeCandidate::job_execution_id)
            .collect::<Vec<_>>();
        assert_eq!(planned_ids.len(), 2);
        assert!(planned_ids.contains(&e3.id()));
        assert!(planned_ids.contains(&e4.id()));
        assert!(!planned_ids.contains(&e1.id()));
        assert!(!planned_ids.contains(&e2.id()));

        let report = retention
            .apply_purge(
                OperationId::new("pg754-cyc-apply-ok")?,
                ActorRef::new("operator:754-cyc")?,
                ReasonCode::new("CYCLIC_SKIP")?,
                &plan,
            )
            .await?;
        assert_eq!(report.counts().job_executions(), 2);
        assert_eq!(report.counts().job_instances(), 2);

        // Crafted plan targeting the cyclic pair [E1, E2] fails closed.
        let crafted = PurgePlan::new(
            req,
            PurgeSurvey::new(
                vec![
                    PurgeCandidate::new(inst_a.id(), e1.id(), e1.version()),
                    PurgeCandidate::new(inst_a.id(), e2.id(), e2.version()),
                ],
                PurgeCounts::default(),
            ),
        );
        let err = retention
            .apply_purge(
                OperationId::new("pg754-cyc-apply-bad")?,
                ActorRef::new("operator:754-cyc")?,
                ReasonCode::new("CYCLIC_BLOCK")?,
                &crafted,
            )
            .await;
        assert!(matches!(err, Err(RetentionError::RetentionPlanStale)));

        let remaining: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM oxide_batch.ob_job_execution WHERE id = ANY($1)",
        )
        .bind(vec![
            i64::try_from(e1.id().get())?,
            i64::try_from(e2.id().get())?,
        ])
        .fetch_one(&pool)
        .await?;
        assert_eq!(remaining, 2);

        repo.close().await?;
        cleanup_retention_754_rows(&pool, &[JOB], OP_PREFIX).await?;
        pool.close().await;
        Ok::<(), Box<dyn Error>>(())
    })
}

#[test]
fn shared_service_contract_passes_on_postgres_retention_survey_fills_capacity_after_skipped_atomic_group()
-> Result<(), Box<dyn Error>> {
    const JOB: &str = "pg_754_cap_fill";
    const OP_PREFIX: &str = "pg754-cf-";
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await?;
        cleanup_retention_754_rows(&pool, &[JOB], OP_PREFIX).await?;

        let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let t1 = t0 + Duration::from_hours(2);
        let seed_repo = PostgresJobRepository::connect(
            plaintext_config(url.clone())?,
            Arc::new(FixedClock(t0)),
        )
        .await?;
        let job_name = JobName::new(JOB)?;
        let def = DefinitionIdentity::tasklet(
            &job_name,
            &StepName::new("only")?,
            DefinitionRevision::new("v1")?,
            &ComponentRevision::new("tasklet-1")?,
        )?;
        let run_param = ParameterName::new("run")?;

        // Instance 1: 2 eligible Stopped executions (non-atomic, size 2).
        let mut p1 = JobParameters::new();
        p1.insert(
            run_param.clone(),
            JobParameter::new(ParameterValue::string("g1")?, ParameterRole::Identifying),
        )?;
        let mut unit = seed_repo.begin().await?;
        let i1 = unit
            .select_or_create_job_instance(&JobInstanceKey::new(job_name.clone(), &p1))
            .await?
            .instance()
            .clone();
        let g1_e1 = unit
            .create_job_execution_with_definition_and_parameters(i1.id(), &def, &p1)
            .await?;
        let g1_e1 = unit
            .transition_job_execution(
                g1_e1.id(),
                g1_e1.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let g1_e1 = unit
            .transition_job_execution(
                g1_e1.id(),
                g1_e1.version(),
                LifecycleTransition::new(BatchStatus::Stopped, t0),
            )
            .await?;
        let g1_e2 = unit
            .create_job_execution_with_definition_and_parameters(i1.id(), &def, &p1)
            .await?;
        let g1_e2 = unit
            .transition_job_execution(
                g1_e2.id(),
                g1_e2.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let g1_e2 = unit
            .transition_job_execution(
                g1_e2.id(),
                g1_e2.version(),
                LifecycleTransition::new(BatchStatus::Stopped, t0),
            )
            .await?;

        // Instance 2: 2 eligible executions Failed -> Completed (atomic, size 2).
        let mut p2 = JobParameters::new();
        p2.insert(
            run_param,
            JobParameter::new(ParameterValue::string("g2")?, ParameterRole::Identifying),
        )?;
        let i2 = unit
            .select_or_create_job_instance(&JobInstanceKey::new(job_name.clone(), &p2))
            .await?
            .instance()
            .clone();
        let g2_e1 = unit
            .create_job_execution_with_definition_and_parameters(i2.id(), &def, &p2)
            .await?;
        let g2_e1 = unit
            .transition_job_execution(
                g2_e1.id(),
                g2_e1.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let g2_e1 = unit
            .transition_job_execution(
                g2_e1.id(),
                g2_e1.version(),
                LifecycleTransition::failed(
                    t0,
                    FailureSummary::new(FailureCategory::UserComponent, FailureId::new(1)?),
                ),
            )
            .await?;
        let g2_e2 = unit
            .create_job_execution_with_definition_and_parameters(i2.id(), &def, &p2)
            .await?;
        let g2_e2 = unit
            .transition_job_execution(
                g2_e2.id(),
                g2_e2.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let g2_e2 = unit
            .transition_job_execution(
                g2_e2.id(),
                g2_e2.version(),
                LifecycleTransition::new(BatchStatus::Completed, t0),
            )
            .await?;
        unit.commit().await?;

        // Instance 3: 1 eligible Completed execution (standalone, size 1).
        let (i3, g3_e1) = seed_completed_execution_at(&seed_repo, JOB, "g3", t0).await?;
        assert!(i1.id() < i2.id() && i2.id() < i3.id());
        seed_repo.close().await?;

        let repo = PostgresJobRepository::connect(
            plaintext_config(url.clone())?,
            Arc::new(FixedClock(t1)),
        )
        .await?;
        let retention = RetentionService::new(repo.clone(), Arc::new(FixedClock(t1)));
        let req = PurgePlanRequest::new(
            job_name.clone(),
            TerminalStatusSet::all(),
            Duration::from_hours(1),
            PurgeBatchBound::new(3)?,
        )?;
        let plan = retention.plan_purge(&req).await?;
        let ids = plan
            .candidates()
            .iter()
            .map(PurgeCandidate::job_execution_id)
            .collect::<Vec<_>>();
        assert_eq!(ids.len(), 3, "expected [g1_e1, g1_e2, g3_e1], got {ids:?}");
        assert!(ids.contains(&g1_e1.id()));
        assert!(ids.contains(&g1_e2.id()));
        assert!(ids.contains(&g3_e1.id()));
        assert!(!ids.contains(&g2_e1.id()));
        assert!(!ids.contains(&g2_e2.id()));

        // Phase 2: seed 18 oversized atomic groups (Failed -> Completed, size 2)
        // followed by 2 standalone Completed instances (s_a, s_b). With batch=1
        // the initial 16-instance window makes no progress, doubles to 32, and
        // window 2 skips the remaining 2 atomic groups to select s_a.
        cleanup_retention_754_rows(&pool, &[JOB], OP_PREFIX).await?;
        let seed_repo = PostgresJobRepository::connect(
            plaintext_config(url.clone())?,
            Arc::new(FixedClock(t0)),
        )
        .await?;
        let mut atomic_owner = None;
        let mut unit = seed_repo.begin().await?;
        for idx in 0..18 {
            let mut params = JobParameters::new();
            params.insert(
                ParameterName::new("run")?,
                JobParameter::new(
                    ParameterValue::string(format!("atomic-{idx:02}"))?,
                    ParameterRole::Identifying,
                ),
            )?;
            let inst = unit
                .select_or_create_job_instance(&JobInstanceKey::new(job_name.clone(), &params))
                .await?
                .instance()
                .clone();
            let first = unit
                .create_job_execution_with_definition_and_parameters(inst.id(), &def, &params)
                .await?;
            let first = unit
                .transition_job_execution(
                    first.id(),
                    first.version(),
                    LifecycleTransition::new(BatchStatus::Started, t0),
                )
                .await?;
            let first = unit
                .transition_job_execution(
                    first.id(),
                    first.version(),
                    LifecycleTransition::failed(
                        t0,
                        FailureSummary::new(FailureCategory::UserComponent, FailureId::new(1)?),
                    ),
                )
                .await?;
            if atomic_owner.is_none() {
                atomic_owner = Some(first.id());
            }
            let second = unit
                .create_job_execution_with_definition_and_parameters(inst.id(), &def, &params)
                .await?;
            let second = unit
                .transition_job_execution(
                    second.id(),
                    second.version(),
                    LifecycleTransition::new(BatchStatus::Started, t0),
                )
                .await?;
            unit.transition_job_execution(
                second.id(),
                second.version(),
                LifecycleTransition::new(BatchStatus::Completed, t0),
            )
            .await?;
        }
        unit.commit().await?;
        let atomic_owner = atomic_owner.ok_or("first atomic execution recorded")?;
        let (_, standalone_a) = seed_completed_execution_at(&seed_repo, JOB, "sa", t0).await?;
        let (_, standalone_b) = seed_completed_execution_at(&seed_repo, JOB, "sb", t0).await?;

        let req_one = PurgePlanRequest::new(
            job_name.clone(),
            TerminalStatusSet::all(),
            Duration::from_hours(1),
            PurgeBatchBound::new(1)?,
        )?;
        let plan_one = retention.plan_purge(&req_one).await?;
        let one_ids = plan_one
            .candidates()
            .iter()
            .map(PurgeCandidate::job_execution_id)
            .collect::<Vec<_>>();
        assert_eq!(one_ids, vec![standalone_a.id()]);

        // Phase 3: even if raw cross-instance provenance FK rows exist in
        // Postgres (bypassing `store_scope_resolution_provenance`, which
        // rejects cross-instance provenance with `ScopeResolutionStateCorrupt`),
        // out-of-window owners must still block their in-window sources via
        // `initial_blocked` and `window_prov_edges`:
        // - standalone_a is excluded by the Query 1 age prefilter and owns a
        //   raw reference to standalone_b;
        // - atomic_owner sits in window 1 (skipped for batch=1) and owns a raw
        //   reference to standalone_c in window 2.
        let (_, standalone_c) = seed_completed_execution_at(&seed_repo, JOB, "sc", t0).await?;
        seed_repo.close().await?;
        let t1_ms = i64::try_from(t1.duration_since(UNIX_EPOCH)?.as_millis())?;
        sqlx::query(
            "UPDATE oxide_batch.ob_job_execution \
             SET updated_at = to_timestamp($2::double precision / 1000.0) \
             WHERE id = $1",
        )
        .bind(i64::try_from(standalone_a.id().get())?)
        .bind(t1_ms)
        .execute(&pool)
        .await?;
        for (owner_id, source_id) in [
            (standalone_a.id(), standalone_b.id()),
            (atomic_owner, standalone_c.id()),
        ] {
            sqlx::query(
                "INSERT INTO oxide_batch.ob_scope_resolution_provenance \
                 (owner_job_execution_id, scope_kind, component_id, input_name, \
                  source_kind, source_parameter_name, source_job_execution_id) \
                 VALUES ($1, 'job', 'client', 'run', 'job_parameter', 'run', $2)",
            )
            .bind(i64::try_from(owner_id.get())?)
            .bind(i64::try_from(source_id.get())?)
            .execute(&pool)
            .await?;
        }

        let cross_plan = retention.plan_purge(&req_one).await?;
        assert!(
            cross_plan.candidates().is_empty(),
            "expected no purgeable candidates, got {:?}",
            cross_plan.candidates()
        );

        repo.close().await?;
        cleanup_retention_754_rows(&pool, &[JOB], OP_PREFIX).await?;
        pool.close().await;
        Ok::<(), Box<dyn Error>>(())
    })
}

#[test]
fn shared_service_contract_passes_on_postgres_retention_accounts_for_cross_execution_flow_decision_step_citations()
-> Result<(), Box<dyn Error>> {
    const JOB: &str = "pg_754_flow_cite";
    const OP_PREFIX: &str = "pg754-fc-";
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await?;
        cleanup_retention_754_rows(&pool, &[JOB], OP_PREFIX).await?;

        let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let t1 = t0 + Duration::from_hours(2);
        let seed_repo = PostgresJobRepository::connect(
            plaintext_config(url.clone())?,
            Arc::new(FixedClock(t0)),
        )
        .await?;
        let job_name = JobName::new(JOB)?;
        let node = NodeId::new("only")?;
        let step_name = StepName::new("only")?;
        let compiled = FlowGraph::new(node.clone())
            .with_node(FlowNode::step(StepNode::new(
                node.clone(),
                step_name.clone(),
                StepComponents::Tasklet(ComponentRevision::new("tasklet-v1")?),
            )))
            .with_sequence(node.clone(), FlowTarget::Terminal(TerminalKind::Complete))?
            .compile(&job_name, DefinitionRevision::new("v1")?)?;
        let def = compiled.definition_identity().clone();
        let fingerprint = *compiled.fingerprint();
        let run_param = ParameterName::new("run")?;

        // Instance A (cyclic): Failed E1 -> Completed E2 (step S2) with
        // E1-owned flow decision citing S2.
        let mut pa = JobParameters::new();
        pa.insert(
            run_param.clone(),
            JobParameter::new(
                ParameterValue::string("cyc-flow")?,
                ParameterRole::Identifying,
            ),
        )?;
        let mut unit = seed_repo.begin().await?;
        let inst_a = unit
            .select_or_create_job_instance(&JobInstanceKey::new(job_name.clone(), &pa))
            .await?
            .instance()
            .clone();
        let e1 = unit
            .create_job_execution_with_definition_and_parameters(inst_a.id(), &def, &pa)
            .await?;
        let s1 = unit.create_step_execution(e1.id(), &step_name).await?;
        let s1 = unit
            .transition_step_execution(
                s1.id(),
                s1.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        unit.transition_step_execution(
            s1.id(),
            s1.version(),
            LifecycleTransition::failed(
                t0,
                FailureSummary::new(FailureCategory::UserComponent, FailureId::new(1)?),
            ),
        )
        .await?;
        let e1 = unit
            .transition_job_execution(
                e1.id(),
                e1.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let e1 = unit
            .transition_job_execution(
                e1.id(),
                e1.version(),
                LifecycleTransition::failed(
                    t0,
                    FailureSummary::new(FailureCategory::UserComponent, FailureId::new(1)?),
                ),
            )
            .await?;
        let e2 = unit
            .create_job_execution_with_definition_and_parameters(inst_a.id(), &def, &pa)
            .await?;
        let s2 = unit.create_step_execution(e2.id(), &step_name).await?;
        let s2 = unit
            .transition_step_execution(
                s2.id(),
                s2.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let s2 = unit
            .transition_step_execution(
                s2.id(),
                s2.version(),
                LifecycleTransition::new(BatchStatus::Completed, t0),
            )
            .await?;
        let e2 = unit
            .transition_job_execution(
                e2.id(),
                e2.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let e2 = unit
            .transition_job_execution(
                e2.id(),
                e2.version(),
                LifecycleTransition::new(BatchStatus::Completed, t0),
            )
            .await?;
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
        let d1 = unit.append_flow_decision(&cyc_decision).await?;

        // Instance B (free): Completed E3 (step S3) with same-execution decision.
        let mut pb = JobParameters::new();
        pb.insert(
            run_param,
            JobParameter::new(
                ParameterValue::string("free-flow")?,
                ParameterRole::Identifying,
            ),
        )?;
        let inst_b = unit
            .select_or_create_job_instance(&JobInstanceKey::new(job_name.clone(), &pb))
            .await?
            .instance()
            .clone();
        let e3 = unit
            .create_job_execution_with_definition_and_parameters(inst_b.id(), &def, &pb)
            .await?;
        let s3 = unit.create_step_execution(e3.id(), &step_name).await?;
        let s3 = unit
            .transition_step_execution(
                s3.id(),
                s3.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let s3 = unit
            .transition_step_execution(
                s3.id(),
                s3.version(),
                LifecycleTransition::new(BatchStatus::Completed, t0),
            )
            .await?;
        let e3 = unit
            .transition_job_execution(
                e3.id(),
                e3.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let e3 = unit
            .transition_job_execution(
                e3.id(),
                e3.version(),
                LifecycleTransition::new(BatchStatus::Completed, t0),
            )
            .await?;
        let self_decision = FlowDecisionRequest::new(
            e3.id(),
            FlowDecisionSequence::new(1)?,
            node,
            Some(s3.id()),
            FlowTransitionKind::StepExit,
            ExitCode::new("COMPLETED")?,
            FlowTarget::Terminal(TerminalKind::Complete),
            fingerprint,
            [2_u8; 32],
            None,
            t0,
        );
        unit.append_flow_decision(&self_decision).await?;
        unit.commit().await?;
        seed_repo.close().await?;

        let repo = PostgresJobRepository::connect(
            plaintext_config(url.clone())?,
            Arc::new(FixedClock(t1)),
        )
        .await?;
        let retention = RetentionService::new(repo.clone(), Arc::new(FixedClock(t1)));
        let req = PurgePlanRequest::new(
            job_name,
            TerminalStatusSet::all(),
            Duration::from_hours(1),
            PurgeBatchBound::new(10)?,
        )?;
        let plan = retention.plan_purge(&req).await?;
        assert_eq!(plan.candidates().len(), 1);
        assert_eq!(plan.candidates()[0].job_execution_id(), e3.id());

        let report = retention
            .apply_purge(
                OperationId::new("pg754-fc-apply-ok")?,
                ActorRef::new("operator:754-fc")?,
                ReasonCode::new("FLOW_CITE_SKIP")?,
                &plan,
            )
            .await?;
        assert_eq!(report.counts().flow_decisions(), 1);
        assert_eq!(report.counts().step_executions(), 1);
        assert_eq!(report.counts().job_executions(), 1);
        assert_eq!(report.counts().job_instances(), 1);

        // Crafted plans targeting [E2] or cyclic [E1, E2] fail closed.
        for (op, candidates) in [
            (
                "pg754-fc-apply-e2",
                vec![PurgeCandidate::new(inst_a.id(), e2.id(), e2.version())],
            ),
            (
                "pg754-fc-apply-cyc",
                vec![
                    PurgeCandidate::new(inst_a.id(), e1.id(), e1.version()),
                    PurgeCandidate::new(inst_a.id(), e2.id(), e2.version()),
                ],
            ),
        ] {
            let crafted = PurgePlan::new(
                req.clone(),
                PurgeSurvey::new(candidates, PurgeCounts::default()),
            );
            let err = retention
                .apply_purge(
                    OperationId::new(op)?,
                    ActorRef::new("operator:754-fc")?,
                    ReasonCode::new("FLOW_CITE_BLOCK")?,
                    &crafted,
                )
                .await;
            assert!(matches!(err, Err(RetentionError::RetentionPlanStale)));
        }

        let execs_left: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM oxide_batch.ob_job_execution WHERE id = ANY($1)",
        )
        .bind(vec![
            i64::try_from(e1.id().get())?,
            i64::try_from(e2.id().get())?,
        ])
        .fetch_one(&pool)
        .await?;
        let step_left: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM oxide_batch.ob_step_execution WHERE id = $1)",
        )
        .bind(i64::try_from(s2.id().get())?)
        .fetch_one(&pool)
        .await?;
        let dec_left: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM oxide_batch.ob_flow_decision WHERE id = $1)",
        )
        .bind(i64::try_from(d1.id().get())?)
        .fetch_one(&pool)
        .await?;
        assert_eq!(execs_left, 2);
        assert!(step_left && dec_left);

        repo.close().await?;
        cleanup_retention_754_rows(&pool, &[JOB], OP_PREFIX).await?;
        pool.close().await;
        Ok::<(), Box<dyn Error>>(())
    })
}

#[test]
fn shared_service_contract_passes_on_postgres_retention_partition_copy_requires_earlier_source_attempt()
-> Result<(), Box<dyn Error>> {
    const JOB: &str = "pg_754_part_order";
    const OP_PREFIX: &str = "pg754-po-";
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await?;
        cleanup_retention_754_rows(&pool, &[JOB], OP_PREFIX).await?;

        let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let repo = PostgresJobRepository::connect(
            plaintext_config(url.clone())?,
            Arc::new(FixedClock(t0)),
        )
        .await?;
        let job_name = JobName::new(JOB)?;
        let step_name = StepName::new("only")?;
        let definition = DefinitionIdentity::tasklet(
            &job_name,
            &step_name,
            DefinitionRevision::new("v1")?,
            &ComponentRevision::new("tasklet-v1")?,
        )?;
        let mut params = JobParameters::new();
        params.insert(
            ParameterName::new("run")?,
            JobParameter::new(ParameterValue::string("order")?, ParameterRole::Identifying),
        )?;
        let context_bytes = serde_json::to_vec(&serde_json::json!({
            "format": "oxide-batch.execution-context",
            "format_version": 1,
            "schema": "partition.state",
            "schema_version": 1,
            "payload": { "cursor": "alpha" }
        }))?;
        let context = ExecutionContext::from_json(&context_bytes, StateLimits::default())?;
        let entry = PartitionPlanEntry::new(PartitionKey::new("p0")?, context)?;

        let mut unit = repo.begin().await?;
        let instance = unit
            .select_or_create_job_instance(&JobInstanceKey::new(job_name, &params))
            .await?
            .instance()
            .clone();
        let e1 = unit
            .create_job_execution_with_definition(instance.id(), &definition)
            .await?;
        let s1 = unit.create_step_execution(e1.id(), &step_name).await?;
        let s1 = unit
            .transition_step_execution(
                s1.id(),
                s1.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let e1 = unit
            .transition_job_execution(
                e1.id(),
                e1.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let _e1 = unit
            .transition_job_execution(
                e1.id(),
                e1.version(),
                LifecycleTransition::new(BatchStatus::Stopped, t0),
            )
            .await?;

        let e2 = unit
            .create_job_execution_with_definition(instance.id(), &definition)
            .await?;
        let s2 = unit.create_step_execution(e2.id(), &step_name).await?;
        let s2 = unit
            .transition_step_execution(
                s2.id(),
                s2.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        unit.create_step_partition_plan(s2.id(), std::slice::from_ref(&entry))
            .await?;
        let _s2 = unit
            .transition_step_execution(
                s2.id(),
                s2.version(),
                LifecycleTransition::new(BatchStatus::Stopped, t0),
            )
            .await?;
        let e2 = unit
            .transition_job_execution(
                e2.id(),
                e2.version(),
                LifecycleTransition::new(BatchStatus::Started, t0),
            )
            .await?;
        let _e2 = unit
            .transition_job_execution(
                e2.id(),
                e2.version(),
                LifecycleTransition::new(BatchStatus::Stopped, t0),
            )
            .await?;

        let err = unit.restart_step_partition_plan(s2.id(), s1.id()).await;
        assert_eq!(err, Err(RepositoryError::PartitionStateCorrupt));
        unit.rollback().await?;

        repo.close().await?;
        cleanup_retention_754_rows(&pool, &[JOB], OP_PREFIX).await?;
        pool.close().await;
        Ok::<(), Box<dyn Error>>(())
    })
}

struct NoopSleeper756;

impl oxide_batch::BackoffSleeper for NoopSleeper756 {
    fn sleep<'a>(
        &'a self,
        _: Duration,
        _: &'a oxide_batch::StopToken,
    ) -> BoxFuture<'a, oxide_batch::BackoffOutcome> {
        Box::pin(std::future::ready(oxide_batch::BackoffOutcome::Elapsed))
    }
}

struct RetryTestWriter756 {
    fail_attempts: usize,
    abort_sql_first: bool,
    calls: Arc<std::sync::atomic::AtomicUsize>,
}

impl ItemWriter<i64> for RetryTestWriter756 {
    async fn write(
        &self,
        _: &[i64],
        mut context: WriteContext<'_>,
    ) -> Result<WriteOutcome, WriterError> {
        let attempt = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if attempt < self.fail_attempts {
            if self.abort_sql_first
                && let Some(business) = context.transaction()
            {
                let _ = business
                    .execute(BusinessStatement::new("SELECT 1 / 0", &[]))
                    .await;
            }
            return Err(WriterError::with_category(FailureCategory::Timeout));
        }
        Ok(WriteOutcome::Written)
    }
}

struct OrdinalRecorder756 {
    write_errors: Arc<std::sync::Mutex<Vec<u32>>>,
    exhausted: Arc<std::sync::Mutex<Vec<u32>>>,
}

impl oxide_batch::WriteListener<i64> for OrdinalRecorder756 {
    fn on_write_error<'a>(
        &'a self,
        _: &'a [i64],
        fault: oxide_batch::FaultDescriptor,
        _: oxide_batch::ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), oxide_batch::ListenerError>> {
        self.write_errors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(fault.retry_ordinal().get());
        Box::pin(std::future::ready(Ok(())))
    }
}

impl oxide_batch::RetryListener for OrdinalRecorder756 {
    fn on_retry_exhausted<'a>(
        &'a self,
        fault: oxide_batch::FaultDescriptor,
        _: oxide_batch::ItemListenerContext<'a>,
    ) -> BoxFuture<'a, Result<(), oxide_batch::ListenerError>> {
        self.exhausted
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(fault.retry_ordinal().get());
        Box::pin(std::future::ready(Ok(())))
    }
}

fn block_on_postgres_756<F, Fut>(run: F) -> Result<(), Box<dyn Error>>
where
    F: FnOnce(String) -> Fut,
    Fut: std::future::Future<Output = Result<(), Box<dyn Error>>>,
{
    let Some(url) = runtime_url() else {
        eprintln!("skipped: OXIDEBATCH_POSTGRES_TEST_URL is not set");
        return Ok(());
    };
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(run(url))
}

fn retry_lookup_policy_756() -> Result<FaultPolicy, Box<dyn Error>> {
    let classifier = FaultClassifier::new(
        ClassifierRevision::new("postgres_756_v1")?,
        [FaultRule::new(
            FaultPhase::Write,
            FailureCategory::Timeout,
            FaultAction::retry(),
        )?],
    )?;
    Ok(FaultPolicy::new(
        classifier,
        RetryLimit::new(1)?,
        RetryStateLimit::new(4)?,
        SkipLimit::new(0),
        BackoffPolicy::none(),
    )?)
}

fn one_item_counts_756() -> Result<ChunkCounts, Box<dyn Error>> {
    Ok(ChunkCounts::new(
        ChunkCount::new(1),
        ChunkCount::new(1),
        ChunkCount::new(1),
        ChunkCount::ZERO,
    )?)
}

fn retry_job_revisions_756() -> Result<ChunkComponentRevisions, Box<dyn Error>> {
    let v1 = StateSchemaVersion::new(1)?;
    let contract = ChunkRestartContract::new(
        StateSchemaId::new("postgres.chunk.position")?,
        v1,
        StateSchemaId::new("postgres.chunk.context")?,
        v1,
        ChunkDeliveryMode::AtomicSameResource,
    );
    Ok(ChunkComponentRevisions::new(
        ComponentRevision::new("r756")?,
        ComponentRevision::new("p756")?,
        ComponentRevision::new("w756")?,
        ComponentRevision::new("c756")?,
        contract,
    ))
}

type RetryTestJob756 = ChunkJob<i64, i64, ChunkReader, IdentityProcessor, RetryTestWriter756>;

fn build_retry_job_756(
    repository: &PostgresJobRepository,
    job_name: &str,
    fail_attempts: usize,
    abort_sql_first: bool,
    calls: Arc<std::sync::atomic::AtomicUsize>,
    recorder: Arc<OrdinalRecorder756>,
) -> Result<RetryTestJob756, Box<dyn Error>> {
    let policy = retry_lookup_policy_756()?;
    let listeners = oxide_batch::ItemListenerSet::<i64, i64>::new()
        .with_write_listener(recorder.clone())?
        .with_retry_listener(recorder)?;
    let step = ChunkStep::new(
        StepName::new("import")?,
        ChunkSize::new(1)?,
        ChunkReader {
            items: VecDeque::from([10_i64]),
        },
        IdentityProcessor,
        RetryTestWriter756 {
            fail_attempts,
            abort_sql_first,
            calls,
        },
        Arc::new(postgres_chunk_transactions(repository)),
        Arc::new(TestCompletion { fail: false }),
    )
    .with_item_listeners(listeners)
    .with_fault_runtime(oxide_batch::FaultRuntime::new(
        policy.clone(),
        Arc::new(NoopSleeper756),
        Arc::new(PostgresFaultState::new(repository.clone(), &policy)),
        ChunkDeliveryMode::AtomicSameResource,
    )?);
    let revisions = retry_job_revisions_756()?;
    Ok(ChunkJob::new(
        JobName::new(job_name)?,
        step,
        DefinitionRevision::new("pg-756-v1")?,
        &revisions,
    )?)
}

struct RetryLaunchOutcome756 {
    outcome: ChunkExecutionOutcome,
    calls: usize,
    write_errors: Vec<u32>,
    exhausted: Vec<u32>,
    write_retries: i64,
    rollbacks: i64,
}

async fn connect_pg_756(
    url: &str,
    pool_size: u32,
    clock: Arc<FixedClock>,
) -> Result<PostgresJobRepository, Box<dyn Error>> {
    let config = plaintext_config(url.to_owned())?
        .with_pool_size(pool_size)?
        .with_acquire_timeout(Duration::from_millis(300))?;
    Ok(PostgresJobRepository::connect(config, clock).await?)
}

async fn run_pg_retry_job_756(
    url: &str,
    repository: &PostgresJobRepository,
    clock: &Arc<FixedClock>,
    job_name: &str,
    fail_attempts: usize,
    abort_sql_first: bool,
) -> Result<RetryLaunchOutcome756, Box<dyn Error>> {
    let ids = SequentialIdGenerator::new(NonZeroU64::MIN);
    let launcher = JobLauncher::new(repository, clock.as_ref(), &ids);
    let (_source, token) = StopSource::new();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let write_errors = Arc::new(std::sync::Mutex::new(Vec::new()));
    let exhausted = Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorder = Arc::new(OrdinalRecorder756 {
        write_errors: Arc::clone(&write_errors),
        exhausted: Arc::clone(&exhausted),
    });
    let mut job = build_retry_job_756(
        repository,
        job_name,
        fail_attempts,
        abort_sql_first,
        Arc::clone(&calls),
        recorder,
    )?;
    let report = tokio::time::timeout(
        Duration::from_secs(10),
        launcher.launch_chunk(&mut job, &JobParameters::new(), &token),
    )
    .await??;
    let outcome = report.chunk().ok_or("chunk report missing")?.outcome();
    let (write_retries, rollbacks, ..) =
        step_counters(url, report.launch().step_execution().id()).await?;
    Ok(RetryLaunchOutcome756 {
        outcome,
        calls: calls.load(std::sync::atomic::Ordering::SeqCst),
        write_errors: write_errors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone(),
        exhausted: exhausted
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone(),
        write_retries,
        rollbacks,
    })
}

async fn setup_reserved_scope_756(
    url: &str,
    job_name: &str,
    pool_size: u32,
) -> Result<
    (
        PostgresJobRepository,
        ChunkTransactionContext,
        PostgresFaultState,
        RetryKey,
    ),
    Box<dyn Error>,
> {
    remove_job_rows(url, job_name).await?;
    let clock = Arc::new(FixedClock(UNIX_EPOCH + Duration::from_secs(700)));
    let repository = connect_pg_756(url, pool_size, clock).await?;
    let scope = create_started_chunk_scope(&repository, job_name).await?;
    let policy = retry_lookup_policy_756()?;
    let state = PostgresFaultState::new(repository.clone(), &policy);
    state.bind(scope).await?;
    let key = RetryKey::from_bytes([0x56; 32]);
    let ordinal = RetryOrdinal::new(1)?;
    let reservation =
        RetryReservation::new(key, FaultPhase::Write, FailureCategory::Timeout, ordinal);
    state.reserve(reservation).await?;
    Ok((repository, scope, state, key))
}

async fn verify_pool_size_756(url: &str, pool_size: u32) -> Result<(), Box<dyn Error>> {
    let exhaust_job = format!("pg_756_exhaust_pool_{pool_size}");
    let recover_job = format!("pg_756_recover_pool_{pool_size}");
    remove_job_rows(url, &exhaust_job).await?;
    remove_job_rows(url, &recover_job).await?;
    let clock = Arc::new(FixedClock(UNIX_EPOCH + Duration::from_mins(16)));
    let repository = connect_pg_756(url, pool_size, Arc::clone(&clock)).await?;

    let exhausted = run_pg_retry_job_756(url, &repository, &clock, &exhaust_job, 5, false).await?;
    assert_eq!(
        exhausted.outcome,
        ChunkExecutionOutcome::Failed(oxide_batch::ChunkFailure::Writer),
        "pool_size={pool_size}"
    );
    assert_eq!(exhausted.calls, 2);
    assert_eq!(exhausted.write_errors, vec![0, 1]);
    assert_eq!(exhausted.exhausted, vec![1]);
    assert_eq!((exhausted.write_retries, exhausted.rollbacks), (1, 2));

    let recovered = run_pg_retry_job_756(url, &repository, &clock, &recover_job, 1, false).await?;
    assert_eq!(recovered.outcome, ChunkExecutionOutcome::Completed);
    assert_eq!(recovered.calls, 2);
    assert_eq!(recovered.write_errors, vec![0]);
    assert_eq!((recovered.write_retries, recovered.rollbacks), (1, 1));

    repository.close().await?;
    remove_job_rows(url, &exhaust_job).await?;
    remove_job_rows(url, &recover_job).await?;
    Ok(())
}

#[test]
fn postgres_chunk_retry_lookup_on_one_and_two_connection_pools_avoids_deadlock_and_extra_attempts()
-> Result<(), Box<dyn Error>> {
    block_on_postgres_756(|url| async move {
        for pool_size in [1_u32, 2_u32] {
            verify_pool_size_756(&url, pool_size).await?;
        }
        Ok(())
    })
}

#[test]
fn postgres_chunk_retry_lookup_observes_concurrent_commit_clearance() -> Result<(), Box<dyn Error>>
{
    block_on_postgres_756(|url| async move {
        const JOB: &str = "pg_756_concurrent_commit_clearance";
        let (repository, scope, state, key) = setup_reserved_scope_756(&url, JOB, 3).await?;
        let manager = postgres_chunk_transactions(&repository);
        let mut winner = manager.begin_for(scope).await?;
        let mut loser = manager.begin_for(scope).await?;

        let counts = one_item_counts_756()?;
        winner.commit(counts, ChunkFaultProgress::NONE).await?;

        assert_eq!(state.reserved_ordinal(key).await?, None);
        assert_eq!(
            state
                .reserved_ordinal_in_transaction(key, loser.as_mut())
                .await?,
            None
        );
        assert_eq!(
            loser.commit(counts, ChunkFaultProgress::NONE).await,
            Err(ChunkTransactionError::NotCommitted)
        );
        loser.rollback().await?;

        repository.close().await?;
        remove_job_rows(&url, JOB).await?;
        Ok(())
    })
}

#[test]
fn postgres_chunk_retry_lookup_fails_closed_after_backend_termination() -> Result<(), Box<dyn Error>>
{
    let Some(admin_url) = admin_url() else {
        eprintln!(
            "skipped: neither OXIDEBATCH_POSTGRES_ADMIN_TEST_URL nor \
             OXIDEBATCH_POSTGRES_MIGRATOR_TEST_URL is set"
        );
        return Ok(());
    };
    block_on_postgres_756(|url| async move {
        const JOB: &str = "pg_756_backend_termination";
        let (repository, scope, state, key) = setup_reserved_scope_756(&url, JOB, 1).await?;
        let manager = postgres_chunk_transactions(&repository);
        let mut transaction = manager.begin_for(scope).await?;
        let app_name = format!(
            "oxide-batch-756-term-{}-{}",
            std::process::id(),
            scope.step_execution_id().get()
        );
        transaction
            .business_transaction()
            .ok_or("transaction not enlisted")?
            .execute(BusinessStatement::new(
                "SELECT set_config('application_name', $1, true)",
                &[BusinessValue::text(&app_name)],
            ))
            .await?;

        let admin = PgPoolOptions::new()
            .max_connections(1)
            .connect(&admin_url)
            .await?;
        let terminated: bool = sqlx::query_scalar(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
             WHERE application_name = $1 \
             AND pid <> pg_backend_pid() \
             AND state = 'idle in transaction'",
        )
        .bind(&app_name)
        .fetch_one(&admin)
        .await?;
        assert!(terminated);

        assert_eq!(
            state
                .reserved_ordinal_in_transaction(key, transaction.as_mut())
                .await,
            Err(FaultStateError::Unavailable)
        );
        transaction.rollback().await?;

        admin.close().await;
        repository.close().await?;
        remove_job_rows(&url, JOB).await?;
        Ok(())
    })
}

async fn verify_aborted_sql_fence_756(url: &str) -> Result<(), Box<dyn Error>> {
    const FENCE_JOB: &str = "pg_756_aborted_sql_fence";
    const OTHER_JOB: &str = "pg_756_context_mismatch_other";
    remove_job_rows(url, OTHER_JOB).await?;
    let (repo, scope, state, key) = setup_reserved_scope_756(url, FENCE_JOB, 1).await?;
    let other_scope = create_started_chunk_scope(&repo, OTHER_JOB).await?;
    let other_policy = retry_lookup_policy_756()?;
    let other_state = PostgresFaultState::new(repo.clone(), &other_policy);
    other_state.bind(other_scope).await?;

    let manager = postgres_chunk_transactions(&repo);
    let mut tx = manager.begin_for(scope).await?;
    assert_eq!(
        other_state
            .reserved_ordinal_in_transaction(key, tx.as_mut())
            .await,
        Err(FaultStateError::Unavailable)
    );
    assert!(
        tx.business_transaction()
            .ok_or("transaction not enlisted")?
            .execute(BusinessStatement::new("SELECT 1 / 0", &[]))
            .await
            .is_err()
    );
    assert_eq!(
        state
            .reserved_ordinal_in_transaction(key, tx.as_mut())
            .await?,
        Some(RetryOrdinal::new(1)?)
    );
    assert_eq!(
        tx.business_transaction()
            .ok_or("transaction not enlisted")?
            .execute(BusinessStatement::new("SELECT 1", &[]))
            .await,
        Err(oxide_batch::BusinessTransactionError::Infrastructure)
    );
    assert_eq!(
        tx.commit(one_item_counts_756()?, ChunkFaultProgress::NONE)
            .await,
        Err(ChunkTransactionError::NotCommitted)
    );
    tx.rollback().await?;

    repo.close().await?;
    remove_job_rows(url, FENCE_JOB).await?;
    remove_job_rows(url, OTHER_JOB).await?;
    Ok(())
}

#[test]
fn postgres_chunk_retry_lookup_recovers_after_aborted_sql_transaction_on_single_connection_pool()
-> Result<(), Box<dyn Error>> {
    block_on_postgres_756(|url| async move {
        const JOB: &str = "pg_756_aborted_sql_25p02";
        remove_job_rows(&url, JOB).await?;
        let clock = Arc::new(FixedClock(UNIX_EPOCH + Duration::from_mins(18)));
        let repository = connect_pg_756(&url, 1, Arc::clone(&clock)).await?;

        let outcome = run_pg_retry_job_756(&url, &repository, &clock, JOB, 1, true).await?;
        assert_eq!(outcome.outcome, ChunkExecutionOutcome::Completed);
        assert_eq!(outcome.calls, 2);
        assert_eq!(outcome.write_errors, vec![0]);
        assert_eq!((outcome.write_retries, outcome.rollbacks), (1, 1));
        repository.close().await?;
        remove_job_rows(&url, JOB).await?;

        verify_aborted_sql_fence_756(&url).await
    })
}

#[test]
fn postgres_chunk_retry_lookup_25p02_recovery_restores_lock_timeout() -> Result<(), Box<dyn Error>>
{
    let Some(admin_url) = admin_url() else {
        eprintln!(
            "skipped: neither OXIDEBATCH_POSTGRES_ADMIN_TEST_URL nor \
             OXIDEBATCH_POSTGRES_MIGRATOR_TEST_URL is set"
        );
        return Ok(());
    };
    block_on_postgres_756(|url| async move {
        const JOB: &str = "pg_756_25p02_recovery_lock_timeout";
        remove_job_rows(&url, JOB).await?;
        let clock = Arc::new(FixedClock(UNIX_EPOCH + Duration::from_secs(700)));
        let config = plaintext_config(url.clone())?
            .with_pool_size(1)?
            .with_acquire_timeout(Duration::from_millis(300))?
            .with_lock_timeout(Duration::from_millis(100))?
            .with_statement_timeout(Duration::from_millis(500))?;
        let repository = PostgresJobRepository::connect(config, clock).await?;
        let scope = create_started_chunk_scope(&repository, JOB).await?;
        let policy = retry_lookup_policy_756()?;
        let state = PostgresFaultState::new(repository.clone(), &policy);
        state.bind(scope).await?;
        let key = RetryKey::from_bytes([0x57; 32]);
        let expected = RetryOrdinal::new(1)?;
        state
            .reserve(RetryReservation::new(
                key,
                FaultPhase::Write,
                FailureCategory::Timeout,
                expected,
            ))
            .await?;

        let manager = postgres_chunk_transactions(&repository);
        let mut tx = manager.begin_for(scope).await?;
        // Aborting the transaction (25P02) releases its table locks immediately
        // on PostgreSQL, allowing the admin connection to acquire ACCESS
        // EXCLUSIVE before the recovery read runs.
        assert!(
            tx.business_transaction()
                .ok_or("transaction not enlisted")?
                .execute(BusinessStatement::new("SELECT 1 / 0", &[]))
                .await
                .is_err()
        );

        let admin_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&admin_url)
            .await?;
        let mut locker = admin_pool.acquire().await?;
        sqlx::query("BEGIN").execute(&mut *locker).await?;
        sqlx::query("LOCK TABLE oxide_batch.ob_step_execution IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *locker)
            .await?;

        let lookup = tokio::time::timeout(
            Duration::from_secs(3),
            state.reserved_ordinal_in_transaction(key, tx.as_mut()),
        )
        .await;
        let _ = sqlx::query("ROLLBACK").execute(&mut *locker).await;
        drop(locker);
        admin_pool.close().await;

        assert_eq!(lookup?, Err(FaultStateError::Unavailable));
        assert_eq!(
            tx.business_transaction()
                .ok_or("transaction not enlisted")?
                .execute(BusinessStatement::new("SELECT 1", &[]))
                .await,
            Err(oxide_batch::BusinessTransactionError::Infrastructure)
        );
        assert_eq!(
            tx.commit(one_item_counts_756()?, ChunkFaultProgress::NONE)
                .await,
            Err(ChunkTransactionError::NotCommitted)
        );
        tx.rollback().await?;
        assert_eq!(state.reserved_ordinal(key).await?, Some(expected));

        repository.close().await?;
        remove_job_rows(&url, JOB).await?;
        Ok(())
    })
}
