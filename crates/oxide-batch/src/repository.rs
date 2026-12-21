//! Metadata adapters for the extracted repository ports.
//!
//! The ports themselves live in `oxide-batch-repository`. This module holds the
//! adapters that implement them: the reference in-memory implementation and the
//! concrete SQL adapters behind their respective facade features.

mod memory;
#[cfg(feature = "mongodb")]
mod mongodb;
#[cfg(feature = "mysql")]
mod mysql;
#[cfg(feature = "postgres")]
pub(crate) mod postgres;
#[cfg(feature = "postgres")]
mod scope_postgres;
#[cfg(feature = "sqlite")]
mod sqlite;
#[cfg(feature = "sqlserver")]
mod sqlserver;

pub use memory::{InMemoryExplorer, InMemoryJobRepository};
#[cfg(feature = "mongodb")]
pub use mongodb::{
    MongoChunkStateError, MongoChunkStateProvider, MongoChunkTransactionManager, MongoConfig,
    MongoConfigError, MongoExplorer, MongoJobRepository, MongoMigrator,
};
#[cfg(feature = "mysql")]
pub use mysql::{MysqlConfig, MysqlConfigError, MysqlJobRepository, MysqlMigrator};
#[cfg(feature = "postgres")]
pub use postgres::{
    CaCertificate, PostgresChunkStateError, PostgresChunkStateProvider,
    PostgresChunkTransactionManager, PostgresConfig, PostgresConfigError, PostgresDurableStepState,
    PostgresExplorer, PostgresFaultState, PostgresJobRepository, PostgresMigrator, TlsMode,
};
#[cfg(feature = "sqlite")]
pub use sqlite::{SqliteConfig, SqliteConfigError, SqliteJobRepository, SqliteMigrator};
#[cfg(feature = "sqlserver")]
pub use sqlserver::{
    SqlServerConfig, SqlServerConfigError, SqlServerJobRepository, SqlServerMigrator,
};

// The database adapters encode execution timestamps as signed Unix
// milliseconds. Canonicalize after domain transition validation but before
// persistence, so the returned proposal equals a later durable read without
// weakening reconciliation or adding a database round trip.
#[cfg(any(
    feature = "mongodb",
    feature = "mysql",
    feature = "postgres",
    feature = "sqlite",
    feature = "sqlserver"
))]
fn millisecond_metadata(
    metadata: &crate::ExecutionMetadata,
) -> Result<crate::ExecutionMetadata, crate::RepositoryError> {
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    fn canonical(value: SystemTime) -> Result<SystemTime, crate::RepositoryError> {
        let elapsed = value
            .duration_since(UNIX_EPOCH)
            .map_err(|_| crate::RepositoryError::Unavailable)?;
        let millis =
            i64::try_from(elapsed.as_millis()).map_err(|_| crate::RepositoryError::Unavailable)?;
        let millis = u64::try_from(millis).map_err(|_| crate::RepositoryError::Unavailable)?;
        UNIX_EPOCH
            .checked_add(Duration::from_millis(millis))
            .ok_or(crate::RepositoryError::Unavailable)
    }

    let timestamps = metadata.timestamps();
    Ok(crate::ExecutionMetadata::new(
        metadata.status(),
        metadata.exit_status().clone(),
        crate::ExecutionTimestamps::new(
            canonical(timestamps.created_at())?,
            timestamps.started_at().map(canonical).transpose()?,
            timestamps.ended_at().map(canonical).transpose()?,
        )?,
        metadata.counts(),
        metadata.failure(),
    )?)
}

#[cfg(any(
    feature = "mongodb",
    feature = "mysql",
    feature = "postgres",
    feature = "sqlite",
    feature = "sqlserver"
))]
fn millisecond_starting_metadata(
    created_at: std::time::SystemTime,
) -> Result<crate::ExecutionMetadata, crate::RepositoryError> {
    millisecond_metadata(&crate::ExecutionMetadata::new(
        crate::BatchStatus::Starting,
        crate::ExitStatus::unknown(),
        crate::ExecutionTimestamps::new(created_at, None, None)?,
        crate::ExecutionCounts::default(),
        None,
    )?)
}

#[cfg(any(
    feature = "mongodb",
    feature = "mysql",
    feature = "postgres",
    feature = "sqlite",
    feature = "sqlserver"
))]
fn millisecond_job_execution(
    execution: &crate::JobExecution,
) -> Result<crate::JobExecution, crate::RepositoryError> {
    Ok(crate::JobExecution::from_snapshot(
        execution.id(),
        execution.job_instance_id(),
        millisecond_metadata(execution.metadata())?,
        execution.version(),
    ))
}

#[cfg(any(
    feature = "mongodb",
    feature = "mysql",
    feature = "postgres",
    feature = "sqlite",
    feature = "sqlserver"
))]
fn millisecond_step_execution(
    execution: &crate::StepExecution,
) -> Result<crate::StepExecution, crate::RepositoryError> {
    Ok(crate::StepExecution::from_snapshot(
        execution.id(),
        execution.job_execution_id(),
        execution.step_name().clone(),
        millisecond_metadata(execution.metadata())?,
        execution.version(),
    ))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum RepeatManifestOwner {
    Static,
    Partitioned(crate::NodeId),
}

pub(crate) fn repeat_request_manifest_owner(
    manifest: &serde_json::Value,
    request: &crate::RepeatCommitRequest,
) -> Option<RepeatManifestOwner> {
    fn repeat_state_matches(
        repeat: &serde_json::Value,
        repeat_id: &crate::RepeatId,
        state: &crate::ExecutionContext,
    ) -> bool {
        repeat.as_object().is_some_and(|object| {
            object.get("id").and_then(serde_json::Value::as_str) == Some(repeat_id.as_str())
                && object
                    .get("state")
                    .and_then(serde_json::Value::as_object)
                    .is_some_and(|state_manifest| {
                        state_manifest
                            .get("schema")
                            .and_then(serde_json::Value::as_str)
                            == Some(state.schema_id().as_str())
                            && state_manifest
                                .get("version")
                                .and_then(serde_json::Value::as_u64)
                                == Some(u64::from(state.schema_version().get()))
                    })
        })
    }

    fn lineage_repeat_matches(
        repeat: &serde_json::Value,
        lineage: &[(crate::RepeatId, crate::RepeatOrdinal)],
        repeat_id: &crate::RepeatId,
        state: &crate::ExecutionContext,
    ) -> bool {
        let Some(object) = repeat.as_object() else {
            return false;
        };
        if let Some((ancestor_id, _)) = lineage.first() {
            return object.get("id").and_then(serde_json::Value::as_str)
                == Some(ancestor_id.as_str())
                && object.get("nested").is_some_and(|nested| {
                    lineage_repeat_matches(nested, &lineage[1..], repeat_id, state)
                });
        }
        repeat_state_matches(repeat, repeat_id, state)
    }

    fn step_matches(step: &serde_json::Value, request: &crate::RepeatCommitRequest) -> bool {
        let Some(object) = step.as_object() else {
            return false;
        };
        object.get("kind").and_then(serde_json::Value::as_str) == Some("step")
            && object.get("id").and_then(serde_json::Value::as_str)
                == Some(request.definition_node_id().as_str())
            && object.get("repeat").is_some_and(|repeat| {
                lineage_repeat_matches(
                    repeat,
                    request.lineage().ancestors(),
                    request.repeat_id(),
                    request.state(),
                )
            })
    }

    fn visit(
        value: &serde_json::Value,
        request: &crate::RepeatCommitRequest,
    ) -> Option<RepeatManifestOwner> {
        match value {
            serde_json::Value::Object(object) => {
                if object.get("kind").and_then(serde_json::Value::as_str)
                    == Some("partitioned_step")
                {
                    let manager_id = object.get("id").and_then(serde_json::Value::as_str)?;
                    if object
                        .get("worker")
                        .is_some_and(|worker| step_matches(worker, request))
                    {
                        return crate::NodeId::new(manager_id)
                            .ok()
                            .map(RepeatManifestOwner::Partitioned);
                    }
                }
                if step_matches(value, request) {
                    return Some(RepeatManifestOwner::Static);
                }
                object.values().find_map(|child| visit(child, request))
            }
            serde_json::Value::Array(values) => {
                values.iter().find_map(|child| visit(child, request))
            }
            _ => None,
        }
    }

    visit(manifest, request)
}

pub(crate) fn partition_worker_token(
    manager_node_id: &crate::NodeId,
    partition_key: &crate::PartitionKey,
) -> String {
    use sha2::Digest as _;

    let mut digest = sha2::Sha256::new();
    digest.update(b"oxide-batch.local-partition-worker.v1\0");
    digest.update(manager_node_id.as_str().as_bytes());
    digest.update([0]);
    digest.update(partition_key.as_str().as_bytes());
    format!(
        "__ob_partition_worker_{}",
        oxide_batch_repository::hex_digest(&digest.finalize())
    )
}
