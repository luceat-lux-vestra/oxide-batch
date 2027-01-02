use std::collections::BTreeSet;
use std::error::Error;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use sqlx::migrate::Migrator;
use sqlx::pool::PoolConnection;
use sqlx::postgres::{PgArguments, PgConnectOptions, PgPoolOptions, PgRow, PgSslMode};
use sqlx::types::Json;
use sqlx::{AssertSqlSafe, Connection, PgConnection, PgPool, Postgres, Row};

use oxide_batch_repository::{
    PartitionMutationError, ScopeResolutionProvenance, aggregate_partition_parent,
    map_partition_aggregation, recovered_execution, recovered_step_execution,
};

use crate::{
    ActorRef, BatchStatus, BoxFuture, BusinessStatement, BusinessTransaction,
    BusinessTransactionError, BusinessTransactionErrorKind, BusinessValueKind, BusinessWriteResult,
    Checkpoint, ChunkCommitReceipt, ChunkCounts, ChunkFaultProgress, ChunkTransaction,
    ChunkTransactionContext, ChunkTransactionError, ChunkTransactionManager, ClassifierRevision,
    Clock, ComponentStateEnvelope, ComponentStatePayload, ComponentStreamIdentity, ContentIdentity,
    CursorError, CursorKey, DefinitionArtifactId, DefinitionDescriptor, DefinitionIdentity,
    DefinitionRegistration, DefinitionRevision, DefinitionRevisionProjection, DefinitionStateKind,
    DefinitionStateTransform, DefinitionStateTransformId, DefinitionUpgrade,
    DefinitionUpgradeExecution, DefinitionUpgradeKey, DefinitionUpgradeProjection,
    DefinitionUpgradeRevision, DurableStateKind, ExecutionContext, ExecutionCounts,
    ExecutionMetadata, ExecutionTimestamps, ExecutionVersion, ExitCode, ExitStatus, ExplorerError,
    ExplorerQuery, ExplorerRepository, ExternalStateReference, FailureCategory, FailureCode,
    FailureId, FailureProvenance, FailureSummary, FaultPhase, FaultPolicy, FaultProgress,
    FaultStateEntry, FaultStateEnvelope, FaultStateError, FaultStateFormatError, FaultStateStore,
    FlowDecision, FlowDecisionId, FlowDecisionRequest, FlowDecisionSequence, FlowStepState,
    FlowTarget, FlowTransitionKind, ForkContextTransform, ForkLineage, ForkLineageProjection,
    IdentifierKind, InheritedStepProgress, JobExecution, JobExecutionId, JobExecutionProjection,
    JobInstance, JobInstanceId, JobInstanceKey, JobInstanceProjection, JobInstanceSelection,
    JobName, JobParameter, JobParameters, JobRepository, LifecycleError, LifecycleTransition,
    MAX_PARTITION_CONTEXT_BYTES, MAX_PARTITIONS, NestedJobLink, NestedJobLinkProjection,
    NestedJobLinkRequest, NestedJobTerminalObservation, NodeId, OperationId, OperatorAction,
    OperatorOutcomeClass, OperatorRecord, OperatorRecordDraft, OperatorRejection,
    OperatorRequestId, ParameterDescriptor, ParameterName, ParameterRole, ParameterValue,
    ParameterValueKind, PartitionKey, PartitionPlanEntry, PartitionResult, PurgeBatchBound,
    PurgeCandidate, PurgeCounts, PurgePlan, PurgePlanRequest, PurgeSurvey, QueryWindow, ReasonCode,
    RecoveryDecision, RecoveryDecisionId, RecoveryRequest, RecoveryResult, RepeatCommitRequest,
    RepeatDecision, RepeatExecution, RepeatId, RepeatLineage, RepeatOrdinal, RepeatStateProjection,
    RepositoryCapability, RepositoryDescriptor, RepositoryError, RepositoryUnitOfWork,
    RequestDigest, RestartControlDescriptor, RestartPolicy, RetentionAction, RetentionActionId,
    RetentionHold, RetentionOutcome, RetentionRecord, RetentionRecordDraft, RetryCounts, RetryKey,
    RetryLimit, RetryOrdinal, RetryReservation, RetryStateLimit, ScopeKind,
    ScopeResolutionProjection, ScopedComponentId, SkipCounts, SqlStateCode, StartLimit,
    StateEnvelopeDescriptor, StateLimits, StateSchemaId, StateSchemaVersion, StepExecution,
    StepExecutionId, StepExecutionProjection, StepName, StepPartition, StepPartitionId,
    StepPartitionProjection, TerminalKind,
};

fn encode_fork_context_transform(value: &ForkContextTransform) -> Value {
    let descriptor = value.descriptor();
    json!({
        "source_step_execution_id": value.source_step_execution_id().get(),
        "source_step_version": value.source_step_version().get(),
        "source_node": descriptor.source_node().as_str(),
        "target_node": descriptor.target_node().as_str(),
        "kind": descriptor.kind().as_str(),
        "state_id": descriptor.state_id().as_str(),
        "source_schema": descriptor.source_schema().as_str(),
        "source_version": descriptor.source_version().get(),
        "target_schema": descriptor.target_schema().as_str(),
        "target_version": descriptor.target_version().get(),
        "revision": descriptor.revision().as_str(),
    })
}

fn decode_fork_context_transform(value: &Value) -> Result<ForkContextTransform, RepositoryError> {
    let get = |key: &str| -> Result<&str, RepositoryError> {
        value
            .get(key)
            .and_then(Value::as_str)
            .ok_or(RepositoryError::ForkStateCorrupt)
    };
    let integer = |key: &str| -> Result<u64, RepositoryError> {
        value
            .get(key)
            .and_then(Value::as_u64)
            .ok_or(RepositoryError::ForkStateCorrupt)
    };
    if value.as_object().is_none_or(|items| items.len() != 11)
        || get("kind")? != DefinitionStateKind::ExecutionContext.as_str()
    {
        return Err(RepositoryError::ForkStateCorrupt);
    }
    let source_step_execution_id = StepExecutionId::new(integer("source_step_execution_id")?)
        .map_err(|_| RepositoryError::ForkStateCorrupt)?;
    let source_version = ExecutionVersion::new(integer("source_step_version")?);
    let descriptor = DefinitionStateTransform::new(
        NodeId::new(get("source_node")?).map_err(|_| RepositoryError::ForkStateCorrupt)?,
        NodeId::new(get("target_node")?).map_err(|_| RepositoryError::ForkStateCorrupt)?,
        DefinitionStateKind::ExecutionContext,
        DefinitionStateTransformId::new(get("state_id")?)
            .map_err(|_| RepositoryError::ForkStateCorrupt)?,
        StateSchemaId::new(get("source_schema")?).map_err(|_| RepositoryError::ForkStateCorrupt)?,
        StateSchemaVersion::new(
            u32::try_from(integer("source_version")?)
                .map_err(|_| RepositoryError::ForkStateCorrupt)?,
        )
        .map_err(|_| RepositoryError::ForkStateCorrupt)?,
        StateSchemaId::new(get("target_schema")?).map_err(|_| RepositoryError::ForkStateCorrupt)?,
        StateSchemaVersion::new(
            u32::try_from(integer("target_version")?)
                .map_err(|_| RepositoryError::ForkStateCorrupt)?,
        )
        .map_err(|_| RepositoryError::ForkStateCorrupt)?,
        DefinitionUpgradeRevision::new(get("revision")?)
            .map_err(|_| RepositoryError::ForkStateCorrupt)?,
    );
    Ok(ForkContextTransform::new(
        source_step_execution_id,
        source_version,
        descriptor,
    ))
}

const SUPPORTED_SCHEMA_VERSION: u32 = 1;
const MAX_INSTANCE_KEY_INPUT: usize = 1024 * 1024;
const MAX_POOL_SIZE: u32 = 1024;
const MAX_SHORT_TIMEOUT: Duration = Duration::from_mins(5);
const MAX_STATEMENT_TIMEOUT: Duration = Duration::from_hours(24);
const MAX_CONNECTION_LIFETIME: Duration = Duration::from_hours(7 * 24);
const MAX_CA_CERTIFICATE_BYTES: usize = 1024 * 1024;
const DEFAULT_CONTEXT_SCHEMA: &str = "oxide_batch.empty.v1";

static MIGRATOR: Migrator = sqlx::migrate!("./migrations");

/// Transport security for a `PostgreSQL` repository connection.
#[derive(Clone, Eq, PartialEq)]
#[non_exhaustive]
pub enum TlsMode {
    /// Validate the server certificate and hostname.
    VerifyFull {
        /// An optional bounded PEM CA bundle. System roots are used when absent.
        ca_certificate: Option<CaCertificate>,
    },
    /// Use an unencrypted connection for an explicitly isolated environment.
    Plaintext,
}

/// A bounded, value-redacted PEM certificate-authority bundle.
#[derive(Clone, Eq, PartialEq)]
pub struct CaCertificate(Vec<u8>);

impl CaCertificate {
    /// Validates an in-memory PEM CA bundle.
    ///
    /// # Errors
    ///
    /// Rejects an empty bundle or one larger than 1 MiB. Certificate parsing
    /// and trust validation occur when the TLS connection is established.
    pub fn new(pem: impl Into<Vec<u8>>) -> Result<Self, PostgresConfigError> {
        let pem = pem.into();
        if pem.is_empty() {
            return Err(PostgresConfigError::EmptyCaCertificate);
        }
        if pem.len() > MAX_CA_CERTIFICATE_BYTES {
            return Err(PostgresConfigError::CaCertificateTooLarge {
                max_bytes: MAX_CA_CERTIFICATE_BYTES,
            });
        }
        Ok(Self(pem))
    }

    fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for CaCertificate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CaCertificate")
            .field("byte_length", &self.0.len())
            .field("contents", &"<redacted>")
            .finish()
    }
}

impl Default for TlsMode {
    fn default() -> Self {
        Self::VerifyFull {
            ca_certificate: None,
        }
    }
}

impl fmt::Debug for TlsMode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::VerifyFull { ca_certificate } => formatter
                .debug_struct("VerifyFull")
                .field(
                    "ca_certificate",
                    &ca_certificate.as_ref().map(|_| "<redacted>"),
                )
                .finish(),
            Self::Plaintext => formatter.write_str("Plaintext"),
        }
    }
}

/// Facade-owned `PostgreSQL` pool, TLS, and timeout configuration.
///
/// `Debug` deliberately omits the connection string and certificate path.
#[derive(Clone)]
pub struct PostgresConfig {
    connection_string: String,
    tls_mode: TlsMode,
    pool_size: u32,
    acquire_timeout: Duration,
    connect_timeout: Duration,
    statement_timeout: Duration,
    lock_timeout: Duration,
    idle_transaction_timeout: Duration,
    connection_idle_timeout: Duration,
    connection_max_lifetime: Duration,
    pool_close_timeout: Duration,
}

impl PostgresConfig {
    /// Builds production-default configuration for a `PostgreSQL` connection.
    ///
    /// The connection string is treated as a secret and is never included in
    /// facade diagnostics.
    ///
    /// # Errors
    ///
    /// Returns [`PostgresConfigError`] when the connection string is empty.
    pub fn new(connection_string: impl Into<String>) -> Result<Self, PostgresConfigError> {
        let config = Self {
            connection_string: connection_string.into(),
            tls_mode: TlsMode::default(),
            pool_size: 10,
            acquire_timeout: Duration::from_secs(30),
            connect_timeout: Duration::from_secs(10),
            statement_timeout: Duration::from_secs(30),
            lock_timeout: Duration::from_secs(5),
            idle_transaction_timeout: Duration::from_mins(1),
            connection_idle_timeout: Duration::from_mins(10),
            connection_max_lifetime: Duration::from_mins(30),
            pool_close_timeout: Duration::from_secs(30),
        };
        config.validate()?;
        Ok(config)
    }

    /// Selects certificate validation or explicit plaintext transport.
    #[must_use]
    pub fn with_tls_mode(mut self, tls_mode: TlsMode) -> Self {
        self.tls_mode = tls_mode;
        self
    }

    /// Sets the maximum number of connections.
    ///
    /// # Errors
    ///
    /// Rejects zero and values above 1024.
    pub fn with_pool_size(mut self, value: u32) -> Result<Self, PostgresConfigError> {
        self.pool_size = value;
        self.validate()?;
        Ok(self)
    }

    /// Sets connection acquisition timeout.
    ///
    /// # Errors
    ///
    /// Rejects values outside 1 ms through 5 minutes or above close timeout.
    pub fn with_acquire_timeout(mut self, value: Duration) -> Result<Self, PostgresConfigError> {
        self.acquire_timeout = value;
        self.validate()?;
        Ok(self)
    }

    /// Sets TCP, TLS, authentication establishment timeout.
    ///
    /// # Errors
    ///
    /// Rejects values outside 1 ms through 5 minutes.
    pub fn with_connect_timeout(mut self, value: Duration) -> Result<Self, PostgresConfigError> {
        self.connect_timeout = value;
        self.validate()?;
        Ok(self)
    }

    /// Sets the ordinary server-side statement timeout.
    ///
    /// # Errors
    ///
    /// Rejects values outside 1 ms through 24 hours or below lock timeout.
    pub fn with_statement_timeout(mut self, value: Duration) -> Result<Self, PostgresConfigError> {
        self.statement_timeout = value;
        self.validate()?;
        Ok(self)
    }

    /// Sets the server-side lock timeout.
    ///
    /// # Errors
    ///
    /// Rejects values outside 1 ms through 5 minutes or above statement
    /// timeout.
    pub fn with_lock_timeout(mut self, value: Duration) -> Result<Self, PostgresConfigError> {
        self.lock_timeout = value;
        self.validate()?;
        Ok(self)
    }

    /// Sets protection against idle open transactions.
    ///
    /// # Errors
    ///
    /// Rejects values outside 1 second through 24 hours.
    pub fn with_idle_transaction_timeout(
        mut self,
        value: Duration,
    ) -> Result<Self, PostgresConfigError> {
        self.idle_transaction_timeout = value;
        self.validate()?;
        Ok(self)
    }

    /// Sets idle pooled-connection retirement.
    ///
    /// # Errors
    ///
    /// Rejects values outside 1 second through 24 hours.
    pub fn with_connection_idle_timeout(
        mut self,
        value: Duration,
    ) -> Result<Self, PostgresConfigError> {
        self.connection_idle_timeout = value;
        self.validate()?;
        Ok(self)
    }

    /// Sets the maximum physical connection lifetime.
    ///
    /// # Errors
    ///
    /// Rejects values outside 1 minute through 7 days.
    pub fn with_connection_max_lifetime(
        mut self,
        value: Duration,
    ) -> Result<Self, PostgresConfigError> {
        self.connection_max_lifetime = value;
        self.validate()?;
        Ok(self)
    }

    /// Sets cooperative pool shutdown timeout.
    ///
    /// # Errors
    ///
    /// Rejects values outside 1 ms through 5 minutes or below acquire timeout.
    pub fn with_pool_close_timeout(mut self, value: Duration) -> Result<Self, PostgresConfigError> {
        self.pool_close_timeout = value;
        self.validate()?;
        Ok(self)
    }

    fn validate(&self) -> Result<(), PostgresConfigError> {
        if self.connection_string.is_empty() {
            return Err(PostgresConfigError::EmptyConnectionString);
        }
        validate_connection_query(&self.connection_string)?;
        if !(1..=MAX_POOL_SIZE).contains(&self.pool_size) {
            return Err(PostgresConfigError::PoolSize);
        }
        validate_duration(
            self.acquire_timeout,
            Duration::from_millis(1),
            MAX_SHORT_TIMEOUT,
            "acquire",
        )?;
        validate_duration(
            self.connect_timeout,
            Duration::from_millis(1),
            MAX_SHORT_TIMEOUT,
            "connect",
        )?;
        validate_duration(
            self.statement_timeout,
            Duration::from_millis(1),
            MAX_STATEMENT_TIMEOUT,
            "statement",
        )?;
        validate_duration(
            self.lock_timeout,
            Duration::from_millis(1),
            MAX_SHORT_TIMEOUT,
            "lock",
        )?;
        validate_duration(
            self.idle_transaction_timeout,
            Duration::from_secs(1),
            MAX_STATEMENT_TIMEOUT,
            "idle transaction",
        )?;
        validate_duration(
            self.connection_idle_timeout,
            Duration::from_secs(1),
            MAX_STATEMENT_TIMEOUT,
            "connection idle",
        )?;
        validate_duration(
            self.connection_max_lifetime,
            Duration::from_mins(1),
            MAX_CONNECTION_LIFETIME,
            "connection lifetime",
        )?;
        validate_duration(
            self.pool_close_timeout,
            Duration::from_millis(1),
            MAX_SHORT_TIMEOUT,
            "pool close",
        )?;
        if self.lock_timeout > self.statement_timeout {
            return Err(PostgresConfigError::LockExceedsStatement);
        }
        if self.acquire_timeout > self.pool_close_timeout {
            return Err(PostgresConfigError::AcquireExceedsClose);
        }
        Ok(())
    }

    fn connect_options(&self) -> Result<PgConnectOptions, PostgresConfigError> {
        let mut options = PgConnectOptions::from_str(&self.connection_string)
            .map_err(|_| PostgresConfigError::InvalidConnectionString)?;
        options = options.application_name("oxide-batch");
        options = match &self.tls_mode {
            TlsMode::VerifyFull { ca_certificate } => {
                let options = options.ssl_mode(PgSslMode::VerifyFull);
                if let Some(certificate) = ca_certificate {
                    options.ssl_root_cert_from_pem(certificate.as_bytes().to_vec())
                } else {
                    options
                }
            }
            TlsMode::Plaintext => options.ssl_mode(PgSslMode::Disable),
        };
        Ok(options)
    }

    /// Opens a bounded `PostgreSQL` pool from this configuration, without the
    /// `oxide_batch` metadata schema-version verification
    /// [`PostgresJobRepository::connect`] additionally performs -- for a
    /// business-data pool (e.g. an `item_components::postgres_cursor`/
    /// `postgres_paging` reader), not a metadata repository connection.
    ///
    /// Every physical connection this pool ever hands out has this
    /// configuration's `statement_timeout`, `lock_timeout`, and
    /// `idle_in_transaction_session_timeout` applied once, session-wide, via
    /// `PgPoolOptions::after_connect` -- the same three settings
    /// [`configure_transaction`] applies per-`BEGIN` for the metadata
    /// repository's own connections, just at session scope instead of
    /// transaction-local scope (`set_config(..., false)` instead of
    /// `set_config(..., true)`), since a business-data pool has no single
    /// `begin_connection` chokepoint to hook per-transaction and reconnects
    /// are rare relative to per-page/per-fetch statement volume. This is
    /// what bounds a cursor reader's held transaction and a paging reader's
    /// individual page statements alike, rather than leaving either as an
    /// unbounded resource hazard.
    ///
    /// `pub(crate)` only: never a public constructor, so `sqlx::PgPool`
    /// itself never crosses the public facade boundary (see
    /// `docs/api/design-guidelines.md`'s disclosure gate) -- every public
    /// entry point that needs a pool takes a [`PostgresConfig`] and calls
    /// this instead.
    pub(crate) async fn connect_pool(&self) -> Result<PgPool, PostgresPoolError> {
        self.validate().map_err(PostgresPoolError::Config)?;
        let options = self.connect_options().map_err(PostgresPoolError::Config)?;
        let statement_timeout_ms =
            duration_millis(self.statement_timeout).map_err(|_| PostgresPoolError::Connect)?;
        let lock_timeout_ms =
            duration_millis(self.lock_timeout).map_err(|_| PostgresPoolError::Connect)?;
        let idle_transaction_timeout_ms = duration_millis(self.idle_transaction_timeout)
            .map_err(|_| PostgresPoolError::Connect)?;
        tokio::time::timeout(
            self.connect_timeout,
            PgPoolOptions::new()
                .max_connections(self.pool_size)
                .acquire_timeout(self.acquire_timeout)
                .idle_timeout(Some(self.connection_idle_timeout))
                .max_lifetime(Some(self.connection_max_lifetime))
                // Session-level (not transaction-local): a business-data pool
                // has no equivalent of the metadata repository's per-`BEGIN`
                // `configure_transaction` call, so every physical connection
                // this pool ever hands out gets these three protections once,
                // for its whole pooled lifetime -- covering both a cursor
                // reader's single held transaction and a paging reader's many
                // independent statements over the same pool.
                .after_connect(move |connection, _meta| {
                    Box::pin(async move {
                        for (name, value) in [
                            ("statement_timeout", statement_timeout_ms),
                            ("lock_timeout", lock_timeout_ms),
                            (
                                "idle_in_transaction_session_timeout",
                                idle_transaction_timeout_ms,
                            ),
                        ] {
                            sqlx::query("SELECT set_config($1, $2, false)")
                                .bind(name)
                                .bind(value.to_string())
                                .execute(&mut *connection)
                                .await?;
                        }
                        Ok(())
                    })
                })
                .connect_with(options),
        )
        .await
        .map_err(|_| PostgresPoolError::Connect)?
        .map_err(|_| PostgresPoolError::Connect)
    }
}

/// A value-redacted failure opening a [`PostgresConfig::connect_pool`] pool.
///
/// `pub(crate)` only, deliberately distinct from the public
/// [`PostgresConfigError`]: that type is pure sync configuration validation
/// used by `PostgresConfig`'s own public builder methods, which never
/// connect, so it has no "connection failed" variant to reuse honestly.
pub(crate) enum PostgresPoolError {
    /// The configuration itself was rejected before any connection attempt.
    Config(PostgresConfigError),
    /// The connection attempt failed or timed out.
    Connect,
}

impl fmt::Display for PostgresPoolError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(error) => write!(formatter, "invalid PostgreSQL configuration: {error}"),
            Self::Connect => formatter.write_str("PostgreSQL connection attempt failed"),
        }
    }
}

impl fmt::Debug for PostgresConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PostgresConfig")
            .field("connection", &"<redacted>")
            .field(
                "tls_mode",
                &match self.tls_mode {
                    TlsMode::VerifyFull { .. } => "verify-full",
                    TlsMode::Plaintext => "plaintext",
                },
            )
            .field("pool_size", &self.pool_size)
            .field("acquire_timeout", &self.acquire_timeout)
            .field("connect_timeout", &self.connect_timeout)
            .field("statement_timeout", &self.statement_timeout)
            .field("lock_timeout", &self.lock_timeout)
            .field("idle_transaction_timeout", &self.idle_transaction_timeout)
            .field("connection_idle_timeout", &self.connection_idle_timeout)
            .field("connection_max_lifetime", &self.connection_max_lifetime)
            .field("pool_close_timeout", &self.pool_close_timeout)
            .finish_non_exhaustive()
    }
}

/// Invalid facade-owned `PostgreSQL` configuration.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum PostgresConfigError {
    /// The redacted connection string was empty.
    EmptyConnectionString,
    /// The redacted connection string was not a `PostgreSQL` connection string.
    InvalidConnectionString,
    /// Pool size was outside 1 through 1024.
    PoolSize,
    /// TLS material or mode was embedded in the connection string.
    TlsOptionInConnectionString,
    /// An explicitly supplied CA bundle was empty.
    EmptyCaCertificate,
    /// An explicitly supplied CA bundle exceeded its hard limit.
    CaCertificateTooLarge {
        /// Maximum accepted PEM bytes.
        max_bytes: usize,
    },
    /// A timeout was outside its documented finite bounds.
    Timeout {
        /// The safe timeout class.
        class: &'static str,
    },
    /// Lock timeout exceeded ordinary statement timeout.
    LockExceedsStatement,
    /// Acquire timeout exceeded cooperative pool-close timeout.
    AcquireExceedsClose,
}

impl fmt::Display for PostgresConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyConnectionString => {
                formatter.write_str("PostgreSQL connection string is empty")
            }
            Self::InvalidConnectionString => {
                formatter.write_str("PostgreSQL connection string is invalid")
            }
            Self::PoolSize => formatter.write_str("PostgreSQL pool size must be from 1 to 1024"),
            Self::TlsOptionInConnectionString => formatter
                .write_str("PostgreSQL TLS options must use facade-owned TLS configuration"),
            Self::EmptyCaCertificate => {
                formatter.write_str("PostgreSQL CA certificate bundle is empty")
            }
            Self::CaCertificateTooLarge { max_bytes } => write!(
                formatter,
                "PostgreSQL CA certificate bundle exceeds {max_bytes} bytes"
            ),
            Self::Timeout { class } => {
                write!(
                    formatter,
                    "PostgreSQL {class} timeout is outside its bounds"
                )
            }
            Self::LockExceedsStatement => {
                formatter.write_str("PostgreSQL lock timeout exceeds statement timeout")
            }
            Self::AcquireExceedsClose => {
                formatter.write_str("PostgreSQL acquire timeout exceeds pool close timeout")
            }
        }
    }
}

impl Error for PostgresConfigError {}

fn validate_duration(
    value: Duration,
    minimum: Duration,
    maximum: Duration,
    class: &'static str,
) -> Result<(), PostgresConfigError> {
    if value < minimum || value > maximum {
        return Err(PostgresConfigError::Timeout { class });
    }
    Ok(())
}

fn validate_connection_query(connection_string: &str) -> Result<(), PostgresConfigError> {
    let Some((_, query)) = connection_string.split_once('?') else {
        return Ok(());
    };
    for pair in query.split('&') {
        let key = pair
            .split_once('=')
            .map_or(pair, |(key, _)| key)
            .to_ascii_lowercase();
        if matches!(
            key.as_str(),
            "sslmode"
                | "ssl-mode"
                | "sslrootcert"
                | "ssl-root-cert"
                | "ssl-ca"
                | "sslcert"
                | "ssl-cert"
                | "sslkey"
                | "ssl-key"
        ) {
            return Err(PostgresConfigError::TlsOptionInConnectionString);
        }
        let recognized = matches!(
            key.as_str(),
            "statement-cache-capacity"
                | "host"
                | "hostaddr"
                | "port"
                | "dbname"
                | "user"
                | "password"
                | "application_name"
                | "options"
        ) || (key.starts_with("options[") && key.ends_with(']'));
        if !recognized {
            return Err(PostgresConfigError::InvalidConnectionString);
        }
    }
    Ok(())
}

/// Applies the immutable `OxideBatch` `PostgreSQL` migration set.
#[derive(Clone, Copy, Debug, Default)]
pub struct PostgresMigrator;

impl PostgresMigrator {
    /// Returns the schema version installed by this crate.
    #[must_use]
    pub const fn supported_schema_version() -> u32 {
        SUPPORTED_SCHEMA_VERSION
    }

    /// Reads the installed schema version without changing it.
    ///
    /// This is the read-only counterpart of [`PostgresMigrator::migrate`]. It
    /// takes no advisory lock, applies no migration, and creates no schema, so
    /// an unprivileged operator identity can report migration state. An
    /// uninitialized schema is reported as `None` rather than as a failure,
    /// because "not yet migrated" is an answer rather than an outage.
    ///
    /// # Errors
    ///
    /// Returns a redacted configuration or repository failure. The connection
    /// string, driver message, and SQL text are never included.
    pub async fn installed_schema_version(
        config: &PostgresConfig,
    ) -> Result<Option<u32>, RepositoryError> {
        config
            .validate()
            .map_err(|_| RepositoryError::Unavailable)?;
        let options = config
            .connect_options()
            .map_err(|_| RepositoryError::Unavailable)?;
        let mut connection =
            tokio::time::timeout(config.connect_timeout, PgConnection::connect_with(&options))
                .await
                .map_err(|_| RepositoryError::Unavailable)?
                .map_err(|_| RepositoryError::Unavailable)?;
        match read_schema_version(&mut connection).await {
            Ok(version) => Ok(Some(version)),
            Err(RepositoryError::SchemaUninitialized) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Applies pending migrations under a database-scoped advisory lock.
    ///
    /// This operation is intended for a dedicated migrator identity. Runtime
    /// repository startup only verifies the schema and never migrates it.
    ///
    /// # Errors
    ///
    /// Returns a redacted configuration or repository failure. A newer schema
    /// is never changed.
    pub async fn migrate(config: &PostgresConfig) -> Result<(), RepositoryError> {
        config
            .validate()
            .map_err(|_| RepositoryError::Unavailable)?;
        let options = config
            .connect_options()
            .map_err(|_| RepositoryError::Unavailable)?;
        let mut connection =
            tokio::time::timeout(config.connect_timeout, PgConnection::connect_with(&options))
                .await
                .map_err(|_| RepositoryError::Unavailable)?
                .map_err(|_| RepositoryError::Unavailable)?;
        let lock_timeout = duration_millis(config.lock_timeout)?;
        sqlx::query("SELECT set_config('lock_timeout', $1, false)")
            .bind(lock_timeout.to_string())
            .execute(&mut connection)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
        tokio::time::timeout(
            config.lock_timeout,
            sqlx::query(
                "SELECT pg_advisory_lock(hashtextextended('oxide_batch.schema.migrations', 0))",
            )
            .execute(&mut connection),
        )
        .await
        .map_err(|_| RepositoryError::Unavailable)?
        .map_err(|_| RepositoryError::Unavailable)?;

        let result = async {
            match read_schema_version(&mut connection).await {
                Ok(current) if current > SUPPORTED_SCHEMA_VERSION => {
                    return Err(RepositoryError::NewerSchema {
                        current,
                        supported: SUPPORTED_SCHEMA_VERSION,
                    });
                }
                Ok(_) => {}
                Err(RepositoryError::SchemaUninitialized) => {
                    let schema_exists: bool = sqlx::query_scalar(
                        "SELECT EXISTS(\
                         SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = 'oxide_batch')",
                    )
                    .fetch_one(&mut connection)
                    .await
                    .map_err(|_| RepositoryError::Unavailable)?;
                    if !schema_exists {
                        sqlx::query("CREATE SCHEMA oxide_batch")
                            .execute(&mut connection)
                            .await
                            .map_err(|_| RepositoryError::Unavailable)?;
                    }
                }
                Err(error) => return Err(error),
            }
            sqlx::query("SET search_path TO oxide_batch, pg_catalog")
                .execute(&mut connection)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
            MIGRATOR
                .run(&mut connection)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
            let installed = read_schema_version(&mut connection).await?;
            verify_schema_version(installed)
        }
        .await;

        let _unlock = sqlx::query(
            "SELECT pg_advisory_unlock(hashtextextended('oxide_batch.schema.migrations', 0))",
        )
        .execute(&mut connection)
        .await;
        result
    }
}

/// Durable `PostgreSQL` implementation of [`JobRepository`].
///
/// `PostgreSQL` identity columns issue instance and execution identifiers, so
/// allocations remain collision-free across process restarts.
#[derive(Clone)]
pub struct PostgresJobRepository {
    pool: PgPool,
    clock: Arc<dyn Clock>,
    config: PostgresConfig,
}

impl PostgresJobRepository {
    /// Opens and verifies a repository-owned `PostgreSQL` pool.
    ///
    /// # Errors
    ///
    /// Returns a redacted unavailable or schema-version failure. Call
    /// [`PostgresMigrator::migrate`] separately with a migrator identity.
    pub async fn connect(
        config: PostgresConfig,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, RepositoryError> {
        config
            .validate()
            .map_err(|_| RepositoryError::Unavailable)?;
        let options = config
            .connect_options()
            .map_err(|_| RepositoryError::Unavailable)?;
        let pool = tokio::time::timeout(
            config.connect_timeout,
            PgPoolOptions::new()
                .max_connections(config.pool_size)
                .acquire_timeout(config.acquire_timeout)
                .idle_timeout(Some(config.connection_idle_timeout))
                .max_lifetime(Some(config.connection_max_lifetime))
                .connect_with(options),
        )
        .await
        .map_err(|_| RepositoryError::Unavailable)?
        .map_err(|_| RepositoryError::Unavailable)?;
        let current = read_schema_version(&pool).await?;
        verify_schema_version(current)?;
        Ok(Self {
            pool,
            clock,
            config,
        })
    }

    /// Closes the repository pool within the configured deadline.
    ///
    /// # Errors
    ///
    /// Returns unavailable when active borrowers do not release the pool
    /// before the deadline.
    pub async fn close(&self) -> Result<(), RepositoryError> {
        tokio::time::timeout(self.config.pool_close_timeout, self.pool.close())
            .await
            .map_err(|_| RepositoryError::Unavailable)
    }

    async fn begin_connection(&self) -> Result<PoolConnection<Postgres>, RepositoryError> {
        let mut connection = self
            .pool
            .acquire()
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
        if sqlx::query("BEGIN")
            .execute(&mut *connection)
            .await
            .is_err()
        {
            connection.close_on_drop();
            return Err(RepositoryError::Unavailable);
        }
        if let Err(error) = configure_transaction(&mut connection, &self.config).await {
            connection.close_on_drop();
            return Err(error);
        }
        Ok(connection)
    }
}

impl fmt::Debug for PostgresJobRepository {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PostgresJobRepository")
            .field("pool_size", &self.pool.size())
            .field("pool_idle", &self.pool.num_idle())
            .finish_non_exhaustive()
    }
}

impl JobRepository for PostgresJobRepository {
    fn connection_capacity(&self) -> u32 {
        self.config.pool_size
    }

    /// The current schema provides every capability declared below. The pool
    /// size above is a throughput setting and is deliberately absent here:
    /// capabilities describe what the deployment can do, not how fast.
    fn descriptor(&self) -> RepositoryDescriptor {
        RepositoryDescriptor::new(
            SUPPORTED_SCHEMA_VERSION,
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
            let connection = self.begin_connection().await?;
            Ok(Box::new(PostgresUnitOfWork {
                repository: self,
                connection: Some(connection),
                definition_override: None,
                upgrade_override: None,
                created_partition_plans: BTreeSet::new(),
            }) as Box<dyn RepositoryUnitOfWork + 'a>)
        })
    }
}

/// Durable progress loaded for one PostgreSQL-backed step execution.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PostgresDurableStepState {
    step_execution: StepExecution,
    checkpoint: Checkpoint,
    execution_context: ExecutionContext,
    fault_progress: FaultProgress,
    fault_state: FaultStateEnvelope,
}

impl PostgresDurableStepState {
    /// Borrows the step snapshot, including committed counters and version.
    #[must_use]
    pub const fn step_execution(&self) -> &StepExecution {
        &self.step_execution
    }

    /// Borrows the last committed checkpoint.
    #[must_use]
    pub const fn checkpoint(&self) -> &Checkpoint {
        &self.checkpoint
    }

    /// Borrows the last committed execution context.
    #[must_use]
    pub const fn execution_context(&self) -> &ExecutionContext {
        &self.execution_context
    }

    /// Returns the committed fault-tolerance totals of this attempt.
    #[must_use]
    pub const fn fault_progress(&self) -> FaultProgress {
        self.fault_progress
    }

    /// Borrows the validated unresolved retry state of this attempt.
    #[must_use]
    pub const fn fault_state(&self) -> &FaultStateEnvelope {
        &self.fault_state
    }
}

/// Durable `PostgreSQL` retry-reservation state for one step execution.
///
/// A reservation is one short metadata-only transaction that runs after a known
/// rollback and before backoff. It reads the retained state under a row lock,
/// requires the supplied ordinal to follow the persisted one, and advances the
/// phase retry count, the acknowledged rollback count, and the retained
/// envelope with an optimistic version check. A stale or concurrent writer
/// loses instead of spending the same ordinal twice.
///
/// The retained state is cleared by the enlisted chunk commit, because the
/// commit that advances the checkpoint supersedes the whole generation.
pub struct PostgresFaultState {
    repository: PostgresJobRepository,
    revision: ClassifierRevision,
    retry_limit: RetryLimit,
    state_limit: RetryStateLimit,
    bound: Mutex<Option<ChunkTransactionContext>>,
}

impl PostgresFaultState {
    /// Constructs durable state for the step that installs `policy`.
    ///
    /// The runtime binds the step execution before the first chunk attempt.
    #[must_use]
    pub fn new(repository: PostgresJobRepository, policy: &FaultPolicy) -> Self {
        Self {
            repository,
            revision: policy.classifier().revision().clone(),
            retry_limit: policy.retry_limit(),
            state_limit: policy.retry_state_limit(),
            bound: Mutex::new(None),
        }
    }

    fn context(&self) -> Result<ChunkTransactionContext, FaultStateError> {
        (*self
            .bound
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner))
        .ok_or(FaultStateError::Unbound)
    }

    async fn load<'executor, E>(
        &self,
        executor: E,
        lock: bool,
    ) -> Result<PostgresFaultRow, FaultStateError>
    where
        E: sqlx::Executor<'executor, Database = Postgres>,
    {
        let context = self.context()?;
        let row = query_fault_state_row(executor, context, lock)
            .await
            .map_err(FaultRowQueryError::into_fault_state_error)?;
        row.envelope
            .validate_for(self.retry_limit, self.state_limit, &row.checkpoint_digest)?;
        Ok(row)
    }
}

enum FaultRowQueryError {
    Sql(sqlx::Error),
    State(FaultStateError),
}

impl FaultRowQueryError {
    fn is_in_failed_sql_transaction(&self) -> bool {
        matches!(
            self,
            Self::Sql(error)
                if error
                    .as_database_error()
                    .and_then(sqlx::error::DatabaseError::code)
                    .is_some_and(|code| code.as_ref() == "25P02")
        )
    }

    fn into_fault_state_error(self) -> FaultStateError {
        match self {
            Self::Sql(_) => FaultStateError::Unavailable,
            Self::State(error) => error,
        }
    }
}

async fn query_fault_state_row<'executor, E>(
    executor: E,
    context: ChunkTransactionContext,
    lock: bool,
) -> Result<PostgresFaultRow, FaultRowQueryError>
where
    E: sqlx::Executor<'executor, Database = Postgres>,
{
    let query = format!(
        "SELECT execution.version, execution.status, \
         execution.checkpoint_format, execution.checkpoint_schema, \
         execution.checkpoint_schema_version, execution.checkpoint_payload, \
         execution.fault_state_format, execution.fault_state_schema, \
         execution.fault_state_schema_version, execution.fault_state_payload, \
         execution.fault_state_checksum \
         FROM oxide_batch.ob_step_execution execution \
         WHERE execution.id = $1 AND execution.job_execution_id = $2{}",
        if lock { " FOR UPDATE" } else { "" }
    );
    let row = sqlx::query(AssertSqlSafe(query))
        .bind(
            database_id(
                context.step_execution_id().get(),
                IdentifierKind::StepExecution,
            )
            .map_err(|_| FaultRowQueryError::State(FaultStateError::Unavailable))?,
        )
        .bind(
            database_id(
                context.job_execution_id().get(),
                IdentifierKind::JobExecution,
            )
            .map_err(|_| FaultRowQueryError::State(FaultStateError::Unavailable))?,
        )
        .fetch_optional(executor)
        .await
        .map_err(FaultRowQueryError::Sql)?
        .ok_or(FaultRowQueryError::State(FaultStateError::Unavailable))?;
    let checkpoint: Checkpoint = decode_durable_state(
        &row,
        "checkpoint_format",
        "checkpoint_schema",
        "checkpoint_schema_version",
        "checkpoint_payload",
        "oxide-batch.checkpoint",
        Checkpoint::from_json,
    )
    .map_err(|_| FaultRowQueryError::State(FaultStateError::Unavailable))?;
    let checkpoint_digest = checkpoint.generation_digest();
    let envelope = decode_fault_state(&row)
        .map_err(|error| FaultRowQueryError::State(FaultStateError::Corrupt(error)))?;
    Ok(PostgresFaultRow {
        version: ExecutionVersion::new(
            read_u64(&row, "version")
                .map_err(|_| FaultRowQueryError::State(FaultStateError::Unavailable))?,
        ),
        started: row
            .try_get::<String, _>("status")
            .map_err(|_| FaultRowQueryError::State(FaultStateError::Unavailable))?
            == BatchStatus::Started.to_string(),
        checkpoint_digest,
        envelope,
    })
}

struct PostgresFaultRow {
    version: ExecutionVersion,
    started: bool,
    checkpoint_digest: [u8; 32],
    envelope: FaultStateEnvelope,
}

impl fmt::Debug for PostgresFaultState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PostgresFaultState")
            .field("retry_limit", &self.retry_limit)
            .field("retry_state_limit", &self.state_limit)
            .finish_non_exhaustive()
    }
}

impl FaultStateStore for PostgresFaultState {
    fn bind(&self, context: ChunkTransactionContext) -> BoxFuture<'_, Result<(), FaultStateError>> {
        Box::pin(async move {
            *self
                .bound
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(context);
            self.load(&self.repository.pool, false).await.map(|_| ())
        })
    }

    fn reserved_ordinal(
        &self,
        key: RetryKey,
    ) -> BoxFuture<'_, Result<Option<RetryOrdinal>, FaultStateError>> {
        Box::pin(async move {
            let row = self.load(&self.repository.pool, false).await?;
            Ok(row.envelope.reserved_ordinal(key))
        })
    }

    fn reserved_ordinal_in_transaction<'a>(
        &'a self,
        key: RetryKey,
        transaction: &'a mut dyn ChunkTransaction,
    ) -> BoxFuture<'a, Result<Option<RetryOrdinal>, FaultStateError>> {
        Box::pin(async move {
            let context = self.context()?;
            if let Some(envelope) = transaction
                .load_fault_state(context, self.retry_limit, self.state_limit)
                .await?
            {
                return Ok(envelope.reserved_ordinal(key));
            }
            let row = self.load(&self.repository.pool, false).await?;
            Ok(row.envelope.reserved_ordinal(key))
        })
    }

    fn reserve(&self, reservation: RetryReservation) -> BoxFuture<'_, Result<(), FaultStateError>> {
        Box::pin(async move {
            let context = self.context()?;
            let mut connection = self
                .repository
                .begin_connection()
                .await
                .map_err(|_| FaultStateError::Unavailable)?;
            let result = self
                .reserve_locked(&mut connection, context, reservation)
                .await;
            match result {
                Ok(()) => commit_postgres_connection(connection)
                    .await
                    .map_err(|()| FaultStateError::ReservationCommitUnknown),
                Err(error) => {
                    rollback_chunk_connection(&mut connection).await;
                    Err(error)
                }
            }
        })
    }

    fn reserve_with_rollback_accounting(
        &self,
        reservation: RetryReservation,
    ) -> BoxFuture<'_, Result<bool, FaultStateError>> {
        // reserve_locked increments the bound step's rollback counter in the
        // same transaction as the retry ordinal. Only a confirmed commit
        // establishes that this rollback was already accounted for.
        Box::pin(async move { self.reserve(reservation).await.map(|()| true) })
    }

    fn resolve(&self, _key: RetryKey) -> BoxFuture<'_, Result<(), FaultStateError>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn clear_resolved(&self) -> BoxFuture<'_, Result<(), FaultStateError>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn unresolved(&self) -> BoxFuture<'_, Result<u32, FaultStateError>> {
        Box::pin(async move {
            let row = self.load(&self.repository.pool, false).await?;
            u32::try_from(row.envelope.len()).map_err(|_| FaultStateError::Unavailable)
        })
    }
}

impl PostgresFaultState {
    async fn reserve_locked(
        &self,
        connection: &mut PoolConnection<Postgres>,
        context: ChunkTransactionContext,
        reservation: RetryReservation,
    ) -> Result<(), FaultStateError> {
        let row = self.load(&mut **connection, true).await?;
        if !row.started {
            return Err(FaultStateError::StaleReservation);
        }
        let entry = FaultStateEntry::new(
            reservation.key(),
            reservation.phase(),
            reservation.category(),
            reservation.ordinal(),
            self.revision.clone(),
        );
        let next = row
            .envelope
            .reserved(entry, row.checkpoint_digest, self.state_limit)?;
        let payload: Value = serde_json::from_slice(&next.to_canonical_json()?)
            .map_err(|_| FaultStateError::Unavailable)?;
        let checksum = next.checksum()?;
        let retry_column = match reservation.phase() {
            FaultPhase::Read => "read_retry_count",
            FaultPhase::Process => "process_retry_count",
            FaultPhase::Write => "write_retry_count",
            _ => return Err(FaultStateError::StaleReservation),
        };
        let next_version = row
            .version
            .next()
            .map_err(|_| FaultStateError::Unavailable)?;
        let updated = sqlx::query(AssertSqlSafe(format!(
            "UPDATE oxide_batch.ob_step_execution SET \
             {retry_column} = {retry_column} + 1, rollback_count = rollback_count + 1, \
             fault_state_format = $1, fault_state_schema = $2, \
             fault_state_schema_version = $3, fault_state_payload = $4, \
             fault_state_checksum = $5, \
             updated_at = to_timestamp($6::double precision / 1000.0), version = $7 \
             WHERE id = $8 AND job_execution_id = $9 AND version = $10 AND status = 'STARTED'"
        )))
        .bind(
            i16::try_from(FaultStateEnvelope::FORMAT_VERSION)
                .map_err(|_| FaultStateError::Unavailable)?,
        )
        .bind(FaultStateEnvelope::FORMAT)
        .bind(
            i32::try_from(FaultStateEnvelope::SCHEMA_VERSION)
                .map_err(|_| FaultStateError::Unavailable)?,
        )
        .bind(Json(payload))
        .bind(checksum.as_slice())
        .bind(
            system_time_millis(self.repository.clock.now())
                .map_err(|_| FaultStateError::Unavailable)?,
        )
        .bind(database_version(next_version).map_err(|_| FaultStateError::Unavailable)?)
        .bind(
            database_id(
                context.step_execution_id().get(),
                IdentifierKind::StepExecution,
            )
            .map_err(|_| FaultStateError::Unavailable)?,
        )
        .bind(
            database_id(
                context.job_execution_id().get(),
                IdentifierKind::JobExecution,
            )
            .map_err(|_| FaultStateError::Unavailable)?,
        )
        .bind(database_version(row.version).map_err(|_| FaultStateError::Unavailable)?)
        .execute(&mut **connection)
        .await
        .map_err(|_| FaultStateError::Unavailable)?;
        if updated.rows_affected() == 1 {
            Ok(())
        } else {
            Err(FaultStateError::StaleReservation)
        }
    }
}

/// `PostgreSQL` same-resource chunk transaction manager.
///
/// Each launched chunk receives a single adapter-owned connection. Enlisted
/// business statements and provider-produced checkpoint/context are committed
/// with step counters and the optimistic version.
#[derive(Clone)]
pub struct PostgresChunkTransactionManager {
    repository: PostgresJobRepository,
    state_provider: Arc<dyn PostgresChunkStateProvider>,
}

impl PostgresChunkTransactionManager {
    /// Constructs a same-resource transaction manager.
    #[must_use]
    pub const fn new(
        repository: PostgresJobRepository,
        state_provider: Arc<dyn PostgresChunkStateProvider>,
    ) -> Self {
        Self {
            repository,
            state_provider,
        }
    }

    /// Reads the authoritative committed state through a healthy connection.
    ///
    /// # Errors
    ///
    /// Returns a redacted repository failure when the execution is missing or
    /// its durable state cannot be validated.
    pub async fn load_committed_state(
        &self,
        context: ChunkTransactionContext,
    ) -> Result<PostgresDurableStepState, RepositoryError> {
        let row = sqlx::query(AssertSqlSafe(durable_step_select(
            "WHERE execution.id = $1 AND execution.job_execution_id = $2",
        )))
        .bind(database_id(
            context.step_execution_id().get(),
            IdentifierKind::StepExecution,
        )?)
        .bind(database_id(
            context.job_execution_id().get(),
            IdentifierKind::JobExecution,
        )?)
        .fetch_optional(&self.repository.pool)
        .await
        .map_err(|_| RepositoryError::Unavailable)?
        .ok_or(RepositoryError::StepExecutionNotFound {
            id: context.step_execution_id(),
        })?;
        decode_durable_step_state(&row)
    }
}

/// Produces checkpoint and context state at a `PostgreSQL` chunk commit boundary.
///
/// The provider receives the last committed durable counters and the checked
/// counts for the open chunk. It may also observe application-owned reader
/// state through synchronized values captured by the implementation.
pub trait PostgresChunkStateProvider: Send + Sync {
    /// Produces the durable state to commit with `chunk_counts`.
    ///
    /// # Errors
    ///
    /// Returns a value-redacted preparation failure. Panics are caught by the
    /// adapter and the open transaction is left eligible only for rollback.
    fn state_for_commit(
        &self,
        committed_counts: ExecutionCounts,
        chunk_counts: ChunkCounts,
    ) -> Result<ChunkCommitReceipt, PostgresChunkStateError>;
}

impl<F> PostgresChunkStateProvider for F
where
    F: Fn(ExecutionCounts, ChunkCounts) -> Result<ChunkCommitReceipt, PostgresChunkStateError>
        + Send
        + Sync,
{
    fn state_for_commit(
        &self,
        committed_counts: ExecutionCounts,
        chunk_counts: ChunkCounts,
    ) -> Result<ChunkCommitReceipt, PostgresChunkStateError> {
        self(committed_counts, chunk_counts)
    }
}

/// Value-redacted failure while preparing `PostgreSQL` chunk state.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PostgresChunkStateError;

impl PostgresChunkStateError {
    /// Constructs a redacted state-preparation failure.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl fmt::Display for PostgresChunkStateError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("PostgreSQL chunk state preparation failed")
    }
}

impl Error for PostgresChunkStateError {}

impl fmt::Debug for PostgresChunkTransactionManager {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PostgresChunkTransactionManager")
            .field("repository", &self.repository)
            .field("durable_state", &"<redacted>")
            .finish_non_exhaustive()
    }
}

impl ChunkTransactionManager for PostgresChunkTransactionManager {
    fn begin(
        &self,
    ) -> BoxFuture<'_, Result<Box<dyn ChunkTransaction + '_>, ChunkTransactionError>> {
        Box::pin(async { Err(ChunkTransactionError::NotCommitted) })
    }

    fn begin_for(
        &self,
        context: ChunkTransactionContext,
    ) -> BoxFuture<'_, Result<Box<dyn ChunkTransaction + '_>, ChunkTransactionError>> {
        Box::pin(async move {
            let step_id = database_id(
                context.step_execution_id().get(),
                IdentifierKind::StepExecution,
            )
            .map_err(|_| ChunkTransactionError::NotCommitted)?;
            let job_id = database_id(
                context.job_execution_id().get(),
                IdentifierKind::JobExecution,
            )
            .map_err(|_| ChunkTransactionError::NotCommitted)?;
            let mut connection = self
                .repository
                .begin_connection()
                .await
                .map_err(|_| ChunkTransactionError::NotCommitted)?;
            let row = sqlx::query(AssertSqlSafe(durable_step_select(
                "WHERE execution.id = $1 AND execution.job_execution_id = $2",
            )))
            .bind(step_id)
            .bind(job_id)
            .fetch_optional(&mut *connection)
            .await;
            let Ok(row) = row else {
                rollback_chunk_connection(&mut connection).await;
                return Err(ChunkTransactionError::NotCommitted);
            };
            let Some(row) = row else {
                rollback_chunk_connection(&mut connection).await;
                return Err(ChunkTransactionError::NotCommitted);
            };
            let Ok(durable) = decode_durable_step_state(&row) else {
                rollback_chunk_connection(&mut connection).await;
                return Err(ChunkTransactionError::NotCommitted);
            };
            if durable.step_execution.metadata().status() != BatchStatus::Started {
                rollback_chunk_connection(&mut connection).await;
                return Err(ChunkTransactionError::NotCommitted);
            }
            Ok(Box::new(PostgresChunkTransaction {
                connection: Some(connection),
                context,
                expected_version: durable.step_execution.version(),
                committed_counts: durable.step_execution.metadata().counts(),
                clock: Arc::clone(&self.repository.clock),
                state_provider: Arc::clone(&self.state_provider),
                timeouts: self.repository.config.transaction_timeouts(),
                aborted: false,
            }) as Box<dyn ChunkTransaction>)
        })
    }

    fn inherited_progress(
        &self,
        context: ChunkTransactionContext,
    ) -> BoxFuture<'_, Result<InheritedStepProgress, ChunkTransactionError>> {
        Box::pin(async move {
            let durable = self
                .load_committed_state(context)
                .await
                .map_err(|_| ChunkTransactionError::NotCommitted)?;
            let digest = durable.checkpoint.generation_digest();
            if !durable.fault_state.is_empty() && durable.fault_state.checkpoint_digest() != &digest
            {
                return Err(ChunkTransactionError::NotCommitted);
            }
            Ok(InheritedStepProgress::new(
                durable.step_execution.metadata().counts().read(),
                digest,
                durable.fault_progress,
            ))
        })
    }

    fn inherited_component_state(
        &self,
        context: ChunkTransactionContext,
    ) -> BoxFuture<'_, Result<Vec<ComponentStateEnvelope>, ChunkTransactionError>> {
        Box::pin(async move {
            let step_id = database_id(
                context.step_execution_id().get(),
                IdentifierKind::StepExecution,
            )
            .map_err(|_| ChunkTransactionError::NotCommitted)?;
            let rows = sqlx::query(
                "SELECT namespace, schema_id, schema_version, codec_id, codec_version, \
                 checksum_algorithm, checksum_algorithm_version, checksum, payload_kind, \
                 payload, external_content_id, external_encoded_len \
                 FROM oxide_batch.ob_component_state WHERE step_execution_id = $1",
            )
            .bind(step_id)
            .fetch_all(&self.repository.pool)
            .await
            .map_err(|_| ChunkTransactionError::NotCommitted)?;
            rows.iter()
                .map(decode_component_state_row)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|()| ChunkTransactionError::NotCommitted)
        })
    }
}

fn decode_component_state_row(row: &PgRow) -> Result<ComponentStateEnvelope, ()> {
    let namespace = read_text(row, "namespace").map_err(|_| ())?;
    let namespace = ComponentStreamIdentity::new(namespace).map_err(|_| ())?;
    let schema_id = read_text(row, "schema_id").map_err(|_| ())?;
    let schema_version =
        u32::try_from(row.try_get::<i32, _>("schema_version").map_err(|_| ())?).map_err(|_| ())?;
    let codec_id = read_text(row, "codec_id").map_err(|_| ())?;
    let codec_version =
        u32::try_from(row.try_get::<i32, _>("codec_version").map_err(|_| ())?).map_err(|_| ())?;
    let checksum_algorithm = u16::try_from(
        row.try_get::<i16, _>("checksum_algorithm")
            .map_err(|_| ())?,
    )
    .map_err(|_| ())?;
    let checksum_algorithm_version = u16::try_from(
        row.try_get::<i16, _>("checksum_algorithm_version")
            .map_err(|_| ())?,
    )
    .map_err(|_| ())?;
    let checksum = read_digest(row, "checksum").map_err(|_| ())?;
    let payload_kind: String = row.try_get("payload_kind").map_err(|_| ())?;
    let payload = match payload_kind.as_str() {
        "INLINE" => {
            // `payload` is `bytea`: read the exact codec-produced bytes the
            // checksum was computed over, never a `jsonb` round-trip that
            // could reserialize with different whitespace/key order.
            let bytes: Vec<u8> = row.try_get("payload").map_err(|_| ())?;
            ComponentStatePayload::Inline(bytes)
        }
        "EXTERNAL" => {
            let content_id = read_digest(row, "external_content_id").map_err(|_| ())?;
            let encoded_len: i64 = row.try_get("external_encoded_len").map_err(|_| ())?;
            let encoded_len = u64::try_from(encoded_len).map_err(|_| ())?;
            ComponentStatePayload::External(ExternalStateReference::new(
                ContentIdentity::from_bytes(content_id),
                encoded_len,
            ))
        }
        _ => return Err(()),
    };
    ComponentStateEnvelope::from_durable(
        namespace,
        schema_id.as_str(),
        schema_version,
        codec_id.as_str(),
        codec_version,
        checksum_algorithm,
        checksum_algorithm_version,
        checksum,
        payload,
        component_state_hard_limits(),
    )
    .map_err(|_| ())
}

fn selected_upgrade_transform<'a>(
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

fn transform_checkpoint_for_upgrade(
    upgrade: &DefinitionUpgradeExecution,
    source_node: &NodeId,
    source: &Checkpoint,
) -> Result<Checkpoint, RepositoryError> {
    let Some(transform) =
        selected_upgrade_transform(upgrade, source_node, DefinitionStateKind::Checkpoint, None)?
    else {
        return Ok(source.clone());
    };
    if source.schema_id() != transform.source_schema()
        || source.schema_version() != transform.source_version()
    {
        return Err(RepositoryError::DefinitionUpgradeFailed);
    }
    let implementation = upgrade
        .transformer(transform)
        .ok_or(RepositoryError::DefinitionUpgradeFailed)?;
    let payload = source
        .payload_json()
        .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
    let target_payload = implementation
        .apply(&payload)
        .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
    Checkpoint::from_transformed_payload(
        transform.target_schema().clone(),
        transform.target_version(),
        &target_payload,
        component_state_hard_limits(),
    )
    .map_err(|_| RepositoryError::DefinitionUpgradeFailed)
}

fn transform_context_for_upgrade(
    upgrade: &DefinitionUpgradeExecution,
    source_node: &NodeId,
    state_id: Option<&str>,
    source: &ExecutionContext,
) -> Result<ExecutionContext, RepositoryError> {
    let Some(transform) = selected_upgrade_transform(
        upgrade,
        source_node,
        if state_id.is_some() {
            DefinitionStateKind::Repeat
        } else {
            DefinitionStateKind::ExecutionContext
        },
        state_id,
    )?
    else {
        return Ok(source.clone());
    };
    if source.schema_id() != transform.source_schema()
        || source.schema_version() != transform.source_version()
    {
        return Err(RepositoryError::DefinitionUpgradeFailed);
    }
    let implementation = upgrade
        .transformer(transform)
        .ok_or(RepositoryError::DefinitionUpgradeFailed)?;
    let payload = source
        .payload_json()
        .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
    let target_payload = implementation
        .apply(&payload)
        .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
    ExecutionContext::from_transformed_payload(
        transform.target_schema().clone(),
        transform.target_version(),
        &target_payload,
        component_state_hard_limits(),
    )
    .map_err(|_| RepositoryError::DefinitionUpgradeFailed)
}

fn transform_fault_state_for_upgrade(
    upgrade: &DefinitionUpgradeExecution,
    source_node: &NodeId,
    source: &FaultStateEnvelope,
) -> Result<FaultStateEnvelope, RepositoryError> {
    let Some(transform) =
        selected_upgrade_transform(upgrade, source_node, DefinitionStateKind::FaultState, None)?
    else {
        return Ok(source.clone());
    };
    if transform.source_schema().as_str() != FaultStateEnvelope::FORMAT
        || transform.source_version().get() != FaultStateEnvelope::SCHEMA_VERSION
        || transform.target_schema().as_str() != FaultStateEnvelope::FORMAT
        || transform.target_version().get() != FaultStateEnvelope::SCHEMA_VERSION
    {
        return Err(RepositoryError::DefinitionUpgradeFailed);
    }
    let implementation = upgrade
        .transformer(transform)
        .ok_or(RepositoryError::DefinitionUpgradeFailed)?;
    let payload = source
        .to_canonical_json()
        .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
    let target_payload = implementation
        .apply(&payload)
        .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
    let checksum: [u8; 32] = Sha256::digest(&target_payload).into();
    FaultStateEnvelope::from_canonical_json(
        FaultStateEnvelope::FORMAT_VERSION,
        FaultStateEnvelope::FORMAT,
        FaultStateEnvelope::SCHEMA_VERSION,
        &target_payload,
        &checksum,
    )
    .map_err(|_| RepositoryError::DefinitionUpgradeFailed)
}

fn transformed_component_for_upgrade(
    upgrade: &DefinitionUpgradeExecution,
    source_node: &NodeId,
    source: &ComponentStateEnvelope,
) -> Result<ComponentStateEnvelope, RepositoryError> {
    let transform = selected_upgrade_transform(
        upgrade,
        source_node,
        DefinitionStateKind::ComponentState,
        Some(source.namespace().as_str()),
    )?
    .ok_or(RepositoryError::DefinitionUpgradeFailed)?;
    if source.schema_id() != transform.source_schema()
        || source.schema_version() != transform.source_version()
    {
        return Err(RepositoryError::DefinitionUpgradeFailed);
    }
    let payload = match source
        .payload()
        .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?
    {
        ComponentStatePayload::Inline(payload) => payload,
        ComponentStatePayload::External(_) => {
            return Err(RepositoryError::DefinitionUpgradeFailed);
        }
    };
    let implementation = upgrade
        .transformer(transform)
        .ok_or(RepositoryError::DefinitionUpgradeFailed)?;
    let target_payload = implementation
        .apply(&payload)
        .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
    ComponentStateEnvelope::from_transformed_inline(
        source,
        transform.target_schema().clone(),
        transform.target_version(),
        target_payload,
        component_state_hard_limits(),
    )
    .map_err(|_| RepositoryError::DefinitionUpgradeFailed)
}

fn byte_array_json(bytes: &[u8]) -> Value {
    use fmt::Write as _;
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(encoded, "{byte:02x}");
    }
    Value::String(encoded)
}

fn durable_state_seed(
    format_version: u16,
    schema: &StateSchemaId,
    schema_version: StateSchemaVersion,
    payload: &Value,
) -> Value {
    json!({
        "format": format_version,
        "schema": schema.as_str(),
        "schema_version": schema_version.get(),
        "payload": payload,
    })
}

fn checkpoint_seed(state: &Checkpoint) -> Result<Value, RepositoryError> {
    let payload: Value = serde_json::from_slice(
        &state
            .payload_json()
            .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?,
    )
    .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
    Ok(durable_state_seed(
        state.format_version(),
        state.schema_id(),
        state.schema_version(),
        &payload,
    ))
}

fn context_seed(state: &ExecutionContext) -> Result<Value, RepositoryError> {
    let payload: Value = serde_json::from_slice(
        &state
            .payload_json()
            .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?,
    )
    .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
    Ok(durable_state_seed(
        state.format_version(),
        state.schema_id(),
        state.schema_version(),
        &payload,
    ))
}

fn fault_seed(state: &FaultStateEnvelope) -> Result<Value, RepositoryError> {
    let payload: Value = serde_json::from_slice(
        &state
            .to_canonical_json()
            .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?,
    )
    .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
    let checksum = state
        .checksum()
        .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
    Ok(json!({
        "format": FaultStateEnvelope::FORMAT_VERSION,
        "schema": FaultStateEnvelope::FORMAT,
        "schema_version": FaultStateEnvelope::SCHEMA_VERSION,
        "payload": payload,
        "checksum": byte_array_json(&checksum),
    }))
}

fn component_seed(state: &ComponentStateEnvelope) -> Result<Value, RepositoryError> {
    let payload = state
        .payload()
        .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
    let payload = match payload {
        ComponentStatePayload::Inline(bytes) => json!({
            "kind": "INLINE",
            "bytes": byte_array_json(&bytes),
        }),
        ComponentStatePayload::External(reference) => json!({
            "kind": "EXTERNAL",
            "content_id": byte_array_json(reference.content_id().as_bytes()),
            "encoded_len": reference.encoded_len(),
        }),
    };
    Ok(json!({
        "namespace": state.namespace().as_str(),
        "schema": state.schema_id().as_str(),
        "schema_version": state.schema_version().get(),
        "codec": state.codec_id().as_str(),
        "codec_version": state.codec_version().get(),
        "checksum_algorithm": state.checksum_algorithm(),
        "checksum_algorithm_version": state.checksum_algorithm_version(),
        "checksum": byte_array_json(&state.checksum()),
        "payload": payload,
    }))
}

async fn component_upgrade_seeds(
    transaction: &mut PgConnection,
    source_step_id: StepExecutionId,
    source_node: &NodeId,
    upgrade: &DefinitionUpgradeExecution,
) -> Result<Vec<Value>, RepositoryError> {
    let rows = sqlx::query(
        "SELECT namespace, schema_id, schema_version, codec_id, codec_version, \
         checksum_algorithm, checksum_algorithm_version, checksum, payload_kind, \
         payload, external_content_id, external_encoded_len \
         FROM oxide_batch.ob_component_state WHERE step_execution_id = $1 \
         ORDER BY namespace",
    )
    .bind(database_id(
        source_step_id.get(),
        IdentifierKind::StepExecution,
    )?)
    .fetch_all(&mut *transaction)
    .await
    .map_err(|_| RepositoryError::Unavailable)?;
    rows.iter()
        .map(|row| {
            let source = decode_component_state_row(row)
                .map_err(|()| RepositoryError::DefinitionUpgradeFailed)?;
            transformed_component_for_upgrade(upgrade, source_node, &source)
                .and_then(|state| component_seed(&state))
        })
        .collect()
}

async fn repeat_upgrade_seeds(
    transaction: &mut PgConnection,
    source_step_id: StepExecutionId,
    source_node: &NodeId,
    target_node: &NodeId,
    upgrade: &DefinitionUpgradeExecution,
) -> Result<Vec<Value>, RepositoryError> {
    let rows = sqlx::query(AssertSqlSafe(repeat_execution_select(
        "WHERE repeat.step_execution_id = $1 ORDER BY repeat.repeat_id",
    )))
    .bind(database_id(
        source_step_id.get(),
        IdentifierKind::StepExecution,
    )?)
    .fetch_all(&mut *transaction)
    .await
    .map_err(|_| RepositoryError::Unavailable)?;
    let mut seeds = Vec::with_capacity(rows.len());
    for row in &rows {
        let source = decode_repeat_execution(row)?;
        let state = transform_context_for_upgrade(
            upgrade,
            source_node,
            Some(source.repeat_id().as_str()),
            source.state(),
        )?;
        seeds.push(json!({
            "repeat_id": source.repeat_id().as_str(),
            "definition_node_id": target_node.as_str(),
            "lineage": repeat_lineage_json(source.lineage()),
            "ordinal": source.ordinal().get(),
            "state": context_seed(&state)?,
            "state_checksum": byte_array_json(
                &<[u8; 32]>::from(Sha256::digest(
                    state
                        .to_json()
                        .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?,
                )),
            ),
            "decision": source.decision().as_str(),
            "plan_fingerprint": byte_array_json(upgrade.upgrade().to().manifest_digest()),
        }));
    }
    Ok(seeds)
}

fn upgrade_node_mapping_json(upgrade: &DefinitionUpgrade) -> Value {
    Value::Object(
        upgrade
            .node_mapping()
            .iter()
            .map(|(source, target)| {
                (
                    source.as_str().to_owned(),
                    Value::String(target.as_str().to_owned()),
                )
            })
            .collect(),
    )
}

fn upgrade_transforms_json(upgrade: &DefinitionUpgrade) -> Value {
    Value::Array(
        upgrade
            .transforms()
            .iter()
            .map(|transform| {
                json!({
                    "source_node": transform.source_node().as_str(),
                    "target_node": transform.target_node().as_str(),
                    "kind": transform.kind().as_str(),
                    "state_id": transform.state_id().as_str(),
                    "source_schema": transform.source_schema().as_str(),
                    "source_version": transform.source_version().get(),
                    "target_schema": transform.target_schema().as_str(),
                    "target_version": transform.target_version().get(),
                    "revision": transform.revision().as_str(),
                })
            })
            .collect(),
    )
}

async fn registered_upgrade_matches(
    transaction: &mut PgConnection,
    from_definition_id: i64,
    to_definition_id: i64,
    upgrade: &DefinitionUpgrade,
) -> Result<bool, RepositoryError> {
    let Some(revision) = upgrade.revision() else {
        return Ok(false);
    };
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM oxide_batch.ob_definition_upgrade \
         WHERE from_definition_id = $1 AND to_definition_id = $2 \
           AND upgrade_key = $3 AND upgrade_revision = $4 \
           AND node_mapping = $5 AND state_transforms = $6)",
    )
    .bind(from_definition_id)
    .bind(to_definition_id)
    .bind(upgrade.key().as_str())
    .bind(revision.as_str())
    .bind(Json(upgrade_node_mapping_json(upgrade)))
    .bind(Json(upgrade_transforms_json(upgrade)))
    .fetch_one(transaction)
    .await
    .map_err(|_| RepositoryError::Unavailable)
}

async fn scope_upgrade_seeds(
    transaction: &mut PgConnection,
    owner_job_execution_id: JobExecutionId,
    owner_step_execution_id: Option<StepExecutionId>,
    upgrade: &DefinitionUpgradeExecution,
) -> Result<Vec<Value>, RepositoryError> {
    let rows = sqlx::query(
        "SELECT jsonb_build_object( \
           'scope_kind', scope_kind, 'component_id', component_id, 'input_name', input_name, \
           'source_kind', source_kind, 'source_parameter_name', source_parameter_name, \
           'source_node_id', source_node_id, 'source_framework_field', source_framework_field, \
           'source_job_execution_id', source_job_execution_id, \
           'source_step_execution_id', source_step_execution_id, \
           'source_execution_version', source_execution_version, \
           'source_schema', source_schema, 'source_schema_version', source_schema_version, \
           'source_path', source_path) AS entry \
         FROM oxide_batch.ob_scope_resolution_provenance \
         WHERE owner_job_execution_id = $1 \
           AND owner_step_execution_id IS NOT DISTINCT FROM $2 \
         ORDER BY component_id, input_name",
    )
    .bind(database_id(
        owner_job_execution_id.get(),
        IdentifierKind::JobExecution,
    )?)
    .bind(
        owner_step_execution_id
            .map(|id| database_id(id.get(), IdentifierKind::StepExecution))
            .transpose()?,
    )
    .fetch_all(&mut *transaction)
    .await
    .map_err(|_| RepositoryError::Unavailable)?;

    let mut seeds = Vec::with_capacity(rows.len());
    for row in rows {
        let Json(mut entry) = row
            .try_get::<Json<Value>, _>("entry")
            .map_err(|_| RepositoryError::ScopeResolutionStateCorrupt)?;
        let object = entry
            .as_object_mut()
            .ok_or(RepositoryError::ScopeResolutionStateCorrupt)?;
        let source_kind = object
            .get("source_kind")
            .and_then(Value::as_str)
            .ok_or(RepositoryError::ScopeResolutionStateCorrupt)?
            .to_owned();

        if source_kind == "framework" {
            object.insert(
                String::from("source_job_mode"),
                Value::String(String::from("owner")),
            );
            if owner_step_execution_id.is_some() {
                object.insert(
                    String::from("source_step_mode"),
                    Value::String(String::from("owner")),
                );
            }
            object.insert(String::from("source_job_execution_id"), Value::Null);
            object.insert(String::from("source_step_execution_id"), Value::Null);
        } else if source_kind == "step_context" {
            let source_node = object
                .get("source_node_id")
                .and_then(Value::as_str)
                .ok_or(RepositoryError::ScopeResolutionStateCorrupt)?;
            let source_node = NodeId::new(source_node)
                .map_err(|_| RepositoryError::ScopeResolutionStateCorrupt)?;
            let target_node = upgrade
                .upgrade()
                .node_mapping()
                .get(&source_node)
                .ok_or(RepositoryError::DefinitionUpgradeFailed)?;
            object.insert(
                String::from("source_node_id"),
                Value::String(target_node.as_str().to_owned()),
            );
            if let Some(transform) = selected_upgrade_transform(
                upgrade,
                &source_node,
                DefinitionStateKind::ExecutionContext,
                None,
            )? {
                object.insert(
                    String::from("source_schema"),
                    Value::String(transform.target_schema().as_str().to_owned()),
                );
                object.insert(
                    String::from("source_schema_version"),
                    Value::from(transform.target_version().get()),
                );
            }
            let had_source = object
                .get("source_step_execution_id")
                .is_some_and(|value| !value.is_null());
            if owner_step_execution_id.is_none() && had_source {
                return Err(RepositoryError::DefinitionUpgradeFailed);
            }
            object.insert(
                String::from("source_step_mode"),
                Value::String(String::from(if had_source {
                    "mapped_current"
                } else {
                    "absent"
                })),
            );
            object.insert(String::from("source_step_execution_id"), Value::Null);
            object.insert(String::from("source_execution_version"), Value::Null);
        }
        seeds.push(entry);
    }
    Ok(seeds)
}

async fn materialize_upgrade_job_scope(
    transaction: &mut PgConnection,
    job_execution_id: i64,
    entries: &[Value],
) -> Result<(), RepositoryError> {
    if entries.is_empty() {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO oxide_batch.ob_scope_resolution_provenance ( \
           owner_job_execution_id, owner_step_execution_id, scope_kind, component_id, input_name, \
           source_kind, source_parameter_name, source_node_id, source_framework_field, \
           source_job_execution_id, source_step_execution_id, source_execution_version, \
           source_schema, source_schema_version, source_path) \
         SELECT $1, NULL, entry #>> '{scope_kind}', entry #>> '{component_id}', \
           entry #>> '{input_name}', entry #>> '{source_kind}', \
           entry #>> '{source_parameter_name}', entry #>> '{source_node_id}', \
           entry #>> '{source_framework_field}', \
           CASE WHEN entry #>> '{source_job_mode}' = 'owner' THEN $1 \
                ELSE (entry #>> '{source_job_execution_id}')::bigint END, \
           CASE WHEN entry #>> '{source_step_mode}' = 'mapped_current' THEN ( \
                SELECT step.id FROM oxide_batch.ob_step_execution step \
                WHERE step.job_execution_id = $1 \
                  AND step.step_logical_id = entry #>> '{source_node_id}' \
                ORDER BY step.id DESC LIMIT 1) \
                ELSE NULL END, \
           CASE WHEN entry #>> '{source_step_mode}' = 'mapped_current' THEN ( \
                SELECT step.version FROM oxide_batch.ob_step_execution step \
                WHERE step.job_execution_id = $1 \
                  AND step.step_logical_id = entry #>> '{source_node_id}' \
                ORDER BY step.id DESC LIMIT 1) \
                ELSE (entry #>> '{source_execution_version}')::bigint END, \
           entry #>> '{source_schema}', (entry #>> '{source_schema_version}')::integer, \
           NULLIF(entry -> 'source_path', 'null'::jsonb) \
         FROM jsonb_array_elements($2::jsonb) entry",
    )
    .bind(job_execution_id)
    .bind(Json(Value::Array(entries.to_vec())))
    .execute(&mut *transaction)
    .await
    .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
    Ok(())
}

async fn build_postgres_upgrade_seed(
    transaction: &mut PgConnection,
    job_instance_id: JobInstanceId,
    source_job_execution_id: JobExecutionId,
    upgrade: &DefinitionUpgradeExecution,
) -> Result<Value, RepositoryError> {
    let job_scope =
        scope_upgrade_seeds(transaction, source_job_execution_id, None, upgrade).await?;
    let mut nodes = Map::new();
    for (source_node, target_node) in upgrade.upgrade().node_mapping() {
        let source_row = sqlx::query(AssertSqlSafe(durable_step_select(
            "JOIN oxide_batch.ob_job_execution job ON job.id = execution.job_execution_id \
             WHERE job.job_instance_id = $1 AND execution.step_logical_id = $2 \
             ORDER BY job.attempt DESC, execution.id DESC LIMIT 1",
        )))
        .bind(database_id(
            job_instance_id.get(),
            IdentifierKind::JobInstance,
        )?)
        .bind(source_node.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| RepositoryError::Unavailable)?;
        let Some(source_row) = source_row else {
            continue;
        };
        let durable = decode_durable_step_state(&source_row)?;
        let checkpoint =
            transform_checkpoint_for_upgrade(upgrade, source_node, &durable.checkpoint)?;
        let context =
            transform_context_for_upgrade(upgrade, source_node, None, &durable.execution_context)?;
        let fault = transform_fault_state_for_upgrade(upgrade, source_node, &durable.fault_state)?;
        let counts = durable.step_execution.metadata().counts();
        let fault_progress = durable.fault_progress;
        let retries = fault_progress.retries();
        let skips = fault_progress.skips();
        let components = component_upgrade_seeds(
            transaction,
            durable.step_execution.id(),
            source_node,
            upgrade,
        )
        .await?;
        let repeats = repeat_upgrade_seeds(
            transaction,
            durable.step_execution.id(),
            source_node,
            target_node,
            upgrade,
        )
        .await?;
        let scope = scope_upgrade_seeds(
            transaction,
            durable.step_execution.job_execution_id(),
            Some(durable.step_execution.id()),
            upgrade,
        )
        .await?;
        nodes.insert(
            target_node.as_str().to_owned(),
            json!({
                "source_node": source_node.as_str(),
                "source_step_execution_id": durable.step_execution.id().get(),
                "counts": {
                    "read": counts.read(),
                    "processed": counts.processed(),
                    "written": counts.written(),
                    "filtered": counts.filtered(),
                    "committed": counts.committed(),
                    "rolled_back": counts.rolled_back(),
                    "read_retry": retries.read(),
                    "process_retry": retries.process(),
                    "write_retry": retries.write(),
                    "read_skip": skips.read(),
                    "process_skip": skips.process(),
                    "write_skip": skips.write(),
                    "no_rollback": fault_progress.no_rollbacks(),
                },
                "checkpoint": checkpoint_seed(&checkpoint)?,
                "context": context_seed(&context)?,
                "fault": fault_seed(&fault)?,
                "components": components,
                "repeats": repeats,
                "scope": scope,
            }),
        );
    }
    Ok(json!({
        "format": 1,
        "edge_key": upgrade.upgrade().key().as_str(),
        "edge_revision": upgrade
            .upgrade()
            .revision()
            .ok_or(RepositoryError::DefinitionUpgradeFailed)?
            .as_str(),
        "source_fingerprint": byte_array_json(upgrade.upgrade().from().manifest_digest()),
        "target_fingerprint": byte_array_json(upgrade.upgrade().to().manifest_digest()),
        "nodes": Value::Object(nodes),
        "job_scope": job_scope,
    }))
}

async fn upgrade_seed_node(
    transaction: &mut PgConnection,
    job_execution_id: i64,
    node_id: &NodeId,
) -> Result<Option<Value>, RepositoryError> {
    let seed: Option<Json<Value>> = sqlx::query_scalar(
        "SELECT upgrade_seed -> 'nodes' -> $2 \
         FROM oxide_batch.ob_job_execution \
         WHERE id = $1 AND upgrade_seed IS NOT NULL",
    )
    .bind(job_execution_id)
    .bind(node_id.as_str())
    .fetch_optional(transaction)
    .await
    .map_err(|_| RepositoryError::Unavailable)?
    .flatten();
    Ok(seed
        .map(|Json(value)| value)
        .filter(|value| !value.is_null()))
}

fn context_from_upgrade_seed(seed: &Value) -> Result<Option<ExecutionContext>, RepositoryError> {
    let context = seed
        .get("context")
        .and_then(Value::as_object)
        .ok_or(RepositoryError::DefinitionUpgradeFailed)?;
    let format_version = context
        .get("format")
        .and_then(Value::as_u64)
        .and_then(|value| u16::try_from(value).ok())
        .ok_or(RepositoryError::DefinitionUpgradeFailed)?;
    let schema = context
        .get("schema")
        .and_then(Value::as_str)
        .ok_or(RepositoryError::DefinitionUpgradeFailed)?;
    if schema == DEFAULT_CONTEXT_SCHEMA {
        return Ok(None);
    }
    let schema_version = context
        .get("schema_version")
        .and_then(Value::as_u64)
        .and_then(|value| u32::try_from(value).ok())
        .ok_or(RepositoryError::DefinitionUpgradeFailed)?;
    let payload = context
        .get("payload")
        .cloned()
        .ok_or(RepositoryError::DefinitionUpgradeFailed)?;
    let envelope = json!({
        "format": "oxide-batch.execution-context",
        "format_version": format_version,
        "schema": schema,
        "schema_version": schema_version,
        "payload": payload,
    });
    let bytes =
        serde_json::to_vec(&envelope).map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
    ExecutionContext::from_json(&bytes, StateLimits::default())
        .map(Some)
        .map_err(|_| RepositoryError::DefinitionUpgradeFailed)
}

async fn validate_upgrade_seed_scope_sources(
    transaction: &mut PgConnection,
    job_execution_id: i64,
    materializing_node: &NodeId,
    seed: &Value,
) -> Result<(), RepositoryError> {
    let valid: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS ( \
           SELECT 1 FROM jsonb_array_elements($2::jsonb -> 'scope') entry \
           WHERE entry #>> '{source_step_mode}' = 'mapped_current' \
             AND entry #>> '{source_node_id}' <> $3 \
             AND NOT EXISTS ( \
               SELECT 1 FROM oxide_batch.ob_step_execution source \
               WHERE source.job_execution_id = $1 \
                 AND source.step_logical_id = entry #>> '{source_node_id}'))",
    )
    .bind(job_execution_id)
    .bind(Json(seed.clone()))
    .bind(materializing_node.as_str())
    .fetch_one(transaction)
    .await
    .map_err(|_| RepositoryError::Unavailable)?;
    if valid {
        Ok(())
    } else {
        Err(RepositoryError::DefinitionUpgradeFailed)
    }
}

async fn insert_step_from_upgrade_seed(
    transaction: &mut PgConnection,
    job_execution_id: i64,
    step_name: &StepName,
    node_id: &NodeId,
    seed: &Value,
    created_ms: i64,
) -> Result<i64, RepositoryError> {
    sqlx::query_scalar(
        "WITH seed(node) AS (VALUES ($4::jsonb)) \
         INSERT INTO oxide_batch.ob_step_execution ( \
           job_execution_id, step_name, step_logical_id, status, exit_code, \
           read_count, processed_count, write_count, filter_count, commit_count, rollback_count, \
           checkpoint_format, checkpoint_schema, checkpoint_schema_version, checkpoint_payload, \
           context_format, context_schema, context_schema_version, context_payload, \
           read_retry_count, process_retry_count, write_retry_count, \
           read_skip_count, process_skip_count, write_skip_count, no_rollback_count, \
           fault_state_format, fault_state_schema, fault_state_schema_version, \
           fault_state_payload, fault_state_checksum, created_at, updated_at, version) \
         SELECT $1, $2, $3, 'STARTING', 'UNKNOWN', \
           (node #>> '{counts,read}')::bigint, \
           (node #>> '{counts,processed}')::bigint, \
           (node #>> '{counts,written}')::bigint, \
           (node #>> '{counts,filtered}')::bigint, \
           (node #>> '{counts,committed}')::bigint, \
           (node #>> '{counts,rolled_back}')::bigint, \
           (node #>> '{checkpoint,format}')::smallint, \
           node #>> '{checkpoint,schema}', \
           (node #>> '{checkpoint,schema_version}')::integer, \
           node #> '{checkpoint,payload}', \
           (node #>> '{context,format}')::smallint, \
           node #>> '{context,schema}', \
           (node #>> '{context,schema_version}')::integer, \
           node #> '{context,payload}', \
           (node #>> '{counts,read_retry}')::bigint, \
           (node #>> '{counts,process_retry}')::bigint, \
           (node #>> '{counts,write_retry}')::bigint, \
           (node #>> '{counts,read_skip}')::bigint, \
           (node #>> '{counts,process_skip}')::bigint, \
           (node #>> '{counts,write_skip}')::bigint, \
           (node #>> '{counts,no_rollback}')::bigint, \
           (node #>> '{fault,format}')::smallint, \
           node #>> '{fault,schema}', \
           (node #>> '{fault,schema_version}')::integer, \
           node #> '{fault,payload}', \
           decode(node #>> '{fault,checksum}', 'hex'), \
           to_timestamp($5::double precision / 1000.0), \
           to_timestamp($5::double precision / 1000.0), 0 \
         FROM seed RETURNING id",
    )
    .bind(job_execution_id)
    .bind(step_name.as_str())
    .bind(node_id.as_str())
    .bind(Json(seed.clone()))
    .bind(created_ms)
    .fetch_one(transaction)
    .await
    .map_err(|_| RepositoryError::DefinitionUpgradeFailed)
}

async fn materialize_upgrade_seed_children(
    transaction: &mut PgConnection,
    step_execution_id: i64,
    seed: &Value,
    created_ms: i64,
) -> Result<(), RepositoryError> {
    sqlx::query(
        "INSERT INTO oxide_batch.ob_component_state ( \
           step_execution_id, namespace, schema_id, schema_version, codec_id, codec_version, \
           checksum_algorithm, checksum_algorithm_version, checksum, payload_kind, payload, \
           external_content_id, external_encoded_len, version, updated_at) \
         SELECT $1, component #>> '{namespace}', component #>> '{schema}', \
           (component #>> '{schema_version}')::integer, component #>> '{codec}', \
           (component #>> '{codec_version}')::integer, \
           (component #>> '{checksum_algorithm}')::smallint, \
           (component #>> '{checksum_algorithm_version}')::smallint, \
           decode(component #>> '{checksum}', 'hex'), component #>> '{payload,kind}', \
           CASE WHEN component #>> '{payload,kind}' = 'INLINE' \
                THEN decode(component #>> '{payload,bytes}', 'hex') ELSE NULL END, \
           CASE WHEN component #>> '{payload,kind}' = 'EXTERNAL' \
                THEN decode(component #>> '{payload,content_id}', 'hex') ELSE NULL END, \
           CASE WHEN component #>> '{payload,kind}' = 'EXTERNAL' \
                THEN (component #>> '{payload,encoded_len}')::bigint ELSE NULL END, \
           0, to_timestamp($3::double precision / 1000.0) \
         FROM jsonb_array_elements($2::jsonb -> 'components') component",
    )
    .bind(step_execution_id)
    .bind(Json(seed.clone()))
    .bind(created_ms)
    .execute(&mut *transaction)
    .await
    .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;

    sqlx::query(
        "INSERT INTO oxide_batch.ob_repeat_execution ( \
           step_execution_id, repeat_id, ordinal, state_format, state_schema, \
           state_schema_version, state_payload, state_checksum, decision, plan_fingerprint, \
           definition_node_id, lineage, updated_at) \
         SELECT $1, repeat #>> '{repeat_id}', (repeat #>> '{ordinal}')::bigint, \
           (repeat #>> '{state,format}')::smallint, repeat #>> '{state,schema}', \
           (repeat #>> '{state,schema_version}')::integer, repeat #> '{state,payload}', \
           decode(repeat #>> '{state_checksum}', 'hex'), repeat #>> '{decision}', \
           decode(repeat #>> '{plan_fingerprint}', 'hex'), repeat #>> '{definition_node_id}', \
           repeat -> 'lineage', to_timestamp($3::double precision / 1000.0) \
         FROM jsonb_array_elements($2::jsonb -> 'repeats') repeat",
    )
    .bind(step_execution_id)
    .bind(Json(seed.clone()))
    .bind(created_ms)
    .execute(&mut *transaction)
    .await
    .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;

    sqlx::query(
        "WITH owner AS (            SELECT job_execution_id FROM oxide_batch.ob_step_execution WHERE id = $1)          INSERT INTO oxide_batch.ob_scope_resolution_provenance (            owner_job_execution_id, owner_step_execution_id, scope_kind, component_id, input_name,            source_kind, source_parameter_name, source_node_id, source_framework_field,            source_job_execution_id, source_step_execution_id, source_execution_version,            source_schema, source_schema_version, source_path)          SELECT owner.job_execution_id, $1, entry #>> '{scope_kind}',            entry #>> '{component_id}', entry #>> '{input_name}', entry #>> '{source_kind}',            entry #>> '{source_parameter_name}', entry #>> '{source_node_id}',            entry #>> '{source_framework_field}',            CASE WHEN entry #>> '{source_job_mode}' = 'owner' THEN owner.job_execution_id                 ELSE (entry #>> '{source_job_execution_id}')::bigint END,            CASE WHEN entry #>> '{source_step_mode}' = 'owner' THEN $1                 WHEN entry #>> '{source_step_mode}' = 'mapped_current' THEN (                   SELECT source.id FROM oxide_batch.ob_step_execution source                   WHERE source.job_execution_id = owner.job_execution_id                     AND source.step_logical_id = entry #>> '{source_node_id}'                   ORDER BY source.id DESC LIMIT 1)                 ELSE NULL END,            CASE WHEN entry #>> '{source_step_mode}' = 'mapped_current' THEN (                   SELECT source.version FROM oxide_batch.ob_step_execution source                   WHERE source.job_execution_id = owner.job_execution_id                     AND source.step_logical_id = entry #>> '{source_node_id}'                   ORDER BY source.id DESC LIMIT 1)                 ELSE (entry #>> '{source_execution_version}')::bigint END,            entry #>> '{source_schema}', (entry #>> '{source_schema_version}')::integer,            NULLIF(entry -> 'source_path', 'null'::jsonb)          FROM owner, jsonb_array_elements($2::jsonb -> 'scope') entry",
    )
    .bind(step_execution_id)
    .bind(Json(seed.clone()))
    .execute(&mut *transaction)
    .await
    .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
    Ok(())
}

async fn fresh_step_execution(
    transaction: &mut PgConnection,
    job_execution_id: i64,
    step_name: &StepName,
    node_id: &NodeId,
    created_ms: i64,
) -> Result<i64, RepositoryError> {
    sqlx::query_scalar(
        "INSERT INTO oxide_batch.ob_step_execution \
         (job_execution_id, step_name, step_logical_id, status, exit_code, \
          checkpoint_format, checkpoint_schema, checkpoint_schema_version, checkpoint_payload, \
          context_format, context_schema, context_schema_version, context_payload, \
          created_at, updated_at, version) \
         VALUES ($1, $2, $3, 'STARTING', 'UNKNOWN', 1, $4, 1, $5, 1, $4, 1, $5, \
          to_timestamp($6::double precision / 1000.0), \
          to_timestamp($6::double precision / 1000.0), 0) RETURNING id",
    )
    .bind(job_execution_id)
    .bind(step_name.as_str())
    .bind(node_id.as_str())
    .bind(DEFAULT_CONTEXT_SCHEMA)
    .bind(Json(json!({})))
    .bind(created_ms)
    .fetch_one(transaction)
    .await
    .map_err(|_| RepositoryError::ConcurrentModification)
}

/// The bounds `ob_component_state.payload`'s own `CHECK` constraints already
/// enforce (1 MiB, depth 64) -- read-side reconstruction validates against
/// exactly this ceiling rather than a smaller configured default, since the
/// specific `StateLimits` a namespace's codec was encoded under is not known
/// at this layer.
fn component_state_hard_limits() -> StateLimits {
    StateLimits::new(1_048_576, 64).unwrap_or_default()
}

struct PostgresUnitOfWork<'repository> {
    repository: &'repository PostgresJobRepository,
    connection: Option<PoolConnection<Postgres>>,
    definition_override: Option<DefinitionIdentity>,
    upgrade_override: Option<DefinitionUpgradeExecution>,
    created_partition_plans: BTreeSet<StepExecutionId>,
}

impl PostgresUnitOfWork<'_> {
    fn transaction(&mut self) -> Result<&mut PoolConnection<Postgres>, RepositoryError> {
        self.connection.as_mut().ok_or(RepositoryError::Unavailable)
    }

    async fn job_execution(
        &mut self,
        id: JobExecutionId,
    ) -> Result<Option<JobExecution>, RepositoryError> {
        let id = database_id(id.get(), IdentifierKind::JobExecution)?;
        let row = sqlx::query(AssertSqlSafe(job_execution_select(
            "WHERE execution.id = $1",
        )))
        .bind(id)
        .fetch_optional(&mut **self.transaction()?)
        .await
        .map_err(|_| RepositoryError::Unavailable)?;
        row.map(|row| decode_job_execution(&row)).transpose()
    }

    async fn step_execution(
        &mut self,
        id: StepExecutionId,
    ) -> Result<Option<StepExecution>, RepositoryError> {
        let id = database_id(id.get(), IdentifierKind::StepExecution)?;
        let row = sqlx::query(AssertSqlSafe(step_execution_select(
            "WHERE execution.id = $1",
        )))
        .bind(id)
        .fetch_optional(&mut **self.transaction()?)
        .await
        .map_err(|_| RepositoryError::Unavailable)?;
        row.map(|row| decode_step_execution(&row)).transpose()
    }

    async fn classify_job_cas(
        &mut self,
        id: JobExecutionId,
        expected: ExecutionVersion,
    ) -> RepositoryError {
        match self.job_execution(id).await {
            Ok(Some(actual)) => RepositoryError::Lifecycle(LifecycleError::StaleVersion {
                expected,
                actual: actual.version(),
            }),
            Ok(None) => RepositoryError::JobExecutionNotFound { id },
            Err(error) => error,
        }
    }

    async fn classify_step_cas(
        &mut self,
        id: StepExecutionId,
        expected: ExecutionVersion,
    ) -> RepositoryError {
        match self.step_execution(id).await {
            Ok(Some(actual)) => RepositoryError::Lifecycle(LifecycleError::StaleVersion {
                expected,
                actual: actual.version(),
            }),
            Ok(None) => RepositoryError::StepExecutionNotFound { id },
            Err(error) => error,
        }
    }

    #[allow(clippy::too_many_lines)]
    async fn apply_purge_mutations(
        &mut self,
        mut remaining: Vec<(i64, i64, i64)>,
        instances: &[i64],
        statuses: &[String],
        threshold_ms: i64,
        minimum_age: Duration,
    ) -> Result<PurgeCounts, RepositoryError> {
        let mut flow_decisions = 0_u64;
        let mut recovery_decisions = 0_u64;
        let mut operator_requests = 0_u64;
        let mut step_partitions = 0_u64;
        let mut step_executions = 0_u64;
        let mut job_executions = 0_u64;
        let mut max_deleted_updated_us: Option<i64> = None;
        while !remaining.is_empty() {
            let remaining_ids = remaining.iter().map(|(_, id, _)| *id).collect::<Vec<_>>();
            let ready_rows = sqlx::query(
                "SELECT candidate.id \
                 FROM unnest($1::bigint[]) AS candidate(id) \
                 WHERE NOT EXISTS ( \
                   SELECT 1 FROM oxide_batch.ob_job_execution child \
                   WHERE child.restart_of_execution_id = candidate.id) \
                   AND NOT EXISTS ( \
                     SELECT 1 \
                     FROM oxide_batch.ob_scope_resolution_provenance provenance \
                     LEFT JOIN oxide_batch.ob_step_execution source_step \
                       ON source_step.id = provenance.source_step_execution_id \
                     WHERE provenance.owner_job_execution_id <> candidate.id \
                       AND (provenance.source_job_execution_id = candidate.id \
                         OR source_step.job_execution_id = candidate.id)) \
                   AND NOT EXISTS ( \
                     SELECT 1 \
                     FROM oxide_batch.ob_flow_decision decision \
                     JOIN oxide_batch.ob_step_execution cited \
                       ON cited.id = decision.source_step_execution_id \
                     WHERE cited.job_execution_id = candidate.id \
                       AND decision.job_execution_id <> candidate.id)",
            )
            .bind(&remaining_ids)
            .fetch_all(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            let mut ready = BTreeSet::new();
            for row in ready_rows {
                let id = row
                    .try_get::<i64, _>("id")
                    .map_err(|_| RepositoryError::Unavailable)?;
                ready.insert(id);
            }
            if ready.is_empty() {
                return Err(RepositoryError::RetentionPlanStale);
            }
            let mut wave_instances = Vec::new();
            let mut wave_ids = Vec::new();
            let mut wave_versions = Vec::new();
            let mut next_remaining = Vec::new();
            for (instance_id, id, version) in remaining {
                if ready.contains(&id) {
                    wave_instances.push(instance_id);
                    wave_ids.push(id);
                    wave_versions.push(version);
                } else {
                    next_remaining.push((instance_id, id, version));
                }
            }
            // A surviving decision may cite a purged decision as its reused
            // provenance. The citation is cleared before the target row is
            // removed, because the evidence it names no longer exists.
            sqlx::query(
                "UPDATE oxide_batch.ob_flow_decision SET reused_decision_id = NULL \
                 WHERE reused_decision_id IN ( \
                   SELECT id FROM oxide_batch.ob_flow_decision \
                   WHERE job_execution_id = ANY($1)) \
                   AND job_execution_id <> ALL($1)",
            )
            .bind(&wave_ids)
            .execute(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            flow_decisions = flow_decisions.saturating_add(
                self.purge_delete(
                    "DELETE FROM oxide_batch.ob_flow_decision WHERE job_execution_id = ANY($1)",
                    &wave_ids,
                )
                .await?,
            );
            recovery_decisions = recovery_decisions.saturating_add(
                self.purge_delete(
                    "DELETE FROM oxide_batch.ob_recovery_decision WHERE job_execution_id = ANY($1)",
                    &wave_ids,
                )
                .await?,
            );
            operator_requests = operator_requests.saturating_add(
                self.purge_delete(
                    "DELETE FROM oxide_batch.ob_operator_request WHERE job_execution_id = ANY($1)",
                    &wave_ids,
                )
                .await?,
            );
            step_partitions = step_partitions.saturating_add(
                self.purge_delete(
                    "DELETE FROM oxide_batch.ob_step_partition WHERE step_execution_id IN ( \
                     SELECT id FROM oxide_batch.ob_step_execution \
                     WHERE job_execution_id = ANY($1))",
                    &wave_ids,
                )
                .await?,
            );
            // `ob_component_state` (M6 #144) references `ob_step_execution`
            // with `ON DELETE RESTRICT`, the same as `ob_step_partition`
            // above: a purged step execution's committed `ItemStream` state
            // is deleted with it rather than left as an orphaned reference.
            self.purge_delete(
                "DELETE FROM oxide_batch.ob_component_state WHERE step_execution_id IN ( \
                 SELECT id FROM oxide_batch.ob_step_execution \
                 WHERE job_execution_id = ANY($1))",
                &wave_ids,
            )
            .await?;
            step_executions = step_executions.saturating_add(
                self.purge_delete(
                    "DELETE FROM oxide_batch.ob_step_execution WHERE job_execution_id = ANY($1)",
                    &wave_ids,
                )
                .await?,
            );
            let deleted_rows = match sqlx::query(
                "DELETE FROM oxide_batch.ob_job_execution execution \
                 USING unnest($1::bigint[], $2::bigint[], $3::bigint[]) \
                   AS candidate(instance_id, id, version) \
                 WHERE execution.id = candidate.id \
                   AND execution.job_instance_id = candidate.instance_id \
                   AND execution.version = candidate.version \
                   AND execution.status = ANY($4) \
                   AND execution.updated_at <= to_timestamp($5::double precision / 1000.0) \
                   AND NOT EXISTS ( \
                     SELECT 1 FROM oxide_batch.ob_job_execution child \
                     WHERE child.restart_of_execution_id = execution.id) \
                   AND NOT EXISTS ( \
                     SELECT 1 \
                     FROM oxide_batch.ob_scope_resolution_provenance provenance \
                     LEFT JOIN oxide_batch.ob_step_execution source_step \
                       ON source_step.id = provenance.source_step_execution_id \
                     WHERE provenance.owner_job_execution_id <> execution.id \
                       AND (provenance.source_job_execution_id = execution.id \
                         OR source_step.job_execution_id = execution.id)) \
                   AND NOT EXISTS ( \
                     SELECT 1 \
                     FROM oxide_batch.ob_flow_decision decision \
                     JOIN oxide_batch.ob_step_execution cited \
                       ON cited.id = decision.source_step_execution_id \
                     WHERE cited.job_execution_id = execution.id \
                       AND decision.job_execution_id <> execution.id) \
                   AND NOT EXISTS ( \
                     SELECT 1 FROM oxide_batch.ob_job_fork_lineage lineage \
                     WHERE lineage.source_job_execution_id = execution.id \
                        OR lineage.target_job_execution_id = execution.id \
                        OR lineage.target_job_instance_id = execution.job_instance_id) \
                   AND NOT EXISTS ( \
                     SELECT 1 FROM oxide_batch.ob_nested_job_link link \
                     WHERE link.child_job_execution_id = execution.id) \
                 RETURNING round(extract(epoch FROM execution.updated_at) * 1000000)::bigint AS updated_us",
            )
            .bind(&wave_instances)
            .bind(&wave_ids)
            .bind(&wave_versions)
            .bind(statuses)
            .bind(threshold_ms)
            .fetch_all(&mut **self.transaction()?)
            .await
            {
                Ok(rows) => rows,
                Err(sqlx::Error::Database(db))
                    if matches!(db.code().as_deref(), Some("23001" | "23503")) =>
                {
                    return Err(RepositoryError::RetentionPlanStale);
                }
                Err(_) => return Err(RepositoryError::Unavailable),
            };
            if deleted_rows.len() != wave_ids.len() {
                return Err(RepositoryError::RetentionPlanStale);
            }
            for row in &deleted_rows {
                let updated_us = row
                    .try_get::<i64, _>("updated_us")
                    .map_err(|_| RepositoryError::Unavailable)?;
                max_deleted_updated_us =
                    Some(max_deleted_updated_us.map_or(updated_us, |prev| prev.max(updated_us)));
            }
            job_executions = job_executions
                .saturating_add(u64::try_from(deleted_rows.len()).unwrap_or(u64::MAX));
            remaining = next_remaining;
        }
        // Revalidate execution age after all execution-row lock waits have
        // completed: if the clock regressed while waiting on a row lock,
        // fail closed with RetentionPlanStale so the savepoint rolls back.
        let now_after_delete = self.repository.clock.now();
        let Some(cutoff_after_millis) = purge_cutoff_millis(now_after_delete, minimum_age)? else {
            return Err(RepositoryError::RetentionPlanStale);
        };
        let cutoff_after_micros = cutoff_after_millis
            .checked_mul(1_000)
            .ok_or(RepositoryError::Unavailable)?;
        if max_deleted_updated_us.is_some_and(|updated_us| updated_us > cutoff_after_micros) {
            return Err(RepositoryError::RetentionPlanStale);
        }
        let orphaned_requests = self
            .purge_delete(
                "DELETE FROM oxide_batch.ob_operator_request \
                 WHERE job_execution_id IS NULL AND job_instance_id = ANY($1) \
                   AND NOT EXISTS ( \
                     SELECT 1 FROM oxide_batch.ob_job_execution execution \
                     WHERE execution.job_instance_id \
                       = oxide_batch.ob_operator_request.job_instance_id)",
                instances,
            )
            .await?;
        // Retention audit outlives the instance it protected, so its
        // reference is cleared rather than cascading the row away.
        sqlx::query(
            "UPDATE oxide_batch.ob_retention_action SET job_instance_id = NULL \
             WHERE job_instance_id = ANY($1) AND NOT EXISTS ( \
               SELECT 1 FROM oxide_batch.ob_job_execution execution \
               WHERE execution.job_instance_id \
                 = oxide_batch.ob_retention_action.job_instance_id)",
        )
        .bind(instances)
        .execute(&mut **self.transaction()?)
        .await
        .map_err(|_| RepositoryError::Unavailable)?;
        let job_instances = self
            .purge_delete(
                "DELETE FROM oxide_batch.ob_job_instance WHERE id = ANY($1) \
                 AND NOT EXISTS ( \
                   SELECT 1 FROM oxide_batch.ob_job_execution execution \
                   WHERE execution.job_instance_id = oxide_batch.ob_job_instance.id) \
                 AND NOT EXISTS ( \
                   SELECT 1 FROM oxide_batch.ob_nested_job_link link \
                   WHERE link.parent_job_instance_id = oxide_batch.ob_job_instance.id \
                      OR link.child_job_instance_id = oxide_batch.ob_job_instance.id) \
                 AND NOT EXISTS ( \
                   SELECT 1 FROM oxide_batch.ob_job_fork_lineage lineage \
                   WHERE lineage.target_job_instance_id = oxide_batch.ob_job_instance.id)",
                instances,
            )
            .await?;
        Ok(PurgeCounts::new(
            flow_decisions,
            recovery_decisions,
            operator_requests.saturating_add(orphaned_requests),
            step_partitions,
            step_executions,
            job_executions,
            job_instances,
        ))
    }

    async fn purge_delete(
        &mut self,
        statement: &'static str,
        ids: &[i64],
    ) -> Result<u64, RepositoryError> {
        if ids.is_empty() {
            return Ok(0);
        }
        match sqlx::query(statement)
            .bind(ids)
            .execute(&mut **self.transaction()?)
            .await
        {
            Ok(done) => Ok(done.rows_affected()),
            Err(sqlx::Error::Database(db))
                if matches!(db.code().as_deref(), Some("23001" | "23503")) =>
            {
                Err(RepositoryError::RetentionPlanStale)
            }
            Err(_) => Err(RepositoryError::Unavailable),
        }
    }

    async fn purge_count(
        &mut self,
        statement: &'static str,
        ids: &[i64],
    ) -> Result<u64, RepositoryError> {
        if ids.is_empty() {
            return Ok(0);
        }
        let row = sqlx::query(statement)
            .bind(ids)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
        read_u64(&row, "matched")
    }

    async fn purge_counts(
        &mut self,
        candidates: &[PurgeCandidate],
    ) -> Result<PurgeCounts, RepositoryError> {
        let executions = candidate_execution_ids(candidates)?;
        let instances = candidate_instance_ids(candidates)?;
        let flow_decisions = self
            .purge_count(
                "SELECT count(*) AS matched FROM oxide_batch.ob_flow_decision \
                 WHERE job_execution_id = ANY($1)",
                &executions,
            )
            .await?;
        let recovery_decisions = self
            .purge_count(
                "SELECT count(*) AS matched FROM oxide_batch.ob_recovery_decision \
                 WHERE job_execution_id = ANY($1)",
                &executions,
            )
            .await?;
        let operator_requests = self
            .purge_count(
                "SELECT count(*) AS matched FROM oxide_batch.ob_operator_request \
                 WHERE job_execution_id = ANY($1)",
                &executions,
            )
            .await?;
        let step_partitions = self
            .purge_count(
                "SELECT count(*) AS matched FROM oxide_batch.ob_step_partition \
                 WHERE step_execution_id IN ( \
                   SELECT id FROM oxide_batch.ob_step_execution \
                   WHERE job_execution_id = ANY($1))",
                &executions,
            )
            .await?;
        let step_executions = self
            .purge_count(
                "SELECT count(*) AS matched FROM oxide_batch.ob_step_execution \
                 WHERE job_execution_id = ANY($1)",
                &executions,
            )
            .await?;
        let job_instances = if instances.is_empty() {
            0
        } else {
            let row = sqlx::query(
                "SELECT count(*) AS matched FROM oxide_batch.ob_job_instance instance \
                 WHERE instance.id = ANY($2) AND NOT EXISTS ( \
                   SELECT 1 FROM oxide_batch.ob_job_execution execution \
                   WHERE execution.job_instance_id = instance.id \
                     AND execution.id <> ALL($1))",
            )
            .bind(&executions)
            .bind(&instances)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            read_u64(&row, "matched")?
        };
        Ok(PurgeCounts::new(
            flow_decisions,
            recovery_decisions,
            operator_requests,
            step_partitions,
            step_executions,
            u64::try_from(candidates.len()).unwrap_or(u64::MAX),
            job_instances,
        ))
    }
}

impl RepositoryUnitOfWork for PostgresUnitOfWork<'_> {
    fn fork_lineage<'a>(
        &'a mut self,
        operation_id: &'a OperationId,
    ) -> BoxFuture<'a, Result<Option<ForkLineage>, RepositoryError>> {
        Box::pin(async move {
            let row = sqlx::query(
                "SELECT lineage.operation_id, lineage.source_job_execution_id, \
                 lineage.source_execution_version, lineage.source_definition_digest, \
                 lineage.source_state_digest, lineage.target_job_instance_id, \
                 lineage.target_job_execution_id, lineage.target_parameters_digest, \
                 lineage.fork_transform, \
                 definition.job_name, definition.definition_revision, definition.manifest_format, \
                 definition.manifest_digest, definition.manifest, definition.artifact_identity \
                 FROM oxide_batch.ob_job_fork_lineage lineage \
                 JOIN oxide_batch.ob_job_definition definition \
                   ON definition.id = lineage.target_definition_id \
                 WHERE lineage.operation_id = $1",
            )
            .bind(operation_id.as_str())
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            let Some(row) = row else {
                return Ok(None);
            };
            let target = decode_definition_registration(&row)
                .map_err(|_| RepositoryError::ForkStateCorrupt)?;
            let source_definition_digest = row
                .try_get::<Vec<u8>, _>("source_definition_digest")
                .map_err(|_| RepositoryError::ForkStateCorrupt)?
                .try_into()
                .map_err(|_| RepositoryError::ForkStateCorrupt)?;
            let source_state_digest = row
                .try_get::<Vec<u8>, _>("source_state_digest")
                .map_err(|_| RepositoryError::ForkStateCorrupt)?
                .try_into()
                .map_err(|_| RepositoryError::ForkStateCorrupt)?;
            let target_parameters_digest = row
                .try_get::<Vec<u8>, _>("target_parameters_digest")
                .map_err(|_| RepositoryError::ForkStateCorrupt)?
                .try_into()
                .map_err(|_| RepositoryError::ForkStateCorrupt)?;
            let transform = row
                .try_get::<Option<Json<Value>>, _>("fork_transform")
                .map_err(|_| RepositoryError::ForkStateCorrupt)?
                .map(|json| decode_fork_context_transform(&json.0))
                .transpose()?;
            let lineage = ForkLineage::from_durable(
                OperationId::new(read_text(&row, "operation_id")?)
                    .map_err(|_| RepositoryError::ForkStateCorrupt)?,
                JobExecutionId::new(read_u64(&row, "source_job_execution_id")?)?,
                ExecutionVersion::new(read_u64(&row, "source_execution_version")?),
                source_definition_digest,
                source_state_digest,
                target,
                JobInstanceId::new(read_u64(&row, "target_job_instance_id")?)?,
                JobExecutionId::new(read_u64(&row, "target_job_execution_id")?)?,
                target_parameters_digest,
            )
            .with_context_transform(transform);
            let consistent: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM oxide_batch.ob_job_execution target \
                 JOIN oxide_batch.ob_job_execution source ON source.id = $1 \
                 JOIN oxide_batch.ob_job_definition source_definition \
                   ON source_definition.id = source.definition_id \
                 JOIN oxide_batch.ob_job_definition target_definition \
                   ON target_definition.id = target.definition_id \
                 WHERE target.id = $2 AND target.job_instance_id = $3 \
                   AND target.attempt = 1 AND target.restart_of_execution_id IS NULL \
                   AND target.upgrade_from_definition_id IS NULL \
                   AND source_definition.manifest_digest = $4 \
                   AND target_definition.manifest_digest = $5)",
            )
            .bind(database_id(
                lineage.source_execution_id().get(),
                IdentifierKind::JobExecution,
            )?)
            .bind(database_id(
                lineage.target_execution_id().get(),
                IdentifierKind::JobExecution,
            )?)
            .bind(database_id(
                lineage.target_instance_id().get(),
                IdentifierKind::JobInstance,
            )?)
            .bind(&lineage.source_definition_digest()[..])
            .bind(&lineage.target().definition().manifest_digest()[..])
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if !consistent {
                return Err(RepositoryError::ForkStateCorrupt);
            }
            Ok(Some(lineage))
        })
    }

    fn stage_fork_job_context<'a>(
        &'a mut self,
        target_execution_id: JobExecutionId,
        context: &'a ExecutionContext,
    ) -> BoxFuture<'a, Result<(), RepositoryError>> {
        Box::pin(async move {
            let payload: Value = serde_json::from_slice(
                &context
                    .payload_json()
                    .map_err(|_| RepositoryError::ForkTransformRejected)?,
            )
            .map_err(|_| RepositoryError::ForkTransformRejected)?;
            let schema_version = i32::try_from(context.schema_version().get())
                .map_err(|_| RepositoryError::ForkTransformRejected)?;
            let affected = sqlx::query(
                "UPDATE oxide_batch.ob_job_execution \
                 SET context_format = $2, context_schema = $3, \
                     context_schema_version = $4, context_payload = $5 \
                 WHERE id = $1 AND attempt = 1 AND status = 'STARTING' \
                   AND version = 0 AND restart_of_execution_id IS NULL \
                   AND upgrade_from_definition_id IS NULL \
                   AND context_schema = $6 AND context_payload = '{}'::jsonb",
            )
            .bind(database_id(
                target_execution_id.get(),
                IdentifierKind::JobExecution,
            )?)
            .bind(
                i16::try_from(context.format_version())
                    .map_err(|_| RepositoryError::ForkTransformRejected)?,
            )
            .bind(context.schema_id().as_str())
            .bind(schema_version)
            .bind(Json(payload))
            .bind(DEFAULT_CONTEXT_SCHEMA)
            .execute(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .rows_affected();
            if affected != 1 {
                return Err(RepositoryError::ForkStateCorrupt);
            }
            Ok(())
        })
    }

    fn lock_fork_source(
        &mut self,
        source_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<Option<JobExecution>, RepositoryError>> {
        Box::pin(async move {
            let source_id = database_id(source_execution_id.get(), IdentifierKind::JobExecution)?;
            // Match launch's lock order: instance first, then attempt, then
            // committed steps. A new attempt must not race the latest-source
            // check and step context updates cannot race the snapshot.
            let instance_id: Option<i64> = sqlx::query_scalar(
                "SELECT job_instance_id FROM oxide_batch.ob_job_execution WHERE id = $1",
            )
            .bind(source_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            let Some(instance_id) = instance_id else {
                return Ok(None);
            };
            let instance =
                sqlx::query("SELECT id FROM oxide_batch.ob_job_instance WHERE id = $1 FOR UPDATE")
                    .bind(instance_id)
                    .fetch_optional(&mut **self.transaction()?)
                    .await
                    .map_err(|_| RepositoryError::Unavailable)?;
            if instance.is_none() {
                return Err(RepositoryError::ForkStateCorrupt);
            }
            let attempt = sqlx::query(
                "SELECT id FROM oxide_batch.ob_job_execution \
                 WHERE id = $1 AND job_instance_id = $2 FOR UPDATE",
            )
            .bind(source_id)
            .bind(instance_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if attempt.is_none() {
                return Err(RepositoryError::ForkSourceStale);
            }
            // Lock in deterministic ID order so subsequent state reads in this
            // UoW cannot mix committed versions with in-flight context writes.
            let locked_steps = sqlx::query(
                "SELECT id FROM oxide_batch.ob_step_execution \
                 WHERE job_execution_id = $1 ORDER BY id LIMIT $2 FOR UPDATE",
            )
            .bind(source_id)
            .bind(
                i64::try_from(oxide_batch_repository::MAX_FORK_SOURCE_STEPS + 1)
                    .map_err(|_| RepositoryError::ForkStateCorrupt)?,
            )
            .fetch_all(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if locked_steps.len() > oxide_batch_repository::MAX_FORK_SOURCE_STEPS {
                return Err(RepositoryError::ForkStateCorrupt);
            }
            self.job_execution(source_execution_id).await
        })
    }

    fn fork_source_step_states(
        &mut self,
        source_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<Vec<FlowStepState>, RepositoryError>> {
        Box::pin(async move {
            let source_id = database_id(source_execution_id.get(), IdentifierKind::JobExecution)?;
            let rows = sqlx::query(AssertSqlSafe(durable_step_select(
                "WHERE execution.job_execution_id = $1 ORDER BY execution.id LIMIT $2 FOR UPDATE",
            )))
            .bind(source_id)
            .bind(
                i64::try_from(oxide_batch_repository::MAX_FORK_SOURCE_STEPS + 1)
                    .map_err(|_| RepositoryError::ForkStateCorrupt)?,
            )
            .fetch_all(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if rows.len() > oxide_batch_repository::MAX_FORK_SOURCE_STEPS {
                return Err(RepositoryError::ForkStateCorrupt);
            }
            rows.iter()
                .map(|row| {
                    let node_id = NodeId::new(read_text(row, "step_logical_id")?)
                        .map_err(|_| RepositoryError::ForkStateCorrupt)?;
                    let durable = decode_durable_step_state(row)?;
                    let context = if durable.execution_context.schema_id().as_str()
                        == DEFAULT_CONTEXT_SCHEMA
                    {
                        None
                    } else {
                        Some(durable.execution_context)
                    };
                    Ok(FlowStepState::new(node_id, durable.step_execution, context))
                })
                .collect()
        })
    }

    fn append_fork_lineage<'a>(
        &'a mut self,
        lineage: &'a ForkLineage,
    ) -> BoxFuture<'a, Result<(), RepositoryError>> {
        Box::pin(async move {
            let target_execution_id = database_id(
                lineage.target_execution_id().get(),
                IdentifierKind::JobExecution,
            )?;
            let target_instance_id = database_id(
                lineage.target_instance_id().get(),
                IdentifierKind::JobInstance,
            )?;
            let source_execution_id = database_id(
                lineage.source_execution_id().get(),
                IdentifierKind::JobExecution,
            )?;
            let state = sqlx::query(
                "SELECT job_instance_id, definition_id, attempt, restart_of_execution_id, \
                 upgrade_from_definition_id, context_schema, context_schema_version, \
                 context_payload FROM oxide_batch.ob_job_execution \
                 WHERE id = $1 FOR UPDATE",
            )
            .bind(target_execution_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::ForkStateCorrupt)?;
            let attempt = state
                .try_get::<i32, _>("attempt")
                .map_err(|_| RepositoryError::ForkStateCorrupt)?;
            if attempt != 1
                || state
                    .try_get::<i64, _>("job_instance_id")
                    .map_err(|_| RepositoryError::ForkStateCorrupt)?
                    != target_instance_id
                || state
                    .try_get::<Option<i64>, _>("restart_of_execution_id")
                    .map_err(|_| RepositoryError::ForkStateCorrupt)?
                    .is_some()
                || state
                    .try_get::<Option<i64>, _>("upgrade_from_definition_id")
                    .map_err(|_| RepositoryError::ForkStateCorrupt)?
                    .is_some()
            {
                return Err(RepositoryError::ForkStateCorrupt);
            }
            let durable_context_schema: String = state
                .try_get("context_schema")
                .map_err(|_| RepositoryError::ForkStateCorrupt)?;
            let durable_context_version: i32 = state
                .try_get("context_schema_version")
                .map_err(|_| RepositoryError::ForkStateCorrupt)?;
            let durable_context_payload: Json<Value> = state
                .try_get("context_payload")
                .map_err(|_| RepositoryError::ForkStateCorrupt)?;
            if let Some(transform) = lineage.context_transform() {
                if durable_context_schema != transform.descriptor().target_schema().as_str()
                    || u32::try_from(durable_context_version)
                        .map_err(|_| RepositoryError::ForkStateCorrupt)?
                        != transform.descriptor().target_version().get()
                {
                    return Err(RepositoryError::ForkStateCorrupt);
                }
            } else if durable_context_schema != DEFAULT_CONTEXT_SCHEMA
                || durable_context_payload.0 != json!({})
            {
                return Err(RepositoryError::ForkStateCorrupt);
            }
            let target_parameters = load_execution_parameters(
                &mut **self.transaction()?,
                lineage.target_execution_id(),
            )
            .await
            .map_err(|_| RepositoryError::ForkStateCorrupt)?;
            if &target_parameters.flow_input_digest() != lineage.target_parameters_digest() {
                return Err(RepositoryError::ForkStateCorrupt);
            }
            let definition_id: i64 = state
                .try_get("definition_id")
                .map_err(|_| RepositoryError::ForkStateCorrupt)?;
            let target = sqlx::query(
                "SELECT job_name, definition_revision, manifest_format, manifest_digest, \
                 manifest, artifact_identity FROM oxide_batch.ob_job_definition \
                 WHERE id = $1",
            )
            .bind(definition_id)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            let registered = decode_definition_registration(&target)
                .map_err(|_| RepositoryError::ForkStateCorrupt)?;
            if registered != *lineage.target() {
                return Err(RepositoryError::ForkStateCorrupt);
            }
            let source_digest: Vec<u8> = sqlx::query_scalar(
                "SELECT definition.manifest_digest \
                 FROM oxide_batch.ob_job_execution execution \
                 JOIN oxide_batch.ob_job_definition definition \
                   ON definition.id = execution.definition_id WHERE execution.id = $1",
            )
            .bind(source_execution_id)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::ForkStateCorrupt)?;
            if source_digest != lineage.source_definition_digest().as_slice() {
                return Err(RepositoryError::ForkStateCorrupt);
            }
            sqlx::query(
                "INSERT INTO oxide_batch.ob_job_fork_lineage \
                 (operation_id, source_job_execution_id, source_execution_version, \
                  source_definition_digest, source_state_digest, target_definition_id, \
                  target_job_instance_id, target_job_execution_id, target_parameters_digest, \
                  fork_transform) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
            )
            .bind(lineage.operation_id().as_str())
            .bind(source_execution_id)
            .bind(database_id(
                lineage.source_version().get(),
                IdentifierKind::JobExecution,
            )?)
            .bind(&lineage.source_definition_digest()[..])
            .bind(&lineage.source_state_digest()[..])
            .bind(definition_id)
            .bind(target_instance_id)
            .bind(target_execution_id)
            .bind(&lineage.target_parameters_digest()[..])
            .bind(
                lineage
                    .context_transform()
                    .map(|transform| Json(encode_fork_context_transform(transform))),
            )
            .execute(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::ForkOperationConflict)?;
            Ok(())
        })
    }

    fn register_definition<'a>(
        &'a mut self,
        registration: &'a DefinitionRegistration,
    ) -> BoxFuture<'a, Result<DefinitionRegistration, RepositoryError>> {
        Box::pin(async move {
            let registered_at = self.repository.clock.now();
            let definition_id = ensure_definition(
                &mut **self.transaction()?,
                registration.job_name().as_str(),
                registration.definition(),
                registered_at,
            )
            .await?;
            sqlx::query(
                "UPDATE oxide_batch.ob_job_definition                  SET artifact_identity = $2                  WHERE id = $1 AND artifact_identity IS NULL",
            )
            .bind(definition_id)
            .bind(registration.artifact().as_str())
            .execute(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;

            let row = sqlx::query(
                "SELECT job_name, definition_revision, manifest_format, manifest_digest,                  manifest, artifact_identity                  FROM oxide_batch.ob_job_definition WHERE id = $1",
            )
            .bind(definition_id)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            let durable = decode_definition_registration(&row)?;
            if durable.artifact() != registration.artifact() {
                return Err(RepositoryError::DefinitionArtifactDrift {
                    job_name: registration.job_name().clone(),
                    revision: registration.revision().clone(),
                });
            }
            Ok(durable)
        })
    }

    fn definition<'a>(
        &'a mut self,
        job_name: &'a JobName,
        revision: &'a DefinitionRevision,
    ) -> BoxFuture<'a, Result<Option<DefinitionRegistration>, RepositoryError>> {
        Box::pin(async move {
            let row = sqlx::query(
                "SELECT job_name, definition_revision, manifest_format, manifest_digest,                  manifest, artifact_identity                  FROM oxide_batch.ob_job_definition                  WHERE job_name = $1 AND definition_revision = $2                    AND artifact_identity IS NOT NULL",
            )
            .bind(job_name.as_str())
            .bind(revision.as_str())
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            row.as_ref().map(decode_definition_registration).transpose()
        })
    }

    fn register_definition_upgrade<'a>(
        &'a mut self,
        job_name: &'a JobName,
        upgrade: &'a DefinitionUpgrade,
    ) -> BoxFuture<'a, Result<(), RepositoryError>> {
        Box::pin(async move {
            let registered_at = self.repository.clock.now();
            let from_id = ensure_definition(
                &mut **self.transaction()?,
                job_name.as_str(),
                upgrade.from(),
                registered_at,
            )
            .await?;
            let to_id = ensure_definition(
                &mut **self.transaction()?,
                job_name.as_str(),
                upgrade.to(),
                registered_at,
            )
            .await?;
            let mapping = upgrade
                .step_mapping()
                .iter()
                .map(|(source, target)| {
                    (
                        source.as_str().to_owned(),
                        Value::String(target.as_str().to_owned()),
                    )
                })
                .collect::<Map<String, Value>>();
            let node_mapping = upgrade.revision().map(|_| {
                Value::Object(
                    upgrade
                        .node_mapping()
                        .iter()
                        .map(|(source, target)| {
                            (
                                source.as_str().to_owned(),
                                Value::String(target.as_str().to_owned()),
                            )
                        })
                        .collect(),
                )
            });
            let state_transforms = upgrade.revision().map(|_| {
                Value::Array(
                    upgrade
                        .transforms()
                        .iter()
                        .map(|transform| {
                            json!({
                                "source_node": transform.source_node().as_str(),
                                "target_node": transform.target_node().as_str(),
                                "kind": transform.kind().as_str(),
                                "state_id": transform.state_id().as_str(),
                                "source_schema": transform.source_schema().as_str(),
                                "source_version": transform.source_version().get(),
                                "target_schema": transform.target_schema().as_str(),
                                "target_version": transform.target_version().get(),
                                "revision": transform.revision().as_str(),
                            })
                        })
                        .collect(),
                )
            });
            let node_mapping_json = node_mapping.as_ref().map(Value::to_string);
            let state_transforms_json = state_transforms.as_ref().map(Value::to_string);
            let registered_ms = system_time_millis(registered_at)?;
            sqlx::query(
                "INSERT INTO oxide_batch.ob_definition_upgrade \
                 (from_definition_id, to_definition_id, upgrade_key, step_mapping, \
                  upgrade_revision, node_mapping, state_transforms, registered_at) \
                 VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::jsonb, \
                         to_timestamp($8::double precision / 1000.0)) \
                 ON CONFLICT (from_definition_id, to_definition_id) DO NOTHING",
            )
            .bind(from_id)
            .bind(to_id)
            .bind(upgrade.key().as_str())
            .bind(Json(Value::Object(mapping.clone())))
            .bind(
                upgrade
                    .revision()
                    .map(crate::DefinitionUpgradeRevision::as_str),
            )
            .bind(node_mapping_json.as_deref())
            .bind(state_transforms_json.as_deref())
            .bind(registered_ms)
            .execute(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            let matches: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM oxide_batch.ob_definition_upgrade \
                 WHERE from_definition_id = $1 AND to_definition_id = $2 \
                 AND upgrade_key = $3 AND step_mapping = $4 \
                 AND upgrade_revision IS NOT DISTINCT FROM $5 \
                 AND node_mapping IS NOT DISTINCT FROM $6::jsonb \
                 AND state_transforms IS NOT DISTINCT FROM $7::jsonb)",
            )
            .bind(from_id)
            .bind(to_id)
            .bind(upgrade.key().as_str())
            .bind(Json(Value::Object(mapping)))
            .bind(
                upgrade
                    .revision()
                    .map(crate::DefinitionUpgradeRevision::as_str),
            )
            .bind(node_mapping_json.as_deref())
            .bind(state_transforms_json.as_deref())
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if !matches {
                return Err(RepositoryError::DefinitionUpgradeConflict {
                    job_name: job_name.clone(),
                });
            }
            Ok(())
        })
    }

    fn select_or_create_job_instance<'a>(
        &'a mut self,
        key: &'a JobInstanceKey,
    ) -> BoxFuture<'a, Result<JobInstanceSelection, RepositoryError>> {
        Box::pin(async move {
            let encoded = encode_identifying_parameters(key)?;
            let instance_key = key.digest();
            let created_ms = system_time_millis(self.repository.clock.now())?;
            let inserted = sqlx::query(
                "INSERT INTO oxide_batch.ob_job_instance \
                 (job_name, instance_key, identifying_parameters, created_at) \
                 VALUES ($1, $2, $3, to_timestamp($4::double precision / 1000.0)) \
                 ON CONFLICT (job_name, instance_key) DO NOTHING \
                 RETURNING id, job_name, identifying_parameters",
            )
            .bind(key.job_name().as_str())
            .bind(&instance_key[..])
            .bind(Json(encoded))
            .bind(created_ms)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;

            if let Some(row) = inserted {
                return Ok(JobInstanceSelection::Created(decode_job_instance(&row)?));
            }

            let row = sqlx::query(
                "SELECT id, job_name, identifying_parameters \
                 FROM oxide_batch.ob_job_instance \
                 WHERE job_name = $1 AND instance_key = $2",
            )
            .bind(key.job_name().as_str())
            .bind(&instance_key[..])
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            Ok(JobInstanceSelection::Existing(decode_job_instance(&row)?))
        })
    }

    #[allow(clippy::too_many_lines)]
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
            let instance_database_id =
                database_id(job_instance_id.get(), IdentifierKind::JobInstance)?;
            let instance = sqlx::query(
                "SELECT job_name, identifying_parameters \
                 FROM oxide_batch.ob_job_instance WHERE id = $1 FOR UPDATE",
            )
            .bind(instance_database_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::JobInstanceNotFound {
                id: job_instance_id,
            })?;

            let latest = sqlx::query(AssertSqlSafe(job_execution_select(
                "WHERE execution.job_instance_id = $1 ORDER BY execution.attempt DESC LIMIT 1",
            )))
            .bind(instance_database_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .map(|row| decode_job_execution(&row))
            .transpose()?;

            if let Some(execution) = &latest {
                match execution.metadata().status() {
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
                            execution_id: execution.id(),
                            status,
                        });
                    }
                }
            }

            let job_name: String = instance
                .try_get("job_name")
                .map_err(|_| RepositoryError::Unavailable)?;
            let parameters: Json<Value> = if let Some(previous) = &latest {
                sqlx::query_scalar(
                    "SELECT parameters FROM oxide_batch.ob_job_execution WHERE id = $1",
                )
                .bind(database_id(
                    previous.id().get(),
                    IdentifierKind::JobExecution,
                )?)
                .fetch_one(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?
            } else {
                instance
                    .try_get("identifying_parameters")
                    .map_err(|_| RepositoryError::Unavailable)?
            };
            let registered_at = self.repository.clock.now();
            let definition_id = ensure_definition(
                &mut **self.transaction()?,
                &job_name,
                &definition,
                registered_at,
            )
            .await?;
            let mut upgrade_from = None;
            let mut upgrade_seed = None;
            if let Some(previous) = &latest {
                let previous_definition_id: i64 = sqlx::query_scalar(
                    "SELECT definition_id FROM oxide_batch.ob_job_execution WHERE id = $1",
                )
                .bind(database_id(
                    previous.id().get(),
                    IdentifierKind::JobExecution,
                )?)
                .fetch_one(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
                if previous_definition_id != definition_id {
                    let selected = selected_upgrade.as_ref().ok_or(
                        RepositoryError::IncompatibleDefinition {
                            instance_id: job_instance_id,
                        },
                    )?;
                    let previous_definition =
                        load_execution_definition(&mut **self.transaction()?, previous.id())
                            .await
                            .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
                    if selected.upgrade().from() != &previous_definition
                        || selected.upgrade().to() != &definition
                        || !registered_upgrade_matches(
                            &mut **self.transaction()?,
                            previous_definition_id,
                            definition_id,
                            selected.upgrade(),
                        )
                        .await?
                    {
                        return Err(RepositoryError::IncompatibleDefinition {
                            instance_id: job_instance_id,
                        });
                    }
                    upgrade_seed = Some(
                        build_postgres_upgrade_seed(
                            &mut **self.transaction()?,
                            job_instance_id,
                            previous.id(),
                            selected,
                        )
                        .await?,
                    );
                    upgrade_from = Some(previous_definition_id);
                } else if selected_upgrade.is_some() {
                    return Err(RepositoryError::IncompatibleDefinition {
                        instance_id: job_instance_id,
                    });
                }
            } else if selected_upgrade.is_some() {
                return Err(RepositoryError::IncompatibleDefinition {
                    instance_id: job_instance_id,
                });
            }
            let attempt: i32 = sqlx::query_scalar(
                "SELECT COALESCE(MAX(attempt), 0) + 1 \
                 FROM oxide_batch.ob_job_execution WHERE job_instance_id = $1",
            )
            .bind(instance_database_id)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            let restart_of = latest
                .as_ref()
                .map(|execution| database_id(execution.id().get(), IdentifierKind::JobExecution))
                .transpose()?;
            let created_at = self.repository.clock.now();
            let created_ms = system_time_millis(created_at)?;
            let context = Json(json!({}));
            let id: i64 = sqlx::query_scalar(
                "INSERT INTO oxide_batch.ob_job_execution \
                 (job_instance_id, definition_id, upgrade_from_definition_id, \
                  restart_of_execution_id, attempt, upgrade_seed, \
                  status, exit_code, parameters, context_format, context_schema, \
                  context_schema_version, context_payload, created_at, updated_at, version) \
                 VALUES ($1, $2, $3, $4, $5, $6, 'STARTING', 'UNKNOWN', $7, 1, $8, 1, $9, \
                  to_timestamp($10::double precision / 1000.0), \
                  to_timestamp($10::double precision / 1000.0), 0) \
                 RETURNING id",
            )
            .bind(instance_database_id)
            .bind(definition_id)
            .bind(upgrade_from)
            .bind(restart_of)
            .bind(attempt)
            .bind(upgrade_seed.as_ref().map(|seed| Json(seed.clone())))
            .bind(parameters)
            .bind(DEFAULT_CONTEXT_SCHEMA)
            .bind(context)
            .bind(created_ms)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if let Some(seed) = upgrade_seed.as_ref() {
                let job_scope = seed
                    .get("job_scope")
                    .and_then(Value::as_array)
                    .ok_or(RepositoryError::DefinitionUpgradeFailed)?;
                materialize_upgrade_job_scope(&mut **self.transaction()?, id, job_scope).await?;
            }
            let id_value =
                JobExecutionId::new(u64::try_from(id).map_err(|_| RepositoryError::Unavailable)?)?;
            if upgrade_from.is_none()
                && let Some(previous) = &latest
            {
                super::scope_postgres::copy_forward_job_scope_resolution_provenance(
                    &mut **self.transaction()?,
                    previous.id(),
                    id_value,
                )
                .await?;
            }
            Ok(JobExecution::new(
                id_value,
                job_instance_id,
                super::millisecond_starting_metadata(created_at)?,
            ))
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
            store_execution_parameters(&mut **self.transaction()?, execution.id(), parameters)
                .await
                .map_err(|error| match error {
                    RepositoryError::NestedJobStateCorrupt => {
                        RepositoryError::ScopeResolutionStateCorrupt
                    }
                    other => other,
                })?;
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
            store_execution_parameters(&mut **self.transaction()?, execution.id(), parameters)
                .await
                .map_err(|error| match error {
                    RepositoryError::NestedJobStateCorrupt => {
                        RepositoryError::ScopeResolutionStateCorrupt
                    }
                    other => other,
                })?;
            Ok(execution)
        })
    }

    fn job_execution_parameters(
        &mut self,
        job_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<JobParameters, RepositoryError>> {
        Box::pin(async move {
            load_execution_parameters(&mut **self.transaction()?, job_execution_id)
                .await
                .map_err(|error| match error {
                    RepositoryError::NestedJobStateCorrupt => {
                        RepositoryError::ScopeResolutionStateCorrupt
                    }
                    other => other,
                })
        })
    }

    fn scope_execution_definition(
        &mut self,
        job_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<DefinitionIdentity, RepositoryError>> {
        Box::pin(async move {
            load_execution_definition(&mut **self.transaction()?, job_execution_id)
                .await
                .map_err(|error| match error {
                    RepositoryError::NestedJobStateCorrupt => {
                        RepositoryError::ScopeResolutionStateCorrupt
                    }
                    other => other,
                })
        })
    }

    fn scope_execution_attempt(
        &mut self,
        job_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<std::num::NonZeroU64, RepositoryError>> {
        Box::pin(async move {
            let raw: i32 = sqlx::query_scalar(
                "SELECT attempt FROM oxide_batch.ob_job_execution WHERE id = $1",
            )
            .bind(database_id(
                job_execution_id.get(),
                IdentifierKind::JobExecution,
            )?)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::JobExecutionNotFound {
                id: job_execution_id,
            })?;
            let ordinal = u64::try_from(raw)
                .ok()
                .and_then(std::num::NonZeroU64::new)
                .ok_or(RepositoryError::ScopeResolutionStateCorrupt)?;
            Ok(ordinal)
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
            super::scope_postgres::load_scope_resolution_provenance(
                &mut **self.transaction()?,
                scope,
                component,
                owner_job_execution_id,
                owner_step_execution_id,
            )
            .await
        })
    }

    fn store_scope_resolution_provenance<'a>(
        &'a mut self,
        entries: &'a [ScopeResolutionProvenance],
    ) -> BoxFuture<'a, Result<(), RepositoryError>> {
        Box::pin(async move {
            super::scope_postgres::store_scope_resolution_provenance(
                &mut **self.transaction()?,
                entries,
            )
            .await
        })
    }

    #[allow(
        clippy::too_many_lines,
        reason = "strict restart copy and transformed-seed materialization remain visible in one transaction"
    )]
    fn create_step_execution<'a>(
        &'a mut self,
        job_execution_id: JobExecutionId,
        step_name: &'a StepName,
    ) -> BoxFuture<'a, Result<StepExecution, RepositoryError>> {
        Box::pin(async move {
            let job_id = database_id(job_execution_id.get(), IdentifierKind::JobExecution)?;
            let execution_row = sqlx::query(
                "SELECT restart_of_execution_id, upgrade_from_definition_id, upgrade_seed \
                 FROM oxide_batch.ob_job_execution WHERE id = $1",
            )
            .bind(job_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::JobExecutionNotFound {
                id: job_execution_id,
            })?;
            let restart_source = execution_row
                .try_get::<Option<i64>, _>("restart_of_execution_id")
                .map_err(|_| RepositoryError::Unavailable)?;
            let upgraded = execution_row
                .try_get::<Option<i64>, _>("upgrade_from_definition_id")
                .map_err(|_| RepositoryError::Unavailable)?
                .is_some();
            let seed_present = execution_row
                .try_get::<Option<Json<Value>>, _>("upgrade_seed")
                .map_err(|_| RepositoryError::Unavailable)?
                .is_some();
            if upgraded && !seed_present {
                return Err(RepositoryError::InvalidDefinitionUpgrade {
                    execution_id: job_execution_id,
                });
            }

            let created_at = self.repository.clock.now();
            let created_ms = system_time_millis(created_at)?;
            let node_id = NodeId::new(step_name.as_str())
                .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;

            let (id, strict_source) = if upgraded {
                let seed = upgrade_seed_node(&mut **self.transaction()?, job_id, &node_id).await?;
                if let Some(seed) = seed.as_ref() {
                    validate_upgrade_seed_scope_sources(
                        &mut **self.transaction()?,
                        job_id,
                        &node_id,
                        seed,
                    )
                    .await?;
                }
                let id = match seed.as_ref() {
                    Some(seed) => {
                        insert_step_from_upgrade_seed(
                            &mut **self.transaction()?,
                            job_id,
                            step_name,
                            &node_id,
                            seed,
                            created_ms,
                        )
                        .await?
                    }
                    None => {
                        fresh_step_execution(
                            &mut **self.transaction()?,
                            job_id,
                            step_name,
                            &node_id,
                            created_ms,
                        )
                        .await?
                    }
                };
                if let Some(seed) = seed.as_ref() {
                    materialize_upgrade_seed_children(
                        &mut **self.transaction()?,
                        id,
                        seed,
                        created_ms,
                    )
                    .await?;
                }
                (id, None)
            } else if let Some(source_job_id) = restart_source {
                let source_id: Option<i64> = sqlx::query_scalar(
                    "SELECT source.id FROM oxide_batch.ob_step_execution source \
                     WHERE source.job_execution_id = $1 AND source.step_name = $2 \
                     ORDER BY source.id DESC LIMIT 1",
                )
                .bind(source_job_id)
                .bind(step_name.as_str())
                .fetch_optional(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
                let source_id = source_id.ok_or(RepositoryError::RestartStateNotFound {
                    execution_id: job_execution_id,
                    step_name: step_name.clone(),
                })?;
                let id: i64 = sqlx::query_scalar(
                    "INSERT INTO oxide_batch.ob_step_execution \
                     (job_execution_id, step_name, step_logical_id, status, exit_code, \
                      read_count, processed_count, write_count, filter_count, commit_count, \
                      rollback_count, checkpoint_format, checkpoint_schema, \
                      checkpoint_schema_version, checkpoint_payload, context_format, \
                      context_schema, context_schema_version, context_payload, \
                      read_retry_count, process_retry_count, write_retry_count, \
                      read_skip_count, process_skip_count, write_skip_count, \
                      no_rollback_count, fault_state_format, fault_state_schema, \
                      fault_state_schema_version, fault_state_payload, fault_state_checksum, \
                      created_at, updated_at, version) \
                     SELECT $1, $2, $2, 'STARTING', 'UNKNOWN', source.read_count, \
                      source.processed_count, source.write_count, source.filter_count, \
                      source.commit_count, source.rollback_count, source.checkpoint_format, \
                      source.checkpoint_schema, source.checkpoint_schema_version, \
                      source.checkpoint_payload, source.context_format, source.context_schema, \
                      source.context_schema_version, source.context_payload, \
                      source.read_retry_count, source.process_retry_count, \
                      source.write_retry_count, source.read_skip_count, \
                      source.process_skip_count, source.write_skip_count, \
                      source.no_rollback_count, source.fault_state_format, \
                      source.fault_state_schema, source.fault_state_schema_version, \
                      source.fault_state_payload, source.fault_state_checksum, \
                      to_timestamp($3::double precision / 1000.0), \
                      to_timestamp($3::double precision / 1000.0), 0 \
                     FROM oxide_batch.ob_step_execution source WHERE source.id = $4 \
                     RETURNING id",
                )
                .bind(job_id)
                .bind(step_name.as_str())
                .bind(created_ms)
                .bind(source_id)
                .fetch_one(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
                (id, Some(source_id))
            } else {
                (
                    fresh_step_execution(
                        &mut **self.transaction()?,
                        job_id,
                        step_name,
                        &node_id,
                        created_ms,
                    )
                    .await?,
                    None,
                )
            };

            let id_value =
                StepExecutionId::new(u64::try_from(id).map_err(|_| RepositoryError::Unavailable)?)?;
            if let Some(source_step_execution_id) = strict_source {
                copy_forward_component_state(
                    &mut **self.transaction()?,
                    source_step_execution_id,
                    id,
                )
                .await?;
                let source_step_id = StepExecutionId::new(
                    u64::try_from(source_step_execution_id)
                        .map_err(|_| RepositoryError::Unavailable)?,
                )?;
                super::scope_postgres::copy_forward_step_scope_resolution_provenance(
                    &mut **self.transaction()?,
                    source_step_id,
                    job_execution_id,
                    id_value,
                )
                .await?;
            }
            self.step_execution(id_value)
                .await?
                .ok_or(RepositoryError::StepExecutionNotFound { id: id_value })
        })
    }

    #[allow(
        clippy::too_many_lines,
        reason = "the instance lock, start-limit check, and strict-or-upgraded state insert form one visible atomic rule"
    )]
    fn create_flow_step_execution<'a>(
        &'a mut self,
        job_execution_id: JobExecutionId,
        step_name: &'a StepName,
        node_id: &'a NodeId,
        start_limit: StartLimit,
    ) -> BoxFuture<'a, Result<StepExecution, RepositoryError>> {
        Box::pin(async move {
            let job_id = database_id(job_execution_id.get(), IdentifierKind::JobExecution)?;
            let execution_row = sqlx::query(
                "SELECT job_instance_id, upgrade_from_definition_id, upgrade_seed \
                 FROM oxide_batch.ob_job_execution WHERE id = $1",
            )
            .bind(job_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::JobExecutionNotFound {
                id: job_execution_id,
            })?;
            let instance_id = execution_row
                .try_get::<i64, _>("job_instance_id")
                .map_err(|_| RepositoryError::Unavailable)?;
            let upgraded = execution_row
                .try_get::<Option<i64>, _>("upgrade_from_definition_id")
                .map_err(|_| RepositoryError::Unavailable)?
                .is_some();
            let seed_present = execution_row
                .try_get::<Option<Json<Value>>, _>("upgrade_seed")
                .map_err(|_| RepositoryError::Unavailable)?
                .is_some();
            if upgraded && !seed_present {
                return Err(RepositoryError::InvalidDefinitionUpgrade {
                    execution_id: job_execution_id,
                });
            }

            sqlx::query("SELECT id FROM oxide_batch.ob_job_instance WHERE id = $1 FOR UPDATE")
                .bind(instance_id)
                .fetch_one(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
            let starts: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM oxide_batch.ob_step_execution step \
                 JOIN oxide_batch.ob_job_execution job ON job.id = step.job_execution_id \
                 WHERE job.job_instance_id = $1 AND step.step_logical_id = $2",
            )
            .bind(instance_id)
            .bind(node_id.as_str())
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if u64::try_from(starts).map_err(|_| RepositoryError::FlowStateCorrupt)?
                >= u64::from(start_limit.get())
            {
                return Err(RepositoryError::StartLimitExceeded {
                    instance_id: JobInstanceId::new(
                        u64::try_from(instance_id)
                            .map_err(|_| RepositoryError::FlowStateCorrupt)?,
                    )?,
                    node_id: node_id.clone(),
                    limit: start_limit,
                });
            }

            let created_ms = system_time_millis(self.repository.clock.now())?;
            let (id, strict_source) = if upgraded {
                let seed = upgrade_seed_node(&mut **self.transaction()?, job_id, node_id).await?;
                if let Some(seed) = seed.as_ref() {
                    validate_upgrade_seed_scope_sources(
                        &mut **self.transaction()?,
                        job_id,
                        node_id,
                        seed,
                    )
                    .await?;
                }
                let id = match seed.as_ref() {
                    Some(seed) => {
                        insert_step_from_upgrade_seed(
                            &mut **self.transaction()?,
                            job_id,
                            step_name,
                            node_id,
                            seed,
                            created_ms,
                        )
                        .await?
                    }
                    None => {
                        fresh_step_execution(
                            &mut **self.transaction()?,
                            job_id,
                            step_name,
                            node_id,
                            created_ms,
                        )
                        .await?
                    }
                };
                if let Some(seed) = seed.as_ref() {
                    materialize_upgrade_seed_children(
                        &mut **self.transaction()?,
                        id,
                        seed,
                        created_ms,
                    )
                    .await?;
                }
                (id, None)
            } else {
                let source_id: Option<i64> = sqlx::query_scalar(
                    "SELECT step.id FROM oxide_batch.ob_step_execution step \
                     JOIN oxide_batch.ob_job_execution job ON job.id = step.job_execution_id \
                     WHERE job.job_instance_id = $1 AND step.step_logical_id = $2 \
                     ORDER BY job.attempt DESC, step.id DESC LIMIT 1",
                )
                .bind(instance_id)
                .bind(node_id.as_str())
                .fetch_optional(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
                if let Some(source_id) = source_id {
                    let id: i64 = sqlx::query_scalar(
                        "INSERT INTO oxide_batch.ob_step_execution \
                         (job_execution_id, step_name, step_logical_id, status, exit_code, \
                          read_count, processed_count, write_count, filter_count, commit_count, \
                          rollback_count, checkpoint_format, checkpoint_schema, \
                          checkpoint_schema_version, checkpoint_payload, context_format, \
                          context_schema, context_schema_version, context_payload, \
                          read_retry_count, process_retry_count, write_retry_count, \
                          read_skip_count, process_skip_count, write_skip_count, \
                          no_rollback_count, fault_state_format, fault_state_schema, \
                          fault_state_schema_version, fault_state_payload, fault_state_checksum, \
                          created_at, updated_at, version) \
                         SELECT $1, $2, $3, 'STARTING', 'UNKNOWN', source.read_count, \
                          source.processed_count, source.write_count, source.filter_count, \
                          source.commit_count, source.rollback_count, source.checkpoint_format, \
                          source.checkpoint_schema, source.checkpoint_schema_version, \
                          source.checkpoint_payload, source.context_format, source.context_schema, \
                          source.context_schema_version, source.context_payload, \
                          source.read_retry_count, source.process_retry_count, \
                          source.write_retry_count, source.read_skip_count, \
                          source.process_skip_count, source.write_skip_count, \
                          source.no_rollback_count, source.fault_state_format, \
                          source.fault_state_schema, source.fault_state_schema_version, \
                          source.fault_state_payload, source.fault_state_checksum, \
                          to_timestamp($4::double precision / 1000.0), \
                          to_timestamp($4::double precision / 1000.0), 0 \
                         FROM oxide_batch.ob_step_execution source WHERE source.id = $5 \
                         RETURNING id",
                    )
                    .bind(job_id)
                    .bind(step_name.as_str())
                    .bind(node_id.as_str())
                    .bind(created_ms)
                    .bind(source_id)
                    .fetch_one(&mut **self.transaction()?)
                    .await
                    .map_err(|_| RepositoryError::ConcurrentModification)?;
                    (id, Some(source_id))
                } else {
                    (
                        fresh_step_execution(
                            &mut **self.transaction()?,
                            job_id,
                            step_name,
                            node_id,
                            created_ms,
                        )
                        .await?,
                        None,
                    )
                }
            };

            let id = StepExecutionId::new(
                u64::try_from(id).map_err(|_| RepositoryError::FlowStateCorrupt)?,
            )?;
            if let Some(source_id) = strict_source {
                copy_forward_component_state(
                    &mut **self.transaction()?,
                    source_id,
                    i64::try_from(id.get()).map_err(|_| RepositoryError::FlowStateCorrupt)?,
                )
                .await?;
                let source_step_id = StepExecutionId::new(
                    u64::try_from(source_id).map_err(|_| RepositoryError::FlowStateCorrupt)?,
                )?;
                super::scope_postgres::copy_forward_step_scope_resolution_provenance(
                    &mut **self.transaction()?,
                    source_step_id,
                    job_execution_id,
                    id,
                )
                .await?;
            }
            self.step_execution(id)
                .await?
                .ok_or(RepositoryError::StepExecutionNotFound { id })
        })
    }

    fn transition_job_execution(
        &mut self,
        id: JobExecutionId,
        expected_version: ExecutionVersion,
        transition: LifecycleTransition,
    ) -> BoxFuture<'_, Result<JobExecution, RepositoryError>> {
        Box::pin(async move {
            let mut execution = self
                .job_execution(id)
                .await?
                .ok_or(RepositoryError::JobExecutionNotFound { id })?;
            execution.transition(expected_version, transition)?;
            let execution = super::millisecond_job_execution(&execution)?;
            let affected = update_job_execution(
                &mut **self.transaction()?,
                &execution,
                transition.transitioned_at(),
                expected_version,
            )
            .await?;
            if affected != 1 {
                return Err(self.classify_job_cas(id, expected_version).await);
            }
            Ok(execution)
        })
    }

    fn enrich_job_exit_status<'a>(
        &'a mut self,
        id: JobExecutionId,
        expected_version: ExecutionVersion,
        exit_status: &'a ExitStatus,
    ) -> BoxFuture<'a, Result<JobExecution, RepositoryError>> {
        Box::pin(async move {
            let mut execution = self
                .job_execution(id)
                .await?
                .ok_or(RepositoryError::JobExecutionNotFound { id })?;
            execution.enrich_exit_status(expected_version, exit_status.clone())?;
            let updated_at = self.repository.clock.now();
            let affected = update_job_execution(
                &mut **self.transaction()?,
                &execution,
                updated_at,
                expected_version,
            )
            .await?;
            if affected != 1 {
                return Err(self.classify_job_cas(id, expected_version).await);
            }
            Ok(execution)
        })
    }

    fn transition_step_execution(
        &mut self,
        id: StepExecutionId,
        expected_version: ExecutionVersion,
        transition: LifecycleTransition,
    ) -> BoxFuture<'_, Result<StepExecution, RepositoryError>> {
        Box::pin(async move {
            let mut execution = self
                .step_execution(id)
                .await?
                .ok_or(RepositoryError::StepExecutionNotFound { id })?;
            execution.transition(expected_version, transition)?;
            let execution = super::millisecond_step_execution(&execution)?;
            let affected = update_step_execution(
                &mut **self.transaction()?,
                &execution,
                transition.transitioned_at(),
                expected_version,
            )
            .await?;
            if affected != 1 {
                return Err(self.classify_step_cas(id, expected_version).await);
            }
            Ok(execution)
        })
    }

    fn enrich_step_exit_status<'a>(
        &'a mut self,
        id: StepExecutionId,
        expected_version: ExecutionVersion,
        exit_status: &'a ExitStatus,
    ) -> BoxFuture<'a, Result<StepExecution, RepositoryError>> {
        Box::pin(async move {
            let mut execution = self
                .step_execution(id)
                .await?
                .ok_or(RepositoryError::StepExecutionNotFound { id })?;
            execution.enrich_exit_status(expected_version, exit_status.clone())?;
            let updated_at = self.repository.clock.now();
            let affected = update_step_execution(
                &mut **self.transaction()?,
                &execution,
                updated_at,
                expected_version,
            )
            .await?;
            if affected != 1 {
                return Err(self.classify_step_cas(id, expected_version).await);
            }
            Ok(execution)
        })
    }

    fn commit_step_execution_context<'a>(
        &'a mut self,
        id: StepExecutionId,
        expected_version: ExecutionVersion,
        context: &'a ExecutionContext,
    ) -> BoxFuture<'a, Result<StepExecution, RepositoryError>> {
        Box::pin(async move {
            let current = self
                .step_execution(id)
                .await?
                .ok_or(RepositoryError::StepExecutionNotFound { id })?;
            if current.version() != expected_version {
                return Err(RepositoryError::Lifecycle(LifecycleError::StaleVersion {
                    expected: expected_version,
                    actual: current.version(),
                }));
            }
            if current.metadata().status() != BatchStatus::Started {
                return Err(RepositoryError::FlowStateCorrupt);
            }
            let payload: Value = serde_json::from_slice(
                &context
                    .payload_json()
                    .map_err(|_| RepositoryError::FlowStateCorrupt)?,
            )
            .map_err(|_| RepositoryError::FlowStateCorrupt)?;
            let next_version = expected_version.next()?;
            let updated_at = system_time_millis(self.repository.clock.now())?;
            let affected = sqlx::query(
                "UPDATE oxide_batch.ob_step_execution SET \
                 context_format = $1, context_schema = $2, context_schema_version = $3, \
                 context_payload = $4, updated_at = to_timestamp($5::double precision / 1000.0), \
                 version = $6 WHERE id = $7 AND version = $8 AND status = 'STARTED'",
            )
            .bind(
                i16::try_from(context.format_version())
                    .map_err(|_| RepositoryError::FlowStateCorrupt)?,
            )
            .bind(context.schema_id().as_str())
            .bind(
                i32::try_from(context.schema_version().get())
                    .map_err(|_| RepositoryError::FlowStateCorrupt)?,
            )
            .bind(Json(payload))
            .bind(updated_at)
            .bind(database_version(next_version)?)
            .bind(database_id(id.get(), IdentifierKind::StepExecution)?)
            .bind(database_version(expected_version)?)
            .execute(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if affected.rows_affected() != 1 {
                return Err(self.classify_step_cas(id, expected_version).await);
            }
            self.step_execution(id)
                .await?
                .ok_or(RepositoryError::StepExecutionNotFound { id })
        })
    }

    fn find_job_instance<'a>(
        &'a mut self,
        key: &'a JobInstanceKey,
    ) -> BoxFuture<'a, Result<Option<JobInstance>, RepositoryError>> {
        Box::pin(async move {
            let digest = key.digest();
            let row = sqlx::query(
                "SELECT id, job_name, identifying_parameters \
                 FROM oxide_batch.ob_job_instance \
                 WHERE job_name = $1 AND instance_key = $2",
            )
            .bind(key.job_name().as_str())
            .bind(&digest[..])
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            row.map(|row| decode_job_instance(&row)).transpose()
        })
    }

    fn get_job_instance(
        &mut self,
        id: JobInstanceId,
    ) -> BoxFuture<'_, Result<Option<JobInstance>, RepositoryError>> {
        Box::pin(async move {
            let id = database_id(id.get(), IdentifierKind::JobInstance)?;
            let row = sqlx::query(
                "SELECT id, job_name, identifying_parameters \
                 FROM oxide_batch.ob_job_instance WHERE id = $1",
            )
            .bind(id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            row.map(|row| decode_job_instance(&row)).transpose()
        })
    }

    fn get_job_execution(
        &mut self,
        id: JobExecutionId,
    ) -> BoxFuture<'_, Result<Option<JobExecution>, RepositoryError>> {
        Box::pin(async move { self.job_execution(id).await })
    }

    fn latest_job_execution(
        &mut self,
        job_instance_id: JobInstanceId,
    ) -> BoxFuture<'_, Result<Option<JobExecution>, RepositoryError>> {
        Box::pin(async move {
            let instance_id = database_id(job_instance_id.get(), IdentifierKind::JobInstance)?;
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM oxide_batch.ob_job_instance WHERE id = $1)",
            )
            .bind(instance_id)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if !exists {
                return Err(RepositoryError::JobInstanceNotFound {
                    id: job_instance_id,
                });
            }
            let row = sqlx::query(AssertSqlSafe(job_execution_select(
                "WHERE execution.job_instance_id = $1 ORDER BY execution.attempt DESC LIMIT 1",
            )))
            .bind(instance_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            row.map(|row| decode_job_execution(&row)).transpose()
        })
    }

    fn job_execution_attempt(
        &mut self,
        job_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<std::num::NonZeroU64, RepositoryError>> {
        Box::pin(async move {
            let raw: i32 = sqlx::query_scalar(
                "SELECT attempt FROM oxide_batch.ob_job_execution WHERE id = $1",
            )
            .bind(database_id(
                job_execution_id.get(),
                IdentifierKind::JobExecution,
            )?)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::JobExecutionNotFound {
                id: job_execution_id,
            })?;
            u64::try_from(raw)
                .ok()
                .and_then(std::num::NonZeroU64::new)
                .ok_or(RepositoryError::Unavailable)
        })
    }

    fn get_step_execution(
        &mut self,
        id: StepExecutionId,
    ) -> BoxFuture<'_, Result<Option<StepExecution>, RepositoryError>> {
        Box::pin(async move { self.step_execution(id).await })
    }

    fn flow_step_execution<'a>(
        &'a mut self,
        job_execution_id: JobExecutionId,
        node_id: &'a NodeId,
    ) -> BoxFuture<'a, Result<Option<StepExecution>, RepositoryError>> {
        Box::pin(async move {
            if self.job_execution(job_execution_id).await?.is_none() {
                return Err(RepositoryError::JobExecutionNotFound {
                    id: job_execution_id,
                });
            }
            let row = sqlx::query(AssertSqlSafe(step_execution_select(
                "WHERE execution.job_execution_id = $1 AND execution.step_logical_id = $2 LIMIT 1",
            )))
            .bind(database_id(
                job_execution_id.get(),
                IdentifierKind::JobExecution,
            )?)
            .bind(node_id.as_str())
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            row.map(|row| decode_step_execution(&row)).transpose()
        })
    }

    fn latest_flow_step<'a>(
        &'a mut self,
        job_instance_id: JobInstanceId,
        node_id: &'a NodeId,
    ) -> BoxFuture<'a, Result<Option<FlowStepState>, RepositoryError>> {
        Box::pin(async move {
            let instance_id = database_id(job_instance_id.get(), IdentifierKind::JobInstance)?;
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM oxide_batch.ob_job_instance WHERE id = $1)",
            )
            .bind(instance_id)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if !exists {
                return Err(RepositoryError::JobInstanceNotFound {
                    id: job_instance_id,
                });
            }

            let boundary = sqlx::query(
                "SELECT flow_job.id, flow_job.upgrade_seed, \
                   (SELECT step.id FROM oxide_batch.ob_step_execution step \
                    WHERE step.job_execution_id = flow_job.id AND step.step_logical_id = $2 \
                    ORDER BY step.id DESC LIMIT 1) AS target_step_id \
                 FROM oxide_batch.ob_job_execution flow_job \
                 WHERE flow_job.job_instance_id = $1 \
                   AND (flow_job.upgrade_seed IS NOT NULL OR EXISTS( \
                     SELECT 1 FROM oxide_batch.ob_step_execution step \
                     WHERE step.job_execution_id = flow_job.id AND step.step_logical_id = $2)) \
                 ORDER BY flow_job.attempt DESC LIMIT 1",
            )
            .bind(instance_id)
            .bind(node_id.as_str())
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;

            let Some(boundary) = boundary else {
                return Ok(None);
            };
            if let Some(step_id) = boundary
                .try_get::<Option<i64>, _>("target_step_id")
                .map_err(|_| RepositoryError::Unavailable)?
            {
                let row = sqlx::query(AssertSqlSafe(durable_step_select(
                    "WHERE execution.id = $1",
                )))
                .bind(step_id)
                .fetch_one(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
                let durable = decode_durable_step_state(&row)?;
                let context =
                    if durable.execution_context.schema_id().as_str() == DEFAULT_CONTEXT_SCHEMA {
                        None
                    } else {
                        Some(durable.execution_context)
                    };
                return Ok(Some(FlowStepState::new(
                    node_id.clone(),
                    durable.step_execution,
                    context,
                )));
            }

            let Some(Json(seed)) = boundary
                .try_get::<Option<Json<Value>>, _>("upgrade_seed")
                .map_err(|_| RepositoryError::Unavailable)?
            else {
                return Ok(None);
            };
            let Some(node_seed) = seed
                .get("nodes")
                .and_then(Value::as_object)
                .and_then(|nodes| nodes.get(node_id.as_str()))
            else {
                return Ok(None);
            };
            let source_id = node_seed
                .get("source_step_execution_id")
                .and_then(Value::as_u64)
                .ok_or(RepositoryError::DefinitionUpgradeFailed)?;
            let row = sqlx::query(AssertSqlSafe(durable_step_select(
                "WHERE execution.id = $1",
            )))
            .bind(database_id(source_id, IdentifierKind::StepExecution)?)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::DefinitionUpgradeFailed)?;
            let source = decode_durable_step_state(&row)?;
            let context = context_from_upgrade_seed(node_seed)?;
            Ok(Some(FlowStepState::new(
                node_id.clone(),
                source.step_execution,
                context,
            )))
        })
    }

    fn scope_step_state(
        &mut self,
        step_execution_id: StepExecutionId,
    ) -> BoxFuture<'_, Result<Option<FlowStepState>, RepositoryError>> {
        Box::pin(async move {
            let row = sqlx::query(AssertSqlSafe(durable_step_select(
                "WHERE execution.id = $1",
            )))
            .bind(database_id(
                step_execution_id.get(),
                IdentifierKind::StepExecution,
            )?)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            row.map(|row| {
                let node = NodeId::new(read_text(&row, "step_logical_id")?)
                    .map_err(|_| RepositoryError::ScopeResolutionStateCorrupt)?;
                let durable = decode_durable_step_state(&row)?;
                let context =
                    if durable.execution_context.schema_id().as_str() == DEFAULT_CONTEXT_SCHEMA {
                        None
                    } else {
                        Some(durable.execution_context)
                    };
                Ok(FlowStepState::new(node, durable.step_execution, context))
            })
            .transpose()
        })
    }

    #[allow(clippy::too_many_lines)]
    fn append_flow_decision<'a>(
        &'a mut self,
        request: &'a FlowDecisionRequest,
    ) -> BoxFuture<'a, Result<FlowDecision, RepositoryError>> {
        Box::pin(async move {
            let job_id = database_id(
                request.job_execution_id().get(),
                IdentifierKind::JobExecution,
            )?;
            let (fingerprint, Json(manifest)): (Vec<u8>, Json<Value>) = sqlx::query_as(
                "SELECT definition.manifest_digest, definition.manifest \
                 FROM oxide_batch.ob_job_execution execution \
                 JOIN oxide_batch.ob_job_definition definition \
                   ON definition.id = execution.definition_id WHERE execution.id = $1",
            )
            .bind(job_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::JobExecutionNotFound {
                id: request.job_execution_id(),
            })?;
            if fingerprint.as_slice() != request.plan_fingerprint() {
                return Err(RepositoryError::FlowStateCorrupt);
            }
            if !crate::flow::decision_matches_manifest(&manifest, request) {
                return Err(RepositoryError::FlowStateCorrupt);
            }
            if let Some(step_id) = request.source_step_execution_id() {
                let valid: bool = sqlx::query_scalar(
                    "SELECT EXISTS( \
                       SELECT 1 FROM oxide_batch.ob_step_execution source \
                       JOIN oxide_batch.ob_job_execution source_job \
                         ON source_job.id = source.job_execution_id \
                       JOIN oxide_batch.ob_job_execution target_job ON target_job.id = $1 \
                       WHERE source.id = $2 \
                         AND source_job.job_instance_id = target_job.job_instance_id \
                         AND (source.step_logical_id = $3 OR EXISTS( \
                           SELECT 1 FROM oxide_batch.ob_job_execution mapped_job \
                           WHERE mapped_job.job_instance_id = target_job.job_instance_id \
                             AND mapped_job.definition_id = target_job.definition_id \
                             AND mapped_job.upgrade_seed -> 'nodes' -> $3 \
                                 ->> 'source_step_execution_id' = source.id::text)))",
                )
                .bind(job_id)
                .bind(database_id(step_id.get(), IdentifierKind::StepExecution)?)
                .bind(request.source_node_id().as_str())
                .fetch_one(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
                if !valid {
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
                let valid: bool = sqlx::query_scalar(
                    "SELECT EXISTS( \
                       SELECT 1 FROM oxide_batch.ob_flow_decision prior \
                       JOIN oxide_batch.ob_job_execution prior_job \
                         ON prior_job.id = prior.job_execution_id \
                       JOIN oxide_batch.ob_job_execution target_job ON target_job.id = $1 \
                       WHERE prior.id = $2 \
                         AND prior_job.job_instance_id = target_job.job_instance_id \
                         AND prior.source_node_id = $3 \
                         AND prior.plan_fingerprint = $4 \
                         AND prior.input_digest = $5 \
                         AND prior.observed_outcome = $6 \
                         AND prior.target_node_id IS NOT DISTINCT FROM $7 \
                         AND prior.terminal_kind IS NOT DISTINCT FROM $8)",
                )
                .bind(job_id)
                .bind(database_id(reused_id.get(), IdentifierKind::FlowDecision)?)
                .bind(request.source_node_id().as_str())
                .bind(request.plan_fingerprint().as_slice())
                .bind(request.input_digest().as_slice())
                .bind(request.observed_outcome().as_str())
                .bind(flow_target_node(request.target()))
                .bind(flow_terminal_code(request.target())?)
                .fetch_one(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
                if !valid {
                    return Err(RepositoryError::FlowStateCorrupt);
                }
            }
            let decided_ms = system_time_millis(request.decided_at())?;
            let id: i64 = sqlx::query_scalar(
                "INSERT INTO oxide_batch.ob_flow_decision \
                 (job_execution_id, source_step_execution_id, reused_decision_id, sequence, \
                  source_node_id, observed_outcome, target_node_id, transition_kind, \
                  terminal_kind, plan_fingerprint, input_digest, decided_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, \
                  to_timestamp($12::double precision / 1000.0)) RETURNING id",
            )
            .bind(job_id)
            .bind(
                request
                    .source_step_execution_id()
                    .map(|id| database_id(id.get(), IdentifierKind::StepExecution))
                    .transpose()?,
            )
            .bind(
                request
                    .reused_decision_id()
                    .map(|id| database_id(id.get(), IdentifierKind::FlowDecision))
                    .transpose()?,
            )
            .bind(database_id(
                request.sequence().get(),
                IdentifierKind::FlowDecision,
            )?)
            .bind(request.source_node_id().as_str())
            .bind(request.observed_outcome().as_str())
            .bind(flow_target_node(request.target()))
            .bind(request.kind().durable_code())
            .bind(flow_terminal_code(request.target())?)
            .bind(request.plan_fingerprint().as_slice())
            .bind(request.input_digest().as_slice())
            .bind(decided_ms)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::ConcurrentModification)?;
            Ok(FlowDecision::new(
                FlowDecisionId::new(
                    u64::try_from(id).map_err(|_| RepositoryError::FlowStateCorrupt)?,
                )?,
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
            ))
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
            let instance_id = database_id(job_instance_id.get(), IdentifierKind::JobInstance)?;
            let row = sqlx::query(AssertSqlSafe(flow_decision_select(
                "JOIN oxide_batch.ob_job_execution flow_job \
                 ON flow_job.id = decision.job_execution_id \
                 WHERE flow_job.job_instance_id = $1 AND decision.source_node_id = $2 \
                   AND decision.plan_fingerprint = $3 AND decision.input_digest = $4 \
                   AND decision.transition_kind = $5 \
                 ORDER BY flow_job.attempt DESC, decision.sequence DESC LIMIT 1",
            )))
            .bind(instance_id)
            .bind(node_id.as_str())
            .bind(plan_fingerprint.as_slice())
            .bind(input_digest.as_slice())
            .bind(kind.durable_code())
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            row.map(|row| decode_flow_decision(&row)).transpose()
        })
    }

    fn get_flow_decision(
        &mut self,
        id: FlowDecisionId,
    ) -> BoxFuture<'_, Result<Option<FlowDecision>, RepositoryError>> {
        Box::pin(async move {
            let row = sqlx::query(AssertSqlSafe(flow_decision_select(
                "WHERE decision.id = $1",
            )))
            .bind(database_id(id.get(), IdentifierKind::FlowDecision)?)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            row.map(|row| decode_flow_decision(&row)).transpose()
        })
    }

    fn repeat_execution<'a>(
        &'a mut self,
        step_execution_id: StepExecutionId,
        repeat_id: &'a RepeatId,
    ) -> BoxFuture<'a, Result<Option<RepeatExecution>, RepositoryError>> {
        Box::pin(async move {
            let row = sqlx::query(AssertSqlSafe(repeat_execution_select(
                "WHERE repeat.step_execution_id = $1 AND repeat.repeat_id = $2",
            )))
            .bind(database_id(
                step_execution_id.get(),
                IdentifierKind::StepExecution,
            )?)
            .bind(repeat_id.as_str())
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if row.is_none() {
                let step_exists: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM oxide_batch.ob_step_execution WHERE id = $1)",
                )
                .bind(database_id(
                    step_execution_id.get(),
                    IdentifierKind::StepExecution,
                )?)
                .fetch_one(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
                if !step_exists {
                    return Err(RepositoryError::StepExecutionNotFound {
                        id: step_execution_id,
                    });
                }
            }
            row.as_ref().map(decode_repeat_execution).transpose()
        })
    }

    fn latest_repeat_execution<'a>(
        &'a mut self,
        job_instance_id: JobInstanceId,
        node_id: &'a NodeId,
        repeat_id: &'a RepeatId,
    ) -> BoxFuture<'a, Result<Option<RepeatExecution>, RepositoryError>> {
        Box::pin(async move {
            let instance_id = database_id(job_instance_id.get(), IdentifierKind::JobInstance)?;
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM oxide_batch.ob_job_instance WHERE id = $1)",
            )
            .bind(instance_id)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if !exists {
                return Err(RepositoryError::JobInstanceNotFound {
                    id: job_instance_id,
                });
            }
            let row = sqlx::query(AssertSqlSafe(repeat_execution_select(
                "WHERE job.job_instance_id = $1 AND step.step_logical_id = $2                  AND repeat.repeat_id = $3                  ORDER BY job.attempt DESC, repeat.step_execution_id DESC LIMIT 1",
            )))
            .bind(instance_id)
            .bind(node_id.as_str())
            .bind(repeat_id.as_str())
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            row.as_ref().map(decode_repeat_execution).transpose()
        })
    }

    fn latest_repeat_execution_in_lineage<'a>(
        &'a mut self,
        job_instance_id: JobInstanceId,
        node_id: &'a NodeId,
        repeat_id: &'a RepeatId,
        lineage: &'a RepeatLineage,
    ) -> BoxFuture<'a, Result<Option<RepeatExecution>, RepositoryError>> {
        Box::pin(async move {
            let instance_id = database_id(job_instance_id.get(), IdentifierKind::JobInstance)?;
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM oxide_batch.ob_job_instance WHERE id = $1)",
            )
            .bind(instance_id)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if !exists {
                return Err(RepositoryError::JobInstanceNotFound {
                    id: job_instance_id,
                });
            }
            let row = sqlx::query(AssertSqlSafe(repeat_execution_select(
                "WHERE job.job_instance_id = $1 AND step.step_logical_id = $2                  AND repeat.repeat_id = $3 AND repeat.lineage = $4                  ORDER BY job.attempt DESC, repeat.step_execution_id DESC LIMIT 1",
            )))
            .bind(instance_id)
            .bind(node_id.as_str())
            .bind(repeat_id.as_str())
            .bind(Json(repeat_lineage_json(lineage)))
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            row.as_ref().map(decode_repeat_execution).transpose()
        })
    }

    #[allow(clippy::too_many_lines)]
    fn commit_repeat_iteration<'a>(
        &'a mut self,
        request: &'a RepeatCommitRequest,
    ) -> BoxFuture<'a, Result<RepeatExecution, RepositoryError>> {
        Box::pin(async move {
            let step_id = database_id(
                request.step_execution_id().get(),
                IdentifierKind::StepExecution,
            )?;
            let row = sqlx::query(
                "SELECT job.job_instance_id, step.step_logical_id,                  definition.manifest_digest, definition.manifest                  FROM oxide_batch.ob_step_execution step                  JOIN oxide_batch.ob_job_execution job ON job.id = step.job_execution_id                  JOIN oxide_batch.ob_job_definition definition ON definition.id = job.definition_id                  WHERE step.id = $1 FOR UPDATE OF step",
            )
            .bind(step_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::StepExecutionNotFound {
                id: request.step_execution_id(),
            })?;
            let instance_id = JobInstanceId::new(read_u64(&row, "job_instance_id")?)?;
            let node_id = NodeId::new(read_text(&row, "step_logical_id")?)
                .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
            let fingerprint: [u8; 32] = row
                .try_get::<Vec<u8>, _>("manifest_digest")
                .map_err(|_| RepositoryError::RepeatStateCorrupt)?
                .try_into()
                .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
            let Json(manifest): Json<Value> = row
                .try_get("manifest")
                .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
            if instance_id != request.job_instance_id()
                || &node_id != request.node_id()
                || &fingerprint != request.plan_fingerprint()
            {
                return Err(RepositoryError::RepeatStateCorrupt);
            }
            let owner = super::repeat_request_manifest_owner(&manifest, request)
                .ok_or(RepositoryError::RepeatStateCorrupt)?;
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
                    let rows = sqlx::query(
                        "SELECT parent.step_logical_id AS parent_node_id,                                 partition.partition_key,                                 parent.job_execution_id = worker.job_execution_id AS same_job                          FROM oxide_batch.ob_step_partition partition                          JOIN oxide_batch.ob_step_execution parent                            ON parent.id = partition.step_execution_id                          JOIN oxide_batch.ob_step_execution worker                            ON worker.id = partition.worker_step_execution_id                          WHERE partition.worker_step_execution_id = $1                          ORDER BY partition.id LIMIT 2 FOR UPDATE OF partition",
                    )
                    .bind(step_id)
                    .fetch_all(&mut **self.transaction()?)
                    .await
                    .map_err(|_| RepositoryError::Unavailable)?;
                    if rows.len() != 1 {
                        return Err(RepositoryError::RepeatStateCorrupt);
                    }
                    let parent_node_id = NodeId::new(read_text(&rows[0], "parent_node_id")?)
                        .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
                    let partition_key =
                        crate::PartitionKey::new(read_text(&rows[0], "partition_key")?)
                            .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
                    let same_job = rows[0]
                        .try_get::<bool, _>("same_job")
                        .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
                    if !same_job
                        || parent_node_id != manager_node_id
                        || super::partition_worker_token(&manager_node_id, &partition_key)
                            != request.node_id().as_str()
                    {
                        return Err(RepositoryError::RepeatStateCorrupt);
                    }
                }
            }

            let mut lineage = RepeatLineage::root();
            for (ancestor_id, ancestor_ordinal) in request.lineage().ancestors() {
                let prior_row = sqlx::query(AssertSqlSafe(repeat_execution_select(
                    "WHERE job.job_instance_id = $1 AND step.step_logical_id = $2                      AND repeat.definition_node_id = $3 AND repeat.repeat_id = $4                      AND repeat.lineage = $5                      ORDER BY job.attempt DESC, repeat.step_execution_id DESC LIMIT 1",
                )))
                .bind(database_id(
                    request.job_instance_id().get(),
                    IdentifierKind::JobInstance,
                )?)
                .bind(request.node_id().as_str())
                .bind(request.definition_node_id().as_str())
                .bind(ancestor_id.as_str())
                .bind(Json(repeat_lineage_json(&lineage)))
                .fetch_optional(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
                let prior = prior_row
                    .as_ref()
                    .map(decode_repeat_execution)
                    .transpose()?;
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

            let current_row = sqlx::query(AssertSqlSafe(repeat_execution_select(
                "WHERE repeat.step_execution_id = $1 AND repeat.repeat_id = $2 FOR UPDATE OF repeat",
            )))
            .bind(step_id)
            .bind(request.repeat_id().as_str())
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            let current = current_row
                .as_ref()
                .map(decode_repeat_execution)
                .transpose()?;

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
                let prior_row = sqlx::query(AssertSqlSafe(repeat_execution_select(
                    "WHERE job.job_instance_id = $1 AND step.step_logical_id = $2                      AND repeat.definition_node_id = $3 AND repeat.repeat_id = $4                      AND repeat.lineage = $5                      ORDER BY job.attempt DESC, repeat.step_execution_id DESC LIMIT 1",
                )))
                .bind(database_id(
                    request.job_instance_id().get(),
                    IdentifierKind::JobInstance,
                )?)
                .bind(request.node_id().as_str())
                .bind(request.definition_node_id().as_str())
                .bind(request.repeat_id().as_str())
                .bind(Json(repeat_lineage_json(request.lineage())))
                .fetch_optional(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
                let prior = prior_row
                    .as_ref()
                    .map(decode_repeat_execution)
                    .transpose()?;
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

            let payload: Value = serde_json::from_slice(
                &request
                    .state()
                    .payload_json()
                    .map_err(|_| RepositoryError::RepeatStateCorrupt)?,
            )
            .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
            let checksum: [u8; 32] = Sha256::digest(
                request
                    .state()
                    .to_json()
                    .map_err(|_| RepositoryError::RepeatStateCorrupt)?,
            )
            .into();
            let format = i16::try_from(request.state().format_version())
                .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
            let schema_version = i32::try_from(request.state().schema_version().get())
                .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
            let ordinal = i64::from(request.ordinal().get());

            let lineage_json = repeat_lineage_json(request.lineage());
            if current.is_some() {
                let affected = sqlx::query(
                    "UPDATE oxide_batch.ob_repeat_execution SET definition_node_id = $1, lineage = $2,                      ordinal = $3, state_format = $4, state_schema = $5, state_schema_version = $6,                      state_payload = $7, state_checksum = $8, decision = $9,                      plan_fingerprint = $10, updated_at = CURRENT_TIMESTAMP                      WHERE step_execution_id = $11 AND repeat_id = $12",
                )
                .bind(request.definition_node_id().as_str())
                .bind(Json(lineage_json))
                .bind(ordinal)
                .bind(format)
                .bind(request.state().schema_id().as_str())
                .bind(schema_version)
                .bind(Json(payload))
                .bind(&checksum[..])
                .bind(request.decision().as_str())
                .bind(request.plan_fingerprint().as_slice())
                .bind(step_id)
                .bind(request.repeat_id().as_str())
                .execute(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
                if affected.rows_affected() != 1 {
                    return Err(RepositoryError::ConcurrentModification);
                }
            } else {
                sqlx::query(
                    "INSERT INTO oxide_batch.ob_repeat_execution                      (step_execution_id, repeat_id, definition_node_id, lineage, ordinal,                       state_format, state_schema, state_schema_version, state_payload, state_checksum,                       decision, plan_fingerprint)                      VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
                )
                .bind(step_id)
                .bind(request.repeat_id().as_str())
                .bind(request.definition_node_id().as_str())
                .bind(Json(lineage_json))
                .bind(ordinal)
                .bind(format)
                .bind(request.state().schema_id().as_str())
                .bind(schema_version)
                .bind(Json(payload))
                .bind(&checksum[..])
                .bind(request.decision().as_str())
                .bind(request.plan_fingerprint().as_slice())
                .execute(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
            }

            Ok(RepeatExecution::new(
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
            ))
        })
    }

    fn nested_job_link<'a>(
        &'a mut self,
        parent_job_execution_id: JobExecutionId,
        node_id: &'a NodeId,
    ) -> BoxFuture<'a, Result<Option<NestedJobLink>, RepositoryError>> {
        Box::pin(async move {
            let parent_id =
                database_id(parent_job_execution_id.get(), IdentifierKind::JobExecution)?;
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM oxide_batch.ob_job_execution WHERE id = $1)",
            )
            .bind(parent_id)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if !exists {
                return Err(RepositoryError::JobExecutionNotFound {
                    id: parent_job_execution_id,
                });
            }
            load_nested_job_link(
                &mut **self.transaction()?,
                parent_job_execution_id,
                node_id,
                false,
            )
            .await
        })
    }

    fn latest_nested_job_link<'a>(
        &'a mut self,
        parent_job_instance_id: JobInstanceId,
        node_id: &'a NodeId,
    ) -> BoxFuture<'a, Result<Option<NestedJobLink>, RepositoryError>> {
        Box::pin(async move {
            let instance_id =
                database_id(parent_job_instance_id.get(), IdentifierKind::JobInstance)?;
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM oxide_batch.ob_job_instance WHERE id = $1)",
            )
            .bind(instance_id)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if !exists {
                return Err(RepositoryError::JobInstanceNotFound {
                    id: parent_job_instance_id,
                });
            }
            load_latest_nested_job_link(&mut **self.transaction()?, parent_job_instance_id, node_id)
                .await
        })
    }

    fn create_nested_job_link<'a>(
        &'a mut self,
        request: &'a NestedJobLinkRequest,
    ) -> BoxFuture<'a, Result<NestedJobLink, RepositoryError>> {
        Box::pin(async move {
            let parent_execution_id = database_id(
                request.parent_job_execution_id().get(),
                IdentifierKind::JobExecution,
            )?;
            let parent_instance: i64 = sqlx::query_scalar(
                "SELECT job_instance_id FROM oxide_batch.ob_job_execution \
                 WHERE id = $1 FOR UPDATE",
            )
            .bind(parent_execution_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::JobExecutionNotFound {
                id: request.parent_job_execution_id(),
            })?;
            if u64::try_from(parent_instance).map_err(|_| RepositoryError::NestedJobStateCorrupt)?
                != request.parent_job_instance_id().get()
            {
                return Err(RepositoryError::NestedJobStateCorrupt);
            }
            if let Some(existing) = load_nested_job_link(
                &mut **self.transaction()?,
                request.parent_job_execution_id(),
                request.node_id(),
                true,
            )
            .await?
            {
                let parameters = load_execution_parameters(
                    &mut **self.transaction()?,
                    existing.child_job_execution_id(),
                )
                .await?;
                if existing.child_definition() != request.child_definition()
                    || &parameters != request.child_parameters()
                {
                    return Err(RepositoryError::NestedJobStateCorrupt);
                }
                return Ok(existing);
            }

            let child_execution = select_nested_child_for_request(self, request).await?;
            insert_nested_job_link(
                &mut **self.transaction()?,
                request.parent_job_instance_id(),
                request.parent_job_execution_id(),
                request.node_id(),
                child_execution.id(),
                request.linked_at(),
                None,
            )
            .await?;
            load_nested_job_link(
                &mut **self.transaction()?,
                request.parent_job_execution_id(),
                request.node_id(),
                false,
            )
            .await?
            .ok_or(RepositoryError::NestedJobStateCorrupt)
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
            let parent_id =
                database_id(parent_job_execution_id.get(), IdentifierKind::JobExecution)?;
            let parent_instance_raw: i64 = sqlx::query_scalar(
                "SELECT job_instance_id FROM oxide_batch.ob_job_execution WHERE id = $1 FOR UPDATE",
            )
            .bind(parent_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::JobExecutionNotFound {
                id: parent_job_execution_id,
            })?;
            let parent_instance = JobInstanceId::new(
                u64::try_from(parent_instance_raw)
                    .map_err(|_| RepositoryError::NestedJobStateCorrupt)?,
            )?;
            if let Some(existing) = load_nested_job_link(
                &mut **self.transaction()?,
                parent_job_execution_id,
                node_id,
                true,
            )
            .await?
            {
                return Ok(existing);
            }
            let prior = load_nested_job_link(
                &mut **self.transaction()?,
                prior_parent_job_execution_id,
                node_id,
                true,
            )
            .await?
            .ok_or(RepositoryError::NestedJobStateCorrupt)?;
            if prior.parent_job_instance_id() != parent_instance {
                return Err(RepositoryError::NestedJobStateCorrupt);
            }
            let prior_parameters = load_execution_parameters(
                &mut **self.transaction()?,
                prior.child_job_execution_id(),
            )
            .await?;
            let prior_child = self
                .get_job_execution(prior.child_job_execution_id())
                .await?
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
                _ => return Err(RepositoryError::NestedJobStateCorrupt),
            };
            store_execution_parameters(
                &mut **self.transaction()?,
                child_execution.id(),
                &prior_parameters,
            )
            .await?;
            let terminal = if child_execution.id() == prior.child_job_execution_id() {
                prior.terminal()
            } else {
                None
            };
            insert_nested_job_link(
                &mut **self.transaction()?,
                parent_instance,
                parent_job_execution_id,
                node_id,
                child_execution.id(),
                linked_at,
                terminal,
            )
            .await?;
            load_nested_job_link(
                &mut **self.transaction()?,
                parent_job_execution_id,
                node_id,
                false,
            )
            .await?
            .ok_or(RepositoryError::NestedJobStateCorrupt)
        })
    }

    fn nested_job_parameters<'a>(
        &'a mut self,
        parent_job_execution_id: JobExecutionId,
        node_id: &'a NodeId,
    ) -> BoxFuture<'a, Result<JobParameters, RepositoryError>> {
        Box::pin(async move {
            let link = load_nested_job_link(
                &mut **self.transaction()?,
                parent_job_execution_id,
                node_id,
                false,
            )
            .await?
            .ok_or(RepositoryError::NestedJobStateCorrupt)?;
            load_execution_parameters(&mut **self.transaction()?, link.child_job_execution_id())
                .await
        })
    }

    fn job_execution_context(
        &mut self,
        job_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<Option<ExecutionContext>, RepositoryError>> {
        Box::pin(async move {
            let row = sqlx::query(
                "SELECT context_format, context_schema, context_schema_version, context_payload \
                 FROM oxide_batch.ob_job_execution WHERE id = $1",
            )
            .bind(database_id(
                job_execution_id.get(),
                IdentifierKind::JobExecution,
            )?)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            row.as_ref()
                .map(|row| {
                    decode_durable_state(
                        row,
                        "context_format",
                        "context_schema",
                        "context_schema_version",
                        "context_payload",
                        "oxide-batch.execution-context",
                        ExecutionContext::from_json,
                    )
                })
                .transpose()
        })
    }

    fn scope_job_execution_context(
        &mut self,
        job_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<Option<ExecutionContext>, RepositoryError>> {
        self.job_execution_context(job_execution_id)
    }

    fn observe_nested_job_terminal<'a>(
        &'a mut self,
        parent_job_execution_id: JobExecutionId,
        node_id: &'a NodeId,
        observed_at: SystemTime,
    ) -> BoxFuture<'a, Result<NestedJobLink, RepositoryError>> {
        Box::pin(async move {
            let link = load_nested_job_link(
                &mut **self.transaction()?,
                parent_job_execution_id,
                node_id,
                true,
            )
            .await?
            .ok_or(RepositoryError::NestedJobStateCorrupt)?;
            let row = sqlx::query(AssertSqlSafe(job_execution_select(
                "WHERE execution.id = $1 FOR UPDATE",
            )))
            .bind(database_id(
                link.child_job_execution_id().get(),
                IdentifierKind::JobExecution,
            )?)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::NestedJobStateCorrupt)?;
            let child = decode_job_execution(&row)?;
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
            let observed_ms = system_time_millis(observed_at)?;
            let affected = sqlx::query(
                "UPDATE oxide_batch.ob_nested_job_link \
                 SET terminal_status = $1, terminal_exit_code = $2, \
                     terminal_observed_at = to_timestamp($3::double precision / 1000.0) \
                 WHERE parent_job_execution_id = $4 AND node_id = $5 \
                   AND terminal_status IS NULL",
            )
            .bind(status.as_str())
            .bind(child.metadata().exit_status().code().as_str())
            .bind(observed_ms)
            .bind(database_id(
                parent_job_execution_id.get(),
                IdentifierKind::JobExecution,
            )?)
            .bind(node_id.as_str())
            .execute(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .rows_affected();
            if affected != 1 {
                return Err(RepositoryError::ConcurrentModification);
            }
            load_nested_job_link(
                &mut **self.transaction()?,
                parent_job_execution_id,
                node_id,
                false,
            )
            .await?
            .ok_or(RepositoryError::NestedJobStateCorrupt)
        })
    }

    fn create_step_partition_plan<'a>(
        &'a mut self,
        step_execution_id: StepExecutionId,
        entries: &'a [PartitionPlanEntry],
    ) -> BoxFuture<'a, Result<Vec<StepPartition>, RepositoryError>> {
        Box::pin(async move {
            if entries.is_empty() {
                return Err(RepositoryError::EmptyPartitionPlan);
            }
            if entries.len() > usize::from(MAX_PARTITIONS) {
                return Err(RepositoryError::PartitionPlanTooLarge {
                    max: usize::from(MAX_PARTITIONS),
                });
            }
            let mut keys = BTreeSet::new();
            for entry in entries {
                if !keys.insert(entry.key()) {
                    return Err(RepositoryError::DuplicatePartitionKey);
                }
            }

            let parent_id = database_id(step_execution_id.get(), IdentifierKind::StepExecution)?;
            let parent_status = sqlx::query_scalar::<_, String>(
                "SELECT status FROM oxide_batch.ob_step_execution \
                 WHERE id = $1 FOR UPDATE",
            )
            .bind(parent_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            let parent_status = parent_status
                .ok_or(RepositoryError::StepExecutionNotFound {
                    id: step_execution_id,
                })
                .and_then(|status| decode_status(&status))?;
            if !matches!(parent_status, BatchStatus::Starting | BatchStatus::Started) {
                return Err(RepositoryError::PartitionParentNotActive {
                    step_execution_id,
                    status: parent_status,
                });
            }
            let plan_exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM oxide_batch.ob_step_partition \
                 WHERE step_execution_id = $1)",
            )
            .bind(parent_id)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if plan_exists {
                return Err(RepositoryError::PartitionPlanExists { step_execution_id });
            }

            let mut partitions = Vec::with_capacity(entries.len());
            for (index, entry) in entries.iter().enumerate() {
                let ordinal = u32::try_from(index.saturating_add(1))
                    .map_err(|_| RepositoryError::PartitionStateCorrupt)?;
                let payload = entry
                    .context()
                    .payload_json()
                    .map_err(|_| RepositoryError::PartitionStateCorrupt)?;
                let payload = serde_json::from_slice::<Value>(&payload)
                    .map_err(|_| RepositoryError::PartitionStateCorrupt)?;
                let envelope = entry
                    .context()
                    .to_json()
                    .map_err(|_| RepositoryError::PartitionStateCorrupt)?;
                let checksum: [u8; 32] = Sha256::digest(&envelope).into();
                let database_ordinal =
                    i32::try_from(ordinal).map_err(|_| RepositoryError::PartitionStateCorrupt)?;
                let format = i16::try_from(entry.context().format_version())
                    .map_err(|_| RepositoryError::PartitionStateCorrupt)?;
                let schema_version = i32::try_from(entry.context().schema_version().get())
                    .map_err(|_| RepositoryError::PartitionStateCorrupt)?;
                let database_partition_id: i64 = sqlx::query_scalar(
                    "INSERT INTO oxide_batch.ob_step_partition \
                     (step_execution_id, partition_key, partition_ordinal, status, \
                      context_format, context_schema, context_schema_version, \
                      context_payload, context_checksum, version) \
                     VALUES ($1, $2, $3, 'STARTING', $4, $5, $6, $7, $8, 0) \
                     RETURNING id",
                )
                .bind(parent_id)
                .bind(entry.key().as_str())
                .bind(database_ordinal)
                .bind(format)
                .bind(entry.context().schema_id().as_str())
                .bind(schema_version)
                .bind(Json(payload))
                .bind(&checksum[..])
                .fetch_one(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
                let id = StepPartitionId::new(
                    u64::try_from(database_partition_id)
                        .map_err(|_| RepositoryError::PartitionStateCorrupt)?,
                )?;
                partitions.push(StepPartition::starting(
                    id,
                    step_execution_id,
                    ordinal,
                    entry.clone(),
                ));
            }
            self.created_partition_plans.insert(step_execution_id);
            Ok(partitions)
        })
    }

    fn step_partition_plan(
        &mut self,
        step_execution_id: StepExecutionId,
    ) -> BoxFuture<'_, Result<Vec<StepPartition>, RepositoryError>> {
        Box::pin(async move {
            let parent_id = database_id(step_execution_id.get(), IdentifierKind::StepExecution)?;
            let parent_exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM oxide_batch.ob_step_execution WHERE id = $1)",
            )
            .bind(parent_id)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if !parent_exists {
                return Err(RepositoryError::StepExecutionNotFound {
                    id: step_execution_id,
                });
            }
            let rows = sqlx::query(AssertSqlSafe(partition_select(
                "WHERE partition.step_execution_id = $1 ORDER BY partition.partition_key",
            )))
            .bind(parent_id)
            .fetch_all(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            rows.iter().map(decode_step_partition).collect()
        })
    }

    #[allow(
        clippy::too_many_lines,
        reason = "source validation and complete bounded carry-forward form one transaction rule"
    )]
    fn restart_step_partition_plan(
        &mut self,
        source_step_execution_id: StepExecutionId,
        target_step_execution_id: StepExecutionId,
    ) -> BoxFuture<'_, Result<Vec<StepPartition>, RepositoryError>> {
        Box::pin(async move {
            let source_id = database_id(
                source_step_execution_id.get(),
                IdentifierKind::StepExecution,
            )?;
            let target_id = database_id(
                target_step_execution_id.get(),
                IdentifierKind::StepExecution,
            )?;
            let rows = sqlx::query(
                "SELECT source.step_logical_id = target.step_logical_id AS same_logical_id, \
                        source_job.job_instance_id = target_job.job_instance_id \
                          AND source_job.attempt < target_job.attempt AS source_precedes_target, \
                        source_job.status AS source_job_status, target.status AS target_status \
                 FROM oxide_batch.ob_step_execution source \
                 JOIN oxide_batch.ob_job_execution source_job \
                   ON source_job.id = source.job_execution_id \
                 CROSS JOIN oxide_batch.ob_step_execution target \
                 JOIN oxide_batch.ob_job_execution target_job \
                   ON target_job.id = target.job_execution_id \
                 WHERE source.id = $1 AND target.id = $2 \
                 FOR UPDATE OF source_job, target_job, source, target",
            )
            .bind(source_id)
            .bind(target_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::PartitionStateCorrupt)?;
            let same_logical_id = rows
                .try_get::<bool, _>("same_logical_id")
                .map_err(|_| RepositoryError::PartitionStateCorrupt)?;
            let source_precedes_target = rows
                .try_get::<bool, _>("source_precedes_target")
                .map_err(|_| RepositoryError::PartitionStateCorrupt)?;
            let source_job_status = decode_status(
                rows.try_get::<String, _>("source_job_status")
                    .map_err(|_| RepositoryError::PartitionStateCorrupt)?
                    .as_str(),
            )?;
            let target_status = decode_status(
                rows.try_get::<String, _>("target_status")
                    .map_err(|_| RepositoryError::PartitionStateCorrupt)?
                    .as_str(),
            )?;
            if !same_logical_id
                || !source_precedes_target
                || !matches!(
                    source_job_status,
                    BatchStatus::Failed | BatchStatus::Stopped
                )
            {
                return Err(RepositoryError::PartitionStateCorrupt);
            }
            if !matches!(target_status, BatchStatus::Starting | BatchStatus::Started) {
                return Err(RepositoryError::PartitionParentNotActive {
                    step_execution_id: target_step_execution_id,
                    status: target_status,
                });
            }
            let target_exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM oxide_batch.ob_step_partition \
                 WHERE step_execution_id = $1)",
            )
            .bind(target_id)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if target_exists {
                return Err(RepositoryError::PartitionPlanExists {
                    step_execution_id: target_step_execution_id,
                });
            }
            let source_rows = sqlx::query(AssertSqlSafe(partition_select(
                "WHERE partition.step_execution_id = $1 \
                 ORDER BY partition.partition_ordinal FOR UPDATE",
            )))
            .bind(source_id)
            .fetch_all(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if source_rows.is_empty() {
                return Err(RepositoryError::PartitionStateCorrupt);
            }
            let sources = source_rows
                .iter()
                .map(decode_step_partition)
                .collect::<Result<Vec<_>, _>>()?;
            let mut copied = Vec::with_capacity(sources.len());
            for source in sources {
                let context_payload = source
                    .context()
                    .payload_json()
                    .map_err(|_| RepositoryError::PartitionStateCorrupt)?;
                let payload = serde_json::from_slice::<Value>(&context_payload)
                    .map_err(|_| RepositoryError::PartitionStateCorrupt)?;
                let envelope = source
                    .context()
                    .to_json()
                    .map_err(|_| RepositoryError::PartitionStateCorrupt)?;
                let checksum: [u8; 32] = Sha256::digest(&envelope).into();
                let completed = source.status() == BatchStatus::Completed;
                if completed && source.worker_step_execution_id().is_none() {
                    return Err(RepositoryError::PartitionStateCorrupt);
                }
                let worker_id = source
                    .worker_step_execution_id()
                    .map(|id| database_id(id.get(), IdentifierKind::StepExecution))
                    .transpose()?;
                let counts = if completed {
                    source.counts()
                } else {
                    crate::ExecutionCounts::default()
                };
                let status = if completed {
                    BatchStatus::Completed
                } else {
                    BatchStatus::Starting
                };
                let exit = if completed {
                    Some(source.exit_status().code().as_str())
                } else {
                    None
                };
                let database_partition_id: i64 = sqlx::query_scalar(
                    "INSERT INTO oxide_batch.ob_step_partition \
                     (step_execution_id, worker_step_execution_id, partition_key, \
                      partition_ordinal, status, exit_code, read_count, processed_count, \
                      write_count, filter_count, commit_count, rollback_count, \
                      context_format, context_schema, context_schema_version, \
                      context_payload, context_checksum, version) \
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, \
                             $13, $14, $15, $16, $17, 0) RETURNING id",
                )
                .bind(target_id)
                .bind(if completed { worker_id } else { None })
                .bind(source.key().as_str())
                .bind(
                    i32::try_from(source.ordinal())
                        .map_err(|_| RepositoryError::PartitionStateCorrupt)?,
                )
                .bind(status.as_str())
                .bind(exit)
                .bind(partition_count(counts.read())?)
                .bind(partition_count(counts.processed())?)
                .bind(partition_count(counts.written())?)
                .bind(partition_count(counts.filtered())?)
                .bind(partition_count(counts.committed())?)
                .bind(partition_count(counts.rolled_back())?)
                .bind(
                    i16::try_from(source.context().format_version())
                        .map_err(|_| RepositoryError::PartitionStateCorrupt)?,
                )
                .bind(source.context().schema_id().as_str())
                .bind(
                    i32::try_from(source.context().schema_version().get())
                        .map_err(|_| RepositoryError::PartitionStateCorrupt)?,
                )
                .bind(Json(payload))
                .bind(&checksum[..])
                .fetch_one(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
                copied.push(StepPartition::from_snapshot(
                    StepPartitionId::new(
                        u64::try_from(database_partition_id)
                            .map_err(|_| RepositoryError::PartitionStateCorrupt)?,
                    )?,
                    target_step_execution_id,
                    if completed {
                        source.worker_step_execution_id()
                    } else {
                        None
                    },
                    source.key().clone(),
                    source.ordinal(),
                    status,
                    if completed {
                        source.exit_status().clone()
                    } else {
                        crate::ExitStatus::unknown()
                    },
                    counts,
                    source.context().clone(),
                    ExecutionVersion::INITIAL,
                ));
            }
            self.created_partition_plans
                .insert(target_step_execution_id);
            Ok(copied)
        })
    }

    #[allow(
        clippy::too_many_lines,
        reason = "parent, partition, and worker validation form one lock-ordered assignment rule"
    )]
    fn assign_step_partition(
        &mut self,
        id: StepPartitionId,
        expected_version: ExecutionVersion,
        worker_step_execution_id: StepExecutionId,
    ) -> BoxFuture<'_, Result<StepPartition, RepositoryError>> {
        Box::pin(async move {
            let database_partition_id = database_id(id.get(), IdentifierKind::StepPartition)?;
            let parent_id: i64 = sqlx::query_scalar(
                "SELECT step_execution_id FROM oxide_batch.ob_step_partition WHERE id = $1",
            )
            .bind(database_partition_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::StepPartitionNotFound { id })?;
            let parent_status: String = sqlx::query_scalar(
                "SELECT status FROM oxide_batch.ob_step_execution WHERE id = $1 FOR UPDATE",
            )
            .bind(parent_id)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            let parent_status = decode_status(&parent_status)?;
            if parent_status != BatchStatus::Started {
                return Err(RepositoryError::PartitionParentNotActive {
                    step_execution_id: StepExecutionId::new(
                        u64::try_from(parent_id)
                            .map_err(|_| RepositoryError::PartitionStateCorrupt)?,
                    )?,
                    status: parent_status,
                });
            }
            let row = sqlx::query(AssertSqlSafe(partition_select(
                "WHERE partition.id = $1 FOR UPDATE",
            )))
            .bind(database_partition_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::StepPartitionNotFound { id })?;
            let mut partition = decode_step_partition(&row)?;
            if self
                .created_partition_plans
                .contains(&partition.step_execution_id())
            {
                return Err(RepositoryError::PartitionPlanNotCommitted {
                    step_execution_id: partition.step_execution_id(),
                });
            }
            partition
                .assign(expected_version, worker_step_execution_id)
                .map_err(|error| map_partition_mutation(id, error))?;
            let worker_id = database_id(
                worker_step_execution_id.get(),
                IdentifierKind::StepExecution,
            )?;
            let same_job: Option<bool> = sqlx::query_scalar(
                "SELECT parent.job_execution_id = worker.job_execution_id \
                 FROM oxide_batch.ob_step_execution parent \
                 CROSS JOIN oxide_batch.ob_step_execution worker \
                 WHERE parent.id = $1 AND worker.id = $2 FOR UPDATE OF worker",
            )
            .bind(parent_id)
            .bind(worker_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            match same_job {
                None => {
                    return Err(RepositoryError::StepExecutionNotFound {
                        id: worker_step_execution_id,
                    });
                }
                Some(same_job)
                    if !same_job || partition.step_execution_id() == worker_step_execution_id =>
                {
                    return Err(RepositoryError::PartitionWorkerMismatch {
                        partition_id: id,
                        worker_step_execution_id,
                    });
                }
                Some(true) => {}
                Some(false) => return Err(RepositoryError::PartitionStateCorrupt),
            }
            let worker_assigned: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM oxide_batch.ob_step_partition \
                 WHERE worker_step_execution_id = $1)",
            )
            .bind(worker_id)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if worker_assigned {
                return Err(RepositoryError::PartitionWorkerAlreadyAssigned {
                    worker_step_execution_id,
                });
            }
            let affected = sqlx::query(
                "UPDATE oxide_batch.ob_step_partition \
                 SET worker_step_execution_id = $1, status = 'STARTED', exit_code = NULL, \
                     read_count = 0, processed_count = 0, write_count = 0, filter_count = 0, \
                     commit_count = 0, rollback_count = 0, version = version + 1 \
                 WHERE id = $2 AND version = $3",
            )
            .bind(worker_id)
            .bind(database_partition_id)
            .bind(database_version(expected_version)?)
            .execute(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .rows_affected();
            if affected != 1 {
                return Err(RepositoryError::ConcurrentModification);
            }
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
            let database_partition_id = database_id(id.get(), IdentifierKind::StepPartition)?;
            let parent_id: i64 = sqlx::query_scalar(
                "SELECT step_execution_id FROM oxide_batch.ob_step_partition WHERE id = $1",
            )
            .bind(database_partition_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::StepPartitionNotFound { id })?;
            let parent_row = sqlx::query(AssertSqlSafe(step_execution_select(
                "WHERE execution.id = $1 FOR UPDATE",
            )))
            .bind(parent_id)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            let parent = decode_step_execution(&parent_row)?;
            if !matches!(
                parent.metadata().status(),
                BatchStatus::Started | BatchStatus::Stopping
            ) {
                return Err(RepositoryError::PartitionParentNotActive {
                    step_execution_id: parent.id(),
                    status: parent.metadata().status(),
                });
            }
            let row = sqlx::query(AssertSqlSafe(partition_select(
                "WHERE partition.id = $1 FOR UPDATE",
            )))
            .bind(database_partition_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::StepPartitionNotFound { id })?;
            let mut partition = decode_step_partition(&row)?;
            if partition.worker_step_execution_id() != Some(worker_step_execution_id) {
                return Err(RepositoryError::PartitionWorkerStale {
                    partition_id: id,
                    worker_step_execution_id,
                });
            }
            let worker_id = database_id(
                worker_step_execution_id.get(),
                IdentifierKind::StepExecution,
            )?;
            let worker_row = sqlx::query(AssertSqlSafe(step_execution_select(
                "WHERE execution.id = $1 FOR UPDATE",
            )))
            .bind(worker_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::StepExecutionNotFound {
                id: worker_step_execution_id,
            })?;
            let worker = decode_step_execution(&worker_row)?;
            if worker.job_execution_id() != parent.job_execution_id() {
                return Err(RepositoryError::PartitionWorkerMismatch {
                    partition_id: id,
                    worker_step_execution_id,
                });
            }
            let result = PartitionResult::from_worker(&worker).map_err(|_| {
                RepositoryError::PartitionAggregationIncomplete {
                    step_execution_id: parent.id(),
                    status: worker.metadata().status(),
                }
            })?;
            partition
                .complete(expected_version, &result)
                .map_err(|error| map_partition_mutation(id, error))?;
            let counts = result.counts();
            let affected = sqlx::query(
                "UPDATE oxide_batch.ob_step_partition \
                 SET status = $1, exit_code = $2, read_count = $3, processed_count = $4, \
                     write_count = $5, filter_count = $6, commit_count = $7, \
                     rollback_count = $8, version = version + 1 \
                 WHERE id = $9 AND version = $10",
            )
            .bind(result.status().as_str())
            .bind(result.exit_status().code().as_str())
            .bind(partition_count(counts.read())?)
            .bind(partition_count(counts.processed())?)
            .bind(partition_count(counts.written())?)
            .bind(partition_count(counts.filtered())?)
            .bind(partition_count(counts.committed())?)
            .bind(partition_count(counts.rolled_back())?)
            .bind(database_partition_id)
            .bind(database_version(expected_version)?)
            .execute(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .rows_affected();
            if affected != 1 {
                return Err(RepositoryError::ConcurrentModification);
            }
            Ok(partition)
        })
    }

    fn aggregate_step_partitions(
        &mut self,
        step_execution_id: StepExecutionId,
        expected_version: ExecutionVersion,
        transitioned_at: SystemTime,
    ) -> BoxFuture<'_, Result<StepExecution, RepositoryError>> {
        Box::pin(async move {
            let parent_id = database_id(step_execution_id.get(), IdentifierKind::StepExecution)?;
            let parent_row = sqlx::query(AssertSqlSafe(step_execution_select(
                "WHERE execution.id = $1 FOR UPDATE",
            )))
            .bind(parent_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::StepExecutionNotFound {
                id: step_execution_id,
            })?;
            let parent = decode_step_execution(&parent_row)?;
            let rows = sqlx::query(AssertSqlSafe(partition_select(
                "WHERE partition.step_execution_id = $1 \
                 ORDER BY partition.partition_key FOR UPDATE",
            )))
            .bind(parent_id)
            .fetch_all(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            let partitions = rows
                .iter()
                .map(decode_step_partition)
                .collect::<Result<Vec<_>, _>>()?;
            let aggregate = crate::aggregate_step_partitions(&partitions)
                .map_err(|error| map_partition_aggregation(step_execution_id, error))?;
            for partition in &partitions {
                let worker_id = partition.worker_step_execution_id().ok_or(
                    RepositoryError::PartitionAggregationIncomplete {
                        step_execution_id,
                        status: partition.status(),
                    },
                )?;
                let worker_row = sqlx::query(AssertSqlSafe(step_execution_select(
                    "WHERE execution.id = $1 FOR UPDATE",
                )))
                .bind(database_id(worker_id.get(), IdentifierKind::StepExecution)?)
                .fetch_optional(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?
                .ok_or(RepositoryError::PartitionStateCorrupt)?;
                let worker = decode_step_execution(&worker_row)?;
                if worker.metadata().status() != partition.status()
                    || worker.metadata().exit_status() != partition.exit_status()
                    || worker.metadata().counts() != partition.counts()
                {
                    return Err(RepositoryError::PartitionStateCorrupt);
                }
            }
            let selected_worker = self
                .step_execution(aggregate.selected_worker_step_execution_id())
                .await?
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
            let affected = update_step_execution(
                &mut **self.transaction()?,
                &aggregated,
                transitioned_at,
                expected_version,
            )
            .await?;
            if affected != 1 {
                return Err(self
                    .classify_step_cas(step_execution_id, expected_version)
                    .await);
            }
            Ok(aggregated)
        })
    }

    fn recover_job_execution<'a>(
        &'a mut self,
        id: JobExecutionId,
        request: &'a RecoveryRequest,
    ) -> BoxFuture<'a, Result<RecoveryResult, RepositoryError>> {
        Box::pin(async move {
            let database_execution_id = database_id(id.get(), IdentifierKind::JobExecution)?;
            let row = sqlx::query(AssertSqlSafe(job_execution_select(
                "WHERE execution.id = $1 FOR UPDATE",
            )))
            .bind(database_execution_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::JobExecutionNotFound { id })?;
            let prior = decode_job_execution(&row)?;
            let decided_at = self.repository.clock.now();
            let recovered = recovered_execution(&prior, request, decided_at)?;
            let child_rows = sqlx::query(AssertSqlSafe(step_execution_select(
                "WHERE execution.job_execution_id = $1 ORDER BY execution.id FOR UPDATE",
            )))
            .bind(database_execution_id)
            .fetch_all(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            let mut recovered_children = Vec::new();
            for row in &child_rows {
                let prior_child = decode_step_execution(row)?;
                if let Some(child) = recovered_step_execution(&prior_child, request, decided_at)? {
                    recovered_children.push((prior_child.version(), child));
                }
            }
            let decided_ms = system_time_millis(decided_at)?;
            let prior_version = database_version(request.expected_version())?;
            let resulting_status = recovered.metadata().status().to_string();
            sqlx::query("SAVEPOINT ob_recovery_decision")
                .execute(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
            let affected = match update_job_execution(
                &mut **self.transaction()?,
                &recovered,
                decided_at,
                request.expected_version(),
            )
            .await
            {
                Ok(affected) => affected,
                Err(error) => {
                    rollback_recovery_savepoint(&mut **self.transaction()?).await;
                    return Err(error);
                }
            };
            if affected != 1 {
                rollback_recovery_savepoint(&mut **self.transaction()?).await;
                return Err(self.classify_job_cas(id, request.expected_version()).await);
            }
            for (expected_version, child) in &recovered_children {
                let affected = match update_step_execution(
                    &mut **self.transaction()?,
                    child,
                    decided_at,
                    *expected_version,
                )
                .await
                {
                    Ok(affected) => affected,
                    Err(error) => {
                        rollback_recovery_savepoint(&mut **self.transaction()?).await;
                        return Err(error);
                    }
                };
                if affected != 1 {
                    rollback_recovery_savepoint(&mut **self.transaction()?).await;
                    return Err(self.classify_step_cas(child.id(), *expected_version).await);
                }
            }
            let insert = sqlx::query(
                "INSERT INTO oxide_batch.ob_recovery_decision \
                 (job_execution_id, execution_version, prior_status, resulting_status, \
                  reason_code, operator_reference, evidence_digest, decided_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, \
                  to_timestamp($8::double precision / 1000.0)) \
                 RETURNING id",
            )
            .bind(database_execution_id)
            .bind(prior_version)
            .bind(prior.metadata().status().to_string())
            .bind(&resulting_status)
            .bind(request.reason_code())
            .bind(request.operator_reference())
            .bind(&request.evidence_digest()[..])
            .bind(decided_ms)
            .fetch_one(&mut **self.transaction()?)
            .await;
            if insert.is_err() {
                rollback_recovery_savepoint(&mut **self.transaction()?).await;
                return Err(RepositoryError::ConcurrentModification);
            }
            sqlx::query("RELEASE SAVEPOINT ob_recovery_decision")
                .execute(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
            let inserted = insert.map_err(|_| RepositoryError::Unavailable)?;
            let decision = RecoveryDecision::new(
                RecoveryDecisionId::new(read_u64(&inserted, "id")?)?,
                id,
                request.expected_version(),
                prior.metadata().status(),
                recovered.metadata().status(),
                request.reason_code().to_owned(),
                request.operator_reference().to_owned(),
                *request.evidence_digest(),
                decided_at,
            );
            Ok(RecoveryResult::new(recovered, decision))
        })
    }

    fn recovery_decision(
        &mut self,
        id: JobExecutionId,
    ) -> BoxFuture<'_, Result<Option<RecoveryDecision>, RepositoryError>> {
        Box::pin(async move {
            let database_execution_id = database_id(id.get(), IdentifierKind::JobExecution)?;
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM oxide_batch.ob_job_execution WHERE id = $1)",
            )
            .bind(database_execution_id)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if !exists {
                return Err(RepositoryError::JobExecutionNotFound { id });
            }
            let row = sqlx::query(
                "SELECT id, execution_version, prior_status, resulting_status, reason_code, \
                 operator_reference, evidence_digest, \
                 (extract(epoch FROM decided_at) * 1000)::bigint AS decided_ms \
                 FROM oxide_batch.ob_recovery_decision \
                 WHERE job_execution_id = $1 ORDER BY decided_at DESC, id DESC LIMIT 1",
            )
            .bind(database_execution_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            row.as_ref()
                .map(|row| decode_recovery_decision(id, row))
                .transpose()
        })
    }

    fn find_operator_request<'a>(
        &'a mut self,
        action: OperatorAction,
        operation_id: &'a OperationId,
    ) -> BoxFuture<'a, Result<Option<OperatorRecord>, RepositoryError>> {
        Box::pin(async move {
            let row = sqlx::query(AssertSqlSafe(operator_request_select(
                "WHERE request.action = $1 AND request.operation_id = $2",
            )))
            .bind(action.as_str())
            .bind(operation_id.as_str())
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            row.as_ref().map(decode_operator_record).transpose()
        })
    }

    fn append_operator_request<'a>(
        &'a mut self,
        draft: &'a OperatorRecordDraft,
    ) -> BoxFuture<'a, Result<OperatorRecord, RepositoryError>> {
        Box::pin(async move {
            let instance_id = draft
                .job_instance_id()
                .map(|id| database_id(id.get(), IdentifierKind::JobInstance))
                .transpose()?;
            let execution_id = draft
                .job_execution_id()
                .map(|id| database_id(id.get(), IdentifierKind::JobExecution))
                .transpose()?;
            let requested_ms = system_time_millis(draft.requested_at())?;
            let row = sqlx::query(
                "INSERT INTO oxide_batch.ob_operator_request \
                 (job_instance_id, job_execution_id, action, authorization_class, \
                  operation_id, actor_ref, reason_code, request_digest, observed_version, \
                  prior_status, result_status, outcome_class, rejection_code, requested_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, \
                  to_timestamp($14::double precision / 1000.0)) \
                 RETURNING id",
            )
            .bind(instance_id)
            .bind(execution_id)
            .bind(draft.action().as_str())
            .bind(draft.action().authorization_class().as_str())
            .bind(draft.operation_id().as_str())
            .bind(draft.actor().as_str())
            .bind(draft.reason().map(ReasonCode::as_str))
            .bind(&draft.digest().as_bytes()[..])
            .bind(draft.observed_version().map(database_version).transpose()?)
            .bind(draft.prior_status().map(BatchStatus::as_str))
            .bind(draft.result_status().map(BatchStatus::as_str))
            .bind(draft.outcome().as_str())
            .bind(draft.rejection().map(OperatorRejection::as_str))
            .bind(requested_ms)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::ConcurrentModification)?;
            let id = OperatorRequestId::new(read_u64(&row, "id")?)?;
            Ok(OperatorRecord::from_parts(id, draft.clone()))
        })
    }

    fn request_execution_stop<'a>(
        &'a mut self,
        id: JobExecutionId,
        expected_version: ExecutionVersion,
        actor: &'a ActorRef,
        requested_at: SystemTime,
    ) -> BoxFuture<'a, Result<JobExecution, RepositoryError>> {
        Box::pin(async move {
            let database_execution_id = database_id(id.get(), IdentifierKind::JobExecution)?;
            let requested_ms = system_time_millis(requested_at)?;
            let affected = sqlx::query(
                "UPDATE oxide_batch.ob_job_execution \
                 SET stop_requested_at = to_timestamp($1::double precision / 1000.0), \
                     stop_requested_by = $2, \
                     updated_at = greatest(updated_at, \
                        to_timestamp($1::double precision / 1000.0)) \
                 WHERE id = $3 AND version = $4",
            )
            .bind(requested_ms)
            .bind(actor.as_str())
            .bind(database_execution_id)
            .bind(database_version(expected_version)?)
            .execute(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .rows_affected();
            if affected != 1 {
                return Err(self.classify_job_cas(id, expected_version).await);
            }
            self.job_execution(id)
                .await?
                .ok_or(RepositoryError::JobExecutionNotFound { id })
        })
    }

    fn claim_execution_owner<'a>(
        &'a mut self,
        id: JobExecutionId,
        expected_version: ExecutionVersion,
        owner: &'a crate::OwnerToken,
        claimed_at: SystemTime,
    ) -> BoxFuture<'a, Result<JobExecution, RepositoryError>> {
        Box::pin(async move {
            let database_execution_id = database_id(id.get(), IdentifierKind::JobExecution)?;
            let claimed_ms = system_time_millis(claimed_at)?;
            let affected = sqlx::query(
                "UPDATE oxide_batch.ob_job_execution \
                 SET owner_token = $1, updated_at = greatest(updated_at, \
                       to_timestamp($2::double precision / 1000.0)) \
                 WHERE id = $3 AND version = $4 AND status = 'STARTING' \
                   AND (owner_token IS NULL OR owner_token = $1)",
            )
            .bind(&owner.as_bytes()[..])
            .bind(claimed_ms)
            .bind(database_execution_id)
            .bind(database_version(expected_version)?)
            .execute(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .rows_affected();
            if affected != 1 {
                let row = sqlx::query(
                    "SELECT version, owner_token, status \
                     FROM oxide_batch.ob_job_execution WHERE id = $1",
                )
                .bind(database_execution_id)
                .fetch_optional(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?
                .ok_or(RepositoryError::JobExecutionNotFound { id })?;
                let actual = ExecutionVersion::new(read_u64(&row, "version")?);
                if actual != expected_version {
                    return Err(RepositoryError::Lifecycle(LifecycleError::StaleVersion {
                        expected: expected_version,
                        actual,
                    }));
                }
                let status = decode_status(&read_text(&row, "status")?)?;
                if status != BatchStatus::Starting {
                    return Err(RepositoryError::ExecutionOwnershipNotAllowed { id, status });
                }
                return Err(RepositoryError::ExecutionOwned { id });
            }
            self.job_execution(id)
                .await?
                .ok_or(RepositoryError::JobExecutionNotFound { id })
        })
    }

    fn observe_execution_control<'a>(
        &'a mut self,
        id: JobExecutionId,
        owner: &'a crate::OwnerToken,
        observed_at: SystemTime,
    ) -> BoxFuture<'a, Result<crate::ExecutionControl, RepositoryError>> {
        Box::pin(async move {
            let database_execution_id = database_id(id.get(), IdentifierKind::JobExecution)?;
            let row = sqlx::query(
                "SELECT owner_token = $2 AS owner_matches, \
                        stop_requested_at IS NOT NULL AS stop_requested \
                 FROM oxide_batch.ob_job_execution WHERE id = $1 FOR UPDATE",
            )
            .bind(database_execution_id)
            .bind(&owner.as_bytes()[..])
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::JobExecutionNotFound { id })?;
            let owner_matches = row
                .try_get::<Option<bool>, _>("owner_matches")
                .map_err(|_| RepositoryError::Unavailable)?
                .unwrap_or(false);
            let stop_requested = row
                .try_get::<bool, _>("stop_requested")
                .map_err(|_| RepositoryError::Unavailable)?;
            let mut execution = self
                .job_execution(id)
                .await?
                .ok_or(RepositoryError::JobExecutionNotFound { id })?;
            if owner_matches
                && stop_requested
                && matches!(
                    execution.metadata().status(),
                    BatchStatus::Starting | BatchStatus::Started
                )
            {
                execution = self
                    .transition_job_execution(
                        id,
                        execution.version(),
                        LifecycleTransition::new(BatchStatus::Stopping, observed_at),
                    )
                    .await?;
            }
            Ok(crate::ExecutionControl::new(
                execution,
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
            let database_instance_id = database_id(id.get(), IdentifierKind::JobInstance)?;
            let row = sqlx::query(
                "SELECT hold_actor, hold_reason, \
                 (extract(epoch FROM hold_placed_at) * 1000)::bigint AS placed_ms \
                 FROM oxide_batch.ob_job_instance WHERE id = $1",
            )
            .bind(database_instance_id)
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::JobInstanceNotFound { id })?;
            decode_retention_hold(id, &row)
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
            let database_instance_id = database_id(id.get(), IdentifierKind::JobInstance)?;
            let placed_ms = system_time_millis(placed_at)?;
            let affected = sqlx::query(
                "UPDATE oxide_batch.ob_job_instance \
                 SET hold_actor = $1, hold_reason = $2, \
                     hold_placed_at = to_timestamp($3::double precision / 1000.0) \
                 WHERE id = $4",
            )
            .bind(actor.as_str())
            .bind(reason.as_str())
            .bind(placed_ms)
            .bind(database_instance_id)
            .execute(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .rows_affected();
            if affected != 1 {
                return Err(RepositoryError::JobInstanceNotFound { id });
            }
            Ok(RetentionHold::new(
                id,
                actor.clone(),
                reason.clone(),
                placed_at,
            ))
        })
    }

    fn release_instance_hold(
        &mut self,
        id: JobInstanceId,
    ) -> BoxFuture<'_, Result<Option<RetentionHold>, RepositoryError>> {
        Box::pin(async move {
            let existing = self.job_instance_hold(id).await?;
            let database_instance_id = database_id(id.get(), IdentifierKind::JobInstance)?;
            sqlx::query(
                "UPDATE oxide_batch.ob_job_instance \
                 SET hold_actor = NULL, hold_reason = NULL, hold_placed_at = NULL \
                 WHERE id = $1",
            )
            .bind(database_instance_id)
            .execute(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            Ok(existing)
        })
    }

    fn find_retention_action<'a>(
        &'a mut self,
        action: RetentionAction,
        operation_id: &'a OperationId,
    ) -> BoxFuture<'a, Result<Option<RetentionRecord>, RepositoryError>> {
        Box::pin(async move {
            let row = sqlx::query(AssertSqlSafe(retention_action_select(
                "WHERE retention.action = $1 AND retention.operation_id = $2",
            )))
            .bind(action.as_str())
            .bind(operation_id.as_str())
            .fetch_optional(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            row.as_ref().map(decode_retention_record).transpose()
        })
    }

    fn append_retention_action<'a>(
        &'a mut self,
        draft: &'a RetentionRecordDraft,
    ) -> BoxFuture<'a, Result<RetentionRecord, RepositoryError>> {
        Box::pin(async move {
            let instance_id = draft
                .job_instance_id()
                .map(|id| database_id(id.get(), IdentifierKind::JobInstance))
                .transpose()?;
            let applied_ms = system_time_millis(draft.applied_at())?;
            let counts = draft.counts();
            let row = sqlx::query(
                "INSERT INTO oxide_batch.ob_retention_action \
                 (job_instance_id, action, operation_id, actor_ref, reason_code, \
                  plan_digest, batch_bound, deleted_flow_decisions, \
                  deleted_recovery_decisions, deleted_operator_requests, \
                  deleted_step_partitions, deleted_step_executions, \
                  deleted_job_executions, deleted_job_instances, outcome_class, \
                  applied_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, \
                  $15, to_timestamp($16::double precision / 1000.0)) \
                 RETURNING id",
            )
            .bind(instance_id)
            .bind(draft.action().as_str())
            .bind(draft.operation_id().as_str())
            .bind(draft.actor().as_str())
            .bind(draft.reason().as_str())
            .bind(draft.plan_digest().map(|digest| digest.to_vec()))
            .bind(
                draft
                    .batch_bound()
                    .map(|bound| i32::try_from(bound.get()))
                    .transpose()
                    .map_err(|_| RepositoryError::Unavailable)?,
            )
            .bind(retention_count(counts.flow_decisions())?)
            .bind(retention_count(counts.recovery_decisions())?)
            .bind(retention_count(counts.operator_requests())?)
            .bind(retention_count(counts.step_partitions())?)
            .bind(retention_count(counts.step_executions())?)
            .bind(retention_count(counts.job_executions())?)
            .bind(retention_count(counts.job_instances())?)
            .bind(draft.outcome().as_str())
            .bind(applied_ms)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::ConcurrentModification)?;
            let id = RetentionActionId::new(read_u64(&row, "id")?)?;
            Ok(RetentionRecord::from_parts(id, draft.clone()))
        })
    }

    fn purge_survey<'a>(
        &'a mut self,
        request: &'a PurgePlanRequest,
    ) -> BoxFuture<'a, Result<PurgeSurvey, RepositoryError>> {
        Box::pin(async move {
            struct SurveyRow {
                candidate: PurgeCandidate,
                restart_of: Option<JobExecutionId>,
                atomic_group: bool,
            }
            let statuses = request
                .statuses()
                .iter()
                .map(|status| status.as_str().to_owned())
                .collect::<Vec<_>>();
            let now = self.repository.clock.now();
            let Some(threshold) = purge_cutoff_millis(now, request.minimum_age())? else {
                return Ok(PurgeSurvey::default());
            };
            let limit_usize = usize::try_from(request.batch().get()).unwrap_or(usize::MAX);
            // Keyset-page eligible instances in bounded windows so purge planning
            // does not scan a job's entire history before applying `batch`.
            // Compute per-instance closure within each window so:
            // - no execution is purged while a restart descendant remains kept;
            // - no scope provenance source is purged while its owner remains
            //   kept (while allowing atomic owner-first purge when both fit);
            // - no COMPLETED/ABANDONED execution is purged while a
            //   FAILED/STOPPED sibling remains kept (preventing
            //   non-restartable -> restartable resurrection);
            // - non-atomic (e.g. Stopped -> Stopped) chains preserve the
            //   contract where a referenced provenance source stays excluded
            //   while the owner remains independently purgeable;
            // - fetched rows stay bounded by `batch` while skipping oversized
            //   atomic groups without starving later eligible instances.
            let mut candidates = Vec::new();
            let mut last_instance_id = 0_i64;
            let mut window_size = i64::try_from(limit_usize).unwrap_or(i64::MAX).clamp(16, 64);
            while candidates.len() < limit_usize {
                let remaining = limit_usize - candidates.len();
                let remaining_i64 = i64::try_from(remaining).unwrap_or(i64::MAX);
                let window_size_usize = usize::try_from(window_size).unwrap_or(256);
                let window_ids: Vec<i64> = sqlx::query_scalar(
                    "SELECT instance.id \
                     FROM oxide_batch.ob_job_instance instance \
                     WHERE instance.job_name = $1 \
                       AND instance.id > $2 \
                       AND instance.hold_actor IS NULL \
                       AND NOT EXISTS ( \
                         SELECT 1 FROM oxide_batch.ob_job_execution sibling \
                         WHERE sibling.job_instance_id = instance.id \
                           AND sibling.status IN ('STARTING', 'STARTED', 'STOPPING', 'UNKNOWN')) \
                       AND NOT EXISTS ( \
                         SELECT 1 FROM oxide_batch.ob_job_fork_lineage lineage \
                         WHERE lineage.target_job_instance_id = instance.id) \
                       AND EXISTS ( \
                         SELECT 1 FROM oxide_batch.ob_job_execution cand \
                         WHERE cand.job_instance_id = instance.id \
                           AND cand.status = ANY($3) \
                           AND cand.updated_at <= to_timestamp($4::double precision / 1000.0)) \
                     ORDER BY instance.id \
                     LIMIT $5",
                )
                .bind(request.job_name().as_str())
                .bind(last_instance_id)
                .bind(&statuses)
                .bind(threshold)
                .bind(window_size)
                .fetch_all(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
                if window_ids.is_empty() {
                    break;
                }
                last_instance_id = *window_ids.last().unwrap_or(&last_instance_id);
                let exhausted = window_ids.len() < window_size_usize;

                // Split provenance lookups into separate indexed branches
                // (`ob_scope_resolution_source_job` and
                // `ob_scope_resolution_source_step`) and reuse
                // `window_prov_edges` / `window_flow_edges` across
                // `delete_dep_edges`, `initial_blocked`, and
                // `non_atomic_prov_blocked`. Any owner outside the current
                // window fails the `base_eligible` check in `initial_blocked`
                // and therefore conservatively blocks its in-window source.
                let rows = sqlx::query(
                    "WITH RECURSIVE job_executions AS ( \
                       SELECT execution.job_instance_id, execution.id, execution.version, \
                              execution.status, execution.updated_at, \
                              execution.restart_of_execution_id \
                       FROM oxide_batch.ob_job_execution execution \
                       WHERE execution.job_instance_id = ANY($1) \
                     ), \
                     window_steps AS ( \
                       SELECT step.id, step.job_execution_id \
                       FROM oxide_batch.ob_step_execution step \
                       JOIN job_executions execution \
                         ON execution.id = step.job_execution_id \
                     ), \
                     window_prov_edges(owner_id, source_id) AS ( \
                       SELECT provenance.owner_job_execution_id, \
                              provenance.source_job_execution_id \
                       FROM oxide_batch.ob_scope_resolution_provenance provenance \
                       JOIN job_executions src \
                         ON src.id = provenance.source_job_execution_id \
                       WHERE provenance.source_job_execution_id IS NOT NULL \
                         AND provenance.owner_job_execution_id <> provenance.source_job_execution_id \
                       UNION \
                       SELECT provenance.owner_job_execution_id, \
                              source_step.job_execution_id \
                       FROM oxide_batch.ob_scope_resolution_provenance provenance \
                       JOIN window_steps source_step \
                         ON source_step.id = provenance.source_step_execution_id \
                       WHERE provenance.source_step_execution_id IS NOT NULL \
                         AND provenance.owner_job_execution_id <> source_step.job_execution_id \
                     ), \
                     window_flow_edges(owner_id, source_id) AS ( \
                       SELECT decision.job_execution_id, cited.job_execution_id \
                       FROM oxide_batch.ob_flow_decision decision \
                       JOIN window_steps cited \
                         ON cited.id = decision.source_step_execution_id \
                       WHERE decision.source_step_execution_id IS NOT NULL \
                         AND decision.job_execution_id <> cited.job_execution_id \
                     ), \
                     base_eligible AS ( \
                       SELECT execution.job_instance_id, execution.id, execution.version, \
                              execution.status, execution.restart_of_execution_id \
                       FROM job_executions execution \
                       WHERE execution.status = ANY($2) \
                         AND execution.updated_at <= to_timestamp($3::double precision / 1000.0) \
                         AND NOT EXISTS ( \
                           SELECT 1 FROM oxide_batch.ob_job_fork_lineage lineage \
                           WHERE lineage.source_job_execution_id = execution.id \
                              OR lineage.target_job_execution_id = execution.id) \
                         AND NOT EXISTS ( \
                           SELECT 1 FROM oxide_batch.ob_nested_job_link link \
                           WHERE link.child_job_execution_id = execution.id) \
                     ), \
                     delete_dep_edges(blocker_id, blocked_id) AS ( \
                       SELECT child.id, child.restart_of_execution_id \
                       FROM job_executions child \
                       WHERE child.restart_of_execution_id IS NOT NULL \
                       UNION \
                       SELECT owner_id, source_id FROM window_prov_edges \
                       UNION \
                       SELECT owner_id, source_id FROM window_flow_edges \
                     ), \
                     eligible_delete_dep_edges(blocker_id, blocked_id) AS ( \
                       SELECT edge.blocker_id, edge.blocked_id \
                       FROM delete_dep_edges edge \
                       WHERE EXISTS ( \
                         SELECT 1 FROM base_eligible be WHERE be.id = edge.blocker_id) \
                         AND EXISTS ( \
                           SELECT 1 FROM base_eligible be WHERE be.id = edge.blocked_id) \
                     ), \
                     delete_dep_cycle_reach(start_id, cur_id) AS ( \
                       SELECT edge.blocker_id, edge.blocked_id \
                       FROM eligible_delete_dep_edges edge \
                       WHERE edge.blocker_id <= edge.blocked_id \
                       UNION \
                       SELECT reach.start_id, edge.blocked_id \
                       FROM delete_dep_cycle_reach reach \
                       JOIN eligible_delete_dep_edges edge \
                         ON edge.blocker_id = reach.cur_id \
                     ), \
                     cyclic_nodes(id) AS ( \
                       SELECT DISTINCT start_id \
                       FROM delete_dep_cycle_reach \
                       WHERE start_id = cur_id \
                     ), \
                     blocking_edges(blocker_id, blocked_id) AS ( \
                       SELECT blocker_id, blocked_id FROM delete_dep_edges \
                       UNION \
                       SELECT kept.id, term.id \
                       FROM job_executions kept \
                       JOIN base_eligible term \
                         ON term.job_instance_id = kept.job_instance_id \
                       WHERE kept.status IN ('FAILED', 'STOPPED') \
                         AND term.status IN ('COMPLETED', 'ABANDONED') \
                         AND kept.id <> term.id \
                     ), \
                     initial_blocked(id) AS ( \
                       SELECT je.id \
                       FROM job_executions je \
                       WHERE NOT EXISTS ( \
                         SELECT 1 FROM base_eligible be WHERE be.id = je.id) \
                       UNION \
                       SELECT id FROM cyclic_nodes \
                       UNION \
                       SELECT edge.owner_id \
                       FROM window_prov_edges edge \
                       WHERE NOT EXISTS ( \
                         SELECT 1 FROM base_eligible be \
                         WHERE be.id = edge.owner_id) \
                       UNION \
                       SELECT edge.owner_id \
                       FROM window_flow_edges edge \
                       WHERE NOT EXISTS ( \
                         SELECT 1 FROM base_eligible be \
                         WHERE be.id = edge.owner_id) \
                     ), \
                     blocked(id) AS ( \
                       SELECT id FROM initial_blocked \
                       UNION \
                       SELECT edge.blocked_id \
                       FROM blocking_edges edge \
                       JOIN blocked b ON b.id = edge.blocker_id \
                       WHERE EXISTS ( \
                         SELECT 1 FROM base_eligible be WHERE be.id = edge.blocked_id) \
                     ), \
                     closed_eligible AS ( \
                       SELECT * FROM base_eligible \
                       WHERE NOT EXISTS ( \
                         SELECT 1 FROM blocked b WHERE b.id = base_eligible.id) \
                     ), \
                     instance_atomicity AS ( \
                       SELECT job_instance_id, \
                              (bool_or(status IN ('COMPLETED', 'ABANDONED')) \
                               AND bool_or(status IN ('FAILED', 'STOPPED'))) AS atomic_group \
                       FROM closed_eligible \
                       GROUP BY job_instance_id \
                     ), \
                     closed_with_atomicity AS ( \
                       SELECT ce.job_instance_id, ce.id, ce.version, \
                              ce.restart_of_execution_id, ia.atomic_group \
                       FROM closed_eligible ce \
                       JOIN instance_atomicity ia \
                         ON ia.job_instance_id = ce.job_instance_id \
                     ), \
                     non_atomic_prov_blocked(id) AS ( \
                       SELECT ce.id \
                       FROM closed_with_atomicity ce \
                       WHERE NOT ce.atomic_group \
                         AND (EXISTS ( \
                           SELECT 1 FROM window_prov_edges edge \
                           WHERE edge.source_id = ce.id) \
                           OR EXISTS ( \
                             SELECT 1 FROM window_flow_edges edge \
                             WHERE edge.source_id = ce.id)) \
                       UNION \
                       SELECT child.restart_of_execution_id \
                       FROM closed_with_atomicity child \
                       JOIN non_atomic_prov_blocked b ON b.id = child.id \
                       WHERE child.restart_of_execution_id IS NOT NULL \
                     ), \
                     final_eligible AS ( \
                       SELECT * FROM closed_with_atomicity \
                       WHERE NOT EXISTS ( \
                         SELECT 1 FROM non_atomic_prov_blocked b \
                         WHERE b.id = closed_with_atomicity.id) \
                     ), \
                     grouped AS ( \
                       SELECT fe.job_instance_id, fe.id, fe.version, \
                              fe.restart_of_execution_id, fe.atomic_group, \
                              count(*) OVER (PARTITION BY fe.job_instance_id)::bigint AS group_size, \
                              row_number() OVER ( \
                                PARTITION BY fe.job_instance_id \
                                ORDER BY fe.id DESC \
                              ) AS rn \
                       FROM final_eligible fe \
                     ) \
                     SELECT job_instance_id, id, version, restart_of_execution_id, atomic_group \
                     FROM grouped \
                     WHERE (atomic_group AND group_size <= $4) \
                        OR (NOT atomic_group AND rn <= $4) \
                     ORDER BY job_instance_id, id",
                )
                .bind(&window_ids)
                .bind(&statuses)
                .bind(threshold)
                .bind(remaining_i64)
                .fetch_all(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;

                let mut by_instance: Vec<(JobInstanceId, Vec<SurveyRow>)> = Vec::new();
                for row in &rows {
                    let instance_id = JobInstanceId::new(read_u64(row, "job_instance_id")?)?;
                    let exec_id = JobExecutionId::new(read_u64(row, "id")?)?;
                    let version = ExecutionVersion::new(read_u64(row, "version")?);
                    let restart_of = row
                        .try_get::<Option<i64>, _>("restart_of_execution_id")
                        .map_err(|_| RepositoryError::Unavailable)?
                        .map(|raw| u64::try_from(raw).map_err(|_| RepositoryError::Unavailable))
                        .transpose()?
                        .map(JobExecutionId::new)
                        .transpose()?;
                    let atomic_group: bool = row
                        .try_get("atomic_group")
                        .map_err(|_| RepositoryError::Unavailable)?;
                    let entry = SurveyRow {
                        candidate: PurgeCandidate::new(instance_id, exec_id, version),
                        restart_of,
                        atomic_group,
                    };
                    if let Some((last_inst, group)) = by_instance.last_mut()
                        && *last_inst == instance_id
                    {
                        group.push(entry);
                    } else {
                        by_instance.push((instance_id, vec![entry]));
                    }
                }

                let before_len = candidates.len();
                for (_, group) in by_instance {
                    if candidates.len() >= limit_usize {
                        break;
                    }
                    let remaining = limit_usize - candidates.len();
                    let is_atomic = group.first().is_some_and(|item| item.atomic_group);
                    if group.len() <= remaining {
                        for item in group {
                            candidates.push(item.candidate);
                        }
                    } else if !is_atomic {
                        let mut picked = BTreeSet::new();
                        while picked.len() < remaining {
                            let Some(leaf) = group.iter().rev().find(|item| {
                                let id = item.candidate.job_execution_id();
                                !picked.contains(&id)
                                    && !group.iter().any(|other| {
                                        other.restart_of == Some(id)
                                            && !picked.contains(&other.candidate.job_execution_id())
                                    })
                            }) else {
                                break;
                            };
                            picked.insert(leaf.candidate.job_execution_id());
                        }
                        for item in group {
                            if picked.contains(&item.candidate.job_execution_id()) {
                                candidates.push(item.candidate);
                            }
                        }
                    }
                }

                if exhausted {
                    break;
                }
                if candidates.len() == before_len {
                    window_size = window_size.saturating_mul(2).min(256);
                }
            }
            candidates.sort_unstable();
            let counts = self.purge_counts(&candidates).await?;
            Ok(PurgeSurvey::new(candidates, counts))
        })
    }

    #[allow(clippy::too_many_lines)]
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
            let mut seen_executions = BTreeSet::new();
            let mut candidate_instances = Vec::with_capacity(plan.candidates().len());
            for candidate in plan.candidates() {
                if !seen_executions.insert(candidate.job_execution_id()) {
                    return Err(RepositoryError::RetentionPlanStale);
                }
                candidate_instances.push(database_id(
                    candidate.job_instance_id().get(),
                    IdentifierKind::JobInstance,
                )?);
            }
            let executions = candidate_execution_ids(plan.candidates())?;
            let instances = candidate_instance_ids(plan.candidates())?;
            let versions = plan
                .candidates()
                .iter()
                .map(|candidate| database_version(candidate.version()))
                .collect::<Result<Vec<_>, _>>()?;
            let statuses = plan
                .request()
                .statuses()
                .iter()
                .map(|status| status.as_str().to_owned())
                .collect::<Vec<_>>();

            // Lock instances in canonical order before sampling clock and
            // revalidating eligibility. `oxide_batch_m5_retention` holds
            // column-level UPDATE on `ob_job_instance` (hold columns) and
            // DELETE (not UPDATE) on `ob_job_execution`, so execution rows are
            // locked and revalidated by the conditional DELETE itself below.
            sqlx::query(
                "SELECT id FROM oxide_batch.ob_job_instance \
                 WHERE id = ANY($1) ORDER BY id FOR UPDATE",
            )
            .bind(&instances)
            .fetch_all(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;

            let now = self.repository.clock.now();
            let Some(threshold_ms) = purge_cutoff_millis(now, plan.request().minimum_age())? else {
                return Err(RepositoryError::RetentionPlanStale);
            };

            let confirmed = sqlx::query(
                "SELECT count(*) AS matched \
                 FROM unnest($1::bigint[], $2::bigint[], $3::bigint[]) \
                   AS candidate(instance_id, id, version) \
                 JOIN oxide_batch.ob_job_execution execution \
                   ON execution.id = candidate.id \
                  AND execution.job_instance_id = candidate.instance_id \
                  AND execution.version = candidate.version \
                 JOIN oxide_batch.ob_job_instance instance \
                   ON instance.id = execution.job_instance_id \
                 WHERE instance.job_name = $4 \
                   AND instance.hold_actor IS NULL \
                   AND execution.status = ANY($5) \
                   AND execution.updated_at <= to_timestamp($6::double precision / 1000.0) \
                   AND NOT EXISTS ( \
                     SELECT 1 FROM oxide_batch.ob_job_execution sibling \
                     WHERE sibling.job_instance_id = execution.job_instance_id \
                       AND sibling.status IN ('STARTING', 'STARTED', 'STOPPING', 'UNKNOWN')) \
                   AND NOT EXISTS ( \
                     SELECT 1 FROM oxide_batch.ob_job_execution child \
                     WHERE child.restart_of_execution_id = execution.id \
                       AND child.id <> ALL($2)) \
                   AND NOT ( \
                     execution.status IN ('COMPLETED', 'ABANDONED') \
                     AND EXISTS ( \
                       SELECT 1 FROM oxide_batch.ob_job_execution kept \
                       WHERE kept.job_instance_id = execution.job_instance_id \
                         AND kept.status IN ('FAILED', 'STOPPED') \
                         AND kept.id <> ALL($2))) \
                   AND NOT EXISTS ( \
                     SELECT 1 \
                     FROM oxide_batch.ob_scope_resolution_provenance provenance \
                     LEFT JOIN oxide_batch.ob_step_execution source_step \
                       ON source_step.id = provenance.source_step_execution_id \
                     WHERE provenance.owner_job_execution_id <> ALL($2) \
                       AND (provenance.source_job_execution_id = execution.id \
                         OR source_step.job_execution_id = execution.id)) \
                   AND NOT EXISTS ( \
                     SELECT 1 \
                     FROM oxide_batch.ob_flow_decision decision \
                     JOIN oxide_batch.ob_step_execution cited \
                       ON cited.id = decision.source_step_execution_id \
                     WHERE cited.job_execution_id = execution.id \
                       AND decision.job_execution_id <> ALL($2)) \
                   AND NOT EXISTS ( \
                     SELECT 1 FROM oxide_batch.ob_job_fork_lineage lineage \
                     WHERE lineage.source_job_execution_id = execution.id \
                        OR lineage.target_job_execution_id = execution.id \
                        OR lineage.target_job_instance_id = execution.job_instance_id) \
                   AND NOT EXISTS ( \
                     SELECT 1 FROM oxide_batch.ob_nested_job_link link \
                     WHERE link.child_job_execution_id = execution.id)",
            )
            .bind(&candidate_instances)
            .bind(&executions)
            .bind(&versions)
            .bind(plan.request().job_name().as_str())
            .bind(&statuses)
            .bind(threshold_ms)
            .fetch_one(&mut **self.transaction()?)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
            if read_u64(&confirmed, "matched")?
                != u64::try_from(executions.len()).unwrap_or(u64::MAX)
            {
                return Err(RepositoryError::RetentionPlanStale);
            }
            // Guard all purge mutations with a savepoint so any post-mutation
            // failure (including `RetentionPlanStale` from clock regression
            // after execution-row lock waits or SQLSTATE 23503) rolls back
            // every partial delete even if a direct `RepositoryUnitOfWork`
            // caller subsequently commits the unit.
            let remaining = candidate_instances
                .into_iter()
                .zip(executions.into_iter().zip(versions))
                .map(|(instance_id, (id, version))| (instance_id, id, version))
                .collect::<Vec<_>>();
            sqlx::query("SAVEPOINT oxide_batch_apply_purge")
                .execute(&mut **self.transaction()?)
                .await
                .map_err(|_| RepositoryError::Unavailable)?;
            match self
                .apply_purge_mutations(
                    remaining,
                    &instances,
                    &statuses,
                    threshold_ms,
                    plan.request().minimum_age(),
                )
                .await
            {
                Ok(counts) => {
                    if sqlx::query("RELEASE SAVEPOINT oxide_batch_apply_purge")
                        .execute(&mut **self.transaction()?)
                        .await
                        .is_err()
                    {
                        // Fail closed if releasing the savepoint fails so a
                        // subsequent commit cannot persist uncommitted deletes.
                        if let Some(mut connection) = self.connection.take() {
                            connection.close_on_drop();
                        }
                        return Err(RepositoryError::Unavailable);
                    }
                    Ok(counts)
                }
                Err(error) => {
                    let rolled_back = match self.transaction() {
                        Ok(tx) => sqlx::query("ROLLBACK TO SAVEPOINT oxide_batch_apply_purge")
                            .execute(&mut **tx)
                            .await
                            .is_ok(),
                        Err(_) => false,
                    };
                    let released = rolled_back
                        && match self.transaction() {
                            Ok(tx) => sqlx::query("RELEASE SAVEPOINT oxide_batch_apply_purge")
                                .execute(&mut **tx)
                                .await
                                .is_ok(),
                            Err(_) => false,
                        };
                    if !released {
                        // Fail closed if savepoint restoration failed so a
                        // subsequent commit cannot persist partial deletes.
                        if let Some(mut connection) = self.connection.take() {
                            connection.close_on_drop();
                        }
                    }
                    Err(error)
                }
            }
        })
    }

    fn commit<'a>(mut self: Box<Self>) -> BoxFuture<'a, Result<(), RepositoryError>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            let connection = self.connection.take().ok_or(RepositoryError::Unavailable)?;
            commit_postgres_connection(connection)
                .await
                .map_err(|()| RepositoryError::CommitOutcomeUnknown)
        })
    }

    fn rollback<'a>(mut self: Box<Self>) -> BoxFuture<'a, Result<(), RepositoryError>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            let mut connection = self.connection.take().ok_or(RepositoryError::Unavailable)?;
            if sqlx::query("ROLLBACK")
                .execute(&mut *connection)
                .await
                .is_err()
            {
                connection.close_on_drop();
                return Err(RepositoryError::Unavailable);
            }
            Ok(())
        })
    }
}

impl Drop for PostgresUnitOfWork<'_> {
    fn drop(&mut self) {
        if let Some(connection) = &mut self.connection {
            connection.close_on_drop();
        }
    }
}

/// Upserts one namespaced `ItemStream` candidate envelope in the same
/// transaction as the enclosing chunk commit.
///
/// `ob_component_state.version` is an audit counter, not a concurrency guard:
/// the enclosing `ob_step_execution` optimistic-version check already
/// serializes every commit for this step execution, so a second per-namespace
/// guard here would be redundant with, not additional to, that protection.
type ComponentStatePayloadColumns = (&'static str, Option<Vec<u8>>, Option<Vec<u8>>, Option<i64>);

const COMPONENT_STATE_UPSERT: &str = "\
    INSERT INTO oxide_batch.ob_component_state (\
        step_execution_id, namespace, schema_id, schema_version, codec_id, codec_version, \
        checksum_algorithm, checksum_algorithm_version, checksum, payload_kind, payload, \
        external_content_id, external_encoded_len, version, updated_at\
    ) VALUES (\
        $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, 0, \
        to_timestamp($14::double precision / 1000.0)\
    ) \
    ON CONFLICT (step_execution_id, namespace) DO UPDATE SET \
        schema_id = EXCLUDED.schema_id, \
        schema_version = EXCLUDED.schema_version, \
        codec_id = EXCLUDED.codec_id, \
        codec_version = EXCLUDED.codec_version, \
        checksum_algorithm = EXCLUDED.checksum_algorithm, \
        checksum_algorithm_version = EXCLUDED.checksum_algorithm_version, \
        checksum = EXCLUDED.checksum, \
        payload_kind = EXCLUDED.payload_kind, \
        payload = EXCLUDED.payload, \
        external_content_id = EXCLUDED.external_content_id, \
        external_encoded_len = EXCLUDED.external_encoded_len, \
        version = oxide_batch.ob_component_state.version + 1, \
        updated_at = EXCLUDED.updated_at";

#[derive(Clone, Copy)]
struct TransactionTimeouts {
    statement: Duration,
    lock: Duration,
    idle_transaction: Duration,
}

impl PostgresConfig {
    const fn transaction_timeouts(&self) -> TransactionTimeouts {
        TransactionTimeouts {
            statement: self.statement_timeout,
            lock: self.lock_timeout,
            idle_transaction: self.idle_transaction_timeout,
        }
    }
}

struct PostgresChunkTransaction {
    connection: Option<PoolConnection<Postgres>>,
    context: ChunkTransactionContext,
    expected_version: ExecutionVersion,
    committed_counts: ExecutionCounts,
    clock: Arc<dyn Clock>,
    state_provider: Arc<dyn PostgresChunkStateProvider>,
    timeouts: TransactionTimeouts,
    /// True once an already-aborted server transaction (`25P02`) was rolled
    /// back on this connection so a live in-transaction fault-state read could
    /// proceed. While set, no further business statements or commits may run.
    aborted: bool,
}

impl PostgresChunkTransaction {
    fn connection(&mut self) -> Result<&mut PoolConnection<Postgres>, ChunkTransactionError> {
        if self.aborted {
            return Err(ChunkTransactionError::NotCommitted);
        }
        self.connection
            .as_mut()
            .ok_or(ChunkTransactionError::NotCommitted)
    }

    fn prepare_step_commit(
        &self,
        counts: ChunkCounts,
    ) -> Result<StepCommitMetadata, ChunkTransactionError> {
        let empty_state = FaultStateEnvelope::empty();
        let empty_payload = durable_fault_payload(&empty_state)?;
        let empty_checksum = empty_state
            .checksum()
            .map_err(|_| ChunkTransactionError::NotCommitted)?;
        let receipt = catch_unwind(AssertUnwindSafe(|| {
            self.state_provider
                .state_for_commit(self.committed_counts, counts)
        }))
        .ok()
        .and_then(Result::ok)
        .ok_or(ChunkTransactionError::NotCommitted)?;
        let payloads = EncodedReceiptPayloads::encode(&receipt)?;
        let next_version = self
            .expected_version
            .get()
            .checked_add(1)
            .map(ExecutionVersion::new)
            .ok_or(ChunkTransactionError::NotCommitted)?;
        let step_id = database_id(
            self.context.step_execution_id().get(),
            IdentifierKind::StepExecution,
        )
        .map_err(|_| ChunkTransactionError::NotCommitted)?;
        let job_id = database_id(
            self.context.job_execution_id().get(),
            IdentifierKind::JobExecution,
        )
        .map_err(|_| ChunkTransactionError::NotCommitted)?;
        let updated_at_millis = system_time_millis(self.clock.now())
            .map_err(|_| ChunkTransactionError::NotCommitted)?;
        let next_version_db =
            database_version(next_version).map_err(|_| ChunkTransactionError::NotCommitted)?;
        let expected_version_db = database_version(self.expected_version)
            .map_err(|_| ChunkTransactionError::NotCommitted)?;
        Ok(StepCommitMetadata {
            receipt,
            payloads,
            empty_payload,
            empty_checksum,
            updated_at_millis,
            next_version,
            next_version_db,
            expected_version_db,
            step_id,
            job_id,
        })
    }

    async fn execute_step_commit_update(
        &mut self,
        meta: &StepCommitMetadata,
        counts: &StepCommitCounts,
    ) -> Result<(), ChunkTransactionError> {
        let fault_format_version = i16::try_from(FaultStateEnvelope::FORMAT_VERSION)
            .map_err(|_| ChunkTransactionError::NotCommitted)?;
        let fault_schema_version = i32::try_from(FaultStateEnvelope::SCHEMA_VERSION)
            .map_err(|_| ChunkTransactionError::NotCommitted)?;
        let result = sqlx::query(
            "UPDATE oxide_batch.ob_step_execution SET \
             read_count = $1, processed_count = $2, write_count = $3, \
             filter_count = $4, commit_count = $5, rollback_count = $6, \
             checkpoint_format = $7, checkpoint_schema = $8, \
             checkpoint_schema_version = $9, checkpoint_payload = $10, \
             context_format = $11, context_schema = $12, \
             context_schema_version = $13, context_payload = $14, \
             read_skip_count = read_skip_count + $20, \
             process_skip_count = process_skip_count + $21, \
             write_skip_count = write_skip_count + $22, \
             no_rollback_count = no_rollback_count + $23, \
             fault_state_format = $24, fault_state_schema = $25, \
             fault_state_schema_version = $26, fault_state_payload = $27, \
             fault_state_checksum = $28, \
             updated_at = to_timestamp($15::double precision / 1000.0), version = $16 \
             WHERE id = $17 AND job_execution_id = $18 \
             AND version = $19 AND status = 'STARTED'",
        )
        .bind(counts.read)
        .bind(counts.processed)
        .bind(counts.written)
        .bind(counts.filtered)
        .bind(counts.committed)
        .bind(counts.rolled_back)
        .bind(meta.payloads.checkpoint_format_version)
        .bind(meta.receipt.checkpoint().schema_id().as_str())
        .bind(meta.payloads.checkpoint_schema_version)
        .bind(Json(&meta.payloads.checkpoint_payload))
        .bind(meta.payloads.context_format_version)
        .bind(meta.receipt.execution_context().schema_id().as_str())
        .bind(meta.payloads.context_schema_version)
        .bind(Json(&meta.payloads.context_payload))
        .bind(meta.updated_at_millis)
        .bind(meta.next_version_db)
        .bind(meta.step_id)
        .bind(meta.job_id)
        .bind(meta.expected_version_db)
        .bind(counts.read_skips)
        .bind(counts.process_skips)
        .bind(counts.write_skips)
        .bind(counts.no_rollbacks)
        .bind(fault_format_version)
        .bind(FaultStateEnvelope::FORMAT)
        .bind(fault_schema_version)
        .bind(Json(&meta.empty_payload))
        .bind(meta.empty_checksum.as_slice())
        .execute(&mut **self.connection()?)
        .await;
        if !matches!(result, Ok(done) if done.rows_affected() == 1) {
            rollback_chunk_transaction(&mut self.connection).await;
            return Err(ChunkTransactionError::NotCommitted);
        }
        Ok(())
    }

    async fn upsert_component_state_envelope(
        &mut self,
        step_id: i64,
        envelope: &ComponentStateEnvelope,
    ) -> Result<(), ChunkTransactionError> {
        let schema_version = i32::try_from(envelope.schema_version().get())
            .map_err(|_| ChunkTransactionError::NotCommitted)?;
        let codec_version = i32::try_from(envelope.codec_version().get())
            .map_err(|_| ChunkTransactionError::NotCommitted)?;
        let checksum_algorithm = i16::try_from(envelope.checksum_algorithm())
            .map_err(|_| ChunkTransactionError::NotCommitted)?;
        let checksum_algorithm_version = i16::try_from(envelope.checksum_algorithm_version())
            .map_err(|_| ChunkTransactionError::NotCommitted)?;
        let checksum = envelope.checksum().to_vec();
        let payload = envelope
            .payload()
            .map_err(|_| ChunkTransactionError::NotCommitted)?;
        // `payload` binds to `bytea`: the exact codec-produced bytes are stored
        // and later read back verbatim, so the checksum recomputed in
        // `ComponentStateEnvelope::from_durable` always matches the checksum
        // computed at encode time -- no `jsonb` round-trip can reserialize the
        // payload in between.
        let (payload_kind, payload_bytes, external_content_id, external_encoded_len) =
            encode_component_state_payload(payload)?;
        let updated_at_millis = system_time_millis(self.clock.now())
            .map_err(|_| ChunkTransactionError::NotCommitted)?;
        let result = sqlx::query(COMPONENT_STATE_UPSERT)
            .bind(step_id)
            .bind(envelope.namespace().as_str())
            .bind(envelope.schema_id().as_str())
            .bind(schema_version)
            .bind(envelope.codec_id().as_str())
            .bind(codec_version)
            .bind(checksum_algorithm)
            .bind(checksum_algorithm_version)
            .bind(checksum)
            .bind(payload_kind)
            .bind(payload_bytes)
            .bind(external_content_id)
            .bind(external_encoded_len)
            .bind(updated_at_millis)
            .execute(&mut **self.connection()?)
            .await;
        if !matches!(result, Ok(done) if done.rows_affected() == 1) {
            rollback_chunk_transaction(&mut self.connection).await;
            return Err(ChunkTransactionError::NotCommitted);
        }
        Ok(())
    }

    fn discard_connection(&mut self) {
        if let Some(connection) = &mut self.connection {
            connection.close_on_drop();
        }
    }
}

struct StepCommitCounts {
    read: i64,
    processed: i64,
    written: i64,
    filtered: i64,
    committed: i64,
    rolled_back: i64,
    read_skips: i64,
    process_skips: i64,
    write_skips: i64,
    no_rollbacks: i64,
}

impl StepCommitCounts {
    fn encode(
        next_counts: ExecutionCounts,
        fault: ChunkFaultProgress,
    ) -> Result<Self, ChunkTransactionError> {
        Ok(Self {
            read: chunk_database_count(next_counts.read())?,
            processed: chunk_database_count(next_counts.processed())?,
            written: chunk_database_count(next_counts.written())?,
            filtered: chunk_database_count(next_counts.filtered())?,
            committed: chunk_database_count(next_counts.committed())?,
            rolled_back: chunk_database_count(next_counts.rolled_back())?,
            read_skips: chunk_database_count(fault.skips().read())?,
            process_skips: chunk_database_count(fault.skips().process())?,
            write_skips: chunk_database_count(fault.skips().write())?,
            no_rollbacks: chunk_database_count(fault.no_rollbacks())?,
        })
    }
}

struct EncodedReceiptPayloads {
    checkpoint_payload: Value,
    checkpoint_format_version: i16,
    checkpoint_schema_version: i32,
    context_payload: Value,
    context_format_version: i16,
    context_schema_version: i32,
}

impl EncodedReceiptPayloads {
    fn encode(receipt: &ChunkCommitReceipt) -> Result<Self, ChunkTransactionError> {
        let checkpoint = receipt.checkpoint();
        let context = receipt.execution_context();
        Ok(Self {
            checkpoint_payload: durable_payload(checkpoint)?,
            checkpoint_format_version: i16::try_from(checkpoint.format_version())
                .map_err(|_| ChunkTransactionError::NotCommitted)?,
            checkpoint_schema_version: i32::try_from(checkpoint.schema_version().get())
                .map_err(|_| ChunkTransactionError::NotCommitted)?,
            context_payload: durable_payload(context)?,
            context_format_version: i16::try_from(context.format_version())
                .map_err(|_| ChunkTransactionError::NotCommitted)?,
            context_schema_version: i32::try_from(context.schema_version().get())
                .map_err(|_| ChunkTransactionError::NotCommitted)?,
        })
    }
}

struct StepCommitMetadata {
    receipt: ChunkCommitReceipt,
    payloads: EncodedReceiptPayloads,
    empty_payload: Value,
    empty_checksum: [u8; 32],
    updated_at_millis: i64,
    next_version: ExecutionVersion,
    next_version_db: i64,
    expected_version_db: i64,
    step_id: i64,
    job_id: i64,
}

fn encode_component_state_payload(
    payload: ComponentStatePayload,
) -> Result<ComponentStatePayloadColumns, ChunkTransactionError> {
    match payload {
        ComponentStatePayload::Inline(bytes) => Ok(("INLINE", Some(bytes), None, None)),
        ComponentStatePayload::External(reference) => {
            let encoded_len = i64::try_from(reference.encoded_len())
                .map_err(|_| ChunkTransactionError::NotCommitted)?;
            Ok((
                "EXTERNAL",
                None,
                Some(reference.content_id().as_bytes().to_vec()),
                Some(encoded_len),
            ))
        }
    }
}

impl BusinessTransaction for PostgresChunkTransaction {
    fn execute<'a>(
        &'a mut self,
        statement: BusinessStatement<'a>,
    ) -> BoxFuture<'a, Result<BusinessWriteResult, BusinessTransactionError>> {
        Box::pin(async move {
            let statement_text = String::from(statement.text());
            let mut query = sqlx::query(AssertSqlSafe(statement_text));
            for value in statement.values() {
                query = match value.kind() {
                    BusinessValueKind::Text => {
                        query.bind(value.as_text().ok_or(BusinessTransactionError::Rejected)?)
                    }
                    BusinessValueKind::Bytes => {
                        query.bind(value.as_bytes().ok_or(BusinessTransactionError::Rejected)?)
                    }
                    BusinessValueKind::I64 => {
                        query.bind(value.as_i64().ok_or(BusinessTransactionError::Rejected)?)
                    }
                    BusinessValueKind::Bool => {
                        query.bind(value.as_bool().ok_or(BusinessTransactionError::Rejected)?)
                    }
                    BusinessValueKind::Date => {
                        query.bind(value.as_date().ok_or(BusinessTransactionError::Rejected)?)
                    }
                    BusinessValueKind::Time => {
                        query.bind(value.as_time().ok_or(BusinessTransactionError::Rejected)?)
                    }
                    BusinessValueKind::Timestamp => query.bind(
                        value
                            .as_timestamp()
                            .ok_or(BusinessTransactionError::Rejected)?,
                    ),
                    BusinessValueKind::TimestampTz => query.bind(
                        value
                            .as_timestamp_tz()
                            .ok_or(BusinessTransactionError::Rejected)?,
                    ),
                    BusinessValueKind::Decimal => query.bind(
                        value
                            .as_decimal()
                            .ok_or(BusinessTransactionError::Rejected)?,
                    ),
                    BusinessValueKind::Uuid => {
                        query.bind(value.as_uuid().ok_or(BusinessTransactionError::Rejected)?)
                    }
                    BusinessValueKind::Null => query.bind(Option::<String>::None),
                };
            }
            match query
                .execute(
                    &mut **self
                        .connection()
                        .map_err(|_| BusinessTransactionError::Infrastructure)?,
                )
                .await
            {
                Ok(result) => Ok(BusinessWriteResult::new(result.rows_affected())),
                Err(error) => {
                    let classified = classify_business_error(&error);
                    if classified.kind() != BusinessTransactionErrorKind::Rejected {
                        self.discard_connection();
                    }
                    Err(classified)
                }
            }
        })
    }
}

impl ChunkTransaction for PostgresChunkTransaction {
    fn business_transaction(&mut self) -> Option<&mut dyn BusinessTransaction> {
        Some(self)
    }

    fn commit(
        &mut self,
        counts: ChunkCounts,
        fault: ChunkFaultProgress,
    ) -> BoxFuture<'_, Result<ChunkCommitReceipt, ChunkTransactionError>> {
        self.commit_with_component_state(counts, fault, &[])
    }

    fn commit_with_component_state<'a>(
        &'a mut self,
        counts: ChunkCounts,
        fault: ChunkFaultProgress,
        component_state: &'a [ComponentStateEnvelope],
    ) -> BoxFuture<'a, Result<ChunkCommitReceipt, ChunkTransactionError>> {
        Box::pin(async move {
            if self.aborted {
                self.discard_connection();
                self.connection.take();
                return Err(ChunkTransactionError::NotCommitted);
            }
            let next_counts = add_chunk_counts(self.committed_counts, counts)?;
            let step_counts = StepCommitCounts::encode(next_counts, fault)?;
            let meta = self.prepare_step_commit(counts)?;
            self.execute_step_commit_update(&meta, &step_counts).await?;
            for envelope in component_state {
                self.upsert_component_state_envelope(meta.step_id, envelope)
                    .await?;
            }
            let connection = self
                .connection
                .take()
                .ok_or(ChunkTransactionError::NotCommitted)?;
            commit_postgres_connection(connection)
                .await
                .map_err(|()| ChunkTransactionError::CommitOutcomeUnknown)?;
            self.expected_version = meta.next_version;
            self.committed_counts = next_counts;
            Ok(meta.receipt)
        })
    }

    fn load_fault_state(
        &mut self,
        context: ChunkTransactionContext,
        retry_limit: RetryLimit,
        state_limit: RetryStateLimit,
    ) -> BoxFuture<'_, Result<Option<FaultStateEnvelope>, FaultStateError>> {
        Box::pin(async move {
            let Some(connection) = self.connection.as_mut() else {
                return Ok(None);
            };
            if context != self.context {
                // Open transaction for a different step scope: fail closed
                // instead of falling back to a second pool connection.
                return Err(FaultStateError::Unavailable);
            }
            let row =
                query_live_fault_row_in_tx(connection, context, self.timeouts, &mut self.aborted)
                    .await?;
            row.envelope
                .validate_for(retry_limit, state_limit, &row.checkpoint_digest)?;
            Ok(Some(row.envelope))
        })
    }

    fn rollback(&mut self) -> BoxFuture<'_, Result<(), ChunkTransactionError>> {
        Box::pin(async move {
            let Some(mut connection) = self.connection.take() else {
                return Ok(());
            };
            if sqlx::query("ROLLBACK")
                .execute(&mut *connection)
                .await
                .is_err()
            {
                connection.close_on_drop();
            }
            Ok(())
        })
    }
}

impl Drop for PostgresChunkTransaction {
    fn drop(&mut self) {
        if let Some(connection) = &mut self.connection {
            connection.close_on_drop();
        }
    }
}

async fn query_fault_row_in_bounded_read_tx(
    connection: &mut PoolConnection<Postgres>,
    context: ChunkTransactionContext,
    timeouts: TransactionTimeouts,
) -> Result<PostgresFaultRow, FaultStateError> {
    if sqlx::query("ROLLBACK")
        .execute(&mut **connection)
        .await
        .is_err()
    {
        connection.close_on_drop();
        return Err(FaultStateError::Unavailable);
    }
    if sqlx::query("BEGIN READ ONLY")
        .execute(&mut **connection)
        .await
        .is_err()
    {
        connection.close_on_drop();
        return Err(FaultStateError::Unavailable);
    }
    if configure_transaction_timeouts(connection, timeouts)
        .await
        .is_err()
    {
        if sqlx::query("ROLLBACK")
            .execute(&mut **connection)
            .await
            .is_err()
        {
            connection.close_on_drop();
        }
        return Err(FaultStateError::Unavailable);
    }
    let result = query_fault_state_row(&mut **connection, context, false).await;
    if sqlx::query("ROLLBACK")
        .execute(&mut **connection)
        .await
        .is_err()
    {
        connection.close_on_drop();
    }
    result.map_err(|error| {
        if matches!(error, FaultRowQueryError::Sql(_)) {
            connection.close_on_drop();
        }
        error.into_fault_state_error()
    })
}

async fn query_live_fault_row_in_tx(
    connection: &mut PoolConnection<Postgres>,
    context: ChunkTransactionContext,
    timeouts: TransactionTimeouts,
    aborted: &mut bool,
) -> Result<PostgresFaultRow, FaultStateError> {
    if *aborted {
        return query_fault_row_in_bounded_read_tx(connection, context, timeouts).await;
    }
    match query_fault_state_row(&mut **connection, context, false).await {
        Ok(row) => Ok(row),
        Err(error) if error.is_in_failed_sql_transaction() => {
            // PostgreSQL already aborted the server transaction (25P02), so it
            // cannot commit. Fence further writes/commits, clear the aborted
            // state via ROLLBACK, and perform a bounded read-only transaction
            // with restored timeouts on this held connection.
            *aborted = true;
            query_fault_row_in_bounded_read_tx(connection, context, timeouts).await
        }
        Err(error) => {
            if matches!(error, FaultRowQueryError::Sql(_)) {
                connection.close_on_drop();
            }
            Err(error.into_fault_state_error())
        }
    }
}

fn classify_business_error(error: &sqlx::Error) -> BusinessTransactionError {
    let Some(database) = error.as_database_error() else {
        return BusinessTransactionError::Infrastructure;
    };
    let Some(code) = database.code() else {
        return BusinessTransactionError::Infrastructure;
    };
    let provenance = SqlStateCode::new(code.as_ref()).map_or(
        FailureProvenance::known_not_committed(),
        |sql_state| {
            FailureProvenance::known_not_committed().with_code(FailureCode::SqlState(sql_state))
        },
    );
    let kind = if code == "57014" {
        BusinessTransactionErrorKind::Cancelled
    } else if code.starts_with("22") || code.starts_with("23") || code.starts_with("42") {
        BusinessTransactionErrorKind::Rejected
    } else {
        BusinessTransactionErrorKind::Infrastructure
    };
    BusinessTransactionError::with_provenance(kind, provenance)
}

fn add_chunk_counts(
    current: ExecutionCounts,
    chunk: ChunkCounts,
) -> Result<ExecutionCounts, ChunkTransactionError> {
    Ok(ExecutionCounts::new(
        current
            .read()
            .checked_add(chunk.read().get())
            .ok_or(ChunkTransactionError::NotCommitted)?,
        current
            .processed()
            .checked_add(chunk.processed().get())
            .ok_or(ChunkTransactionError::NotCommitted)?,
        current
            .written()
            .checked_add(chunk.written().get())
            .ok_or(ChunkTransactionError::NotCommitted)?,
        current
            .filtered()
            .checked_add(chunk.filtered().get())
            .ok_or(ChunkTransactionError::NotCommitted)?,
        current
            .committed()
            .checked_add(1)
            .ok_or(ChunkTransactionError::NotCommitted)?,
        current.rolled_back(),
    ))
}

fn chunk_database_count(value: u64) -> Result<i64, ChunkTransactionError> {
    i64::try_from(value).map_err(|_| ChunkTransactionError::NotCommitted)
}

fn durable_fault_payload(state: &FaultStateEnvelope) -> Result<Value, ChunkTransactionError> {
    let bytes = state
        .to_canonical_json()
        .map_err(|_| ChunkTransactionError::NotCommitted)?;
    serde_json::from_slice(&bytes).map_err(|_| ChunkTransactionError::NotCommitted)
}

fn durable_payload(state: &impl DurablePayload) -> Result<Value, ChunkTransactionError> {
    let bytes = state
        .payload_json()
        .map_err(|_| ChunkTransactionError::NotCommitted)?;
    serde_json::from_slice(&bytes).map_err(|_| ChunkTransactionError::NotCommitted)
}

trait DurablePayload {
    fn payload_json(&self) -> Result<Vec<u8>, crate::StateError>;
}

impl DurablePayload for Checkpoint {
    fn payload_json(&self) -> Result<Vec<u8>, crate::StateError> {
        Checkpoint::payload_json(self)
    }
}

impl DurablePayload for ExecutionContext {
    fn payload_json(&self) -> Result<Vec<u8>, crate::StateError> {
        ExecutionContext::payload_json(self)
    }
}

async fn rollback_chunk_connection(connection: &mut PoolConnection<Postgres>) {
    if sqlx::query("ROLLBACK")
        .execute(&mut **connection)
        .await
        .is_err()
    {
        connection.close_on_drop();
    }
}

async fn rollback_recovery_savepoint(connection: &mut PgConnection) {
    let _ = sqlx::query("ROLLBACK TO SAVEPOINT ob_recovery_decision")
        .execute(connection)
        .await;
}

async fn rollback_chunk_transaction(connection: &mut Option<PoolConnection<Postgres>>) {
    let Some(mut connection) = connection.take() else {
        return;
    };
    rollback_chunk_connection(&mut connection).await;
}

async fn commit_postgres_connection(mut connection: PoolConnection<Postgres>) -> Result<(), ()> {
    if sqlx::query("COMMIT")
        .execute(&mut *connection)
        .await
        .is_err()
    {
        connection.close_on_drop();
        return Err(());
    }
    Ok(())
}

async fn configure_transaction(
    connection: &mut PoolConnection<Postgres>,
    config: &PostgresConfig,
) -> Result<(), RepositoryError> {
    configure_transaction_timeouts(connection, config.transaction_timeouts()).await
}

async fn configure_transaction_timeouts(
    connection: &mut PoolConnection<Postgres>,
    timeouts: TransactionTimeouts,
) -> Result<(), RepositoryError> {
    for (name, value) in [
        ("statement_timeout", duration_millis(timeouts.statement)?),
        ("lock_timeout", duration_millis(timeouts.lock)?),
        (
            "idle_in_transaction_session_timeout",
            duration_millis(timeouts.idle_transaction)?,
        ),
    ] {
        sqlx::query("SELECT set_config($1, $2, true)")
            .bind(name)
            .bind(value.to_string())
            .execute(&mut **connection)
            .await
            .map_err(|_| RepositoryError::Unavailable)?;
    }
    Ok(())
}

async fn read_schema_version<'executor, E>(executor: E) -> Result<u32, RepositoryError>
where
    E: sqlx::Executor<'executor, Database = Postgres>,
{
    let version = sqlx::query_scalar::<_, i32>(
        "SELECT version FROM oxide_batch.ob_schema_version WHERE singleton = TRUE",
    )
    .fetch_optional(executor)
    .await
    .map_err(|error| {
        if error
            .as_database_error()
            .and_then(sqlx::error::DatabaseError::code)
            .as_deref()
            .is_some_and(|code| code == "42P01" || code == "3F000")
        {
            RepositoryError::SchemaUninitialized
        } else {
            RepositoryError::Unavailable
        }
    })?
    .ok_or(RepositoryError::SchemaUninitialized)?;
    u32::try_from(version).map_err(|_| RepositoryError::Unavailable)
}

fn verify_schema_version(current: u32) -> Result<(), RepositoryError> {
    match current.cmp(&SUPPORTED_SCHEMA_VERSION) {
        std::cmp::Ordering::Less => Err(RepositoryError::MigrationRequired {
            current,
            supported: SUPPORTED_SCHEMA_VERSION,
        }),
        std::cmp::Ordering::Equal => Ok(()),
        std::cmp::Ordering::Greater => Err(RepositoryError::NewerSchema {
            current,
            supported: SUPPORTED_SCHEMA_VERSION,
        }),
    }
}

fn duration_millis(duration: Duration) -> Result<i64, RepositoryError> {
    i64::try_from(duration.as_millis()).map_err(|_| RepositoryError::Unavailable)
}

fn database_id(value: u64, kind: IdentifierKind) -> Result<i64, RepositoryError> {
    i64::try_from(value).map_err(|_| RepositoryError::IdentifierOutOfRange { kind, value })
}

fn system_time_millis(value: SystemTime) -> Result<i64, RepositoryError> {
    let duration = value
        .duration_since(UNIX_EPOCH)
        .map_err(|_| RepositoryError::Unavailable)?;
    i64::try_from(duration.as_millis()).map_err(|_| RepositoryError::Unavailable)
}

fn purge_cutoff_millis(
    now: SystemTime,
    minimum_age: Duration,
) -> Result<Option<i64>, RepositoryError> {
    let Some(cutoff) = now.checked_sub(minimum_age) else {
        return Ok(None);
    };
    if cutoff < UNIX_EPOCH {
        return Ok(None);
    }
    system_time_millis(cutoff).map(Some)
}

fn millis_system_time(value: i64) -> Result<SystemTime, RepositoryError> {
    let value = u64::try_from(value).map_err(|_| RepositoryError::Unavailable)?;
    Ok(UNIX_EPOCH + Duration::from_millis(value))
}

fn encode_identifying_parameters(key: &JobInstanceKey) -> Result<Value, RepositoryError> {
    let mut object = Map::new();
    for (name, kind) in key.identifying_fields() {
        let parameter = key
            .identifying_value(name)
            .ok_or(RepositoryError::Unavailable)?;
        let (kind_name, value) = match kind {
            ParameterValueKind::String => (
                "string",
                Value::String(
                    parameter
                        .as_str()
                        .ok_or(RepositoryError::Unavailable)?
                        .to_owned(),
                ),
            ),
            ParameterValueKind::I64 => (
                "i64",
                Value::Number(
                    parameter
                        .as_i64()
                        .ok_or(RepositoryError::Unavailable)?
                        .into(),
                ),
            ),
            ParameterValueKind::U64 => (
                "u64",
                Value::Number(
                    parameter
                        .as_u64()
                        .ok_or(RepositoryError::Unavailable)?
                        .into(),
                ),
            ),
            ParameterValueKind::Bool => (
                "bool",
                Value::Bool(parameter.as_bool().ok_or(RepositoryError::Unavailable)?),
            ),
            // `ParameterValueKind` is `#[non_exhaustive]`. A kind this adapter
            // cannot spell is rejected rather than written under a guessed
            // durable tag, because the encoding selects the instance key.
            _ => return Err(RepositoryError::Unavailable),
        };
        object.insert(
            name.as_str().to_owned(),
            json!({"type": kind_name, "identifying": true, "value": value}),
        );
    }
    let value = Value::Object(object);
    let size = serde_json::to_vec(&value)
        .map_err(|_| RepositoryError::Unavailable)?
        .len();
    if size > MAX_INSTANCE_KEY_INPUT {
        return Err(RepositoryError::Unavailable);
    }
    Ok(value)
}

fn decode_job_instance(row: &PgRow) -> Result<JobInstance, RepositoryError> {
    let id = row
        .try_get::<i64, _>("id")
        .map_err(|_| RepositoryError::Unavailable)?;
    let job_name = row
        .try_get::<String, _>("job_name")
        .map_err(|_| RepositoryError::Unavailable)?;
    let parameters = row
        .try_get::<Json<Value>, _>("identifying_parameters")
        .map_err(|_| RepositoryError::Unavailable)?;
    let parameters = decode_identifying_parameters(&parameters.0)?;
    let id = JobInstanceId::new(u64::try_from(id).map_err(|_| RepositoryError::Unavailable)?)?;
    let key = JobInstanceKey::new(JobName::new(job_name)?, &parameters);
    Ok(JobInstance::new(id, key))
}

fn decode_identifying_parameters(value: &Value) -> Result<JobParameters, RepositoryError> {
    let object = value.as_object().ok_or(RepositoryError::Unavailable)?;
    let mut parameters = JobParameters::new();
    for (raw_name, envelope) in object {
        let envelope = envelope.as_object().ok_or(RepositoryError::Unavailable)?;
        if envelope.get("identifying") != Some(&Value::Bool(true)) {
            return Err(RepositoryError::Unavailable);
        }
        let kind = envelope
            .get("type")
            .and_then(Value::as_str)
            .ok_or(RepositoryError::Unavailable)?;
        let raw_value = envelope.get("value").ok_or(RepositoryError::Unavailable)?;
        let value = match kind {
            "string" => {
                ParameterValue::string(raw_value.as_str().ok_or(RepositoryError::Unavailable)?)?
            }
            "i64" => ParameterValue::from(raw_value.as_i64().ok_or(RepositoryError::Unavailable)?),
            "u64" => ParameterValue::from(raw_value.as_u64().ok_or(RepositoryError::Unavailable)?),
            "bool" => {
                ParameterValue::from(raw_value.as_bool().ok_or(RepositoryError::Unavailable)?)
            }
            _ => return Err(RepositoryError::Unavailable),
        };
        parameters.insert(
            ParameterName::new(raw_name.clone())?,
            JobParameter::new(value, ParameterRole::Identifying),
        )?;
    }
    Ok(parameters)
}

/// Copies every committed `ItemStream` component-state row from a
/// predecessor step execution forward to a newly created restart attempt.
///
/// `ob_component_state` is a separate table keyed by `(step_execution_id,
/// namespace)`, unlike the checkpoint/context/fault-state columns that live
/// inline on `ob_step_execution` and are already copied forward by the
/// `INSERT ... SELECT ... FROM ob_step_execution source` restart statements
/// in [`PostgresUnitOfWork::create_step_execution`] and
/// [`PostgresUnitOfWork::create_flow_step_execution`]. Without this, a
/// genuinely new `step_execution_id` would find no committed component
/// state at all, even though its predecessor committed some: a real restart
/// must inherit the last committed envelope per namespace exactly as it
/// inherits the checkpoint. Runs in the same transaction as the
/// step-execution row it accompanies, so the new step execution and its
/// inherited component state become visible atomically.
async fn copy_forward_component_state(
    transaction: &mut PgConnection,
    source_step_execution_id: i64,
    target_step_execution_id: i64,
) -> Result<(), RepositoryError> {
    sqlx::query(
        "INSERT INTO oxide_batch.ob_component_state ( \
             step_execution_id, namespace, schema_id, schema_version, codec_id, \
             codec_version, checksum_algorithm, checksum_algorithm_version, checksum, \
             payload_kind, payload, external_content_id, external_encoded_len, \
             version, updated_at) \
         SELECT $1, namespace, schema_id, schema_version, codec_id, codec_version, \
             checksum_algorithm, checksum_algorithm_version, checksum, payload_kind, \
             payload, external_content_id, external_encoded_len, 0, updated_at \
         FROM oxide_batch.ob_component_state \
         WHERE step_execution_id = $2",
    )
    .bind(target_step_execution_id)
    .bind(source_step_execution_id)
    .execute(&mut *transaction)
    .await
    .map_err(|_| RepositoryError::Unavailable)?;
    Ok(())
}

fn decode_definition_registration(row: &PgRow) -> Result<DefinitionRegistration, RepositoryError> {
    let corrupt = || RepositoryError::DefinitionRegistryStateCorrupt;
    let job_name =
        JobName::new(read_text(row, "job_name").map_err(|_| corrupt())?).map_err(|_| corrupt())?;
    let revision =
        DefinitionRevision::new(read_text(row, "definition_revision").map_err(|_| corrupt())?)
            .map_err(|_| corrupt())?;
    let format = row
        .try_get::<i16, _>("manifest_format")
        .map_err(|_| corrupt())
        .and_then(|value| u16::try_from(value).map_err(|_| corrupt()))?;
    let digest: [u8; 32] = row
        .try_get::<Vec<u8>, _>("manifest_digest")
        .map_err(|_| corrupt())?
        .try_into()
        .map_err(|_| corrupt())?;
    let manifest = row
        .try_get::<Json<Value>, _>("manifest")
        .map_err(|_| corrupt())?;
    let canonical = serde_json::to_vec(&manifest.0).map_err(|_| corrupt())?;
    let definition =
        DefinitionIdentity::from_durable(job_name, revision, format, &canonical, digest)
            .map_err(|_| corrupt())?;
    let artifact =
        DefinitionArtifactId::new(read_text(row, "artifact_identity").map_err(|_| corrupt())?)
            .map_err(|_| corrupt())?;
    DefinitionRegistration::new(definition, artifact).map_err(|_| corrupt())
}

async fn ensure_definition(
    transaction: &mut PgConnection,
    job_name: &str,
    definition: &DefinitionIdentity,
    registered_at: SystemTime,
) -> Result<i64, RepositoryError> {
    let expected_job_name = JobName::new(job_name.to_owned())?;
    if let Some(actual) = definition.job_name()
        && actual != &expected_job_name
    {
        return Err(RepositoryError::DefinitionJobMismatch {
            expected: expected_job_name,
            actual: actual.clone(),
        });
    }
    oxide_batch_core::check_manifest_format(definition.manifest_format()).map_err(|_| {
        RepositoryError::UnsupportedManifestVersion {
            format: definition.manifest_format(),
        }
    })?;
    let manifest: Value = serde_json::from_slice(definition.canonical_manifest())
        .map_err(|_| RepositoryError::Unavailable)?;
    let registered_ms = system_time_millis(registered_at)?;
    sqlx::query(
        "INSERT INTO oxide_batch.ob_job_definition \
         (job_name, definition_revision, manifest_format, manifest_digest, manifest, registered_at) \
         VALUES ($1, $2, $3, $4, $5, to_timestamp($6::double precision / 1000.0)) \
         ON CONFLICT DO NOTHING",
    )
    .bind(job_name)
    .bind(definition.revision().as_str())
    .bind(i16::try_from(definition.manifest_format()).map_err(|_| {
        RepositoryError::UnsupportedManifestVersion {
            format: definition.manifest_format(),
        }
    })?)
    .bind(&definition.manifest_digest()[..])
    .bind(Json(manifest))
    .bind(registered_ms)
    .execute(&mut *transaction)
    .await
    .map_err(|_| RepositoryError::Unavailable)?;
    let id = sqlx::query_scalar(
        "SELECT id FROM oxide_batch.ob_job_definition \
         WHERE job_name = $1 AND manifest_digest = $2",
    )
    .bind(job_name)
    .bind(&definition.manifest_digest()[..])
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|_| RepositoryError::Unavailable)?;
    match id {
        Some(id) => Ok(id),
        None => Err(RepositoryError::DefinitionDrift {
            job_name: expected_job_name,
            revision: definition.revision().clone(),
        }),
    }
}

fn job_execution_select(suffix: &str) -> String {
    format!(
        "SELECT execution.id, execution.job_instance_id, execution.status, \
         execution.exit_code, 0::bigint AS read_count, 0::bigint AS processed_count, \
         0::bigint AS write_count, 0::bigint AS filter_count, \
         0::bigint AS commit_count, 0::bigint AS rollback_count, \
         execution.failure_category, execution.failure_id, \
         (extract(epoch FROM execution.created_at) * 1000)::bigint AS created_ms, \
         (extract(epoch FROM execution.started_at) * 1000)::bigint AS started_ms, \
         (extract(epoch FROM execution.ended_at) * 1000)::bigint AS ended_ms, \
         execution.version FROM oxide_batch.ob_job_execution execution {suffix}"
    )
}

fn step_execution_select(suffix: &str) -> String {
    format!(
        "SELECT execution.id, execution.job_execution_id, execution.step_name, \
         execution.step_logical_id, execution.status, execution.exit_code, execution.read_count, \
         execution.processed_count, execution.write_count, execution.filter_count, \
         execution.commit_count, execution.rollback_count, execution.failure_category, \
         execution.failure_id, \
         (extract(epoch FROM execution.created_at) * 1000)::bigint AS created_ms, \
         (extract(epoch FROM execution.started_at) * 1000)::bigint AS started_ms, \
         (extract(epoch FROM execution.ended_at) * 1000)::bigint AS ended_ms, \
         execution.version FROM oxide_batch.ob_step_execution execution {suffix}"
    )
}

fn durable_step_select(suffix: &str) -> String {
    format!(
        "SELECT execution.id, execution.job_execution_id, execution.step_name, \
         execution.step_logical_id, execution.status, execution.exit_code, execution.read_count, \
         execution.processed_count, execution.write_count, execution.filter_count, \
         execution.commit_count, execution.rollback_count, execution.failure_category, \
         execution.failure_id, execution.checkpoint_format, execution.checkpoint_schema, \
         execution.checkpoint_schema_version, execution.checkpoint_payload, \
         execution.context_format, execution.context_schema, \
         execution.context_schema_version, execution.context_payload, \
         execution.read_retry_count, execution.process_retry_count, \
         execution.write_retry_count, execution.read_skip_count, \
         execution.process_skip_count, execution.write_skip_count, \
         execution.no_rollback_count, execution.fault_state_format, \
         execution.fault_state_schema, execution.fault_state_schema_version, \
         execution.fault_state_payload, execution.fault_state_checksum, \
         (extract(epoch FROM execution.created_at) * 1000)::bigint AS created_ms, \
         (extract(epoch FROM execution.started_at) * 1000)::bigint AS started_ms, \
         (extract(epoch FROM execution.ended_at) * 1000)::bigint AS ended_ms, \
         execution.version FROM oxide_batch.ob_step_execution execution {suffix}"
    )
}

fn repeat_execution_select(suffix: &str) -> String {
    format!(
        "SELECT repeat.step_execution_id, repeat.repeat_id, repeat.ordinal,          repeat.state_format, repeat.state_schema, repeat.state_schema_version,          repeat.state_payload, repeat.state_checksum, repeat.decision,          repeat.plan_fingerprint, repeat.definition_node_id, repeat.lineage,          step.step_logical_id, job.job_instance_id,          definition.manifest_digest AS definition_fingerprint,          definition.manifest AS definition_manifest          FROM oxide_batch.ob_repeat_execution repeat          JOIN oxide_batch.ob_step_execution step ON step.id = repeat.step_execution_id          JOIN oxide_batch.ob_job_execution job ON job.id = step.job_execution_id          JOIN oxide_batch.ob_job_definition definition ON definition.id = job.definition_id {suffix}"
    )
}

fn flow_decision_select(suffix: &str) -> String {
    format!(
        "SELECT decision.id, decision.job_execution_id, \
         decision.source_step_execution_id, decision.reused_decision_id, \
         decision.sequence, decision.source_node_id, decision.observed_outcome, \
         decision.target_node_id, decision.transition_kind, decision.terminal_kind, \
         decision.plan_fingerprint, decision.input_digest, \
         (extract(epoch FROM decision.decided_at) * 1000)::bigint AS decided_ms \
         FROM oxide_batch.ob_flow_decision decision {suffix}"
    )
}

async fn select_nested_child_for_request(
    unit: &mut PostgresUnitOfWork<'_>,
    request: &NestedJobLinkRequest,
) -> Result<JobExecution, RepositoryError> {
    let child_name = request
        .child_definition()
        .job_name()
        .cloned()
        .ok_or(RepositoryError::NestedJobStateCorrupt)?;
    let child_key = JobInstanceKey::new(child_name, request.child_parameters());
    let child_instance = unit
        .select_or_create_job_instance(&child_key)
        .await?
        .instance()
        .clone();
    let latest = unit.latest_job_execution(child_instance.id()).await?;
    let child_execution = match latest {
        None => {
            unit.create_job_execution_with_definition(
                child_instance.id(),
                request.child_definition(),
            )
            .await?
        }
        Some(latest) => {
            let definition =
                load_execution_definition(&mut **unit.transaction()?, latest.id()).await?;
            if &definition != request.child_definition() {
                return Err(RepositoryError::NestedJobStateCorrupt);
            }
            match latest.metadata().status() {
                BatchStatus::Completed => {
                    let parameters =
                        load_execution_parameters(&mut **unit.transaction()?, latest.id()).await?;
                    if &parameters != request.child_parameters() {
                        return Err(RepositoryError::NestedJobStateCorrupt);
                    }
                    latest
                }
                BatchStatus::Failed | BatchStatus::Stopped => {
                    unit.create_job_execution_with_definition(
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
                _ => return Err(RepositoryError::NestedJobStateCorrupt),
            }
        }
    };
    store_execution_parameters(
        &mut **unit.transaction()?,
        child_execution.id(),
        request.child_parameters(),
    )
    .await?;
    Ok(child_execution)
}

fn nested_job_link_select(suffix: &str) -> String {
    format!(
        "SELECT link.parent_job_instance_id, link.parent_job_execution_id, link.node_id, \
         link.child_job_instance_id, link.child_job_execution_id, \
         definition.job_name AS child_job_name, \
         definition.definition_revision AS child_definition_revision, \
         definition.manifest_format AS child_manifest_format, \
         definition.manifest_digest AS child_manifest_digest, \
         definition.manifest AS child_manifest, \
         (extract(epoch FROM link.linked_at) * 1000)::bigint AS linked_ms, \
         link.terminal_status, link.terminal_exit_code, \
         (extract(epoch FROM link.terminal_observed_at) * 1000)::bigint AS terminal_observed_ms \
         FROM oxide_batch.ob_nested_job_link link \
         JOIN oxide_batch.ob_job_definition definition \
           ON definition.id = link.child_definition_id {suffix}"
    )
}

fn encode_job_parameters(parameters: &JobParameters) -> Result<Value, RepositoryError> {
    let mut object = Map::new();
    for (name, parameter) in parameters.iter() {
        let value = parameter.value();
        let (kind, encoded) = match value.kind() {
            ParameterValueKind::String => (
                "string",
                Value::String(
                    value
                        .as_str()
                        .ok_or(RepositoryError::NestedJobStateCorrupt)?
                        .to_owned(),
                ),
            ),
            ParameterValueKind::I64 => (
                "i64",
                Value::Number(
                    value
                        .as_i64()
                        .ok_or(RepositoryError::NestedJobStateCorrupt)?
                        .into(),
                ),
            ),
            ParameterValueKind::U64 => (
                "u64",
                Value::Number(
                    value
                        .as_u64()
                        .ok_or(RepositoryError::NestedJobStateCorrupt)?
                        .into(),
                ),
            ),
            ParameterValueKind::Bool => (
                "bool",
                Value::Bool(
                    value
                        .as_bool()
                        .ok_or(RepositoryError::NestedJobStateCorrupt)?,
                ),
            ),
            _ => return Err(RepositoryError::NestedJobStateCorrupt),
        };
        object.insert(
            name.as_str().to_owned(),
            json!({
                "type": kind,
                "identifying": parameter.is_identifying(),
                "value": encoded,
            }),
        );
    }
    let value = Value::Object(object);
    if serde_json::to_vec(&value)
        .map_err(|_| RepositoryError::NestedJobStateCorrupt)?
        .len()
        > MAX_INSTANCE_KEY_INPUT
    {
        return Err(RepositoryError::NestedJobStateCorrupt);
    }
    Ok(value)
}

fn decode_job_parameters(value: &Value) -> Result<JobParameters, RepositoryError> {
    let object = value
        .as_object()
        .ok_or(RepositoryError::NestedJobStateCorrupt)?;
    let mut parameters = JobParameters::new();
    for (raw_name, envelope) in object {
        let envelope = envelope
            .as_object()
            .ok_or(RepositoryError::NestedJobStateCorrupt)?;
        let identifying = envelope
            .get("identifying")
            .and_then(Value::as_bool)
            .ok_or(RepositoryError::NestedJobStateCorrupt)?;
        let kind = envelope
            .get("type")
            .and_then(Value::as_str)
            .ok_or(RepositoryError::NestedJobStateCorrupt)?;
        let raw_value = envelope
            .get("value")
            .ok_or(RepositoryError::NestedJobStateCorrupt)?;
        let value = match kind {
            "string" => ParameterValue::string(
                raw_value
                    .as_str()
                    .ok_or(RepositoryError::NestedJobStateCorrupt)?,
            )
            .map_err(|_| RepositoryError::NestedJobStateCorrupt)?,
            "i64" => ParameterValue::from(
                raw_value
                    .as_i64()
                    .ok_or(RepositoryError::NestedJobStateCorrupt)?,
            ),
            "u64" => ParameterValue::from(
                raw_value
                    .as_u64()
                    .ok_or(RepositoryError::NestedJobStateCorrupt)?,
            ),
            "bool" => ParameterValue::from(
                raw_value
                    .as_bool()
                    .ok_or(RepositoryError::NestedJobStateCorrupt)?,
            ),
            _ => return Err(RepositoryError::NestedJobStateCorrupt),
        };
        parameters
            .insert(
                ParameterName::new(raw_name.clone())
                    .map_err(|_| RepositoryError::NestedJobStateCorrupt)?,
                JobParameter::new(
                    value,
                    if identifying {
                        ParameterRole::Identifying
                    } else {
                        ParameterRole::NonIdentifying
                    },
                ),
            )
            .map_err(|_| RepositoryError::NestedJobStateCorrupt)?;
    }
    Ok(parameters)
}

fn decode_nested_job_link(row: &PgRow) -> Result<NestedJobLink, RepositoryError> {
    let manifest = row
        .try_get::<Json<Value>, _>("child_manifest")
        .map_err(|_| RepositoryError::NestedJobStateCorrupt)?;
    let canonical =
        serde_json::to_vec(&manifest.0).map_err(|_| RepositoryError::NestedJobStateCorrupt)?;
    let format = row
        .try_get::<i16, _>("child_manifest_format")
        .map_err(|_| RepositoryError::NestedJobStateCorrupt)
        .and_then(|value| {
            u16::try_from(value).map_err(|_| RepositoryError::NestedJobStateCorrupt)
        })?;
    let digest: [u8; 32] = row
        .try_get::<Vec<u8>, _>("child_manifest_digest")
        .map_err(|_| RepositoryError::NestedJobStateCorrupt)?
        .try_into()
        .map_err(|_| RepositoryError::NestedJobStateCorrupt)?;
    let definition = DefinitionIdentity::from_durable(
        JobName::new(read_text(row, "child_job_name")?)
            .map_err(|_| RepositoryError::NestedJobStateCorrupt)?,
        DefinitionRevision::new(read_text(row, "child_definition_revision")?)
            .map_err(|_| RepositoryError::NestedJobStateCorrupt)?,
        format,
        &canonical,
        digest,
    )
    .map_err(|_| RepositoryError::NestedJobStateCorrupt)?;

    let terminal_status = read_optional_text(row, "terminal_status")?;
    let terminal_exit = read_optional_text(row, "terminal_exit_code")?;
    let terminal_ms = read_optional_i64(row, "terminal_observed_ms")?;
    let terminal = match (terminal_status.as_deref(), terminal_exit, terminal_ms) {
        (None, None, None) => None,
        (Some(status @ ("COMPLETED" | "FAILED" | "STOPPED")), Some(exit), Some(observed)) => {
            Some(NestedJobTerminalObservation::new(
                decode_status(status)?,
                ExitStatus::new(
                    ExitCode::new(exit).map_err(|_| RepositoryError::NestedJobStateCorrupt)?,
                ),
                millis_system_time(observed)?,
            ))
        }
        _ => return Err(RepositoryError::NestedJobStateCorrupt),
    };

    Ok(NestedJobLink::new(
        JobInstanceId::new(read_u64(row, "parent_job_instance_id")?)?,
        JobExecutionId::new(read_u64(row, "parent_job_execution_id")?)?,
        NodeId::new(read_text(row, "node_id")?)
            .map_err(|_| RepositoryError::NestedJobStateCorrupt)?,
        definition,
        JobInstanceId::new(read_u64(row, "child_job_instance_id")?)?,
        JobExecutionId::new(read_u64(row, "child_job_execution_id")?)?,
        millis_system_time(read_i64(row, "linked_ms")?)?,
        terminal,
    ))
}

async fn load_nested_job_link(
    transaction: &mut PgConnection,
    parent_job_execution_id: JobExecutionId,
    node_id: &NodeId,
    for_update: bool,
) -> Result<Option<NestedJobLink>, RepositoryError> {
    let suffix = if for_update {
        "WHERE link.parent_job_execution_id = $1 AND link.node_id = $2 FOR UPDATE OF link"
    } else {
        "WHERE link.parent_job_execution_id = $1 AND link.node_id = $2"
    };
    sqlx::query(AssertSqlSafe(nested_job_link_select(suffix)))
        .bind(database_id(
            parent_job_execution_id.get(),
            IdentifierKind::JobExecution,
        )?)
        .bind(node_id.as_str())
        .fetch_optional(transaction)
        .await
        .map_err(|_| RepositoryError::Unavailable)?
        .as_ref()
        .map(decode_nested_job_link)
        .transpose()
}

async fn load_latest_nested_job_link(
    transaction: &mut PgConnection,
    parent_job_instance_id: JobInstanceId,
    node_id: &NodeId,
) -> Result<Option<NestedJobLink>, RepositoryError> {
    sqlx::query(AssertSqlSafe(nested_job_link_select(
        "WHERE link.parent_job_instance_id = $1 AND link.node_id = $2 \
         ORDER BY link.parent_job_execution_id DESC LIMIT 1",
    )))
    .bind(database_id(
        parent_job_instance_id.get(),
        IdentifierKind::JobInstance,
    )?)
    .bind(node_id.as_str())
    .fetch_optional(transaction)
    .await
    .map_err(|_| RepositoryError::Unavailable)?
    .as_ref()
    .map(decode_nested_job_link)
    .transpose()
}

async fn load_execution_parameters(
    transaction: &mut PgConnection,
    execution_id: JobExecutionId,
) -> Result<JobParameters, RepositoryError> {
    let parameters: Json<Value> =
        sqlx::query_scalar("SELECT parameters FROM oxide_batch.ob_job_execution WHERE id = $1")
            .bind(database_id(
                execution_id.get(),
                IdentifierKind::JobExecution,
            )?)
            .fetch_optional(transaction)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .ok_or(RepositoryError::NestedJobStateCorrupt)?;
    decode_job_parameters(&parameters.0)
}

async fn store_execution_parameters(
    transaction: &mut PgConnection,
    execution_id: JobExecutionId,
    parameters: &JobParameters,
) -> Result<(), RepositoryError> {
    let encoded = encode_job_parameters(parameters)?;
    let affected =
        sqlx::query("UPDATE oxide_batch.ob_job_execution SET parameters = $1 WHERE id = $2")
            .bind(Json(encoded))
            .bind(database_id(
                execution_id.get(),
                IdentifierKind::JobExecution,
            )?)
            .execute(transaction)
            .await
            .map_err(|_| RepositoryError::Unavailable)?
            .rows_affected();
    if affected != 1 {
        return Err(RepositoryError::NestedJobStateCorrupt);
    }
    Ok(())
}

async fn load_execution_definition(
    transaction: &mut PgConnection,
    execution_id: JobExecutionId,
) -> Result<DefinitionIdentity, RepositoryError> {
    let row = sqlx::query(
        "SELECT definition.job_name AS child_job_name, \
         definition.definition_revision AS child_definition_revision, \
         definition.manifest_format AS child_manifest_format, \
         definition.manifest_digest AS child_manifest_digest, \
         definition.manifest AS child_manifest \
         FROM oxide_batch.ob_job_execution execution \
         JOIN oxide_batch.ob_job_definition definition ON definition.id = execution.definition_id \
         WHERE execution.id = $1",
    )
    .bind(database_id(
        execution_id.get(),
        IdentifierKind::JobExecution,
    )?)
    .fetch_optional(transaction)
    .await
    .map_err(|_| RepositoryError::Unavailable)?
    .ok_or(RepositoryError::NestedJobStateCorrupt)?;
    let manifest = row
        .try_get::<Json<Value>, _>("child_manifest")
        .map_err(|_| RepositoryError::NestedJobStateCorrupt)?;
    let canonical =
        serde_json::to_vec(&manifest.0).map_err(|_| RepositoryError::NestedJobStateCorrupt)?;
    let format = row
        .try_get::<i16, _>("child_manifest_format")
        .map_err(|_| RepositoryError::NestedJobStateCorrupt)
        .and_then(|value| {
            u16::try_from(value).map_err(|_| RepositoryError::NestedJobStateCorrupt)
        })?;
    let digest: [u8; 32] = row
        .try_get::<Vec<u8>, _>("child_manifest_digest")
        .map_err(|_| RepositoryError::NestedJobStateCorrupt)?
        .try_into()
        .map_err(|_| RepositoryError::NestedJobStateCorrupt)?;
    DefinitionIdentity::from_durable(
        JobName::new(read_text(&row, "child_job_name")?)
            .map_err(|_| RepositoryError::NestedJobStateCorrupt)?,
        DefinitionRevision::new(read_text(&row, "child_definition_revision")?)
            .map_err(|_| RepositoryError::NestedJobStateCorrupt)?,
        format,
        &canonical,
        digest,
    )
    .map_err(|_| RepositoryError::NestedJobStateCorrupt)
}

async fn insert_nested_job_link(
    transaction: &mut PgConnection,
    parent_instance: JobInstanceId,
    parent_execution: JobExecutionId,
    node_id: &NodeId,
    child_execution: JobExecutionId,
    linked_at: SystemTime,
    terminal: Option<&NestedJobTerminalObservation>,
) -> Result<(), RepositoryError> {
    let (child_instance_id, child_definition_id): (i64, i64) = sqlx::query_as(
        "SELECT job_instance_id, definition_id FROM oxide_batch.ob_job_execution WHERE id = $1",
    )
    .bind(database_id(
        child_execution.get(),
        IdentifierKind::JobExecution,
    )?)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|_| RepositoryError::Unavailable)?
    .ok_or(RepositoryError::NestedJobStateCorrupt)?;
    let terminal_status = terminal.map(|value| value.status().as_str());
    let terminal_exit = terminal.map(|value| value.exit_status().code().as_str());
    let terminal_ms = terminal
        .map(|value| system_time_millis(value.observed_at()))
        .transpose()?;
    sqlx::query(
        "INSERT INTO oxide_batch.ob_nested_job_link \
         (parent_job_instance_id, parent_job_execution_id, node_id, child_definition_id, \
          child_job_instance_id, child_job_execution_id, linked_at, terminal_status, \
          terminal_exit_code, terminal_observed_at) \
         VALUES ($1, $2, $3, $4, $5, $6, \
          to_timestamp($7::double precision / 1000.0), $8, $9, \
          CASE WHEN $10::bigint IS NULL THEN NULL \
               ELSE to_timestamp($10::double precision / 1000.0) END)",
    )
    .bind(database_id(
        parent_instance.get(),
        IdentifierKind::JobInstance,
    )?)
    .bind(database_id(
        parent_execution.get(),
        IdentifierKind::JobExecution,
    )?)
    .bind(node_id.as_str())
    .bind(child_definition_id)
    .bind(child_instance_id)
    .bind(database_id(
        child_execution.get(),
        IdentifierKind::JobExecution,
    )?)
    .bind(system_time_millis(linked_at)?)
    .bind(terminal_status)
    .bind(terminal_exit)
    .bind(terminal_ms)
    .execute(transaction)
    .await
    .map_err(|_| RepositoryError::ConcurrentModification)?;
    Ok(())
}

fn partition_select(suffix: &str) -> String {
    format!(
        "SELECT partition.id, partition.step_execution_id, \
         partition.worker_step_execution_id, partition.partition_key, \
         partition.partition_ordinal, partition.status, partition.exit_code, \
         partition.read_count, partition.processed_count, partition.write_count, \
         partition.filter_count, partition.commit_count, partition.rollback_count, \
         partition.context_format, partition.context_schema, \
         partition.context_schema_version, partition.context_payload, \
         partition.context_checksum, partition.version \
         FROM oxide_batch.ob_step_partition partition {suffix}"
    )
}

fn decode_step_partition(row: &PgRow) -> Result<StepPartition, RepositoryError> {
    let id = StepPartitionId::new(read_u64(row, "id")?)?;
    let step_execution_id = StepExecutionId::new(read_u64(row, "step_execution_id")?)?;
    let worker_step_execution_id = read_optional_u64(row, "worker_step_execution_id")?
        .map(StepExecutionId::new)
        .transpose()?;
    let key = PartitionKey::new(read_text(row, "partition_key")?)
        .map_err(|_| RepositoryError::PartitionStateCorrupt)?;
    let ordinal = row
        .try_get::<i32, _>("partition_ordinal")
        .map_err(|_| RepositoryError::PartitionStateCorrupt)
        .and_then(|value| {
            u32::try_from(value).map_err(|_| RepositoryError::PartitionStateCorrupt)
        })?;
    if ordinal == 0 || ordinal > u32::from(MAX_PARTITIONS) {
        return Err(RepositoryError::PartitionStateCorrupt);
    }
    let status = decode_status(&read_text(row, "status")?)?;
    let exit_status = ExitStatus::new(
        ExitCode::new(
            read_optional_text(row, "exit_code")?.unwrap_or_else(|| String::from("UNKNOWN")),
        )
        .map_err(|_| RepositoryError::PartitionStateCorrupt)?,
    );
    let counts = ExecutionCounts::new(
        read_u64(row, "read_count")?,
        read_u64(row, "processed_count")?,
        read_u64(row, "write_count")?,
        read_u64(row, "filter_count")?,
        read_u64(row, "commit_count")?,
        read_u64(row, "rollback_count")?,
    );
    let context = decode_partition_context(row)?;
    let version = ExecutionVersion::new(read_u64(row, "version")?);
    if matches!(status, BatchStatus::Starting) && worker_step_execution_id.is_some()
        || !matches!(status, BatchStatus::Starting) && worker_step_execution_id.is_none()
    {
        return Err(RepositoryError::PartitionStateCorrupt);
    }
    Ok(StepPartition::from_snapshot(
        id,
        step_execution_id,
        worker_step_execution_id,
        key,
        ordinal,
        status,
        exit_status,
        counts,
        context,
        version,
    ))
}

fn decode_partition_context(row: &PgRow) -> Result<ExecutionContext, RepositoryError> {
    let format_version = u16::try_from(
        row.try_get::<i16, _>("context_format")
            .map_err(|_| RepositoryError::PartitionStateCorrupt)?,
    )
    .map_err(|_| RepositoryError::PartitionStateCorrupt)?;
    let schema = read_text(row, "context_schema")?;
    let schema_version = u32::try_from(
        row.try_get::<i32, _>("context_schema_version")
            .map_err(|_| RepositoryError::PartitionStateCorrupt)?,
    )
    .map_err(|_| RepositoryError::PartitionStateCorrupt)?;
    let Json(payload): Json<Value> = row
        .try_get("context_payload")
        .map_err(|_| RepositoryError::PartitionStateCorrupt)?;
    let envelope = json!({
        "format": "oxide-batch.execution-context",
        "format_version": format_version,
        "schema": schema,
        "schema_version": schema_version,
        "payload": payload,
    });
    let bytes =
        serde_json::to_vec(&envelope).map_err(|_| RepositoryError::PartitionStateCorrupt)?;
    let limits = StateLimits::new(MAX_PARTITION_CONTEXT_BYTES, 16)
        .map_err(|_| RepositoryError::PartitionStateCorrupt)?;
    let context = ExecutionContext::from_json(&bytes, limits)
        .map_err(|_| RepositoryError::PartitionStateCorrupt)?;
    let stored_checksum: [u8; 32] = row
        .try_get::<Vec<u8>, _>("context_checksum")
        .map_err(|_| RepositoryError::PartitionStateCorrupt)?
        .try_into()
        .map_err(|_| RepositoryError::PartitionStateCorrupt)?;
    let actual_checksum: [u8; 32] = Sha256::digest(
        context
            .to_json()
            .map_err(|_| RepositoryError::PartitionStateCorrupt)?,
    )
    .into();
    if stored_checksum != actual_checksum {
        return Err(RepositoryError::PartitionStateCorrupt);
    }
    Ok(context)
}

fn partition_count(value: u64) -> Result<i64, RepositoryError> {
    i64::try_from(value).map_err(|_| RepositoryError::PartitionStateCorrupt)
}

fn execution_count(value: u64) -> Result<i64, RepositoryError> {
    i64::try_from(value).map_err(|_| RepositoryError::Unavailable)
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

fn flow_target_node(target: &FlowTarget) -> Option<&str> {
    match target {
        FlowTarget::Node(node) => Some(node.as_str()),
        FlowTarget::Terminal(_) => None,
    }
}

fn flow_terminal_code(target: &FlowTarget) -> Result<Option<&'static str>, RepositoryError> {
    Ok(match target {
        FlowTarget::Node(_) => None,
        FlowTarget::Terminal(TerminalKind::Complete) => Some("COMPLETE"),
        FlowTarget::Terminal(TerminalKind::Fail) => Some("FAIL"),
        FlowTarget::Terminal(TerminalKind::Stop) => Some("STOP"),
        // `TerminalKind` is `#[non_exhaustive]`. A terminal this adapter cannot
        // spell is rejected rather than written as neither node nor terminal.
        FlowTarget::Terminal(_) => return Err(RepositoryError::Unavailable),
    })
}

fn decode_flow_decision(row: &PgRow) -> Result<FlowDecision, RepositoryError> {
    let id = FlowDecisionId::new(read_u64(row, "id")?)?;
    let job_execution_id = JobExecutionId::new(read_u64(row, "job_execution_id")?)?;
    let sequence = FlowDecisionSequence::new(read_u64(row, "sequence")?)
        .map_err(|_| RepositoryError::FlowStateCorrupt)?;
    let source_node_id = NodeId::new(
        row.try_get::<String, _>("source_node_id")
            .map_err(|_| RepositoryError::FlowStateCorrupt)?,
    )
    .map_err(|_| RepositoryError::FlowStateCorrupt)?;
    let source_step_execution_id = row
        .try_get::<Option<i64>, _>("source_step_execution_id")
        .map_err(|_| RepositoryError::FlowStateCorrupt)?
        .map(|value| {
            StepExecutionId::new(
                u64::try_from(value).map_err(|_| RepositoryError::FlowStateCorrupt)?,
            )
            .map_err(RepositoryError::from)
        })
        .transpose()?;
    let reused_decision_id = row
        .try_get::<Option<i64>, _>("reused_decision_id")
        .map_err(|_| RepositoryError::FlowStateCorrupt)?
        .map(|value| {
            FlowDecisionId::new(
                u64::try_from(value).map_err(|_| RepositoryError::FlowStateCorrupt)?,
            )
            .map_err(RepositoryError::from)
        })
        .transpose()?;
    let kind = FlowTransitionKind::from_durable_code(
        &row.try_get::<String, _>("transition_kind")
            .map_err(|_| RepositoryError::FlowStateCorrupt)?,
    )
    .ok_or(RepositoryError::FlowStateCorrupt)?;
    let observed_outcome = ExitCode::new(
        row.try_get::<String, _>("observed_outcome")
            .map_err(|_| RepositoryError::FlowStateCorrupt)?,
    )?;
    let target_node = row
        .try_get::<Option<String>, _>("target_node_id")
        .map_err(|_| RepositoryError::FlowStateCorrupt)?;
    let terminal = row
        .try_get::<Option<String>, _>("terminal_kind")
        .map_err(|_| RepositoryError::FlowStateCorrupt)?;
    let target = match (target_node, terminal.as_deref()) {
        (Some(node), None) => {
            FlowTarget::Node(NodeId::new(node).map_err(|_| RepositoryError::FlowStateCorrupt)?)
        }
        (None, Some("COMPLETE")) => FlowTarget::Terminal(TerminalKind::Complete),
        (None, Some("FAIL")) => FlowTarget::Terminal(TerminalKind::Fail),
        (None, Some("STOP")) => FlowTarget::Terminal(TerminalKind::Stop),
        _ => return Err(RepositoryError::FlowStateCorrupt),
    };
    let fingerprint: [u8; 32] = row
        .try_get::<Vec<u8>, _>("plan_fingerprint")
        .map_err(|_| RepositoryError::FlowStateCorrupt)?
        .try_into()
        .map_err(|_| RepositoryError::FlowStateCorrupt)?;
    let input_digest: [u8; 32] = row
        .try_get::<Vec<u8>, _>("input_digest")
        .map_err(|_| RepositoryError::FlowStateCorrupt)?
        .try_into()
        .map_err(|_| RepositoryError::FlowStateCorrupt)?;
    Ok(FlowDecision::new(
        id,
        job_execution_id,
        sequence,
        source_node_id,
        source_step_execution_id,
        kind,
        observed_outcome,
        target,
        fingerprint,
        input_digest,
        reused_decision_id,
        millis_system_time(read_i64(row, "decided_ms")?)?,
    ))
}

fn repeat_lineage_json(lineage: &RepeatLineage) -> Value {
    Value::Array(
        lineage
            .ancestors()
            .iter()
            .map(|(repeat_id, ordinal)| {
                json!({
                    "repeat_id": repeat_id.as_str(),
                    "ordinal": ordinal.get(),
                })
            })
            .collect(),
    )
}

fn decode_repeat_lineage(value: &Value) -> Result<RepeatLineage, RepositoryError> {
    let entries = value
        .as_array()
        .ok_or(RepositoryError::RepeatStateCorrupt)?;
    let mut ancestors = Vec::with_capacity(entries.len());
    for entry in entries {
        let object = entry
            .as_object()
            .ok_or(RepositoryError::RepeatStateCorrupt)?;
        let repeat_id = RepeatId::new(
            object
                .get("repeat_id")
                .and_then(Value::as_str)
                .ok_or(RepositoryError::RepeatStateCorrupt)?,
        )
        .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
        let ordinal = object
            .get("ordinal")
            .and_then(Value::as_u64)
            .and_then(|value| u32::try_from(value).ok())
            .map(RepeatOrdinal::new)
            .ok_or(RepositoryError::RepeatStateCorrupt)?;
        ancestors.push((repeat_id, ordinal));
    }
    RepeatLineage::from_ancestors(ancestors).ok_or(RepositoryError::RepeatStateCorrupt)
}

fn decode_repeat_execution(row: &PgRow) -> Result<RepeatExecution, RepositoryError> {
    let step_execution_id = StepExecutionId::new(read_u64(row, "step_execution_id")?)?;
    let job_instance_id = JobInstanceId::new(read_u64(row, "job_instance_id")?)?;
    let node_id = NodeId::new(read_text(row, "step_logical_id")?)
        .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
    let definition_node_id = NodeId::new(read_text(row, "definition_node_id")?)
        .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
    let Json(lineage_value): Json<Value> = row
        .try_get("lineage")
        .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
    let lineage = decode_repeat_lineage(&lineage_value)?;
    let repeat_id = RepeatId::new(read_text(row, "repeat_id")?)
        .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
    let ordinal = u32::try_from(read_u64(row, "ordinal")?)
        .map(RepeatOrdinal::new)
        .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
    let format_version = u16::try_from(
        row.try_get::<i16, _>("state_format")
            .map_err(|_| RepositoryError::RepeatStateCorrupt)?,
    )
    .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
    let schema = read_text(row, "state_schema").map_err(|_| RepositoryError::RepeatStateCorrupt)?;
    let schema_version = u32::try_from(
        row.try_get::<i32, _>("state_schema_version")
            .map_err(|_| RepositoryError::RepeatStateCorrupt)?,
    )
    .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
    let Json(payload): Json<Value> = row
        .try_get("state_payload")
        .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
    let envelope = json!({
        "format": "oxide-batch.execution-context",
        "format_version": format_version,
        "schema": schema,
        "schema_version": schema_version,
        "payload": payload,
    });
    let bytes = serde_json::to_vec(&envelope).map_err(|_| RepositoryError::RepeatStateCorrupt)?;
    let state = ExecutionContext::from_json(
        &bytes,
        StateLimits::new(1024 * 1024, 64).map_err(|_| RepositoryError::RepeatStateCorrupt)?,
    )
    .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
    let expected_checksum: [u8; 32] = row
        .try_get::<Vec<u8>, _>("state_checksum")
        .map_err(|_| RepositoryError::RepeatStateCorrupt)?
        .try_into()
        .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
    let actual_checksum: [u8; 32] = Sha256::digest(
        state
            .to_json()
            .map_err(|_| RepositoryError::RepeatStateCorrupt)?,
    )
    .into();
    if expected_checksum != actual_checksum {
        return Err(RepositoryError::RepeatStateCorrupt);
    }
    let decision = RepeatDecision::from_str(
        &read_text(row, "decision").map_err(|_| RepositoryError::RepeatStateCorrupt)?,
    )
    .ok_or(RepositoryError::RepeatStateCorrupt)?;
    let plan_fingerprint: [u8; 32] = row
        .try_get::<Vec<u8>, _>("plan_fingerprint")
        .map_err(|_| RepositoryError::RepeatStateCorrupt)?
        .try_into()
        .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
    let definition_fingerprint: [u8; 32] = row
        .try_get::<Vec<u8>, _>("definition_fingerprint")
        .map_err(|_| RepositoryError::RepeatStateCorrupt)?
        .try_into()
        .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
    let Json(definition_manifest): Json<Value> = row
        .try_get("definition_manifest")
        .map_err(|_| RepositoryError::RepeatStateCorrupt)?;
    if plan_fingerprint != definition_fingerprint {
        return Err(RepositoryError::RepeatStateCorrupt);
    }
    let record = RepeatExecution::new(
        job_instance_id,
        node_id,
        definition_node_id,
        step_execution_id,
        repeat_id,
        lineage,
        ordinal,
        state,
        decision,
        plan_fingerprint,
    );
    let request = RepeatCommitRequest::new(
        record.job_instance_id(),
        record.node_id().clone(),
        record.step_execution_id(),
        record.repeat_id().clone(),
        record.ordinal(),
        record.state().clone(),
        record.decision(),
        *record.plan_fingerprint(),
    )
    .with_definition_node_id(record.definition_node_id().clone())
    .with_lineage(record.lineage().clone());
    match super::repeat_request_manifest_owner(&definition_manifest, &request)
        .ok_or(RepositoryError::RepeatStateCorrupt)?
    {
        super::RepeatManifestOwner::Static if record.node_id() == record.definition_node_id() => {}
        super::RepeatManifestOwner::Partitioned(_)
            if record.node_id() != record.definition_node_id() => {}
        _ => return Err(RepositoryError::RepeatStateCorrupt),
    }
    Ok(record)
}

fn decode_durable_step_state(row: &PgRow) -> Result<PostgresDurableStepState, RepositoryError> {
    let checkpoint = decode_durable_state(
        row,
        "checkpoint_format",
        "checkpoint_schema",
        "checkpoint_schema_version",
        "checkpoint_payload",
        "oxide-batch.checkpoint",
        Checkpoint::from_json,
    )?;
    let execution_context = decode_durable_state(
        row,
        "context_format",
        "context_schema",
        "context_schema_version",
        "context_payload",
        "oxide-batch.execution-context",
        ExecutionContext::from_json,
    )?;
    Ok(PostgresDurableStepState {
        step_execution: decode_step_execution(row)?,
        checkpoint,
        execution_context,
        fault_progress: decode_fault_progress(row)?,
        fault_state: decode_fault_state(row).map_err(|_| RepositoryError::FaultStateCorrupt)?,
    })
}

fn decode_fault_progress(row: &PgRow) -> Result<FaultProgress, RepositoryError> {
    Ok(FaultProgress::new(
        RetryCounts::new(
            read_u64(row, "read_retry_count")?,
            read_u64(row, "process_retry_count")?,
            read_u64(row, "write_retry_count")?,
        ),
        SkipCounts::new(
            read_u64(row, "read_skip_count")?,
            read_u64(row, "process_skip_count")?,
            read_u64(row, "write_skip_count")?,
        ),
        read_u64(row, "rollback_count")?,
        read_u64(row, "no_rollback_count")?,
    ))
}

fn decode_fault_state(row: &PgRow) -> Result<FaultStateEnvelope, FaultStateFormatError> {
    let format_version = u16::try_from(
        row.try_get::<i16, _>("fault_state_format")
            .map_err(|_| FaultStateFormatError::Malformed)?,
    )
    .map_err(|_| FaultStateFormatError::UnsupportedFormat)?;
    let schema: String = row
        .try_get("fault_state_schema")
        .map_err(|_| FaultStateFormatError::Malformed)?;
    let schema_version = u32::try_from(
        row.try_get::<i32, _>("fault_state_schema_version")
            .map_err(|_| FaultStateFormatError::Malformed)?,
    )
    .map_err(|_| FaultStateFormatError::UnsupportedSchemaVersion)?;
    let Json(payload): Json<Value> = row
        .try_get("fault_state_payload")
        .map_err(|_| FaultStateFormatError::Malformed)?;
    let checksum: Vec<u8> = row
        .try_get("fault_state_checksum")
        .map_err(|_| FaultStateFormatError::Malformed)?;
    let checksum: [u8; 32] = checksum
        .try_into()
        .map_err(|_| FaultStateFormatError::ChecksumMismatch)?;
    let bytes = canonical_fault_bytes(&payload)?;
    FaultStateEnvelope::from_canonical_json(
        format_version,
        &schema,
        schema_version,
        &bytes,
        &checksum,
    )
}

/// Rebuilds the exact canonical bytes the durable checksum covers.
///
/// `jsonb` does not preserve the stored byte form, so the adapter re-emits the
/// document through the framework's canonical member order before validating.
fn canonical_fault_bytes(payload: &Value) -> Result<Vec<u8>, FaultStateFormatError> {
    let object = payload
        .as_object()
        .ok_or(FaultStateFormatError::Malformed)?;
    let mut canonical = serde_json::Map::new();
    for member in ["checkpoint", "entries"] {
        canonical.insert(
            String::from(member),
            object
                .get(member)
                .cloned()
                .ok_or(FaultStateFormatError::Malformed)?,
        );
    }
    serde_json::to_vec(&Value::Object(canonical)).map_err(|_| FaultStateFormatError::Malformed)
}

#[allow(clippy::too_many_arguments)]
fn decode_durable_state<T>(
    row: &PgRow,
    format_column: &str,
    schema_column: &str,
    schema_version_column: &str,
    payload_column: &str,
    format: &str,
    decode: impl FnOnce(&[u8], StateLimits) -> Result<T, crate::StateError>,
) -> Result<T, RepositoryError> {
    let format_version = u16::try_from(
        row.try_get::<i16, _>(format_column)
            .map_err(|_| RepositoryError::Unavailable)?,
    )
    .map_err(|_| RepositoryError::Unavailable)?;
    let schema: String = row
        .try_get(schema_column)
        .map_err(|_| RepositoryError::Unavailable)?;
    let schema_version = u32::try_from(
        row.try_get::<i32, _>(schema_version_column)
            .map_err(|_| RepositoryError::Unavailable)?,
    )
    .map_err(|_| RepositoryError::Unavailable)?;
    let Json(payload): Json<Value> = row
        .try_get(payload_column)
        .map_err(|_| RepositoryError::Unavailable)?;
    let envelope = json!({
        "format": format,
        "format_version": format_version,
        "schema": schema,
        "schema_version": schema_version,
        "payload": payload,
    });
    let bytes = serde_json::to_vec(&envelope).map_err(|_| RepositoryError::Unavailable)?;
    let limits = StateLimits::new(1024 * 1024, 64).map_err(|_| RepositoryError::Unavailable)?;
    decode(&bytes, limits).map_err(|_| RepositoryError::Unavailable)
}

fn decode_job_execution(row: &PgRow) -> Result<JobExecution, RepositoryError> {
    let id = JobExecutionId::new(read_u64(row, "id")?)?;
    let instance_id = JobInstanceId::new(read_u64(row, "job_instance_id")?)?;
    let metadata = decode_execution_metadata(row)?;
    let version = ExecutionVersion::new(read_u64(row, "version")?);
    Ok(JobExecution::from_snapshot(
        id,
        instance_id,
        metadata,
        version,
    ))
}

fn decode_step_execution(row: &PgRow) -> Result<StepExecution, RepositoryError> {
    let id = StepExecutionId::new(read_u64(row, "id")?)?;
    let job_id = JobExecutionId::new(read_u64(row, "job_execution_id")?)?;
    let name = StepName::new(
        row.try_get::<String, _>("step_name")
            .map_err(|_| RepositoryError::Unavailable)?,
    )?;
    let metadata = decode_execution_metadata(row)?;
    let version = ExecutionVersion::new(read_u64(row, "version")?);
    Ok(StepExecution::from_snapshot(
        id, job_id, name, metadata, version,
    ))
}

fn decode_recovery_decision(
    id: JobExecutionId,
    row: &PgRow,
) -> Result<RecoveryDecision, RepositoryError> {
    let digest = row
        .try_get::<Vec<u8>, _>("evidence_digest")
        .map_err(|_| RepositoryError::Unavailable)?;
    let evidence_digest: [u8; 32] = digest
        .try_into()
        .map_err(|_| RepositoryError::Unavailable)?;
    Ok(RecoveryDecision::new(
        RecoveryDecisionId::new(read_u64(row, "id")?)?,
        id,
        ExecutionVersion::new(read_u64(row, "execution_version")?),
        decode_status(
            &row.try_get::<String, _>("prior_status")
                .map_err(|_| RepositoryError::Unavailable)?,
        )?,
        decode_status(
            &row.try_get::<String, _>("resulting_status")
                .map_err(|_| RepositoryError::Unavailable)?,
        )?,
        row.try_get("reason_code")
            .map_err(|_| RepositoryError::Unavailable)?,
        row.try_get("operator_reference")
            .map_err(|_| RepositoryError::Unavailable)?,
        evidence_digest,
        millis_system_time(read_i64(row, "decided_ms")?)?,
    ))
}

fn decode_execution_metadata(row: &PgRow) -> Result<ExecutionMetadata, RepositoryError> {
    let status = decode_status(
        &row.try_get::<String, _>("status")
            .map_err(|_| RepositoryError::Unavailable)?,
    )?;
    let exit_status = ExitStatus::new(ExitCode::new(
        row.try_get::<String, _>("exit_code")
            .map_err(|_| RepositoryError::Unavailable)?,
    )?);
    let timestamps = ExecutionTimestamps::new(
        millis_system_time(read_i64(row, "created_ms")?)?,
        read_optional_i64(row, "started_ms")?
            .map(millis_system_time)
            .transpose()?,
        read_optional_i64(row, "ended_ms")?
            .map(millis_system_time)
            .transpose()?,
    )?;
    let counts = ExecutionCounts::new(
        read_u64(row, "read_count")?,
        read_u64(row, "processed_count")?,
        read_u64(row, "write_count")?,
        read_u64(row, "filter_count")?,
        read_u64(row, "commit_count")?,
        read_u64(row, "rollback_count")?,
    );
    let category = row
        .try_get::<Option<String>, _>("failure_category")
        .map_err(|_| RepositoryError::Unavailable)?;
    let failure_id = read_optional_i64(row, "failure_id")?;
    let failure = match (category, failure_id) {
        (None, None) => None,
        (Some(category), Some(id)) => Some(FailureSummary::new(
            decode_failure_category(&category)?,
            FailureId::new(u64::try_from(id).map_err(|_| RepositoryError::Unavailable)?)?,
        )),
        _ => return Err(RepositoryError::Unavailable),
    };
    ExecutionMetadata::new(status, exit_status, timestamps, counts, failure)
        .map_err(RepositoryError::from)
}

async fn update_job_execution(
    transaction: &mut PgConnection,
    execution: &JobExecution,
    updated_at: SystemTime,
    expected: ExecutionVersion,
) -> Result<u64, RepositoryError> {
    update_execution(
        transaction,
        "oxide_batch.ob_job_execution",
        execution.id().get(),
        IdentifierKind::JobExecution,
        execution.metadata(),
        execution.version(),
        updated_at,
        expected,
    )
    .await
}

async fn update_step_execution(
    transaction: &mut PgConnection,
    execution: &StepExecution,
    updated_at: SystemTime,
    expected: ExecutionVersion,
) -> Result<u64, RepositoryError> {
    let metadata = execution.metadata();
    let timestamps = metadata.timestamps();
    let failure = metadata.failure();
    let failure_category = failure.map(|value| encode_failure_category(value.category()));
    let failure_id = failure
        .map(|value| database_id(value.failure_id().get(), IdentifierKind::Failure))
        .transpose()?;
    let counts = metadata.counts();
    let result = sqlx::query(
        "UPDATE oxide_batch.ob_step_execution \
         SET status = $1, exit_code = $2, failure_category = $3, failure_id = $4, \
             started_at = CASE WHEN $5::bigint IS NULL THEN NULL \
                 ELSE to_timestamp($5::double precision / 1000.0) END, \
             ended_at = CASE WHEN $6::bigint IS NULL THEN NULL \
                 ELSE to_timestamp($6::double precision / 1000.0) END, \
             read_count = $7, processed_count = $8, write_count = $9, \
             filter_count = $10, commit_count = $11, rollback_count = $12, \
             updated_at = to_timestamp($13::double precision / 1000.0), version = $14 \
         WHERE id = $15 AND version = $16",
    )
    .bind(metadata.status().to_string())
    .bind(metadata.exit_status().code().as_str())
    .bind(failure_category)
    .bind(failure_id)
    .bind(
        timestamps
            .started_at()
            .map(system_time_millis)
            .transpose()?,
    )
    .bind(timestamps.ended_at().map(system_time_millis).transpose()?)
    .bind(execution_count(counts.read())?)
    .bind(execution_count(counts.processed())?)
    .bind(execution_count(counts.written())?)
    .bind(execution_count(counts.filtered())?)
    .bind(execution_count(counts.committed())?)
    .bind(execution_count(counts.rolled_back())?)
    .bind(system_time_millis(updated_at)?)
    .bind(database_version(execution.version())?)
    .bind(database_id(
        execution.id().get(),
        IdentifierKind::StepExecution,
    )?)
    .bind(database_version(expected)?)
    .execute(transaction)
    .await
    .map_err(|_| RepositoryError::Unavailable)?;
    Ok(result.rows_affected())
}

#[allow(clippy::too_many_arguments)]
async fn update_execution(
    transaction: &mut PgConnection,
    table: &'static str,
    id: u64,
    kind: IdentifierKind,
    metadata: &ExecutionMetadata,
    new_version: ExecutionVersion,
    updated_at: SystemTime,
    expected: ExecutionVersion,
) -> Result<u64, RepositoryError> {
    let query = format!(
        "UPDATE {table} SET status = $1, exit_code = $2, failure_category = $3, \
         failure_id = $4, started_at = CASE WHEN $5::bigint IS NULL THEN NULL \
         ELSE to_timestamp($5::double precision / 1000.0) END, \
         ended_at = CASE WHEN $6::bigint IS NULL THEN NULL \
         ELSE to_timestamp($6::double precision / 1000.0) END, \
         updated_at = to_timestamp($7::double precision / 1000.0), version = $8 \
         WHERE id = $9 AND version = $10"
    );
    let timestamps = metadata.timestamps();
    let failure = metadata.failure();
    let failure_category = failure.map(|value| encode_failure_category(value.category()));
    let failure_id = failure
        .map(|value| database_id(value.failure_id().get(), IdentifierKind::Failure))
        .transpose()?;
    let result = sqlx::query(AssertSqlSafe(query))
        .bind(metadata.status().to_string())
        .bind(metadata.exit_status().code().as_str())
        .bind(failure_category)
        .bind(failure_id)
        .bind(
            timestamps
                .started_at()
                .map(system_time_millis)
                .transpose()?,
        )
        .bind(timestamps.ended_at().map(system_time_millis).transpose()?)
        .bind(system_time_millis(updated_at)?)
        .bind(database_version(new_version)?)
        .bind(database_id(id, kind)?)
        .bind(database_version(expected)?)
        .execute(transaction)
        .await
        .map_err(|_| RepositoryError::Unavailable)?;
    Ok(result.rows_affected())
}

fn database_version(version: ExecutionVersion) -> Result<i64, RepositoryError> {
    i64::try_from(version.get()).map_err(|_| RepositoryError::Unavailable)
}

fn read_i64(row: &PgRow, name: &str) -> Result<i64, RepositoryError> {
    row.try_get(name).map_err(|_| RepositoryError::Unavailable)
}

fn read_optional_i64(row: &PgRow, name: &str) -> Result<Option<i64>, RepositoryError> {
    row.try_get(name).map_err(|_| RepositoryError::Unavailable)
}

fn read_optional_u64(row: &PgRow, name: &str) -> Result<Option<u64>, RepositoryError> {
    read_optional_i64(row, name)?
        .map(|value| u64::try_from(value).map_err(|_| RepositoryError::Unavailable))
        .transpose()
}

fn read_u64(row: &PgRow, name: &str) -> Result<u64, RepositoryError> {
    u64::try_from(read_i64(row, name)?).map_err(|_| RepositoryError::Unavailable)
}

fn decode_status(value: &str) -> Result<BatchStatus, RepositoryError> {
    match value {
        "STARTING" => Ok(BatchStatus::Starting),
        "STARTED" => Ok(BatchStatus::Started),
        "STOPPING" => Ok(BatchStatus::Stopping),
        "STOPPED" => Ok(BatchStatus::Stopped),
        "FAILED" => Ok(BatchStatus::Failed),
        "COMPLETED" => Ok(BatchStatus::Completed),
        "ABANDONED" => Ok(BatchStatus::Abandoned),
        "UNKNOWN" => Ok(BatchStatus::Unknown),
        _ => Err(RepositoryError::Unavailable),
    }
}

/// Maps a facade category to its durable name.
///
/// The four M3 categories are accepted by the schema-2 constraint added in
/// migration `0002`. A schema-1 database rejects them, so no runtime can
/// silently store a value an older reader cannot interpret.
const fn encode_failure_category(value: FailureCategory) -> &'static str {
    value.durable_code()
}

fn decode_failure_category(value: &str) -> Result<FailureCategory, RepositoryError> {
    FailureCategory::from_durable_code(value).ok_or(RepositoryError::Unavailable)
}

fn candidate_execution_ids(candidates: &[PurgeCandidate]) -> Result<Vec<i64>, RepositoryError> {
    candidates
        .iter()
        .map(|candidate| {
            database_id(
                candidate.job_execution_id().get(),
                IdentifierKind::JobExecution,
            )
        })
        .collect()
}

fn candidate_instance_ids(candidates: &[PurgeCandidate]) -> Result<Vec<i64>, RepositoryError> {
    let mut ids = candidates
        .iter()
        .map(|candidate| {
            database_id(
                candidate.job_instance_id().get(),
                IdentifierKind::JobInstance,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    ids.sort_unstable();
    ids.dedup();
    Ok(ids)
}

fn retention_count(value: u64) -> Result<i64, RepositoryError> {
    i64::try_from(value).map_err(|_| RepositoryError::Unavailable)
}

fn operator_request_select(suffix: &str) -> String {
    format!(
        "SELECT request.id, request.job_instance_id, request.job_execution_id, \
         request.action, request.operation_id, request.actor_ref, request.reason_code, \
         request.request_digest, request.observed_version, request.prior_status, \
         request.result_status, request.outcome_class, request.rejection_code, \
         (extract(epoch FROM request.requested_at) * 1000)::bigint AS requested_ms \
         FROM oxide_batch.ob_operator_request request {suffix}"
    )
}

fn retention_action_select(suffix: &str) -> String {
    format!(
        "SELECT retention.id, retention.job_instance_id, retention.action, \
         retention.operation_id, retention.actor_ref, retention.reason_code, \
         retention.plan_digest, retention.batch_bound, \
         retention.deleted_flow_decisions, retention.deleted_recovery_decisions, \
         retention.deleted_operator_requests, retention.deleted_step_partitions, \
         retention.deleted_step_executions, retention.deleted_job_executions, \
         retention.deleted_job_instances, retention.outcome_class, \
         (extract(epoch FROM retention.applied_at) * 1000)::bigint AS applied_ms \
         FROM oxide_batch.ob_retention_action retention {suffix}"
    )
}

fn read_text(row: &PgRow, name: &str) -> Result<String, RepositoryError> {
    row.try_get::<String, _>(name)
        .map_err(|_| RepositoryError::Unavailable)
}

fn read_optional_text(row: &PgRow, name: &str) -> Result<Option<String>, RepositoryError> {
    row.try_get::<Option<String>, _>(name)
        .map_err(|_| RepositoryError::Unavailable)
}

fn read_digest(row: &PgRow, name: &str) -> Result<[u8; 32], RepositoryError> {
    row.try_get::<Vec<u8>, _>(name)
        .map_err(|_| RepositoryError::Unavailable)?
        .try_into()
        .map_err(|_| RepositoryError::Unavailable)
}

fn decode_operator_action(value: &str) -> Result<OperatorAction, RepositoryError> {
    Ok(match value {
        "LAUNCH" => OperatorAction::Launch,
        "RESTART" => OperatorAction::Restart,
        "FORK" => OperatorAction::Fork,
        "STOP" => OperatorAction::Stop,
        "ABANDON" => OperatorAction::Abandon,
        "RECOVER" => OperatorAction::Recover,
        _ => return Err(RepositoryError::Unavailable),
    })
}

fn decode_retention_action(value: &str) -> Result<RetentionAction, RepositoryError> {
    Ok(match value {
        "HOLD" => RetentionAction::Hold,
        "RELEASE_HOLD" => RetentionAction::ReleaseHold,
        "APPLY_PURGE" => RetentionAction::ApplyPurge,
        _ => return Err(RepositoryError::Unavailable),
    })
}

fn decode_operator_outcome(value: &str) -> Result<OperatorOutcomeClass, RepositoryError> {
    Ok(match value {
        "APPLIED" => OperatorOutcomeClass::Applied,
        "REJECTED" => OperatorOutcomeClass::Rejected,
        _ => return Err(RepositoryError::Unavailable),
    })
}

fn decode_retention_outcome(value: &str) -> Result<RetentionOutcome, RepositoryError> {
    Ok(match value {
        "APPLIED" => RetentionOutcome::Applied,
        "REJECTED" => RetentionOutcome::Rejected,
        _ => return Err(RepositoryError::Unavailable),
    })
}

fn decode_operator_rejection(
    value: &str,
    row: &PgRow,
) -> Result<OperatorRejection, RepositoryError> {
    Ok(match value {
        "OPTIMISTIC_CONFLICT" => OperatorRejection::OptimisticConflict {
            current: ExecutionVersion::new(
                read_optional_u64(row, "observed_version")?.unwrap_or(0),
            ),
        },
        "INVALID_STATE" => OperatorRejection::InvalidState {
            status: read_optional_text(row, "prior_status")?
                .as_deref()
                .map(decode_status)
                .transpose()?
                .unwrap_or(BatchStatus::Unknown),
        },
        "INSTANCE_COMPLETED" => OperatorRejection::InstanceCompleted,
        "INSTANCE_ABANDONED" => OperatorRejection::InstanceAbandoned,
        "EXECUTION_ALREADY_ACTIVE" => OperatorRejection::ExecutionAlreadyActive {
            execution_id: JobExecutionId::new(read_u64(row, "job_execution_id")?)?,
            status: read_optional_text(row, "prior_status")?
                .as_deref()
                .map(decode_status)
                .transpose()?
                .unwrap_or(BatchStatus::Unknown),
        },
        "INCOMPATIBLE_DEFINITION" => OperatorRejection::IncompatibleDefinition,
        "RESTART_WITHOUT_PRIOR_ATTEMPT" => OperatorRejection::RestartWithoutPriorAttempt,
        "START_LIMIT_EXCEEDED" => OperatorRejection::StartLimitExceeded,
        "UNRESOLVED_RECOVERY_REQUIRED" => OperatorRejection::UnresolvedRecoveryRequired,
        "EXECUTION_NOT_FOUND" => OperatorRejection::ExecutionNotFound,
        "INSTANCE_NOT_FOUND" => OperatorRejection::InstanceNotFound,
        "UNSUPPORTED_ACTION" => OperatorRejection::UnsupportedAction,
        _ => return Err(RepositoryError::Unavailable),
    })
}

fn decode_operator_record(row: &PgRow) -> Result<OperatorRecord, RepositoryError> {
    let id = OperatorRequestId::new(read_u64(row, "id")?)?;
    let action = decode_operator_action(&read_text(row, "action")?)?;
    let outcome = decode_operator_outcome(&read_text(row, "outcome_class")?)?;
    let rejection = read_optional_text(row, "rejection_code")?
        .map(|code| decode_operator_rejection(&code, row))
        .transpose()?;
    let draft = OperatorRecordDraft::from_durable(
        action,
        OperationId::new(read_text(row, "operation_id")?)
            .map_err(|_| RepositoryError::Unavailable)?,
        ActorRef::new(read_text(row, "actor_ref")?).map_err(|_| RepositoryError::Unavailable)?,
        read_optional_text(row, "reason_code")?
            .map(ReasonCode::new)
            .transpose()
            .map_err(|_| RepositoryError::Unavailable)?,
        RequestDigest::from_bytes(read_digest(row, "request_digest")?),
        read_optional_u64(row, "job_instance_id")?
            .map(JobInstanceId::new)
            .transpose()?,
        read_optional_u64(row, "job_execution_id")?
            .map(JobExecutionId::new)
            .transpose()?,
        read_optional_u64(row, "observed_version")?.map(ExecutionVersion::new),
        read_optional_text(row, "prior_status")?
            .as_deref()
            .map(decode_status)
            .transpose()?,
        read_optional_text(row, "result_status")?
            .as_deref()
            .map(decode_status)
            .transpose()?,
        outcome,
        rejection,
        millis_system_time(read_i64(row, "requested_ms")?)?,
    );
    Ok(OperatorRecord::from_parts(id, draft))
}

fn decode_retention_record(row: &PgRow) -> Result<RetentionRecord, RepositoryError> {
    let id = RetentionActionId::new(read_u64(row, "id")?)?;
    let counts = PurgeCounts::new(
        read_u64(row, "deleted_flow_decisions")?,
        read_u64(row, "deleted_recovery_decisions")?,
        read_u64(row, "deleted_operator_requests")?,
        read_u64(row, "deleted_step_partitions")?,
        read_u64(row, "deleted_step_executions")?,
        read_u64(row, "deleted_job_executions")?,
        read_u64(row, "deleted_job_instances")?,
    );
    let batch_bound = row
        .try_get::<Option<i32>, _>("batch_bound")
        .map_err(|_| RepositoryError::Unavailable)?
        .map(|bound| {
            u32::try_from(bound)
                .map_err(|_| RepositoryError::Unavailable)
                .and_then(|bound| {
                    PurgeBatchBound::new(bound).map_err(|_| RepositoryError::Unavailable)
                })
        })
        .transpose()?;
    let plan_digest = row
        .try_get::<Option<Vec<u8>>, _>("plan_digest")
        .map_err(|_| RepositoryError::Unavailable)?
        .map(|digest| <[u8; 32]>::try_from(digest).map_err(|_| RepositoryError::Unavailable))
        .transpose()?;
    let draft = RetentionRecordDraft::from_durable(
        decode_retention_action(&read_text(row, "action")?)?,
        OperationId::new(read_text(row, "operation_id")?)
            .map_err(|_| RepositoryError::Unavailable)?,
        ActorRef::new(read_text(row, "actor_ref")?).map_err(|_| RepositoryError::Unavailable)?,
        ReasonCode::new(read_text(row, "reason_code")?)
            .map_err(|_| RepositoryError::Unavailable)?,
        read_optional_u64(row, "job_instance_id")?
            .map(JobInstanceId::new)
            .transpose()?,
        plan_digest,
        counts,
        batch_bound,
        decode_retention_outcome(&read_text(row, "outcome_class")?)?,
        millis_system_time(read_i64(row, "applied_ms")?)?,
    );
    Ok(RetentionRecord::from_parts(id, draft))
}

fn decode_retention_hold(
    id: JobInstanceId,
    row: &PgRow,
) -> Result<Option<RetentionHold>, RepositoryError> {
    let Some(actor) = read_optional_text(row, "hold_actor")? else {
        return Ok(None);
    };
    let reason = read_optional_text(row, "hold_reason")?.ok_or(RepositoryError::Unavailable)?;
    let placed_ms = read_optional_i64(row, "placed_ms")?.ok_or(RepositoryError::Unavailable)?;
    Ok(Some(RetentionHold::new(
        id,
        ActorRef::new(actor).map_err(|_| RepositoryError::Unavailable)?,
        ReasonCode::new(reason).map_err(|_| RepositoryError::Unavailable)?,
        millis_system_time(placed_ms)?,
    )))
}

/// The bounded keyset read port of [`PostgresJobRepository`].
///
/// Each page is one statement executed under the configured statement timeout
/// and the adapter's ordinary read committed isolation. No page takes a lock
/// or participates in a chunk transaction, and cross-page snapshot isolation
/// is not provided.
///
/// The unresolved-execution age bound compares the durable `updated_at` column
/// against repository server time. It never consults the inspecting process's
/// wall clock and never updates a row.
#[derive(Clone)]
pub struct PostgresExplorer {
    repository: PostgresJobRepository,
}

impl PostgresExplorer {
    /// Binds one durable repository to the bounded read port.
    #[must_use]
    pub const fn new(repository: PostgresJobRepository) -> Self {
        Self { repository }
    }

    async fn fetch_all(
        &self,
        query: sqlx::query::Query<'_, Postgres, PgArguments>,
    ) -> Result<Vec<PgRow>, ExplorerError> {
        let mut connection = self
            .repository
            .begin_connection()
            .await
            .map_err(ExplorerError::Repository)?;
        let result = query.fetch_all(&mut *connection).await;
        let _ = sqlx::query("ROLLBACK").execute(&mut *connection).await;
        result.map_err(|error| classify_explorer_error(&error))
    }

    async fn fetch_optional(
        &self,
        query: sqlx::query::Query<'_, Postgres, PgArguments>,
    ) -> Result<Option<PgRow>, ExplorerError> {
        let mut connection = self
            .repository
            .begin_connection()
            .await
            .map_err(ExplorerError::Repository)?;
        let result = query.fetch_optional(&mut *connection).await;
        let _ = sqlx::query("ROLLBACK").execute(&mut *connection).await;
        result.map_err(|error| classify_explorer_error(&error))
    }
}

impl fmt::Debug for PostgresExplorer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PostgresExplorer")
            .finish_non_exhaustive()
    }
}

fn classify_explorer_error(error: &sqlx::Error) -> ExplorerError {
    if let sqlx::Error::Database(database) = error
        && database.code().as_deref() == Some("57014")
    {
        return ExplorerError::Timeout;
    }
    ExplorerError::Repository(RepositoryError::Unavailable)
}

const fn ceiling_source(query: &ExplorerQuery) -> Option<&'static str> {
    Some(match query {
        ExplorerQuery::JobNames => "SELECT max(id) AS ceiling FROM oxide_batch.ob_job_definition",
        ExplorerQuery::Instances { .. } => {
            "SELECT max(id) AS ceiling FROM oxide_batch.ob_job_instance WHERE job_name = $1"
        }
        ExplorerQuery::Executions { .. } | ExplorerQuery::UnresolvedExecutions { .. } => {
            "SELECT max(id) AS ceiling FROM oxide_batch.ob_job_execution"
        }
        ExplorerQuery::StepExecutions { .. } => {
            "SELECT max(id) AS ceiling FROM oxide_batch.ob_step_execution"
        }
        ExplorerQuery::RecoveryDecisions { .. } => {
            "SELECT max(id) AS ceiling FROM oxide_batch.ob_recovery_decision"
        }
        ExplorerQuery::FlowDecisions { .. } => {
            "SELECT max(id) AS ceiling FROM oxide_batch.ob_flow_decision"
        }
        ExplorerQuery::StepPartitions { .. } => {
            "SELECT max(id) AS ceiling FROM oxide_batch.ob_step_partition"
        }
        ExplorerQuery::OperatorRequests { .. } => {
            "SELECT max(id) AS ceiling FROM oxide_batch.ob_operator_request"
        }
        ExplorerQuery::DefinitionRevisions { .. } | ExplorerQuery::DefinitionUpgrades { .. } => {
            "SELECT max(id) AS ceiling FROM oxide_batch.ob_job_definition              WHERE job_name = $1 AND artifact_identity IS NOT NULL"
        }
        ExplorerQuery::ForkLineages { .. } => {
            "SELECT max(target_job_execution_id) AS ceiling              FROM oxide_batch.ob_job_fork_lineage WHERE source_job_execution_id = $1"
        }
        ExplorerQuery::NestedJobLinks { .. } => {
            "SELECT max(child_job_execution_id) AS ceiling              FROM oxide_batch.ob_nested_job_link WHERE parent_job_execution_id = $1"
        }
        ExplorerQuery::ScopeResolutions { .. } => {
            "SELECT max(id) AS ceiling FROM oxide_batch.ob_scope_resolution_provenance              WHERE owner_job_execution_id = $1"
        }
        _ => return None,
    })
}

fn window_limit(window: &QueryWindow) -> i64 {
    i64::from(window.limit())
}

fn window_ceiling(window: &QueryWindow) -> Result<i64, ExplorerError> {
    i64::try_from(window.ceiling())
        .map_err(|_| ExplorerError::Repository(RepositoryError::Unavailable))
}

fn window_identity(window: &QueryWindow) -> Result<Option<i64>, ExplorerError> {
    match window.after() {
        Some(CursorKey::Identity(value)) => i64::try_from(*value)
            .map(Some)
            .map_err(|_| ExplorerError::Cursor(CursorError::CursorInvalid)),
        Some(_) => Err(ExplorerError::Cursor(CursorError::CursorInvalid)),
        None => Ok(None),
    }
}

fn window_ordered(window: &QueryWindow) -> Result<Option<(i64, i64)>, ExplorerError> {
    match window.after() {
        Some(CursorKey::Ordered { primary, identity }) => {
            let primary = i64::try_from(*primary)
                .map_err(|_| ExplorerError::Cursor(CursorError::CursorInvalid))?;
            let identity = i64::try_from(*identity)
                .map_err(|_| ExplorerError::Cursor(CursorError::CursorInvalid))?;
            Ok(Some((primary, identity)))
        }
        Some(_) => Err(ExplorerError::Cursor(CursorError::CursorInvalid)),
        None => Ok(None),
    }
}

fn window_name(window: &QueryWindow) -> Result<Option<String>, ExplorerError> {
    match window.after() {
        Some(CursorKey::Name(value)) => Ok(Some(value.clone())),
        Some(_) => Err(ExplorerError::Cursor(CursorError::CursorInvalid)),
        None => Ok(None),
    }
}

fn explorer_id(value: u64, kind: IdentifierKind) -> Result<i64, ExplorerError> {
    database_id(value, kind).map_err(ExplorerError::Repository)
}

fn explorer_digest(
    row: &PgRow,
    column: &str,
    corrupt: RepositoryError,
) -> Result<[u8; 32], ExplorerError> {
    row.try_get::<Vec<u8>, _>(column)
        .map_err(|_| ExplorerError::Repository(corrupt.clone()))?
        .try_into()
        .map_err(|_| ExplorerError::Repository(corrupt))
}

fn explorer_definition_descriptor(
    row: &PgRow,
    revision: &str,
    format: &str,
    digest: &str,
    corrupt: RepositoryError,
) -> Result<DefinitionDescriptor, ExplorerError> {
    let revision = DefinitionRevision::new(
        read_text(row, revision).map_err(|_| ExplorerError::Repository(corrupt.clone()))?,
    )
    .map_err(|_| ExplorerError::Repository(corrupt.clone()))?;
    let format = row
        .try_get::<i16, _>(format)
        .map_err(|_| ExplorerError::Repository(corrupt.clone()))
        .and_then(|value| {
            u16::try_from(value).map_err(|_| ExplorerError::Repository(corrupt.clone()))
        })?;
    let digest = explorer_digest(row, digest, corrupt)?;
    Ok(DefinitionDescriptor::new(revision, format, digest))
}

fn explorer_restart_controls(
    definition: &DefinitionIdentity,
) -> Result<(RestartPolicy, Vec<RestartControlDescriptor>), ExplorerError> {
    fn policy(value: Option<&Value>) -> Result<RestartPolicy, ExplorerError> {
        match value {
            None => Ok(RestartPolicy::Restartable),
            Some(Value::String(value)) if value == "not_restartable" => {
                Ok(RestartPolicy::NotRestartable)
            }
            _ => Err(ExplorerError::Repository(
                RepositoryError::DefinitionRegistryStateCorrupt,
            )),
        }
    }

    fn visit(
        value: &Value,
        controls: &mut std::collections::BTreeMap<NodeId, RestartControlDescriptor>,
    ) -> Result<(), ExplorerError> {
        match value {
            Value::Object(object) => {
                if let (Some(id), Some(start)) = (
                    object.get("id").and_then(Value::as_str),
                    object.get("start").and_then(Value::as_object),
                ) {
                    let node = NodeId::new(id).map_err(|_| {
                        ExplorerError::Repository(RepositoryError::DefinitionRegistryStateCorrupt)
                    })?;
                    let limit = start
                        .get("start_limit")
                        .and_then(Value::as_u64)
                        .and_then(|value| u32::try_from(value).ok())
                        .ok_or(ExplorerError::Repository(
                            RepositoryError::DefinitionRegistryStateCorrupt,
                        ))?;
                    let allow = start
                        .get("allow_start_if_complete")
                        .and_then(Value::as_bool)
                        .ok_or(ExplorerError::Repository(
                            RepositoryError::DefinitionRegistryStateCorrupt,
                        ))?;
                    let restart = policy(start.get("restart_policy"))?;
                    if controls
                        .insert(
                            node.clone(),
                            RestartControlDescriptor::new(node, limit, allow, restart),
                        )
                        .is_some()
                    {
                        return Err(ExplorerError::Repository(
                            RepositoryError::DefinitionRegistryStateCorrupt,
                        ));
                    }
                }
                for child in object.values() {
                    visit(child, controls)?;
                }
            }
            Value::Array(values) => {
                for child in values {
                    visit(child, controls)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    let document = serde_json::from_slice::<Value>(definition.canonical_manifest())
        .map_err(|_| ExplorerError::Repository(RepositoryError::DefinitionRegistryStateCorrupt))?;
    let object = document.as_object().ok_or(ExplorerError::Repository(
        RepositoryError::DefinitionRegistryStateCorrupt,
    ))?;
    let job_policy = policy(object.get("restart_policy"))?;
    let mut controls = std::collections::BTreeMap::new();
    visit(&document, &mut controls)?;
    Ok((job_policy, controls.into_values().collect()))
}

fn decode_definition_revision_projection(
    row: &PgRow,
) -> Result<DefinitionRevisionProjection, ExplorerError> {
    let registration = decode_definition_registration(row).map_err(ExplorerError::Repository)?;
    let order = read_u64(row, "explorer_order").map_err(ExplorerError::Repository)?;
    let (restart_policy, restart_controls) = explorer_restart_controls(registration.definition())?;
    Ok(DefinitionRevisionProjection::new(
        order,
        registration.job_name().clone(),
        registration.artifact().clone(),
        DefinitionDescriptor::new(
            registration.definition().revision().clone(),
            registration.definition().manifest_format(),
            *registration.definition().manifest_digest(),
        ),
        restart_policy,
        restart_controls,
    ))
}

fn decode_definition_upgrade_projection(
    row: &PgRow,
) -> Result<DefinitionUpgradeProjection, ExplorerError> {
    let corrupt = RepositoryError::DefinitionUpgradeFailed;
    let source_order =
        read_u64(row, "source_order").map_err(|_| ExplorerError::Repository(corrupt.clone()))?;
    let target_order =
        read_u64(row, "target_order").map_err(|_| ExplorerError::Repository(corrupt.clone()))?;
    let job_name = JobName::new(
        read_text(row, "job_name").map_err(|_| ExplorerError::Repository(corrupt.clone()))?,
    )
    .map_err(|_| ExplorerError::Repository(corrupt.clone()))?;
    let key = DefinitionUpgradeKey::new(
        read_text(row, "upgrade_key").map_err(|_| ExplorerError::Repository(corrupt.clone()))?,
    )
    .map_err(|_| ExplorerError::Repository(corrupt.clone()))?;
    let revision = read_optional_text(row, "upgrade_revision")
        .map_err(|_| ExplorerError::Repository(corrupt.clone()))?
        .map(DefinitionUpgradeRevision::new)
        .transpose()
        .map_err(|_| ExplorerError::Repository(corrupt.clone()))?;
    let from = explorer_definition_descriptor(
        row,
        "from_revision",
        "from_manifest_format",
        "from_manifest_digest",
        corrupt.clone(),
    )?;
    let to = explorer_definition_descriptor(
        row,
        "to_revision",
        "to_manifest_format",
        "to_manifest_digest",
        corrupt.clone(),
    )?;
    let count = |column: &str| {
        read_u64(row, column)
            .map_err(|_| ExplorerError::Repository(corrupt.clone()))
            .and_then(|value| {
                usize::try_from(value).map_err(|_| ExplorerError::Repository(corrupt.clone()))
            })
    };
    Ok(DefinitionUpgradeProjection::new(
        source_order,
        target_order,
        job_name,
        key,
        revision,
        from,
        to,
        count("step_mapping_count")?,
        count("node_mapping_count")?,
        count("transform_count")?,
    ))
}

fn decode_fork_lineage_projection(row: &PgRow) -> Result<ForkLineageProjection, ExplorerError> {
    let corrupt = RepositoryError::ForkStateCorrupt;
    let target_definition = explorer_definition_descriptor(
        row,
        "target_revision",
        "target_manifest_format",
        "target_manifest_digest",
        corrupt.clone(),
    )?;
    let target_artifact = DefinitionArtifactId::new(
        read_text(row, "target_artifact")
            .map_err(|_| ExplorerError::Repository(corrupt.clone()))?,
    )
    .map_err(|_| ExplorerError::Repository(corrupt.clone()))?;
    Ok(ForkLineageProjection::new(
        JobExecutionId::new(
            read_u64(row, "source_job_execution_id")
                .map_err(|_| ExplorerError::Repository(corrupt.clone()))?,
        )
        .map_err(|_| ExplorerError::Repository(corrupt.clone()))?,
        ExecutionVersion::new(
            read_u64(row, "source_execution_version")
                .map_err(|_| ExplorerError::Repository(corrupt.clone()))?,
        ),
        explorer_digest(row, "source_definition_digest", corrupt.clone())?,
        explorer_digest(row, "source_state_digest", corrupt.clone())?,
        target_definition,
        target_artifact,
        JobInstanceId::new(
            read_u64(row, "target_job_instance_id")
                .map_err(|_| ExplorerError::Repository(corrupt.clone()))?,
        )
        .map_err(|_| ExplorerError::Repository(corrupt.clone()))?,
        JobExecutionId::new(
            read_u64(row, "target_job_execution_id")
                .map_err(|_| ExplorerError::Repository(corrupt.clone()))?,
        )
        .map_err(|_| ExplorerError::Repository(corrupt.clone()))?,
        explorer_digest(row, "target_parameters_digest", corrupt.clone())?,
        row.try_get::<bool, _>("transformed")
            .map_err(|_| ExplorerError::Repository(corrupt))?,
    ))
}

fn nested_job_link_projection(link: &NestedJobLink) -> NestedJobLinkProjection {
    NestedJobLinkProjection::new(
        link.parent_job_instance_id(),
        link.parent_job_execution_id(),
        link.node_id().clone(),
        DefinitionDescriptor::new(
            link.child_definition().revision().clone(),
            link.child_definition().manifest_format(),
            *link.child_definition().manifest_digest(),
        ),
        link.child_job_instance_id(),
        link.child_job_execution_id(),
        link.linked_at(),
        link.terminal().cloned(),
    )
}

fn decode_repeat_state_projection(row: &PgRow) -> Result<RepeatStateProjection, ExplorerError> {
    let corrupt = RepositoryError::RepeatStateCorrupt;
    let plan_fingerprint = explorer_digest(row, "plan_fingerprint", corrupt.clone())?;
    let definition_fingerprint = explorer_digest(row, "definition_fingerprint", corrupt.clone())?;
    if plan_fingerprint != definition_fingerprint {
        return Err(ExplorerError::Repository(corrupt));
    }
    let Json(lineage_value): Json<Value> = row
        .try_get("lineage")
        .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?;
    let lineage = decode_repeat_lineage(&lineage_value).map_err(ExplorerError::Repository)?;
    let format_version = u16::try_from(
        row.try_get::<i16, _>("state_format")
            .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?,
    )
    .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?;
    let schema_id = StateSchemaId::new(
        read_text(row, "state_schema")
            .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?,
    )
    .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?;
    let schema_version = u32::try_from(
        row.try_get::<i32, _>("state_schema_version")
            .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?,
    )
    .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))
    .and_then(|value| {
        StateSchemaVersion::new(value)
            .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))
    })?;
    let encoded_len = usize::try_from(
        read_i64(row, "state_bytes")
            .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?,
    )
    .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?;
    let ordinal = u32::try_from(
        read_u64(row, "ordinal")
            .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?,
    )
    .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?;
    let decision = RepeatDecision::from_str(
        &read_text(row, "decision")
            .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?,
    )
    .ok_or(ExplorerError::Repository(
        RepositoryError::RepeatStateCorrupt,
    ))?;
    Ok(RepeatStateProjection::new(
        JobInstanceId::new(
            read_u64(row, "job_instance_id")
                .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?,
        )
        .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?,
        NodeId::new(
            read_text(row, "step_logical_id")
                .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?,
        )
        .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?,
        NodeId::new(
            read_text(row, "definition_node_id")
                .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?,
        )
        .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?,
        StepExecutionId::new(
            read_u64(row, "step_execution_id")
                .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?,
        )
        .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?,
        RepeatId::new(
            read_text(row, "repeat_id")
                .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?,
        )
        .map_err(|_| ExplorerError::Repository(RepositoryError::RepeatStateCorrupt))?,
        lineage,
        ordinal,
        StateEnvelopeDescriptor::new(
            DurableStateKind::ExecutionContext,
            format_version,
            schema_id,
            schema_version,
            encoded_len,
        ),
        decision,
        plan_fingerprint,
    ))
}

fn job_execution_projection_select(suffix: &str) -> String {
    format!(
        "SELECT execution.id, execution.job_instance_id, instance.job_name, \
         execution.attempt, execution.status, execution.exit_code, \
         execution.failure_category, execution.failure_id, \
         (extract(epoch FROM execution.created_at) * 1000)::bigint AS created_ms, \
         (extract(epoch FROM execution.started_at) * 1000)::bigint AS started_ms, \
         (extract(epoch FROM execution.ended_at) * 1000)::bigint AS ended_ms, \
         (extract(epoch FROM execution.updated_at) * 1000)::bigint AS updated_ms, \
         (extract(epoch FROM execution.stop_requested_at) * 1000)::bigint AS stop_ms, \
         (execution.owner_token IS NOT NULL) AS owner_recorded, execution.version, \
         definition.definition_revision, definition.manifest_format, \
         definition.manifest_digest, execution.context_format, \
         execution.context_schema, execution.context_schema_version, \
         pg_column_size(execution.context_payload)::bigint AS context_bytes \
         FROM oxide_batch.ob_job_execution execution \
         JOIN oxide_batch.ob_job_instance instance \
           ON instance.id = execution.job_instance_id \
         JOIN oxide_batch.ob_job_definition definition \
           ON definition.id = execution.definition_id {suffix}"
    )
}

fn step_execution_projection_select(suffix: &str) -> String {
    format!(
        "SELECT execution.id, execution.job_execution_id, execution.step_name, \
         execution.step_logical_id, execution.status, execution.exit_code, \
         execution.read_count, execution.processed_count, execution.write_count, \
         execution.filter_count, execution.commit_count, execution.rollback_count, \
         execution.failure_category, execution.failure_id, execution.version, \
         (extract(epoch FROM execution.created_at) * 1000)::bigint AS created_ms, \
         (extract(epoch FROM execution.started_at) * 1000)::bigint AS started_ms, \
         (extract(epoch FROM execution.ended_at) * 1000)::bigint AS ended_ms, \
         execution.checkpoint_format, execution.checkpoint_schema, \
         execution.checkpoint_schema_version, \
         pg_column_size(execution.checkpoint_payload)::bigint AS checkpoint_bytes, \
         execution.context_format, execution.context_schema, \
         execution.context_schema_version, \
         pg_column_size(execution.context_payload)::bigint AS context_bytes \
         FROM oxide_batch.ob_step_execution execution {suffix}"
    )
}

fn step_partition_projection_select(suffix: &str) -> String {
    format!(
        "SELECT partition.id, partition.step_execution_id, \
         partition.worker_step_execution_id, partition.partition_key, \
         partition.partition_ordinal, partition.status, partition.exit_code, \
         partition.read_count, partition.processed_count, partition.write_count, \
         partition.filter_count, partition.commit_count, partition.rollback_count, \
         partition.version, partition.context_format, partition.context_schema, \
         partition.context_schema_version, \
         pg_column_size(partition.context_payload)::bigint AS context_bytes \
         FROM oxide_batch.ob_step_partition partition {suffix}"
    )
}

fn decode_state_descriptor(
    row: &PgRow,
    kind: DurableStateKind,
    format: &str,
    schema: &str,
    schema_version: &str,
    bytes: &str,
) -> Result<StateEnvelopeDescriptor, ExplorerError> {
    let unavailable = || ExplorerError::Repository(RepositoryError::Unavailable);
    let format_version = row
        .try_get::<i16, _>(format)
        .map_err(|_| unavailable())
        .and_then(|value| u16::try_from(value).map_err(|_| unavailable()))?;
    let schema_id = StateSchemaId::new(read_text(row, schema).map_err(ExplorerError::Repository)?)
        .map_err(|_| unavailable())?;
    let schema_version = row
        .try_get::<i32, _>(schema_version)
        .map_err(|_| unavailable())
        .and_then(|value| u32::try_from(value).map_err(|_| unavailable()))
        .and_then(|value| StateSchemaVersion::new(value).map_err(|_| unavailable()))?;
    let encoded_len = read_optional_i64(row, bytes)
        .map_err(ExplorerError::Repository)?
        .and_then(|value| usize::try_from(value).ok())
        .unwrap_or(0);
    Ok(StateEnvelopeDescriptor::new(
        kind,
        format_version,
        schema_id,
        schema_version,
        encoded_len,
    ))
}

fn decode_projection_counts(row: &PgRow) -> Result<ExecutionCounts, ExplorerError> {
    let read = |name: &str| read_u64(row, name).map_err(ExplorerError::Repository);
    Ok(ExecutionCounts::new(
        read("read_count")?,
        read("processed_count")?,
        read("write_count")?,
        read("filter_count")?,
        read("commit_count")?,
        read("rollback_count")?,
    ))
}

fn decode_projection_failure(row: &PgRow) -> Result<Option<FailureSummary>, ExplorerError> {
    let unavailable = || ExplorerError::Repository(RepositoryError::Unavailable);
    let category =
        read_optional_text(row, "failure_category").map_err(ExplorerError::Repository)?;
    let failure_id = read_optional_u64(row, "failure_id").map_err(ExplorerError::Repository)?;
    match (category, failure_id) {
        (Some(category), Some(failure_id)) => Ok(Some(FailureSummary::new(
            decode_failure_category(&category).map_err(|_| unavailable())?,
            FailureId::new(failure_id).map_err(|_| unavailable())?,
        ))),
        (None, None) => Ok(None),
        _ => Err(unavailable()),
    }
}

fn decode_projection_timestamps(row: &PgRow) -> Result<ExecutionTimestamps, ExplorerError> {
    let unavailable = || ExplorerError::Repository(RepositoryError::Unavailable);
    let created =
        millis_system_time(read_i64(row, "created_ms").map_err(ExplorerError::Repository)?)
            .map_err(|_| unavailable())?;
    let started = read_optional_i64(row, "started_ms")
        .map_err(ExplorerError::Repository)?
        .map(millis_system_time)
        .transpose()
        .map_err(|_| unavailable())?;
    let ended = read_optional_i64(row, "ended_ms")
        .map_err(ExplorerError::Repository)?
        .map(millis_system_time)
        .transpose()
        .map_err(|_| unavailable())?;
    ExecutionTimestamps::new(created, started, ended).map_err(|_| unavailable())
}

fn decode_job_execution_projection(row: &PgRow) -> Result<JobExecutionProjection, ExplorerError> {
    let unavailable = || ExplorerError::Repository(RepositoryError::Unavailable);
    let id = JobExecutionId::new(read_u64(row, "id").map_err(ExplorerError::Repository)?)
        .map_err(|_| unavailable())?;
    let instance_id =
        JobInstanceId::new(read_u64(row, "job_instance_id").map_err(ExplorerError::Repository)?)
            .map_err(|_| unavailable())?;
    let job_name = JobName::new(read_text(row, "job_name").map_err(ExplorerError::Repository)?)
        .map_err(|_| unavailable())?;
    let attempt = row
        .try_get::<i32, _>("attempt")
        .map_err(|_| unavailable())
        .and_then(|value| u32::try_from(value).map_err(|_| unavailable()))?;
    let status = decode_status(&read_text(row, "status").map_err(ExplorerError::Repository)?)
        .map_err(|_| unavailable())?;
    let exit_status = ExitStatus::new(
        ExitCode::new(read_text(row, "exit_code").map_err(ExplorerError::Repository)?)
            .map_err(|_| unavailable())?,
    );
    let definition = DefinitionDescriptor::new(
        DefinitionRevision::new(
            read_text(row, "definition_revision").map_err(ExplorerError::Repository)?,
        )
        .map_err(|_| unavailable())?,
        row.try_get::<i16, _>("manifest_format")
            .map_err(|_| unavailable())
            .and_then(|value| u16::try_from(value).map_err(|_| unavailable()))?,
        read_digest(row, "manifest_digest").map_err(ExplorerError::Repository)?,
    );
    let context = decode_state_descriptor(
        row,
        DurableStateKind::ExecutionContext,
        "context_format",
        "context_schema",
        "context_schema_version",
        "context_bytes",
    )?;
    let stop_requested_at = read_optional_i64(row, "stop_ms")
        .map_err(ExplorerError::Repository)?
        .map(millis_system_time)
        .transpose()
        .map_err(|_| unavailable())?;
    let owner_recorded = row
        .try_get::<bool, _>("owner_recorded")
        .map_err(|_| unavailable())?;
    Ok(JobExecutionProjection::new(
        id,
        instance_id,
        job_name,
        attempt,
        status,
        exit_status,
        ExecutionCounts::default(),
        ExecutionVersion::new(read_u64(row, "version").map_err(ExplorerError::Repository)?),
        decode_projection_timestamps(row)?,
        millis_system_time(read_i64(row, "updated_ms").map_err(ExplorerError::Repository)?)
            .map_err(|_| unavailable())?,
        decode_projection_failure(row)?,
        Some(definition),
        Some(context),
        stop_requested_at,
        owner_recorded,
    ))
}

fn decode_job_instance_projection(row: &PgRow) -> Result<JobInstanceProjection, ExplorerError> {
    let unavailable = || ExplorerError::Repository(RepositoryError::Unavailable);
    let id = JobInstanceId::new(read_u64(row, "id").map_err(ExplorerError::Repository)?)
        .map_err(|_| unavailable())?;
    let job_name = JobName::new(read_text(row, "job_name").map_err(ExplorerError::Repository)?)
        .map_err(|_| unavailable())?;
    let parameters = row
        .try_get::<Json<Value>, _>("identifying_parameters")
        .map_err(|_| unavailable())?;
    let parameters = decode_identifying_parameters(&parameters.0).map_err(|_| unavailable())?;
    let descriptors = parameters
        .iter()
        .map(|(name, parameter)| {
            ParameterDescriptor::new(
                name.clone(),
                parameter.value().kind(),
                parameter.is_identifying(),
            )
        })
        .collect();
    let created_at = read_optional_i64(row, "created_ms")
        .map_err(ExplorerError::Repository)?
        .map(millis_system_time)
        .transpose()
        .map_err(|_| unavailable())?;
    let hold = decode_retention_hold(id, row).map_err(ExplorerError::Repository)?;
    Ok(JobInstanceProjection::new(
        id,
        job_name,
        read_digest(row, "instance_key").map_err(ExplorerError::Repository)?,
        descriptors,
        created_at,
        hold,
    ))
}

fn decode_step_execution_projection(row: &PgRow) -> Result<StepExecutionProjection, ExplorerError> {
    let unavailable = || ExplorerError::Repository(RepositoryError::Unavailable);
    let id = StepExecutionId::new(read_u64(row, "id").map_err(ExplorerError::Repository)?)
        .map_err(|_| unavailable())?;
    let job_execution_id =
        JobExecutionId::new(read_u64(row, "job_execution_id").map_err(ExplorerError::Repository)?)
            .map_err(|_| unavailable())?;
    let step_name = StepName::new(read_text(row, "step_name").map_err(ExplorerError::Repository)?)
        .map_err(|_| unavailable())?;
    let node_id = read_optional_text(row, "step_logical_id")
        .map_err(ExplorerError::Repository)?
        .map(NodeId::new)
        .transpose()
        .map_err(|_| unavailable())?;
    let status = decode_status(&read_text(row, "status").map_err(ExplorerError::Repository)?)
        .map_err(|_| unavailable())?;
    let exit_status = ExitStatus::new(
        ExitCode::new(read_text(row, "exit_code").map_err(ExplorerError::Repository)?)
            .map_err(|_| unavailable())?,
    );
    Ok(StepExecutionProjection::new(
        id,
        job_execution_id,
        step_name,
        node_id,
        status,
        exit_status,
        decode_projection_counts(row)?,
        ExecutionVersion::new(read_u64(row, "version").map_err(ExplorerError::Repository)?),
        decode_projection_timestamps(row)?,
        decode_projection_failure(row)?,
        Some(decode_state_descriptor(
            row,
            DurableStateKind::Checkpoint,
            "checkpoint_format",
            "checkpoint_schema",
            "checkpoint_schema_version",
            "checkpoint_bytes",
        )?),
        Some(decode_state_descriptor(
            row,
            DurableStateKind::ExecutionContext,
            "context_format",
            "context_schema",
            "context_schema_version",
            "context_bytes",
        )?),
    ))
}

fn decode_step_partition_projection(row: &PgRow) -> Result<StepPartitionProjection, ExplorerError> {
    let unavailable = || ExplorerError::Repository(RepositoryError::Unavailable);
    let id = StepPartitionId::new(read_u64(row, "id").map_err(ExplorerError::Repository)?)
        .map_err(|_| unavailable())?;
    let step_execution_id = StepExecutionId::new(
        read_u64(row, "step_execution_id").map_err(ExplorerError::Repository)?,
    )
    .map_err(|_| unavailable())?;
    let worker = read_optional_u64(row, "worker_step_execution_id")
        .map_err(ExplorerError::Repository)?
        .map(StepExecutionId::new)
        .transpose()
        .map_err(|_| unavailable())?;
    let status = decode_status(&read_text(row, "status").map_err(ExplorerError::Repository)?)
        .map_err(|_| unavailable())?;
    let exit_status = ExitStatus::new(
        ExitCode::new(
            read_optional_text(row, "exit_code")
                .map_err(ExplorerError::Repository)?
                .unwrap_or_else(|| String::from("UNKNOWN")),
        )
        .map_err(|_| unavailable())?,
    );
    let ordinal = row
        .try_get::<i32, _>("partition_ordinal")
        .map_err(|_| unavailable())
        .and_then(|value| u32::try_from(value).map_err(|_| unavailable()))?;
    Ok(StepPartitionProjection::new(
        id,
        step_execution_id,
        read_text(row, "partition_key").map_err(ExplorerError::Repository)?,
        ordinal,
        status,
        exit_status,
        decode_projection_counts(row)?,
        ExecutionVersion::new(read_u64(row, "version").map_err(ExplorerError::Repository)?),
        worker,
        Some(decode_state_descriptor(
            row,
            DurableStateKind::ExecutionContext,
            "context_format",
            "context_schema",
            "context_schema_version",
            "context_bytes",
        )?),
    ))
}

impl ExplorerRepository for PostgresExplorer {
    fn identity_ceiling<'a>(
        &'a self,
        query: &'a ExplorerQuery,
    ) -> BoxFuture<'a, Result<u64, ExplorerError>> {
        Box::pin(async move {
            let Some(source) = ceiling_source(query) else {
                return Err(ExplorerError::UnsupportedCapability);
            };
            let statement = sqlx::query(source);
            let statement = match query {
                ExplorerQuery::Instances { job_name }
                | ExplorerQuery::DefinitionRevisions { job_name }
                | ExplorerQuery::DefinitionUpgrades { job_name } => {
                    statement.bind(job_name.as_str())
                }
                ExplorerQuery::ForkLineages {
                    source_execution_id,
                } => statement.bind(explorer_id(
                    source_execution_id.get(),
                    IdentifierKind::JobExecution,
                )?),
                ExplorerQuery::NestedJobLinks {
                    parent_job_execution_id,
                } => statement.bind(explorer_id(
                    parent_job_execution_id.get(),
                    IdentifierKind::JobExecution,
                )?),
                ExplorerQuery::ScopeResolutions { job_execution_id } => statement.bind(
                    explorer_id(job_execution_id.get(), IdentifierKind::JobExecution)?,
                ),
                _ => statement,
            };
            let row = self.fetch_optional(statement).await?;
            let ceiling = row
                .as_ref()
                .map(|row| read_optional_i64(row, "ceiling"))
                .transpose()
                .map_err(ExplorerError::Repository)?
                .flatten()
                .unwrap_or(0);
            u64::try_from(ceiling)
                .map_err(|_| ExplorerError::Repository(RepositoryError::Unavailable))
        })
    }

    fn job_names<'a>(
        &'a self,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<JobName>, ExplorerError>> {
        Box::pin(async move {
            let rows = self
                .fetch_all(
                    sqlx::query(
                        "SELECT DISTINCT job_name FROM oxide_batch.ob_job_definition \
                         WHERE id <= $1 AND ($2::text IS NULL OR job_name > $2) \
                         ORDER BY job_name LIMIT $3",
                    )
                    .bind(window_ceiling(window)?)
                    .bind(window_name(window)?)
                    .bind(window_limit(window)),
                )
                .await?;
            rows.iter()
                .map(|row| {
                    JobName::new(read_text(row, "job_name").map_err(ExplorerError::Repository)?)
                        .map_err(|_| ExplorerError::Repository(RepositoryError::Unavailable))
                })
                .collect()
        })
    }

    fn instances<'a>(
        &'a self,
        job_name: &'a JobName,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<JobInstanceProjection>, ExplorerError>> {
        Box::pin(async move {
            let rows = self
                .fetch_all(
                    sqlx::query(
                        "SELECT id, job_name, instance_key, identifying_parameters, \
                         (extract(epoch FROM created_at) * 1000)::bigint AS created_ms, \
                         hold_actor, hold_reason, \
                         (extract(epoch FROM hold_placed_at) * 1000)::bigint AS placed_ms \
                         FROM oxide_batch.ob_job_instance \
                         WHERE job_name = $1 AND id <= $2 \
                           AND ($3::bigint IS NULL OR id < $3) \
                         ORDER BY id DESC LIMIT $4",
                    )
                    .bind(job_name.as_str())
                    .bind(window_ceiling(window)?)
                    .bind(window_identity(window)?)
                    .bind(window_limit(window)),
                )
                .await?;
            rows.iter().map(decode_job_instance_projection).collect()
        })
    }

    fn executions<'a>(
        &'a self,
        job_instance_id: JobInstanceId,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<JobExecutionProjection>, ExplorerError>> {
        Box::pin(async move {
            let after = window_ordered(window)?;
            let rows = self
                .fetch_all(
                    sqlx::query(AssertSqlSafe(job_execution_projection_select(
                        "WHERE execution.job_instance_id = $1 AND execution.id <= $2 \
                         AND ($3::bigint IS NULL \
                              OR (execution.attempt, execution.id) < ($3, $4)) \
                         ORDER BY execution.attempt DESC, execution.id DESC LIMIT $5",
                    )))
                    .bind(explorer_id(
                        job_instance_id.get(),
                        IdentifierKind::JobInstance,
                    )?)
                    .bind(window_ceiling(window)?)
                    .bind(after.map(|(primary, _)| primary))
                    .bind(after.map_or(0, |(_, identity)| identity))
                    .bind(window_limit(window)),
                )
                .await?;
            rows.iter().map(decode_job_execution_projection).collect()
        })
    }

    fn execution(
        &self,
        job_execution_id: JobExecutionId,
    ) -> BoxFuture<'_, Result<Option<JobExecutionProjection>, ExplorerError>> {
        Box::pin(async move {
            let row = self
                .fetch_optional(
                    sqlx::query(AssertSqlSafe(job_execution_projection_select(
                        "WHERE execution.id = $1",
                    )))
                    .bind(explorer_id(
                        job_execution_id.get(),
                        IdentifierKind::JobExecution,
                    )?),
                )
                .await?;
            row.as_ref()
                .map(decode_job_execution_projection)
                .transpose()
        })
    }

    fn step_executions<'a>(
        &'a self,
        job_execution_id: JobExecutionId,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<StepExecutionProjection>, ExplorerError>> {
        Box::pin(async move {
            let rows = self
                .fetch_all(
                    sqlx::query(AssertSqlSafe(step_execution_projection_select(
                        "WHERE execution.job_execution_id = $1 AND execution.id <= $2 \
                         AND ($3::bigint IS NULL OR execution.id > $3) \
                         ORDER BY execution.id LIMIT $4",
                    )))
                    .bind(explorer_id(
                        job_execution_id.get(),
                        IdentifierKind::JobExecution,
                    )?)
                    .bind(window_ceiling(window)?)
                    .bind(window_identity(window)?)
                    .bind(window_limit(window)),
                )
                .await?;
            rows.iter().map(decode_step_execution_projection).collect()
        })
    }

    fn unresolved_executions<'a>(
        &'a self,
        minimum_age: Duration,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<JobExecutionProjection>, ExplorerError>> {
        Box::pin(async move {
            let seconds = i64::try_from(minimum_age.as_secs())
                .map_err(|_| ExplorerError::Repository(RepositoryError::Unavailable))?;
            let rows = self
                .fetch_all(
                    sqlx::query(AssertSqlSafe(job_execution_projection_select(
                        "WHERE execution.status IN \
                           ('STARTING', 'STARTED', 'STOPPING', 'UNKNOWN') \
                         AND execution.updated_at \
                             < CURRENT_TIMESTAMP - make_interval(secs => $1::double precision) \
                         AND execution.id <= $2 AND ($3::bigint IS NULL OR execution.id > $3) \
                         ORDER BY execution.id LIMIT $4",
                    )))
                    .bind(seconds)
                    .bind(window_ceiling(window)?)
                    .bind(window_identity(window)?)
                    .bind(window_limit(window)),
                )
                .await?;
            rows.iter().map(decode_job_execution_projection).collect()
        })
    }

    fn recovery_decisions<'a>(
        &'a self,
        job_execution_id: JobExecutionId,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<RecoveryDecision>, ExplorerError>> {
        Box::pin(async move {
            let rows = self
                .fetch_all(
                    sqlx::query(
                        "SELECT id, execution_version, prior_status, resulting_status, \
                         reason_code, operator_reference, evidence_digest, \
                         (extract(epoch FROM decided_at) * 1000)::bigint AS decided_ms \
                         FROM oxide_batch.ob_recovery_decision \
                         WHERE job_execution_id = $1 AND id <= $2 \
                           AND ($3::bigint IS NULL OR id > $3) \
                         ORDER BY id LIMIT $4",
                    )
                    .bind(explorer_id(
                        job_execution_id.get(),
                        IdentifierKind::JobExecution,
                    )?)
                    .bind(window_ceiling(window)?)
                    .bind(window_identity(window)?)
                    .bind(window_limit(window)),
                )
                .await?;
            rows.iter()
                .map(|row| {
                    decode_recovery_decision(job_execution_id, row)
                        .map_err(ExplorerError::Repository)
                })
                .collect()
        })
    }

    fn flow_decisions<'a>(
        &'a self,
        job_execution_id: JobExecutionId,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<FlowDecision>, ExplorerError>> {
        Box::pin(async move {
            let after = window_ordered(window)?;
            let rows = self
                .fetch_all(
                    sqlx::query(AssertSqlSafe(flow_decision_select(
                        "WHERE decision.job_execution_id = $1 AND decision.id <= $2 \
                         AND ($3::bigint IS NULL \
                              OR (decision.sequence, decision.id) > ($3, $4)) \
                         ORDER BY decision.sequence, decision.id LIMIT $5",
                    )))
                    .bind(explorer_id(
                        job_execution_id.get(),
                        IdentifierKind::JobExecution,
                    )?)
                    .bind(window_ceiling(window)?)
                    .bind(after.map(|(primary, _)| primary))
                    .bind(after.map_or(0, |(_, identity)| identity))
                    .bind(window_limit(window)),
                )
                .await?;
            rows.iter()
                .map(|row| decode_flow_decision(row).map_err(ExplorerError::Repository))
                .collect()
        })
    }

    fn step_partitions<'a>(
        &'a self,
        step_execution_id: StepExecutionId,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<StepPartitionProjection>, ExplorerError>> {
        Box::pin(async move {
            let rows = self
                .fetch_all(
                    sqlx::query(AssertSqlSafe(step_partition_projection_select(
                        "WHERE partition.step_execution_id = $1 AND partition.id <= $2 \
                         AND ($3::bigint IS NULL OR partition.id > $3) \
                         ORDER BY partition.id LIMIT $4",
                    )))
                    .bind(explorer_id(
                        step_execution_id.get(),
                        IdentifierKind::StepExecution,
                    )?)
                    .bind(window_ceiling(window)?)
                    .bind(window_identity(window)?)
                    .bind(window_limit(window)),
                )
                .await?;
            rows.iter().map(decode_step_partition_projection).collect()
        })
    }

    fn operator_requests<'a>(
        &'a self,
        job_execution_id: JobExecutionId,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<OperatorRecord>, ExplorerError>> {
        Box::pin(async move {
            let rows = self
                .fetch_all(
                    sqlx::query(AssertSqlSafe(operator_request_select(
                        "WHERE request.job_execution_id = $1 AND request.id <= $2 \
                         AND ($3::bigint IS NULL OR request.id > $3) \
                         ORDER BY request.id LIMIT $4",
                    )))
                    .bind(explorer_id(
                        job_execution_id.get(),
                        IdentifierKind::JobExecution,
                    )?)
                    .bind(window_ceiling(window)?)
                    .bind(window_identity(window)?)
                    .bind(window_limit(window)),
                )
                .await?;
            rows.iter()
                .map(|row| decode_operator_record(row).map_err(ExplorerError::Repository))
                .collect()
        })
    }

    fn definition_revisions<'a>(
        &'a self,
        job_name: &'a JobName,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<DefinitionRevisionProjection>, ExplorerError>> {
        Box::pin(async move {
            let rows = self
                .fetch_all(
                    sqlx::query(
                        "SELECT definition.id AS explorer_order, definition.job_name,                          definition.definition_revision, definition.manifest_format,                          definition.manifest_digest, definition.manifest,                          definition.artifact_identity                          FROM oxide_batch.ob_job_definition definition                          WHERE definition.job_name = $1                            AND definition.artifact_identity IS NOT NULL                            AND definition.id <= $2                            AND ($3::bigint IS NULL OR definition.id < $3)                          ORDER BY definition.id DESC LIMIT $4",
                    )
                    .bind(job_name.as_str())
                    .bind(window_ceiling(window)?)
                    .bind(window_identity(window)?)
                    .bind(window_limit(window)),
                )
                .await?;
            rows.iter()
                .map(decode_definition_revision_projection)
                .collect()
        })
    }

    fn definition_upgrades<'a>(
        &'a self,
        job_name: &'a JobName,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<DefinitionUpgradeProjection>, ExplorerError>> {
        Box::pin(async move {
            let after = window_ordered(window)?;
            let rows = self
                .fetch_all(
                    sqlx::query(
                        "SELECT source.id AS source_order, target.id AS target_order,                          source.job_name, upgrade.upgrade_key, upgrade.upgrade_revision,                          source.definition_revision AS from_revision,                          source.manifest_format AS from_manifest_format,                          source.manifest_digest AS from_manifest_digest,                          target.definition_revision AS to_revision,                          target.manifest_format AS to_manifest_format,                          target.manifest_digest AS to_manifest_digest,                          jsonb_object_length(upgrade.step_mapping)::bigint AS step_mapping_count,                          CASE WHEN upgrade.node_mapping IS NULL THEN 0                               ELSE jsonb_object_length(upgrade.node_mapping) END::bigint                               AS node_mapping_count,                          CASE WHEN upgrade.state_transforms IS NULL THEN 0                               ELSE jsonb_array_length(upgrade.state_transforms) END::bigint                               AS transform_count                          FROM oxide_batch.ob_definition_upgrade upgrade                          JOIN oxide_batch.ob_job_definition source                            ON source.id = upgrade.from_definition_id                          JOIN oxide_batch.ob_job_definition target                            ON target.id = upgrade.to_definition_id                          WHERE source.job_name = $1 AND target.job_name = $1                            AND source.artifact_identity IS NOT NULL                            AND target.artifact_identity IS NOT NULL                            AND source.id <= $2 AND target.id <= $2                            AND ($3::bigint IS NULL                                 OR (source.id, target.id) > ($3, $4))                          ORDER BY source.id, target.id LIMIT $5",
                    )
                    .bind(job_name.as_str())
                    .bind(window_ceiling(window)?)
                    .bind(after.map(|(primary, _)| primary))
                    .bind(after.map_or(0, |(_, identity)| identity))
                    .bind(window_limit(window)),
                )
                .await?;
            rows.iter()
                .map(decode_definition_upgrade_projection)
                .collect()
        })
    }

    fn fork_lineages<'a>(
        &'a self,
        source_execution_id: JobExecutionId,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<ForkLineageProjection>, ExplorerError>> {
        Box::pin(async move {
            let rows = self
                .fetch_all(
                    sqlx::query(
                        "SELECT lineage.source_job_execution_id,                          lineage.source_execution_version, lineage.source_definition_digest,                          lineage.source_state_digest, lineage.target_job_instance_id,                          lineage.target_job_execution_id, lineage.target_parameters_digest,                          (lineage.fork_transform IS NOT NULL) AS transformed,                          definition.definition_revision AS target_revision,                          definition.manifest_format AS target_manifest_format,                          definition.manifest_digest AS target_manifest_digest,                          definition.artifact_identity AS target_artifact                          FROM oxide_batch.ob_job_fork_lineage lineage                          JOIN oxide_batch.ob_job_definition definition                            ON definition.id = lineage.target_definition_id                          WHERE lineage.source_job_execution_id = $1                            AND definition.artifact_identity IS NOT NULL                            AND lineage.target_job_execution_id <= $2                            AND ($3::bigint IS NULL                                 OR lineage.target_job_execution_id > $3)                          ORDER BY lineage.target_job_execution_id LIMIT $4",
                    )
                    .bind(explorer_id(
                        source_execution_id.get(),
                        IdentifierKind::JobExecution,
                    )?)
                    .bind(window_ceiling(window)?)
                    .bind(window_identity(window)?)
                    .bind(window_limit(window)),
                )
                .await?;
            rows.iter().map(decode_fork_lineage_projection).collect()
        })
    }

    fn nested_job_links<'a>(
        &'a self,
        parent_job_execution_id: JobExecutionId,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<NestedJobLinkProjection>, ExplorerError>> {
        Box::pin(async move {
            let rows = self
                .fetch_all(
                    sqlx::query(AssertSqlSafe(nested_job_link_select(
                        "WHERE link.parent_job_execution_id = $1                            AND link.child_job_execution_id <= $2                            AND ($3::bigint IS NULL OR link.child_job_execution_id > $3)                          ORDER BY link.child_job_execution_id LIMIT $4",
                    )))
                    .bind(explorer_id(
                        parent_job_execution_id.get(),
                        IdentifierKind::JobExecution,
                    )?)
                    .bind(window_ceiling(window)?)
                    .bind(window_identity(window)?)
                    .bind(window_limit(window)),
                )
                .await?;
            rows.iter()
                .map(|row| {
                    decode_nested_job_link(row)
                        .map(|link| nested_job_link_projection(&link))
                        .map_err(ExplorerError::Repository)
                })
                .collect()
        })
    }

    fn scope_resolutions<'a>(
        &'a self,
        job_execution_id: JobExecutionId,
        window: &'a QueryWindow,
    ) -> BoxFuture<'a, Result<Vec<ScopeResolutionProjection>, ExplorerError>> {
        Box::pin(async move {
            let rows = self
                .fetch_all(
                    sqlx::query(
                        "SELECT id, scope_kind, component_id, input_name, owner_job_execution_id,                          owner_step_execution_id, source_kind, source_parameter_name,                          source_node_id, source_framework_field, source_job_execution_id,                          source_step_execution_id, source_execution_version, source_schema,                          source_schema_version, source_path                          FROM oxide_batch.ob_scope_resolution_provenance                          WHERE owner_job_execution_id = $1 AND id <= $2                            AND ($3::bigint IS NULL OR id > $3)                          ORDER BY id LIMIT $4",
                    )
                    .bind(explorer_id(
                        job_execution_id.get(),
                        IdentifierKind::JobExecution,
                    )?)
                    .bind(window_ceiling(window)?)
                    .bind(window_identity(window)?)
                    .bind(window_limit(window)),
                )
                .await?;
            rows.iter()
                .map(|row| {
                    let order = read_u64(row, "id").map_err(ExplorerError::Repository)?;
                    let provenance = super::scope_postgres::decode_provenance(row)
                        .map_err(ExplorerError::Repository)?;
                    Ok(ScopeResolutionProjection::new(order, provenance))
                })
                .collect()
        })
    }

    fn repeat_state<'a>(
        &'a self,
        step_execution_id: StepExecutionId,
        repeat_id: &'a RepeatId,
    ) -> BoxFuture<'a, Result<Option<RepeatStateProjection>, ExplorerError>> {
        Box::pin(async move {
            let row = self
                .fetch_optional(
                    sqlx::query(
                        "SELECT repeat.step_execution_id, repeat.repeat_id, repeat.ordinal,                          repeat.state_format, repeat.state_schema, repeat.state_schema_version,                          pg_column_size(repeat.state_payload)::bigint AS state_bytes,                          repeat.decision, repeat.plan_fingerprint, repeat.definition_node_id,                          repeat.lineage, step.step_logical_id, job.job_instance_id,                          definition.manifest_digest AS definition_fingerprint                          FROM oxide_batch.ob_repeat_execution repeat                          JOIN oxide_batch.ob_step_execution step                            ON step.id = repeat.step_execution_id                          JOIN oxide_batch.ob_job_execution job                            ON job.id = step.job_execution_id                          JOIN oxide_batch.ob_job_definition definition                            ON definition.id = job.definition_id                          WHERE repeat.step_execution_id = $1 AND repeat.repeat_id = $2",
                    )
                    .bind(explorer_id(
                        step_execution_id.get(),
                        IdentifierKind::StepExecution,
                    )?)
                    .bind(repeat_id.as_str()),
                )
                .await?;
            row.as_ref().map(decode_repeat_state_projection).transpose()
        })
    }
}

impl crate::RecoveryRepository for PostgresExplorer {
    #[allow(
        clippy::too_many_lines,
        reason = "one bounded snapshot query keeps its redacted decode mapping adjacent"
    )]
    fn recovery_snapshot<'a>(
        &'a self,
        execution_id: JobExecutionId,
        current_owner: &'a crate::OwnerToken,
    ) -> BoxFuture<'a, Result<crate::RecoverySnapshot, RepositoryError>> {
        Box::pin(async move {
            let row = self
                .fetch_optional(
                    sqlx::query(
                        "SELECT execution.status, execution.attempt, execution.version, \
                         (extract(epoch FROM execution.updated_at) * 1000)::bigint AS updated_ms, \
                         (extract(epoch FROM clock_timestamp()) * 1000)::bigint AS server_ms, \
                         CASE WHEN execution.owner_token IS NULL THEN 'ABSENT' \
                              WHEN execution.owner_token = $2 THEN 'CURRENT' ELSE 'OTHER' END \
                              AS owner_observation, \
                         latest_step.id AS step_id, latest_step.status AS step_status, \
                         latest_step.checkpoint_format, latest_step.checkpoint_schema, \
                         latest_step.checkpoint_schema_version, \
                         pg_column_size(latest_step.checkpoint_payload)::bigint AS checkpoint_bytes, \
                         (execution.status = 'UNKNOWN' \
                           OR COALESCE(execution.failure_category = 'UNKNOWN_COMMIT', false) \
                           OR COALESCE(latest_step.status = 'UNKNOWN', false)) \
                           AS unknown_commit, \
                         EXISTS (SELECT 1 FROM oxide_batch.ob_step_partition partition \
                           JOIN oxide_batch.ob_step_execution parent \
                             ON parent.id = partition.step_execution_id \
                           WHERE parent.job_execution_id = execution.id \
                             AND partition.status = 'COMPLETED') AS completed_partition, \
                         EXISTS (SELECT 1 FROM oxide_batch.ob_flow_decision decision \
                           WHERE decision.job_execution_id = execution.id) \
                           AS committed_flow_decision, \
                         COALESCE(definition.manifest ->> 'delivery_mode', 'ambiguous') \
                           <> 'atomic_same_resource' AS ambiguous_external_effect \
                         FROM oxide_batch.ob_job_execution execution \
                         JOIN oxide_batch.ob_job_definition definition \
                           ON definition.id = execution.definition_id \
                         LEFT JOIN LATERAL ( \
                           SELECT step.id, step.status, step.checkpoint_format, \
                                  step.checkpoint_schema, step.checkpoint_schema_version, \
                                  step.checkpoint_payload \
                           FROM oxide_batch.ob_step_execution step \
                           WHERE step.job_execution_id = execution.id \
                           ORDER BY step.id DESC LIMIT 1 \
                         ) latest_step ON true \
                         WHERE execution.id = $1",
                    )
                    .bind(database_id(
                        execution_id.get(),
                        IdentifierKind::JobExecution,
                    )?)
                    .bind(&current_owner.as_bytes()[..]),
                )
                .await
                .map_err(|error| match error {
                    ExplorerError::Repository(error) => error,
                    _ => RepositoryError::Unavailable,
                })?
                .ok_or(RepositoryError::JobExecutionNotFound { id: execution_id })?;
            let owner = match read_text(&row, "owner_observation")?.as_str() {
                "ABSENT" => crate::OwnerObservation::Absent,
                "CURRENT" => crate::OwnerObservation::CurrentProcess,
                "OTHER" => crate::OwnerObservation::OtherProcess,
                _ => return Err(RepositoryError::Unavailable),
            };
            let latest_step = match read_optional_u64(&row, "step_id")? {
                Some(id) => {
                    let descriptor = decode_state_descriptor(
                        &row,
                        DurableStateKind::Checkpoint,
                        "checkpoint_format",
                        "checkpoint_schema",
                        "checkpoint_schema_version",
                        "checkpoint_bytes",
                    )
                    .map_err(|_| RepositoryError::Unavailable)?;
                    Some(crate::RecoveryStepEvidence::new(
                        StepExecutionId::new(id)?,
                        decode_status(&read_text(&row, "step_status")?)?,
                        Some(descriptor),
                    ))
                }
                None => None,
            };
            Ok(crate::RecoverySnapshot::new(
                execution_id,
                decode_status(&read_text(&row, "status")?)?,
                // `attempt` is an `integer` column, which decodes as `i32`. It
                // is read here the way the execution projection reads it,
                // because reading it as `i64` failed every snapshot with a
                // redacted `Unavailable` and no PostgreSQL test called this.
                u32::try_from(
                    row.try_get::<i32, _>("attempt")
                        .map_err(|_| RepositoryError::Unavailable)?,
                )
                .map_err(|_| RepositoryError::Unavailable)?,
                ExecutionVersion::new(read_u64(&row, "version")?),
                owner,
                millis_system_time(read_i64(&row, "updated_ms")?)?,
                millis_system_time(read_i64(&row, "server_ms")?)?,
                latest_step,
                crate::RecoveryMarkers::new()
                    .with_unknown_commit(
                        row.try_get::<bool, _>("unknown_commit")
                            .map_err(|_| RepositoryError::Unavailable)?,
                    )
                    .with_completed_partition(
                        row.try_get::<bool, _>("completed_partition")
                            .map_err(|_| RepositoryError::Unavailable)?,
                    )
                    .with_committed_flow_decision(
                        row.try_get::<bool, _>("committed_flow_decision")
                            .map_err(|_| RepositoryError::Unavailable)?,
                    )
                    .with_ambiguous_external_effect(
                        row.try_get::<bool, _>("ambiguous_external_effect")
                            .map_err(|_| RepositoryError::Unavailable)?,
                    ),
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_instance_key_matches_version_one_golden_vector() -> Result<(), Box<dyn Error>> {
        let parameters = JobParameters::try_from_iter([
            (
                ParameterName::new("region")?,
                JobParameter::new(ParameterValue::string("서울")?, ParameterRole::Identifying),
            ),
            (
                ParameterName::new("limit")?,
                JobParameter::new(
                    ParameterValue::from(1_u64 << 63),
                    ParameterRole::Identifying,
                ),
            ),
            (
                ParameterName::new("count")?,
                JobParameter::new(ParameterValue::from(-2_i64), ParameterRole::Identifying),
            ),
            (
                ParameterName::new("active")?,
                JobParameter::new(ParameterValue::from(true), ParameterRole::Identifying),
            ),
        ])?;
        let key = JobInstanceKey::new(JobName::new("golden_job")?, &parameters);
        assert_eq!(
            key.digest(),
            [
                0x71, 0xf1, 0x2d, 0xb9, 0xe3, 0x88, 0x7d, 0xe2, 0xcf, 0x92, 0xe9, 0x3b, 0xb6, 0x3f,
                0xd4, 0xe9, 0xe7, 0xc5, 0x36, 0xdf, 0x8f, 0xa2, 0x02, 0x21, 0x24, 0x45, 0xd1, 0x8b,
                0xf2, 0xe4, 0x36, 0x04,
            ]
        );
        Ok(())
    }
}
/// Compiled schema baseline identifier for the consolidated PostgreSQL v1 baseline.
pub const SUPPORTED_BASELINE_ID: &str = "v0.8.0-m8-r1";

/// Verifies that `ob_schema_version` matches the consolidated v1 schema and baseline ID.
pub fn verify_schema_baseline(version: i32, baseline_id: &str) -> Result<(), String> {
    if version != SUPPORTED_SCHEMA_VERSION as i32 {
        return Err(format!("unsupported schema version: {version}"));
    }
    if baseline_id != SUPPORTED_BASELINE_ID {
        return Err(format!("unsupported schema baseline_id: {baseline_id}"));
    }
    Ok(())
}
