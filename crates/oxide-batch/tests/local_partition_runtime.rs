//! In-memory execution evidence for bounded durable local partitions.

#![allow(clippy::panic)]

#[path = "support/failure_ids.rs"]
mod failure_ids;

use std::error::Error;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use oxide_batch::{
    BatchStatus, BoxFuture, Clock, ComponentRevision, DefinitionRevision, ExecutionContext,
    ExecutionCounts, ExitStatus, FlowExecutionOutcome, FlowFailure, FlowGraph, FlowJob,
    FlowLauncher, FlowNode, FlowRuntimeError, FlowTarget, InMemoryJobRepository, JobName,
    JobParameters, JobRepository, NodeId, PartitionBudget, PartitionCount, PartitionFactoryError,
    PartitionKey, PartitionPlanEntry, PartitionPlanFactory, PartitionTaskletFactory,
    RepositoryDescriptor, RepositoryError, RepositoryUnitOfWork, SequentialIdGenerator,
    StartControls, StartLimit, StateLimits, StepComponents, StepName, StepNode, StopSource,
    Tasklet, TaskletContext, TaskletError, TaskletOutcome, TaskletStep, TerminalKind,
};
use tokio::sync::{Barrier, Notify};

#[derive(Debug)]
struct FixedClock(SystemTime);

impl Clock for FixedClock {
    fn now(&self) -> SystemTime {
        self.0
    }
}

#[derive(Clone, Copy)]
enum WorkerOutcome {
    Complete,
    Fail,
    FailOnce,
    Panic,
    Unknown,
}

struct WorkerTasklet {
    calls: Arc<AtomicUsize>,
    outcome: WorkerOutcome,
}

impl Tasklet for WorkerTasklet {
    fn execute<'a>(
        &'a self,
        _context: TaskletContext<'a>,
    ) -> BoxFuture<'a, Result<TaskletOutcome, TaskletError>> {
        Box::pin(async move {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            match self.outcome {
                WorkerOutcome::Fail => Err(TaskletError::new()),
                WorkerOutcome::FailOnce if call == 0 => Err(TaskletError::new()),
                WorkerOutcome::Complete | WorkerOutcome::FailOnce => Ok(TaskletOutcome::Completed),
                WorkerOutcome::Panic => panic!("partition panic fixture"),
                WorkerOutcome::Unknown => Ok(TaskletOutcome::CommitOutcomeUnknown),
            }
        })
    }
}

struct BoundedTasklet {
    active: Arc<AtomicUsize>,
    maximum: Arc<AtomicUsize>,
    barrier: Arc<Barrier>,
}

impl Tasklet for BoundedTasklet {
    fn execute<'a>(
        &'a self,
        _context: TaskletContext<'a>,
    ) -> BoxFuture<'a, Result<TaskletOutcome, TaskletError>> {
        Box::pin(async move {
            let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.maximum.fetch_max(active, Ordering::SeqCst);
            self.barrier.wait().await;
            self.active.fetch_sub(1, Ordering::SeqCst);
            Ok(TaskletOutcome::Completed)
        })
    }
}

struct OrderedFailureTasklet {
    key: String,
    first: String,
    notify: Arc<Notify>,
}

#[derive(Debug, Eq, PartialEq)]
struct NormalizedPartition {
    key: String,
    status: BatchStatus,
    exit_status: ExitStatus,
    counts: ExecutionCounts,
    context: ExecutionContext,
}

#[derive(Debug, Eq, PartialEq)]
struct NormalizedObservation {
    job_status: BatchStatus,
    job_exit_status: ExitStatus,
    parent_status: BatchStatus,
    parent_exit_status: ExitStatus,
    parent_counts: ExecutionCounts,
    partitions: Vec<NormalizedPartition>,
}

struct LimitedRepository<'a>(&'a InMemoryJobRepository);

impl JobRepository for LimitedRepository<'_> {
    fn connection_capacity(&self) -> u32 {
        1
    }

    /// Delegates the capability declaration: this double narrows the
    /// connection budget, not what the deployment can do.
    fn descriptor(&self) -> RepositoryDescriptor {
        self.0.descriptor()
    }

    fn begin<'a>(
        &'a self,
    ) -> BoxFuture<'a, Result<Box<dyn RepositoryUnitOfWork + 'a>, RepositoryError>> {
        self.0.begin()
    }
}

struct AwaitCancellationTasklet {
    started: Arc<Notify>,
}

impl Tasklet for AwaitCancellationTasklet {
    fn execute<'a>(
        &'a self,
        context: TaskletContext<'a>,
    ) -> BoxFuture<'a, Result<TaskletOutcome, TaskletError>> {
        Box::pin(async move {
            self.started.notify_one();
            context.stop_token().cancelled().await;
            Ok(TaskletOutcome::Stopped)
        })
    }
}

impl Tasklet for OrderedFailureTasklet {
    fn execute<'a>(
        &'a self,
        _context: TaskletContext<'a>,
    ) -> BoxFuture<'a, Result<TaskletOutcome, TaskletError>> {
        Box::pin(async move {
            if self.key == self.first {
                self.notify.notify_one();
            } else {
                self.notify.notified().await;
            }
            Err(TaskletError::new())
        })
    }
}

fn infrastructure() -> (
    Arc<FixedClock>,
    Arc<SequentialIdGenerator>,
    InMemoryJobRepository,
) {
    let clock = Arc::new(FixedClock(
        SystemTime::UNIX_EPOCH + Duration::from_secs(100),
    ));
    let ids = Arc::new(SequentialIdGenerator::new(NonZeroU64::MIN));
    let repository = InMemoryJobRepository::new(clock.clone(), ids.clone());
    (clock, ids, repository)
}

fn partition_entry(key: &str) -> Result<PartitionPlanEntry, Box<dyn Error>> {
    let context = ExecutionContext::from_json(
        format!(
            "{{\"format\":\"oxide-batch.execution-context\",\"format_version\":1,\"schema\":\"local.partition\",\"schema_version\":1,\"payload\":{{\"key\":\"{key}\"}}}}"
        )
        .as_bytes(),
        StateLimits::new(4 * 1024, 16)?,
    )?;
    Ok(PartitionPlanEntry::new(PartitionKey::new(key)?, context)?)
}

fn partition_plan_factory(keys: &[&str]) -> Result<PartitionPlanFactory, Box<dyn Error>> {
    let entries = keys
        .iter()
        .map(|key| partition_entry(key))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(PartitionPlanFactory::new(move |request| {
        if usize::from(request.partition_count().get()) != entries.len() {
            return Err(PartitionFactoryError::Rejected);
        }
        Ok(entries.clone())
    }))
}

fn plan(
    name: &JobName,
    partitions: u16,
    concurrency: u8,
) -> Result<oxide_batch::CompiledExecutionPlan, Box<dyn Error>> {
    plan_with_start_controls(
        name,
        partitions,
        concurrency,
        StartControls::default(),
        StartControls::default(),
    )
}

fn plan_with_start_controls(
    name: &JobName,
    partitions: u16,
    concurrency: u8,
    manager_controls: StartControls,
    worker_controls: StartControls,
) -> Result<oxide_batch::CompiledExecutionPlan, Box<dyn Error>> {
    let manager = NodeId::new("partitioned")?;
    let worker = StepNode::new(
        NodeId::new("worker")?,
        StepName::new("worker")?,
        StepComponents::Tasklet(ComponentRevision::new("worker-v1")?),
    )
    .with_start_controls(worker_controls);
    Ok(FlowGraph::new(manager.clone())
        .with_node(FlowNode::partitioned_step(
            oxide_batch::PartitionedStepNode::new(
                manager.clone(),
                StepName::new("partitioned")?,
                worker,
                ComponentRevision::new("partitioner-v1")?,
                ComponentRevision::new("canonical-v1")?,
                PartitionCount::new(partitions)?,
                PartitionBudget::new(concurrency, u32::from(concurrency) + 1)?,
            )
            .with_start_controls(manager_controls),
        ))
        .with_sequence(manager, FlowTarget::Terminal(TerminalKind::Complete))?
        .compile(name, DefinitionRevision::new("v1")?)?)
}

fn worker_factory(
    calls: Arc<AtomicUsize>,
    select: impl Fn(&str) -> WorkerOutcome + Send + Sync + 'static,
) -> Result<PartitionTaskletFactory, Box<dyn Error>> {
    let step_name = StepName::new("worker")?;
    let factory_name = step_name.clone();
    Ok(PartitionTaskletFactory::new(step_name, move |input| {
        TaskletStep::new(
            factory_name.clone(),
            Arc::new(WorkerTasklet {
                calls: calls.clone(),
                outcome: select(input.key().as_str()),
            }),
        )
    }))
}

async fn normalized_success(
    name: &str,
    concurrency: u8,
) -> Result<NormalizedObservation, Box<dyn Error>> {
    let name = JobName::new(name)?;
    let job = FlowJob::new(name.clone(), plan(&name, 4, concurrency)?)?.with_partitioned_tasklet(
        NodeId::new("partitioned")?,
        partition_plan_factory(&["a", "b", "c", "d"])?,
        worker_factory(Arc::new(AtomicUsize::new(0)), |_| WorkerOutcome::Complete)?,
    )?;
    let (clock, ids, repository) = infrastructure();
    let (_, stop) = StopSource::new();
    let report = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref())
        .launch(&job, &JobParameters::new(), &stop)
        .await?;
    let parent = report.step_executions().last().ok_or("missing parent")?;
    let mut unit = repository.begin().await?;
    let partitions = unit.step_partition_plan(parent.id()).await?;
    unit.rollback().await?;
    Ok(NormalizedObservation {
        job_status: report.job_execution().metadata().status(),
        job_exit_status: report.job_execution().metadata().exit_status().clone(),
        parent_status: parent.metadata().status(),
        parent_exit_status: parent.metadata().exit_status().clone(),
        parent_counts: parent.metadata().counts(),
        partitions: partitions
            .iter()
            .map(|partition| NormalizedPartition {
                key: partition.key().as_str().to_owned(),
                status: partition.status(),
                exit_status: partition.exit_status().clone(),
                counts: partition.counts(),
                context: partition.context().clone(),
            })
            .collect(),
    })
}

#[tokio::test(flavor = "current_thread")]
async fn concurrency_one_matches_parallel_durable_observations() -> Result<(), Box<dyn Error>> {
    assert_eq!(
        normalized_success("partition-sequential", 1).await?,
        normalized_success("partition-parallel", 4).await?
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn completion_order_does_not_change_failed_aggregate() -> Result<(), Box<dyn Error>> {
    async fn run(first: &str, name: &str) -> Result<FlowExecutionOutcome, Box<dyn Error>> {
        let name = JobName::new(name)?;
        let notify = Arc::new(Notify::new());
        let first = first.to_owned();
        let step_name = StepName::new("worker")?;
        let factory_name = step_name.clone();
        let factory = PartitionTaskletFactory::new(step_name, move |input| {
            TaskletStep::new(
                factory_name.clone(),
                Arc::new(OrderedFailureTasklet {
                    key: input.key().as_str().to_owned(),
                    first: first.clone(),
                    notify: notify.clone(),
                }),
            )
        });
        let job = FlowJob::new(name.clone(), plan(&name, 2, 2)?)?.with_partitioned_tasklet(
            NodeId::new("partitioned")?,
            partition_plan_factory(&["alpha", "zeta"])?,
            factory,
        )?;
        let (clock, ids, repository) = infrastructure();
        let (_, stop) = StopSource::new();
        let report = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref())
            .launch(&job, &JobParameters::new(), &stop)
            .await?;
        Ok(report.outcome().clone())
    }
    assert_eq!(
        run("alpha", "partition-order-alpha").await?,
        run("zeta", "partition-order-zeta").await?
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn completed_partition_is_not_rerun_on_restart() -> Result<(), Box<dyn Error>> {
    let name = JobName::new("partition-restart")?;
    let alpha_calls = Arc::new(AtomicUsize::new(0));
    let beta_calls = Arc::new(AtomicUsize::new(0));
    let step_name = StepName::new("worker")?;
    let factory_name = step_name.clone();
    let factory = PartitionTaskletFactory::new(step_name, {
        let alpha_calls = alpha_calls.clone();
        let beta_calls = beta_calls.clone();
        move |input| {
            let (calls, outcome) = if input.key().as_str() == "alpha" {
                (alpha_calls.clone(), WorkerOutcome::Complete)
            } else {
                (beta_calls.clone(), WorkerOutcome::FailOnce)
            };
            TaskletStep::new(
                factory_name.clone(),
                Arc::new(WorkerTasklet { calls, outcome }),
            )
        }
    });
    let job = FlowJob::new(name.clone(), plan(&name, 2, 2)?)?.with_partitioned_tasklet(
        NodeId::new("partitioned")?,
        partition_plan_factory(&["alpha", "beta"])?,
        factory,
    )?;
    let (clock, ids, repository) = infrastructure();
    let (_, stop) = StopSource::new();
    let first = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref())
        .launch(&job, &JobParameters::new(), &stop)
        .await?;
    assert!(matches!(first.outcome(), FlowExecutionOutcome::Failed(_)));
    let second = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref())
        .launch(&job, &JobParameters::new(), &stop)
        .await?;
    assert_eq!(second.outcome(), &FlowExecutionOutcome::Completed);
    assert_eq!(alpha_calls.load(Ordering::SeqCst), 1);
    assert_eq!(beta_calls.load(Ordering::SeqCst), 2);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn partition_manager_start_limit_rejects_restart_before_worker_work()
-> Result<(), Box<dyn Error>> {
    let name = JobName::new("partition-manager-start-limit")?;
    let manager = NodeId::new("partitioned")?;
    let limit = StartLimit::new(1)?;
    let calls = Arc::new(AtomicUsize::new(0));
    let job = FlowJob::new(
        name.clone(),
        plan_with_start_controls(
            &name,
            1,
            1,
            StartControls::new(limit, false),
            StartControls::default(),
        )?,
    )?
    .with_partitioned_tasklet(
        manager.clone(),
        partition_plan_factory(&["alpha"])?,
        worker_factory(Arc::clone(&calls), |_| WorkerOutcome::Fail)?,
    )?;
    let (clock, ids, repository) = infrastructure();
    let (_, stop) = StopSource::new();
    let launcher = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref());

    let first = launcher.launch(&job, &JobParameters::new(), &stop).await?;
    assert!(matches!(first.outcome(), FlowExecutionOutcome::Failed(_)));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let second = launcher.launch(&job, &JobParameters::new(), &stop).await?;
    assert_eq!(
        second.outcome(),
        &FlowExecutionOutcome::Failed(FlowFailure::StartLimitExceeded {
            node: manager,
            limit,
        })
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn partition_worker_retry_obeys_stable_partition_start_limit() -> Result<(), Box<dyn Error>> {
    let name = JobName::new("partition-worker-start-limit")?;
    let limit = StartLimit::new(1)?;
    let calls = Arc::new(AtomicUsize::new(0));
    let job = FlowJob::new(
        name.clone(),
        plan_with_start_controls(
            &name,
            1,
            1,
            StartControls::default(),
            StartControls::new(limit, false),
        )?,
    )?
    .with_partitioned_tasklet(
        NodeId::new("partitioned")?,
        partition_plan_factory(&["alpha"])?,
        worker_factory(Arc::clone(&calls), |_| WorkerOutcome::Fail)?,
    )?;
    let (clock, ids, repository) = infrastructure();
    let (_, stop) = StopSource::new();
    let launcher = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref());

    let first = launcher.launch(&job, &JobParameters::new(), &stop).await?;
    assert!(matches!(first.outcome(), FlowExecutionOutcome::Failed(_)));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let second = launcher.launch(&job, &JobParameters::new(), &stop).await?;
    assert!(matches!(
        second.outcome(),
        FlowExecutionOutcome::Failed(FlowFailure::StartLimitExceeded {
            node,
            limit: exhausted,
        }) if node.as_str().starts_with("__ob_partition_worker_") && *exhausted == limit
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let parent = second.step_executions().last().ok_or("missing parent")?;
    assert_eq!(
        parent
            .metadata()
            .failure()
            .map(oxide_batch::FailureSummary::category),
        Some(oxide_batch::FailureCategory::IllegalTransition)
    );
    assert_eq!(
        second
            .job_execution()
            .metadata()
            .failure()
            .map(oxide_batch::FailureSummary::category),
        Some(oxide_batch::FailureCategory::IllegalTransition)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn child_panic_is_durable_failure() -> Result<(), Box<dyn Error>> {
    let name = JobName::new("partition-panic")?;
    let job = FlowJob::new(name.clone(), plan(&name, 2, 2)?)?.with_partitioned_tasklet(
        NodeId::new("partitioned")?,
        partition_plan_factory(&["alpha", "beta"])?,
        worker_factory(Arc::new(AtomicUsize::new(0)), |key| {
            if key == "alpha" {
                WorkerOutcome::Panic
            } else {
                WorkerOutcome::Complete
            }
        })?,
    )?;
    let (clock, ids, repository) = infrastructure();
    let (_, stop) = StopSource::new();
    let report = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref())
        .launch(&job, &JobParameters::new(), &stop)
        .await?;
    assert!(matches!(report.outcome(), FlowExecutionOutcome::Failed(_)));
    assert_eq!(
        report.job_execution().metadata().status(),
        BatchStatus::Failed
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn cancellation_before_pending_worker_skips_its_factory() -> Result<(), Box<dyn Error>> {
    let name = JobName::new("partition-prestart-cancel")?;
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let step_name = StepName::new("worker")?;
    let factory_name = step_name.clone();
    let factory = PartitionTaskletFactory::new(step_name, {
        let factory_calls = factory_calls.clone();
        move |_input| {
            factory_calls.fetch_add(1, Ordering::SeqCst);
            TaskletStep::new(
                factory_name.clone(),
                Arc::new(WorkerTasklet {
                    calls: Arc::new(AtomicUsize::new(0)),
                    outcome: WorkerOutcome::Fail,
                }),
            )
        }
    });
    let job = FlowJob::new(name.clone(), plan(&name, 2, 1)?)?.with_partitioned_tasklet(
        NodeId::new("partitioned")?,
        partition_plan_factory(&["alpha", "beta"])?,
        factory,
    )?;
    let (clock, ids, repository) = infrastructure();
    let (_, stop) = StopSource::new();
    let report = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref())
        .launch(&job, &JobParameters::new(), &stop)
        .await?;
    assert!(matches!(report.outcome(), FlowExecutionOutcome::Failed(_)));
    assert_eq!(factory_calls.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn unknown_partition_blocks_parent_aggregation() -> Result<(), Box<dyn Error>> {
    let name = JobName::new("partition-unknown")?;
    let job = FlowJob::new(name.clone(), plan(&name, 1, 1)?)?.with_partitioned_tasklet(
        NodeId::new("partitioned")?,
        partition_plan_factory(&["alpha"])?,
        worker_factory(Arc::new(AtomicUsize::new(0)), |_| WorkerOutcome::Unknown)?,
    )?;
    let (clock, ids, repository) = infrastructure();
    let (_, stop) = StopSource::new();
    let result = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref())
        .launch(&job, &JobParameters::new(), &stop)
        .await;
    let Err(error) = result else {
        return Err("UNKNOWN produced a final report".into());
    };
    let FlowRuntimeError::UnresolvedPartitionOutcome { step_execution_id } = error else {
        return Err(format!("expected UnresolvedPartitionOutcome, got {error:?}").into());
    };
    let mut unit = repository.begin().await?;
    let parent = unit
        .get_step_execution(step_execution_id)
        .await?
        .ok_or("parent missing")?;
    assert_eq!(parent.metadata().status(), BatchStatus::Unknown);
    unit.rollback().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn worker_concurrency_never_exceeds_manifest_bound() -> Result<(), Box<dyn Error>> {
    let name = JobName::new("partition-bound")?;
    let active = Arc::new(AtomicUsize::new(0));
    let maximum = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(2));
    let step_name = StepName::new("worker")?;
    let factory_name = step_name.clone();
    let factory = PartitionTaskletFactory::new(step_name, {
        let active = active.clone();
        let maximum = maximum.clone();
        let barrier = barrier.clone();
        move |_input| {
            TaskletStep::new(
                factory_name.clone(),
                Arc::new(BoundedTasklet {
                    active: active.clone(),
                    maximum: maximum.clone(),
                    barrier: barrier.clone(),
                }),
            )
        }
    });
    let job = FlowJob::new(name.clone(), plan(&name, 4, 2)?)?.with_partitioned_tasklet(
        NodeId::new("partitioned")?,
        partition_plan_factory(&["a", "b", "c", "d"])?,
        factory,
    )?;
    let (clock, ids, repository) = infrastructure();
    let (_, stop) = StopSource::new();
    let report = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref())
        .launch(&job, &JobParameters::new(), &stop)
        .await?;
    assert_eq!(report.outcome(), &FlowExecutionOutcome::Completed);
    assert_eq!(maximum.load(Ordering::SeqCst), 2);
    assert_eq!(active.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn repository_capacity_is_revalidated_before_launch() -> Result<(), Box<dyn Error>> {
    let name = JobName::new("partition-insufficient-pool")?;
    let job = FlowJob::new(name.clone(), plan(&name, 2, 2)?)?.with_partitioned_tasklet(
        NodeId::new("partitioned")?,
        partition_plan_factory(&["a", "b"])?,
        worker_factory(Arc::new(AtomicUsize::new(0)), |_| WorkerOutcome::Complete)?,
    )?;
    let (clock, ids, repository) = infrastructure();
    let limited = LimitedRepository(&repository);
    let (_, stop) = StopSource::new();
    assert!(matches!(
        FlowLauncher::new(&limited, clock.as_ref(), ids.as_ref())
            .launch(&job, &JobParameters::new(), &stop)
            .await,
        Err(FlowRuntimeError::InsufficientPoolCapacity {
            required: 3,
            configured: 1
        })
    ));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn parent_stop_cancels_and_joins_active_workers() -> Result<(), Box<dyn Error>> {
    let name = JobName::new("partition-parent-stop")?;
    let started = Arc::new(Notify::new());
    let step_name = StepName::new("worker")?;
    let factory_name = step_name.clone();
    let factory = PartitionTaskletFactory::new(step_name, {
        let started = started.clone();
        move |_input| {
            TaskletStep::new(
                factory_name.clone(),
                Arc::new(AwaitCancellationTasklet {
                    started: started.clone(),
                }),
            )
        }
    });
    let job = FlowJob::new(name.clone(), plan(&name, 2, 2)?)?.with_partitioned_tasklet(
        NodeId::new("partitioned")?,
        partition_plan_factory(&["a", "b"])?,
        factory,
    )?;
    let (clock, ids, repository) = infrastructure();
    let (stop_source, stop) = StopSource::new();
    let launcher = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref());
    let parameters = JobParameters::new();
    let launch = launcher.launch(&job, &parameters, &stop);
    let request = async {
        started.notified().await;
        stop_source.request_stop();
    };
    let (report, ()) = tokio::join!(launch, request);
    let report = report?;
    assert_eq!(report.outcome(), &FlowExecutionOutcome::Stopped);
    assert_eq!(
        report.job_execution().metadata().status(),
        BatchStatus::Stopped
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn aggregate_commit_unknown_is_resolved_by_durable_inspection() -> Result<(), Box<dyn Error>>
{
    let name = JobName::new("partition-aggregate-unknown")?;
    let job = FlowJob::new(name.clone(), plan(&name, 2, 2)?)?.with_partitioned_tasklet(
        NodeId::new("partitioned")?,
        partition_plan_factory(&["a", "b"])?,
        worker_factory(Arc::new(AtomicUsize::new(0)), |_| WorkerOutcome::Complete)?,
    )?;
    let (clock, ids, repository) = infrastructure();
    repository.inject_next_partition_aggregate_commit_unknown();
    let (_, stop) = StopSource::new();
    let report = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref())
        .launch(&job, &JobParameters::new(), &stop)
        .await?;
    assert_eq!(report.outcome(), &FlowExecutionOutcome::Completed);
    assert_eq!(
        report.job_execution().metadata().status(),
        BatchStatus::Completed
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn repeated_partition_runs_leave_no_active_worker() -> Result<(), Box<dyn Error>> {
    for index in 0..32 {
        let name = format!("partition-repeat-{index}");
        let observation = normalized_success(&name, 4).await?;
        assert_eq!(observation.job_status, BatchStatus::Completed);
        assert!(
            observation
                .partitions
                .iter()
                .all(|partition| partition.status == BatchStatus::Completed)
        );
    }
    Ok(())
}

fn plan_with_drain_siblings(
    name: &JobName,
    partitions: u16,
    concurrency: u8,
    manager_controls: StartControls,
    worker_controls: StartControls,
) -> Result<oxide_batch::CompiledExecutionPlan, Box<dyn Error>> {
    let manager = NodeId::new("partitioned")?;
    let worker = StepNode::new(
        NodeId::new("worker")?,
        StepName::new("worker")?,
        StepComponents::Tasklet(ComponentRevision::new("worker-v1")?),
    )
    .with_start_controls(worker_controls);
    Ok(FlowGraph::new(manager.clone())
        .with_node(FlowNode::partitioned_step(
            oxide_batch::PartitionedStepNode::new(
                manager.clone(),
                StepName::new("partitioned")?,
                worker,
                ComponentRevision::new("partitioner-v1")?,
                ComponentRevision::new("canonical-v1")?,
                PartitionCount::new(partitions)?,
                PartitionBudget::new(concurrency, u32::from(concurrency) + 1)?,
            )
            .with_start_controls(manager_controls)
            .with_failure_policy(oxide_batch::LocalFailurePolicy::DrainSiblings),
        ))
        .with_sequence(manager, FlowTarget::Terminal(TerminalKind::Complete))?
        .compile(name, DefinitionRevision::new("v1")?)?)
}

#[tokio::test(flavor = "current_thread")]
async fn partition_committed_unknown_survives_sibling_error() -> Result<(), Box<dyn Error>> {
    let name = JobName::new("partition-unknown-sibling-error")?;
    let calls = Arc::new(AtomicUsize::new(0));
    let job = FlowJob::new(
        name.clone(),
        plan_with_drain_siblings(
            &name,
            2,
            1,
            StartControls::default(),
            StartControls::default(),
        )?,
    )?
    .with_partitioned_tasklet(
        NodeId::new("partitioned")?,
        partition_plan_factory(&["alpha", "beta"])?,
        worker_factory(Arc::clone(&calls), |key| {
            if key == "alpha" {
                WorkerOutcome::Unknown
            } else {
                WorkerOutcome::Fail
            }
        })?,
    )?;

    let (clock, ids, repository) = infrastructure();
    let unavailable = failure_ids::WithoutFailureIds(ids.as_ref());
    let launcher = FlowLauncher::new(&repository, clock.as_ref(), &unavailable);

    let (_, stop) = StopSource::new();
    let parameters = JobParameters::new();

    let error = launcher
        .launch(&job, &parameters, &stop)
        .await
        .err()
        .ok_or("incomplete partition produced a report")?;

    assert_eq!(calls.load(Ordering::SeqCst), 2);

    assert!(matches!(
        launcher.launch(&job, &parameters, &stop).await,
        Err(FlowRuntimeError::Repository(
            RepositoryError::ExecutionAlreadyActive {
                status: BatchStatus::Unknown,
                ..
            }
        ))
    ));

    assert!(matches!(
        error
            .source()
            .and_then(|cause| cause.downcast_ref::<FlowRuntimeError>()),
        Some(FlowRuntimeError::Repository(RepositoryError::Identifier(_)))
    ));

    let key = oxide_batch::JobInstanceKey::new(name, &parameters);
    let mut unit = repository.begin().await?;
    let instance = unit
        .find_job_instance(&key)
        .await?
        .ok_or("instance missing")?;
    let parent = unit
        .latest_flow_step(instance.id(), &NodeId::new("partitioned")?)
        .await?
        .ok_or("parent missing")?;

    assert_eq!(parent.execution().metadata().status(), BatchStatus::Unknown,);

    let children = unit.step_partition_plan(parent.execution().id()).await?;
    assert_eq!(children.len(), 2);
    for (key, expected_status) in [
        ("alpha", BatchStatus::Unknown),
        ("beta", BatchStatus::Started),
    ] {
        let child = children
            .iter()
            .find(|child| child.key().as_str() == key)
            .ok_or("partition missing")?;
        assert_eq!(child.status(), expected_status);
        let worker_id = child.worker_step_execution_id().ok_or("worker missing")?;
        let worker = unit
            .get_step_execution(worker_id)
            .await?
            .ok_or("worker execution missing")?;
        assert_eq!(worker.metadata().status(), expected_status);
    }
    // Beta invoked its failing tasklet, but WithoutFailureIds prevents
    // constructing a FAILED transition. It must not fabricate a terminal
    // failure or erase alpha's independently durable UNKNOWN.
    unit.rollback().await?;

    assert_eq!(calls.load(Ordering::SeqCst), 2);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn unknown_worker_publication_failure_preserves_parent_unknown() -> Result<(), Box<dyn Error>>
{
    let name = JobName::new("partition-unknown-publication-failure")?;
    let calls = Arc::new(AtomicUsize::new(0));
    let job = FlowJob::new(name.clone(), plan(&name, 1, 1)?)?.with_partitioned_tasklet(
        NodeId::new("partitioned")?,
        partition_plan_factory(&["alpha"])?,
        worker_factory(Arc::clone(&calls), |_| WorkerOutcome::Unknown)?,
    )?;
    let (clock, ids, repository) = infrastructure();
    repository.inject_next_partition_publication_failure();
    let launcher = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref());
    let (_, stop) = StopSource::new();
    let parameters = JobParameters::new();

    let error = launcher
        .launch(&job, &parameters, &stop)
        .await
        .err()
        .ok_or("unknown publication produced a report")?;
    assert!(matches!(
        error
            .source()
            .and_then(|cause| cause.downcast_ref::<FlowRuntimeError>()),
        Some(FlowRuntimeError::Repository(RepositoryError::Unavailable))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        launcher.launch(&job, &parameters, &stop).await,
        Err(FlowRuntimeError::Repository(
            RepositoryError::ExecutionAlreadyActive {
                status: BatchStatus::Unknown,
                ..
            }
        ))
    ));

    let key = oxide_batch::JobInstanceKey::new(name, &parameters);
    let mut unit = repository.begin().await?;
    let instance = unit
        .find_job_instance(&key)
        .await?
        .ok_or("instance missing")?;
    let parent = unit
        .latest_flow_step(instance.id(), &NodeId::new("partitioned")?)
        .await?
        .ok_or("parent missing")?;
    assert_eq!(parent.execution().metadata().status(), BatchStatus::Unknown);
    let partitions = unit.step_partition_plan(parent.execution().id()).await?;
    let partition = partitions.first().ok_or("partition missing")?;
    let worker_id = partition
        .worker_step_execution_id()
        .ok_or("worker missing")?;
    let worker = unit
        .get_step_execution(worker_id)
        .await?
        .ok_or("worker missing")?;
    assert_eq!(worker.metadata().status(), BatchStatus::Unknown);
    assert_eq!(partition.status(), BatchStatus::Started);
    unit.rollback().await?;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    Ok(())
}

struct RejectSiblingStartTasklet {
    repository: InMemoryJobRepository,
    calls: Arc<AtomicUsize>,
    unknown: bool,
}

impl Tasklet for RejectSiblingStartTasklet {
    fn execute<'a>(
        &'a self,
        _context: TaskletContext<'a>,
    ) -> BoxFuture<'a, Result<TaskletOutcome, TaskletError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.repository.inject_next_flow_step_start_limit();
            Ok(if self.unknown {
                TaskletOutcome::CommitOutcomeUnknown
            } else {
                TaskletOutcome::Completed
            })
        })
    }
}

#[tokio::test(flavor = "current_thread")]
async fn partition_unknown_outranks_sibling_start_limit() -> Result<(), Box<dyn Error>> {
    exercise_sibling_start_limit(true).await
}

#[tokio::test(flavor = "current_thread")]
async fn partition_known_completion_keeps_sibling_start_limit_failure() -> Result<(), Box<dyn Error>>
{
    exercise_sibling_start_limit(false).await
}

struct RecordFlowEvents(std::sync::Mutex<Vec<(oxide_batch::FlowEventKind, String)>>);

impl oxide_batch::FlowEventSink for RecordFlowEvents {
    fn emit(&self, event: &oxide_batch::FlowEvent) {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((event.kind(), event.source_node_id().as_str().to_owned()));
    }
}

async fn exercise_sibling_start_limit(unknown: bool) -> Result<(), Box<dyn Error>> {
    let name = JobName::new("partition-sibling-start-limit")?;
    let (clock, ids, repository) = infrastructure();
    let calls = Arc::new(AtomicUsize::new(0));
    let step_name = StepName::new("worker")?;
    let factory_name = step_name.clone();
    let fixture_repository = repository.clone();
    let fixture_calls = Arc::clone(&calls);
    let factory = PartitionTaskletFactory::new(step_name, move |_input| {
        TaskletStep::new(
            factory_name.clone(),
            Arc::new(RejectSiblingStartTasklet {
                repository: fixture_repository.clone(),
                calls: Arc::clone(&fixture_calls),
                unknown,
            }),
        )
    });
    let job = FlowJob::new(
        name.clone(),
        plan_with_drain_siblings(
            &name,
            2,
            1,
            StartControls::default(),
            StartControls::default(),
        )?,
    )?
    .with_partitioned_tasklet(
        NodeId::new("partitioned")?,
        partition_plan_factory(&["alpha", "beta"])?,
        factory,
    )?;
    let events = RecordFlowEvents(std::sync::Mutex::new(Vec::new()));
    let launcher =
        FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref()).with_event_sink(&events);
    let (_, stop) = StopSource::new();
    let parameters = JobParameters::new();
    let result = launcher.launch(&job, &parameters, &stop).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let recorded = events
        .0
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    let start_limit_positions: Vec<_> = recorded
        .iter()
        .enumerate()
        .filter_map(|(index, (kind, _))| {
            (*kind == oxide_batch::FlowEventKind::StartLimitExceeded).then_some(index)
        })
        .collect();
    assert_eq!(
        start_limit_positions.len(),
        1,
        "StartLimitExceeded must be emitted once for the selected rejection"
    );
    let parent_commit_pos = recorded
        .iter()
        .position(|(kind, node)| {
            *kind == oxide_batch::FlowEventKind::StepResultCommitted && node == "partitioned"
        })
        .ok_or("partition parent finalization event must be recorded")?;
    assert!(
        start_limit_positions[0] < parent_commit_pos,
        "StartLimitExceeded must be emitted before partition-parent finalization"
    );
    if unknown {
        let error = result.err().ok_or("UNKNOWN lost to start limit")?;
        assert!(matches!(
            error
                .source()
                .and_then(|cause| cause.downcast_ref::<FlowRuntimeError>()),
            Some(FlowRuntimeError::Repository(
                RepositoryError::StartLimitExceeded { .. }
            ))
        ));
        assert!(matches!(
            launcher.launch(&job, &parameters, &stop).await,
            Err(FlowRuntimeError::Repository(
                RepositoryError::ExecutionAlreadyActive {
                    status: BatchStatus::Unknown,
                    ..
                }
            ))
        ));
    } else {
        let report = result?;
        assert!(matches!(
            report.outcome(),
            FlowExecutionOutcome::Failed(FlowFailure::StartLimitExceeded { .. })
        ));
        assert_eq!(
            report.job_execution().metadata().status(),
            BatchStatus::Failed
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    Ok(())
}

struct ObserveUnknownParentCommit<'a> {
    repository: &'a InMemoryJobRepository,
    reject: bool,
    parent_events: AtomicUsize,
}

impl oxide_batch::FlowEventSink for ObserveUnknownParentCommit<'_> {
    fn emit(&self, event: &oxide_batch::FlowEvent) {
        if event.kind() == oxide_batch::FlowEventKind::StepResultCommitted {
            if event.source_node_id().as_str() == "partitioned" {
                self.parent_events.fetch_add(1, Ordering::SeqCst);
            } else if self.reject {
                self.repository.inject_next_step_terminal_commit_failure();
            }
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn partition_parent_commit_failure_keeps_confirmed_worker_unknown()
-> Result<(), Box<dyn Error>> {
    exercise_unknown_parent_commit(true, false).await
}

#[tokio::test(flavor = "current_thread")]
async fn partition_unknown_parent_commit_emits_terminal_event() -> Result<(), Box<dyn Error>> {
    exercise_unknown_parent_commit(false, false).await
}

#[tokio::test(flavor = "current_thread")]
async fn partition_parent_and_job_commit_failures_preserve_worker_unknown()
-> Result<(), Box<dyn Error>> {
    exercise_unknown_parent_commit(true, true).await
}

async fn exercise_unknown_parent_commit(
    reject: bool,
    reject_job: bool,
) -> Result<(), Box<dyn Error>> {
    let name = JobName::new("partition-unknown-parent-commit-failure")?;
    let calls = Arc::new(AtomicUsize::new(0));
    let job = FlowJob::new(name.clone(), plan(&name, 1, 1)?)?.with_partitioned_tasklet(
        NodeId::new("partitioned")?,
        partition_plan_factory(&["alpha"])?,
        worker_factory(Arc::clone(&calls), |_| WorkerOutcome::Unknown)?,
    )?;
    let (clock, ids, repository) = infrastructure();
    if reject_job {
        repository.inject_next_job_terminal_commit_failure();
    }
    let sink = ObserveUnknownParentCommit {
        repository: &repository,
        reject,
        parent_events: AtomicUsize::new(0),
    };
    let launcher =
        FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref()).with_event_sink(&sink);
    let (_, stop) = StopSource::new();
    let parameters = JobParameters::new();
    let error = launcher
        .launch(&job, &parameters, &stop)
        .await
        .err()
        .ok_or("failed parent publication produced a report")?;
    let error = if reject_job {
        let FlowRuntimeError::UnknownJobFinalization {
            confirmed_unknown: true,
            prior: Some(prior),
            cause,
            ..
        } = error
        else {
            return Err("job rejection discarded partition UNKNOWN evidence".into());
        };
        assert_eq!(
            *cause,
            FlowRuntimeError::Repository(RepositoryError::Unavailable)
        );
        *prior
    } else {
        error
    };
    if reject {
        assert!(matches!(
            error,
            FlowRuntimeError::ParallelChildUnknown { cause, .. }
                if matches!(*cause, FlowRuntimeError::Repository(RepositoryError::Unavailable))
        ));
    } else {
        assert!(matches!(
            error,
            FlowRuntimeError::UnresolvedPartitionOutcome { .. }
        ));
    }
    assert_eq!(
        sink.parent_events.load(Ordering::SeqCst),
        usize::from(!reject)
    );

    let key = oxide_batch::JobInstanceKey::new(name, &parameters);
    let mut unit = repository.begin().await?;
    let instance = unit
        .find_job_instance(&key)
        .await?
        .ok_or("instance missing")?;
    let parent = unit
        .latest_flow_step(instance.id(), &NodeId::new("partitioned")?)
        .await?
        .ok_or("parent missing")?;
    assert_eq!(
        parent.execution().metadata().status(),
        if reject {
            BatchStatus::Started
        } else {
            BatchStatus::Unknown
        }
    );
    let partitions = unit.step_partition_plan(parent.execution().id()).await?;
    let partition = partitions.first().ok_or("partition missing")?;
    assert_eq!(partition.status(), BatchStatus::Unknown);
    let execution = unit
        .get_job_execution(parent.execution().job_execution_id())
        .await?
        .ok_or("job execution missing")?;
    let expected_job_status = if reject_job {
        BatchStatus::Started
    } else {
        BatchStatus::Unknown
    };
    assert_eq!(execution.metadata().status(), expected_job_status);
    unit.rollback().await?;
    assert!(matches!(
        launcher.launch(&job, &parameters, &stop).await,
        Err(FlowRuntimeError::Repository(
            RepositoryError::ExecutionAlreadyActive { status, .. }
        )) if status == expected_job_status
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    Ok(())
}

struct ArmAggregateCommit<'a> {
    repository: &'a InMemoryJobRepository,
    reject: bool,
}

impl oxide_batch::FlowEventSink for ArmAggregateCommit<'_> {
    fn emit(&self, event: &oxide_batch::FlowEvent) {
        if event.kind() == oxide_batch::FlowEventKind::StepResultCommitted
            && event.source_node_id().as_str() != "partitioned"
        {
            if self.reject {
                self.repository.inject_next_step_terminal_commit_failure();
            } else {
                self.repository.inject_next_step_terminal_commit_unknown();
            }
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn terminal_commit_fixtures_cover_partition_aggregation() -> Result<(), Box<dyn Error>> {
    for reject in [true, false] {
        let name = JobName::new("partition-terminal-aggregate")?;
        let job = FlowJob::new(name.clone(), plan(&name, 1, 1)?)?.with_partitioned_tasklet(
            NodeId::new("partitioned")?,
            partition_plan_factory(&["alpha"])?,
            worker_factory(Arc::new(AtomicUsize::new(0)), |_| WorkerOutcome::Complete)?,
        )?;
        let (clock, ids, repository) = infrastructure();
        let sink = ArmAggregateCommit {
            repository: &repository,
            reject,
        };
        let (_, stop) = StopSource::new();
        let parameters = JobParameters::new();
        let result = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref())
            .with_event_sink(&sink)
            .launch(&job, &parameters, &stop)
            .await;
        if reject {
            assert!(matches!(
                result,
                Err(FlowRuntimeError::Repository(RepositoryError::Unavailable))
            ));
        } else {
            assert_eq!(result?.outcome(), &FlowExecutionOutcome::Completed);
        }
        assert_eq!(repository.terminal_ack_loss_observed(), !reject);
        let key = oxide_batch::JobInstanceKey::new(name, &parameters);
        let mut unit = repository.begin().await?;
        let instance = unit
            .find_job_instance(&key)
            .await?
            .ok_or("instance missing")?;
        let parent = unit
            .latest_flow_step(instance.id(), &NodeId::new("partitioned")?)
            .await?
            .ok_or("parent missing")?;
        assert_eq!(
            parent.execution().metadata().status(),
            if reject {
                BatchStatus::Started
            } else {
                BatchStatus::Completed
            }
        );
        unit.rollback().await?;
    }
    Ok(())
}

struct PartitionCompleteRepeatPolicy;

impl oxide_batch::RepeatPolicy for PartitionCompleteRepeatPolicy {
    fn decide<'a>(
        &'a self,
        _context: oxide_batch::RepeatContext<'a>,
    ) -> BoxFuture<'a, Result<oxide_batch::RepeatPolicyOutcome, oxide_batch::RepeatCallbackError>>
    {
        Box::pin(async {
            let state = ExecutionContext::from_json(
                br#"{"format":"oxide-batch.execution-context","format_version":1,"schema":"test.repeat","schema_version":1,"payload":{}}"#,
                StateLimits::default(),
            )
            .map_err(|_| oxide_batch::RepeatCallbackError::new())?;
            Ok(oxide_batch::RepeatPolicyOutcome::complete_with(state))
        })
    }
}

struct PartitionUnwindRepeatInterceptor {
    alpha_step_id: Arc<std::sync::Mutex<Option<oxide_batch::StepExecutionId>>>,
    beta_unwound: Arc<Notify>,
}

impl oxide_batch::RepeatInterceptor for PartitionUnwindRepeatInterceptor {
    fn before<'a>(
        &'a self,
        _context: oxide_batch::RepeatContext<'a>,
    ) -> BoxFuture<'a, Result<(), oxide_batch::RepeatCallbackError>> {
        Box::pin(async { Ok(()) })
    }

    fn after<'a>(
        &'a self,
        context: oxide_batch::RepeatContext<'a>,
        _outcome: oxide_batch::TaskletExecutionOutcome,
    ) -> BoxFuture<'a, Result<(), oxide_batch::RepeatCallbackError>> {
        let step_id = context.tasklet_context().step_execution_id();
        let is_alpha = *self
            .alpha_step_id
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            == Some(step_id);
        let beta_unwound = Arc::clone(&self.beta_unwound);
        Box::pin(async move {
            if is_alpha {
                Err(oxide_batch::RepeatCallbackError::new())
            } else {
                beta_unwound.notify_one();
                panic!("beta partition repeat unwind panic fixture");
            }
        })
    }
}

struct OrderedUnknownPartitionWorker {
    calls: Arc<AtomicUsize>,
    is_alpha: bool,
    alpha_step_id: Arc<std::sync::Mutex<Option<oxide_batch::StepExecutionId>>>,
    beta_unwound: Arc<Notify>,
}

impl Tasklet for OrderedUnknownPartitionWorker {
    fn execute<'a>(
        &'a self,
        context: TaskletContext<'a>,
    ) -> BoxFuture<'a, Result<TaskletOutcome, TaskletError>> {
        let step_id = context.step_execution_id();
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.is_alpha {
                // Wait until "beta" has finished unwinding so "beta" finishes
                // before "alpha" and canonical partition-key sorting is proven.
                if tokio::time::timeout(Duration::from_secs(5), self.beta_unwound.notified())
                    .await
                    .is_err()
                {
                    return Err(TaskletError::new());
                }
                *self
                    .alpha_step_id
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(step_id);
            }
            Ok(TaskletOutcome::CommitOutcomeUnknown)
        })
    }
}

#[tokio::test(flavor = "current_thread")]
async fn partition_unresolved_outcome_preserves_unknown_worker_repeat_diagnostic_in_canonical_order()
-> Result<(), Box<dyn Error>> {
    use oxide_batch::{
        PartitionedStepNode, RepeatCallbackFailureKind, RepeatDefinition, RepeatFailureCause,
        RepeatId, RepeatInterceptorDefinition, RepeatInterceptorId, RepeatInterceptorKind,
        RepeatInterceptorRegistration, RepeatPolicyConfiguration, RepeatPolicyDefinition,
        RepeatPolicyKind, RepeatPolicyRegistration, RepeatRuntimeRegistration, RepeatStateSchema,
        StateSchemaId, StateSchemaVersion,
    };

    let name = JobName::new("partition-unknown-worker-repeat-diagnostic")?;
    let partitioned = NodeId::new("partitioned")?;
    let worker_node = NodeId::new("worker")?;
    let alpha_step_id = Arc::new(std::sync::Mutex::new(None));
    let beta_unwound = Arc::new(Notify::new());
    let repeat_def = RepeatDefinition::new(
        RepeatId::new("partition-repeat")?,
        RepeatPolicyDefinition::new(
            RepeatPolicyKind::new("test-complete")?,
            ComponentRevision::new("repeat-policy-v1")?,
            RepeatPolicyConfiguration::new("complete")?,
        ),
        vec![RepeatInterceptorDefinition::new(
            RepeatInterceptorId::new("entry")?,
            RepeatInterceptorKind::new("test-unwind")?,
            ComponentRevision::new("repeat-interceptor-v1")?,
        )],
        RepeatStateSchema::new(
            StateSchemaId::new("test.repeat")?,
            StateSchemaVersion::new(1)?,
        ),
    )?;
    let repeat_reg = RepeatRuntimeRegistration::new(
        RepeatId::new("partition-repeat")?,
        RepeatPolicyRegistration::new(
            RepeatPolicyKind::new("test-complete")?,
            ComponentRevision::new("repeat-policy-v1")?,
            RepeatPolicyConfiguration::new("complete")?,
            Arc::new(PartitionCompleteRepeatPolicy),
        ),
        vec![RepeatInterceptorRegistration::new(
            RepeatInterceptorId::new("entry")?,
            RepeatInterceptorKind::new("test-unwind")?,
            ComponentRevision::new("repeat-interceptor-v1")?,
            Arc::new(PartitionUnwindRepeatInterceptor {
                alpha_step_id: Arc::clone(&alpha_step_id),
                beta_unwound: Arc::clone(&beta_unwound),
            }),
        )],
    );
    let compiled_worker = StepNode::new(
        worker_node.clone(),
        StepName::new("worker")?,
        StepComponents::Tasklet(ComponentRevision::new("worker-v1")?),
    )
    .with_repeat_definition(repeat_def);
    let compiled = FlowGraph::new(partitioned.clone())
        .with_node(FlowNode::partitioned_step(
            PartitionedStepNode::new(
                partitioned.clone(),
                StepName::new("partitioned")?,
                compiled_worker,
                ComponentRevision::new("partitioner-v1")?,
                ComponentRevision::new("canonical-v1")?,
                PartitionCount::new(2)?,
                PartitionBudget::new(2, 3)?,
            )
            .with_failure_policy(oxide_batch::LocalFailurePolicy::DrainSiblings),
        ))
        .with_sequence(
            partitioned.clone(),
            FlowTarget::Terminal(TerminalKind::Complete),
        )?
        .compile(&name, DefinitionRevision::new("v1")?)?;

    let calls = Arc::new(AtomicUsize::new(0));
    let worker_step_name = StepName::new("worker")?;
    let factory_step_name = worker_step_name.clone();
    let factory_calls = Arc::clone(&calls);
    let factory_alpha_step_id = Arc::clone(&alpha_step_id);
    let factory_beta_unwound = Arc::clone(&beta_unwound);
    let worker_factory = PartitionTaskletFactory::new(worker_step_name, move |input| {
        let is_alpha = input.key().as_str() == "alpha";
        TaskletStep::new(
            factory_step_name.clone(),
            Arc::new(OrderedUnknownPartitionWorker {
                calls: Arc::clone(&factory_calls),
                is_alpha,
                alpha_step_id: Arc::clone(&factory_alpha_step_id),
                beta_unwound: Arc::clone(&factory_beta_unwound),
            }),
        )
    });
    let job = FlowJob::new(name.clone(), compiled)?
        .with_partitioned_tasklet(
            partitioned.clone(),
            partition_plan_factory(&["alpha", "beta"])?,
            worker_factory,
        )?
        .with_repeat_registration(worker_node.clone(), repeat_reg)?;

    let (clock, ids, repository) = infrastructure();
    let (_, stop) = StopSource::new();
    let parameters = JobParameters::new();
    let result = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref())
        .launch(&job, &parameters, &stop)
        .await;
    let Err(FlowRuntimeError::UnresolvedPartitionOutcomeWithDiagnostic {
        step_execution_id,
        diagnostic,
    }) = result
    else {
        return Err(
            format!("expected UnresolvedPartitionOutcomeWithDiagnostic, got {result:?}").into(),
        );
    };
    assert!(
        matches!(
            diagnostic.as_ref(),
            FlowFailure::Repeat { node, failure }
                if node == &worker_node
                    && matches!(
                        failure.primary(),
                        RepeatFailureCause::Callback(callback)
                            if callback.kind() == RepeatCallbackFailureKind::Error
                    )
        ),
        "expected canonical alpha partition repeat error diagnostic, got {diagnostic:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    let mut unit = repository.begin().await?;
    let parent = unit
        .get_step_execution(step_execution_id)
        .await?
        .ok_or("parent missing")?;
    assert_eq!(parent.metadata().status(), BatchStatus::Unknown);
    let job_exec = unit
        .get_job_execution(parent.job_execution_id())
        .await?
        .ok_or("job execution missing")?;
    assert_eq!(job_exec.metadata().status(), BatchStatus::Unknown);
    unit.rollback().await?;
    Ok(())
}

fn unknown_repeat_worker_job(
    job_name: &str,
    keys: &[&str],
    concurrency: u16,
    start_limit: Option<u32>,
) -> Result<(JobName, NodeId, FlowJob), Box<dyn Error>> {
    use oxide_batch::{
        PartitionedStepNode, RepeatDefinition, RepeatId, RepeatInterceptorDefinition,
        RepeatInterceptorId, RepeatInterceptorKind, RepeatInterceptorRegistration,
        RepeatPolicyConfiguration, RepeatPolicyDefinition, RepeatPolicyKind,
        RepeatPolicyRegistration, RepeatRuntimeRegistration, RepeatStateSchema, StartControls,
        StartLimit, StateSchemaId, StateSchemaVersion,
    };

    let name = JobName::new(job_name)?;
    let partitioned = NodeId::new("partitioned")?;
    let worker_node = NodeId::new("worker")?;
    let alpha_step_id = Arc::new(std::sync::Mutex::new(None));
    let beta_unwound = Arc::new(Notify::new());
    let repeat_def = RepeatDefinition::new(
        RepeatId::new("partition-repeat")?,
        RepeatPolicyDefinition::new(
            RepeatPolicyKind::new("test-complete")?,
            ComponentRevision::new("repeat-policy-v1")?,
            RepeatPolicyConfiguration::new("complete")?,
        ),
        vec![RepeatInterceptorDefinition::new(
            RepeatInterceptorId::new("entry")?,
            RepeatInterceptorKind::new("test-unwind")?,
            ComponentRevision::new("repeat-interceptor-v1")?,
        )],
        RepeatStateSchema::new(
            StateSchemaId::new("test.repeat")?,
            StateSchemaVersion::new(1)?,
        ),
    )?;
    let repeat_reg = RepeatRuntimeRegistration::new(
        RepeatId::new("partition-repeat")?,
        RepeatPolicyRegistration::new(
            RepeatPolicyKind::new("test-complete")?,
            ComponentRevision::new("repeat-policy-v1")?,
            RepeatPolicyConfiguration::new("complete")?,
            Arc::new(PartitionCompleteRepeatPolicy),
        ),
        vec![RepeatInterceptorRegistration::new(
            RepeatInterceptorId::new("entry")?,
            RepeatInterceptorKind::new("test-unwind")?,
            ComponentRevision::new("repeat-interceptor-v1")?,
            Arc::new(PartitionUnwindRepeatInterceptor {
                alpha_step_id: Arc::clone(&alpha_step_id),
                beta_unwound: Arc::clone(&beta_unwound),
            }),
        )],
    );
    let mut compiled_worker = StepNode::new(
        worker_node.clone(),
        StepName::new("worker")?,
        StepComponents::Tasklet(ComponentRevision::new("worker-v1")?),
    )
    .with_repeat_definition(repeat_def);
    if let Some(limit) = start_limit {
        compiled_worker = compiled_worker.with_start_controls(
            StartControls::default().with_start_limit(StartLimit::new(limit)?),
        );
    }
    let compiled = FlowGraph::new(partitioned.clone())
        .with_node(FlowNode::partitioned_step(
            PartitionedStepNode::new(
                partitioned.clone(),
                StepName::new("partitioned")?,
                compiled_worker,
                ComponentRevision::new("partitioner-v1")?,
                ComponentRevision::new("canonical-v1")?,
                PartitionCount::new(u32::try_from(keys.len())?)?,
                PartitionBudget::new(concurrency, u32::from(concurrency) + 1)?,
            )
            .with_failure_policy(oxide_batch::LocalFailurePolicy::DrainSiblings),
        ))
        .with_sequence(
            partitioned.clone(),
            FlowTarget::Terminal(TerminalKind::Complete),
        )?
        .compile(&name, DefinitionRevision::new("v1")?)?;

    let worker_step_name = StepName::new("worker")?;
    let factory_step_name = worker_step_name.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let worker_factory = PartitionTaskletFactory::new(worker_step_name, move |_input| {
        let step_id_slot = Arc::clone(&alpha_step_id);
        let beta_unwound = Arc::clone(&beta_unwound);
        let calls = Arc::clone(&calls);
        beta_unwound.notify_one();
        TaskletStep::new(
            factory_step_name.clone(),
            Arc::new(OrderedUnknownPartitionWorker {
                calls,
                is_alpha: true,
                alpha_step_id: step_id_slot,
                beta_unwound,
            }),
        )
    });
    let job = FlowJob::new(name.clone(), compiled)?
        .with_partitioned_tasklet(partitioned, partition_plan_factory(keys)?, worker_factory)?
        .with_repeat_registration(worker_node.clone(), repeat_reg)?;
    Ok((name, worker_node, job))
}

#[tokio::test(flavor = "current_thread")]
async fn partition_unknown_worker_repeat_diagnostic_preserved_across_publication_failure()
-> Result<(), Box<dyn Error>> {
    use oxide_batch::{RepeatCallbackFailureKind, RepeatFailureCause};

    let (_, worker_node, job) = unknown_repeat_worker_job(
        "partition-unknown-repeat-publication-fail",
        &["alpha"],
        1,
        None,
    )?;
    let (clock, ids, repository) = infrastructure();
    repository.inject_next_partition_publication_failure();
    let (_, stop) = StopSource::new();
    let parameters = JobParameters::new();

    let error = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref())
        .launch(&job, &parameters, &stop)
        .await
        .err()
        .ok_or("publication failure produced a report")?;
    assert!(matches!(
        error,
        FlowRuntimeError::ParallelChildUnknown { ref cause, .. }
            if matches!(cause.as_ref(), FlowRuntimeError::Repository(RepositoryError::Unavailable))
    ));
    assert!(
        matches!(
            error.unknown_diagnostic(),
            Some(FlowFailure::Repeat { node, failure })
                if node == &worker_node
                    && matches!(
                        failure.primary(),
                        RepeatFailureCause::Callback(callback)
                            if callback.kind() == RepeatCallbackFailureKind::Error
                    )
        ),
        "expected repeat diagnostic to survive publication failure, got {error:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn partition_unknown_worker_repeat_diagnostic_preserved_across_parent_and_job_commit_failure()
-> Result<(), Box<dyn Error>> {
    use oxide_batch::{RepeatCallbackFailureKind, RepeatFailureCause};

    let (_, worker_node, job) = unknown_repeat_worker_job(
        "partition-unknown-repeat-parent-job-commit-fail",
        &["alpha"],
        1,
        None,
    )?;
    let (clock, ids, repository) = infrastructure();
    repository.inject_next_job_terminal_commit_failure();
    let sink = ObserveUnknownParentCommit {
        repository: &repository,
        reject: true,
        parent_events: AtomicUsize::new(0),
    };
    let (_, stop) = StopSource::new();
    let parameters = JobParameters::new();

    let error = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref())
        .with_event_sink(&sink)
        .launch(&job, &parameters, &stop)
        .await
        .err()
        .ok_or("parent+job commit failure produced a report")?;
    assert!(matches!(
        error,
        FlowRuntimeError::UnknownJobFinalization {
            confirmed_unknown: true,
            prior: Some(_),
            ..
        }
    ));
    assert!(
        matches!(
            error.unknown_diagnostic(),
            Some(FlowFailure::Repeat { node, failure })
                if node == &worker_node
                    && matches!(
                        failure.primary(),
                        RepeatFailureCause::Callback(callback)
                            if callback.kind() == RepeatCallbackFailureKind::Error
                    )
        ),
        "expected repeat diagnostic to survive parent+job commit failure, got {error:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn partition_unknown_worker_repeat_diagnostic_preserved_alongside_sibling_start_limit()
-> Result<(), Box<dyn Error>> {
    use oxide_batch::{RepeatCallbackFailureKind, RepeatFailureCause};

    let (_, worker_node, job) = unknown_repeat_worker_job(
        "partition-unknown-repeat-sibling-start-limit",
        &["alpha", "beta"],
        1,
        Some(1),
    )?;
    let (clock, ids, repository) = infrastructure();
    let (_, stop) = StopSource::new();
    let parameters = JobParameters::new();

    struct InjectSecondWorkerStartLimit<'a> {
        repository: &'a InMemoryJobRepository,
        armed: std::sync::atomic::AtomicBool,
    }
    impl oxide_batch::FlowEventSink for InjectSecondWorkerStartLimit<'_> {
        fn on_event(&self, event: &oxide_batch::FlowEvent) {
            if event.kind() == oxide_batch::FlowEventKind::StepResultCommitted
                && !self.armed.swap(true, Ordering::SeqCst)
            {
                self.repository.inject_next_flow_step_start_limit();
            }
        }
    }

    let sink = InjectSecondWorkerStartLimit {
        repository: &repository,
        armed: std::sync::atomic::AtomicBool::new(false),
    };
    let error = FlowLauncher::new(&repository, clock.as_ref(), ids.as_ref())
        .with_event_sink(&sink)
        .launch(&job, &parameters, &stop)
        .await
        .err()
        .ok_or("UNKNOWN + sibling start limit produced a report")?;
    assert!(matches!(
        error,
        FlowRuntimeError::ParallelChildUnknown { ref cause, .. }
            if matches!(
                cause.as_ref(),
                FlowRuntimeError::Repository(RepositoryError::StartLimitExceeded { .. })
            )
    ));
    assert!(
        matches!(
            error.unknown_diagnostic(),
            Some(FlowFailure::Repeat { node, failure })
                if node == &worker_node
                    && matches!(
                        failure.primary(),
                        RepeatFailureCause::Callback(callback)
                            if callback.kind() == RepeatCallbackFailureKind::Error
                    )
        ),
        "expected repeat diagnostic to survive sibling start-limit rejection, got {error:?}"
    );
    Ok(())
}
