use oxide_batch::{
    FailureId, IdGenerationError, IdGenerator, IdentifierKind, JobExecutionId, JobInstanceId,
    StepExecutionId,
};

/// Delegates execution identifiers while injecting diagnostic ID exhaustion.
pub struct WithoutFailureIds<'a>(pub &'a dyn IdGenerator);

impl IdGenerator for WithoutFailureIds<'_> {
    fn next_job_instance_id(&self) -> Result<JobInstanceId, IdGenerationError> {
        self.0.next_job_instance_id()
    }

    fn next_job_execution_id(&self) -> Result<JobExecutionId, IdGenerationError> {
        self.0.next_job_execution_id()
    }

    fn next_step_execution_id(&self) -> Result<StepExecutionId, IdGenerationError> {
        self.0.next_step_execution_id()
    }

    fn next_failure_id(&self) -> Result<FailureId, IdGenerationError> {
        Err(IdGenerationError::Exhausted {
            kind: IdentifierKind::Failure,
        })
    }
}
