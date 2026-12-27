use async_trait::async_trait;
use serde_json::Value;
use spica_asl::{CompiledTaskState, CompiledTaskTimeoutSeconds, MAX_TASK_SECONDS};
use spica_protocol::{
    Activity, ActivityRuntime, ActivityState, Continuation, Job, JobKind, JobSpec, JobState,
    JobStatus, ObjectMeta, ObjectName, StopCause, TaskActivityRuntime, Termination,
    TerminationCode,
};
use spica_storage::JobFilter;
use tracing::{debug, error, info, warn};

use crate::error::ExecutionError;
use crate::evaluator::{Evaluator, QUERY_EVALUATION_ERROR};
use crate::runtime::ReconcileCtx;

use super::{StateReconciler, evaluated_seconds, to_continuation};

/// The error ASL reports when a task runs past its `TimeoutSeconds`.
const TIMEOUT_ERROR: &str = "States.Timeout";
/// The error ASL reports when a runtime value or deadline leaves the supported range.
const RUNTIME_ERROR: &str = "States.Runtime";
/// Runs a Task state: creates the Job a worker claims, waits for its outcome, and records the step's end.
pub(crate) struct TaskStateReconciler<'a> {
    pub(super) state: &'a CompiledTaskState,
}

enum DeadlineError {
    Runtime(String),
    Evaluation(String),
}

impl DeadlineError {
    fn into_error(self) -> (&'static str, String) {
        match self {
            Self::Runtime(cause) => (RUNTIME_ERROR, cause),
            Self::Evaluation(cause) => (QUERY_EVALUATION_ERROR, cause),
        }
    }
}

#[async_trait]
impl StateReconciler for TaskStateReconciler<'_> {
    async fn reconcile(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
    ) -> Result<(), ExecutionError> {
        let task = self.state;
        let continuation = to_continuation(&task.transition);
        // A step under a stop settled before reaching here, and running the state would overwrite that.
        if activity.status.state != ActivityState::Running {
            return Ok(());
        }
        let mut jobs = ctx
            .txn()
            .list_jobs(JobFilter::owned_by(activity.meta.reference()))
            .await?;
        if jobs.len() > 1 {
            warn!(
                activity = %activity.meta.key(),
                jobs = jobs.len(),
                "a task owns more than one job; waiting instead of guessing"
            );
            return Ok(());
        }
        let Some(job) = jobs.pop() else {
            return self.start_job(ctx, activity).await;
        };
        self.sync_job_status(ctx, activity, job, continuation).await
    }

    /// A marked Task marks the job it created and stays until the job has removed itself.
    async fn reconcile_deletion(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
    ) -> Result<(), ExecutionError> {
        let jobs = ctx
            .txn()
            .list_jobs(JobFilter::owned_by(activity.meta.reference()))
            .await?;
        if jobs.is_empty() {
            info!(activity = %activity.meta.key(), "an activity was removed");
            ctx.txn().delete_activity(activity).await;
            return Ok(());
        }
        let now = ctx.now();
        for mut job in jobs {
            if job.meta.deletion_timestamp.is_some() {
                debug!(activity = %activity.meta.key(), job = %job.meta.key(), "waiting for a marked job to be removed");
                continue;
            }
            job.meta.deletion_timestamp = Some(now);
            info!(activity = %activity.meta.key(), job = %job.meta.key(), "marked an owned job for deletion");
            ctx.txn().update_job(job).await;
        }
        Ok(())
    }

    /// A stop enters the step's stopping state first, asks every unfinished job to stop through its spec,
    /// and settles the step once every job is terminal.
    async fn reconcile_stop(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        cause: StopCause,
    ) -> Result<(), ExecutionError> {
        if activity.status.state.is_terminal() {
            return Ok(());
        }
        let stopping = matches!(
            (&cause, &activity.status.state),
            (StopCause::Cancel, ActivityState::Cancelling)
                | (StopCause::Terminate(_), ActivityState::Terminating { .. })
        );
        if !stopping {
            match &cause {
                StopCause::Cancel => {
                    info!(activity = %activity.meta.key(), "an activity is cancelling");
                    activity.enter_cancelling();
                }
                StopCause::Terminate(termination) => {
                    info!(activity = %activity.meta.key(), "an activity is terminating");
                    activity.enter_terminating(termination.clone());
                }
            }
            ctx.txn().update_activity(activity.clone()).await;
        }
        let mut moving = false;
        let jobs = ctx
            .txn()
            .list_jobs(JobFilter::owned_by(activity.meta.reference()))
            .await?;
        for mut job in jobs {
            if job.status.state.is_terminal() {
                continue;
            }
            moving = true;
            if job.spec.stop.as_ref() == Some(&cause) {
                debug!(activity = %activity.meta.key(), job = %job.meta.key(), ?cause, "a job is already stopping");
                continue;
            }
            info!(activity = %activity.meta.key(), job = %job.meta.key(), ?cause, "a job was asked to stop");
            job.spec.stop = Some(cause.clone());
            ctx.txn().update_job(job).await;
        }
        if moving {
            return Ok(());
        }
        match &cause {
            StopCause::Cancel => {
                info!(activity = %activity.meta.key(), "an activity was cancelled");
                activity.enter_cancelled();
            }
            StopCause::Terminate(termination) => {
                info!(activity = %activity.meta.key(), reason = %termination.reason, "an activity was terminated");
                activity.enter_terminated(termination.clone());
            }
        }
        ctx.txn().update_activity(activity).await;
        Ok(())
    }
}

impl TaskStateReconciler<'_> {
    /// Freeze the state's request into a Job and let a worker find it. The step records its timeout beside
    /// the job, so a job a worker never claims still ends the step.
    async fn start_job(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
    ) -> Result<(), ExecutionError> {
        let task = self.state;
        let arguments = match &task.arguments {
            Some(arguments) => match ctx.evaluator().evaluate_field(
                &activity,
                format!("the Arguments of {:?}", activity.spec.state.state_name()),
                arguments,
            ) {
                Ok(arguments) => arguments,
                Err(cause) => {
                    return ctx
                        .complete_activity_as_failure(
                            activity,
                            Some(QUERY_EVALUATION_ERROR.to_string()),
                            Some(cause),
                        )
                        .await;
                }
            },
            // ASL hands the effective input to the task when the state gives no Arguments.
            None => activity.spec.input.clone(),
        };
        // TODO: revisit whether the Task timeout deadline belongs on the Activity or on the Job together
        // with the per-attempt heartbeat deadline.
        let deadline = match self.resolve_deadline(ctx.evaluator(), &activity, ctx.now()) {
            Ok(deadline) => deadline,
            Err(error) => {
                let (code, cause) = error.into_error();
                return ctx
                    .complete_activity_as_failure(activity, Some(code.to_string()), Some(cause))
                    .await;
            }
        };
        let now = ctx.now();
        let uid = ctx.next_uid();
        // TODO: a Resource written as a JSONata expression is not evaluated yet: the pool name is taken
        // literally.
        // TODO: `HeartbeatSeconds` is not implemented: a claim runs under the lease the worker chose, and
        // nothing extends it from the state's heartbeat interval.
        let job = Job {
            meta: ObjectMeta::<JobKind>::new(
                ObjectName::generated_sequence(
                    activity.spec.execution.name().base(),
                    ctx.next_sequence(),
                ),
                uid,
                now,
                activity.meta.reference(),
            ),
            spec: JobSpec {
                resource: task.resource.clone(),
                arguments,
                execution: activity.spec.execution.clone(),
                stop: None,
            },
            status: JobStatus {
                state: JobState::Pending,
            },
        };
        info!(
            activity = %activity.meta.key(),
            job = %job.meta.key(),
            resource = %job.spec.resource,
            "a task handed work to a job"
        );
        ctx.txn().create_job(job);
        if let Some(deadline) = deadline {
            activity.status.runtime = Some(ActivityRuntime::Task(TaskActivityRuntime { deadline }));
            ctx.txn().update_activity(activity).await;
        }
        Ok(())
    }

    /// Read the job's outcome and act on it. A job still waiting or running keeps the step waiting, unless
    /// the step's deadline has passed; a settled one ends the step.
    async fn sync_job_status(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
        job: Job,
        continuation: Continuation,
    ) -> Result<(), ExecutionError> {
        match &job.status.state {
            JobState::Pending | JobState::Running { .. } => {
                let deadline = match &activity.status.runtime {
                    Some(ActivityRuntime::Task(runtime)) => Some(runtime.deadline),
                    _ => None,
                };
                let Some(deadline) = deadline else {
                    debug!(activity = %activity.meta.key(), job = %job.meta.key(), "a task waits for a worker");
                    return Ok(());
                };
                let now = ctx.now();
                if now < deadline {
                    // Registering on every look re-arms the in-memory timer after a restart, since the
                    // waiting row is the durable record of when the wake is due.
                    ctx.schedule_activity_wakeup(activity.meta.key(), deadline);
                    debug!(activity = %activity.meta.key(), job = %job.meta.key(), deadline, "a task waits for a worker");
                    return Ok(());
                }
                Self::fail_on_timeout(ctx, activity, job, deadline).await
            }
            JobState::Completed { output } => {
                self.complete_with_result(ctx, activity, output, continuation)
                    .await
            }
            JobState::Failed { error, cause } => {
                // TODO: Retry and Catch are not implemented; a failed job ends its step as a failure.
                ctx.complete_activity_as_failure(activity, Some(error.clone()), cause.clone())
                    .await
            }
            JobState::Terminated { termination } => {
                error!(
                    activity = %activity.meta.key(),
                    job = %job.meta.key(),
                    ?termination,
                    "a job was terminated without a stop of its task"
                );
                Ok(())
            }
            JobState::Cancelled => {
                error!(
                    activity = %activity.meta.key(),
                    job = %job.meta.key(),
                    "a job was cancelled without a stop of its task"
                );
                Ok(())
            }
        }
    }

    /// End the step as `States.Timeout` and stop the job in the same batch: a worker may still be running
    /// it, and the job must not stay claimed by a step that is gone.
    async fn fail_on_timeout(
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
        mut job: Job,
        deadline: i64,
    ) -> Result<(), ExecutionError> {
        info!(
            activity = %activity.meta.key(),
            job = %job.meta.key(),
            deadline,
            "a task ran past its timeout"
        );
        let termination = Termination {
            code: TerminationCode::Timeout,
            reason: format!(
                "the task state {:?} exceeded its deadline at {deadline}",
                activity.spec.state.state_name()
            ),
        };
        let reason = termination.reason.clone();
        ctx.complete_activity_as_failure(activity, Some(TIMEOUT_ERROR.to_string()), Some(reason))
            .await?;
        job.spec.stop = Some(StopCause::Terminate(termination));
        ctx.txn().update_job(job).await;
        Ok(())
    }

    /// The state's data boundary: `Output` and `Assign` read the job's result as `$states.result`, and a
    /// state without an `Output` hands the result on.
    async fn complete_with_result(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        result: &Value,
        continuation: Continuation,
    ) -> Result<(), ExecutionError> {
        let task = self.state;
        let description = format!("the Output of {:?}", activity.spec.state.state_name());
        let output = match ctx.evaluator().evaluate_output_with_result(
            &activity,
            result,
            &task.output,
            description,
        ) {
            Ok(output) => output,
            Err(cause) => {
                return ctx
                    .complete_activity_as_failure(
                        activity,
                        Some(QUERY_EVALUATION_ERROR.to_string()),
                        Some(cause),
                    )
                    .await;
            }
        };
        let owner = format!("the Assign of {:?}", activity.spec.state.state_name());
        let assigned = match ctx.evaluator().evaluate_assign_with_result(
            &activity,
            result,
            &task.assign,
            owner,
        ) {
            Ok(assigned) => assigned,
            Err(cause) => {
                return ctx
                    .complete_activity_as_failure(
                        activity,
                        Some(QUERY_EVALUATION_ERROR.to_string()),
                        Some(cause),
                    )
                    .await;
            }
        };
        info!(activity = %activity.meta.key(), "a task completed");
        activity.enter_completed(output, continuation, assigned);
        ctx.txn().update_activity(activity).await;
        Ok(())
    }

    /// The instant the job must settle by, evaluated when the job is created so every look reads the same
    /// deadline.
    fn resolve_deadline(
        &self,
        evaluator: &Evaluator,
        activity: &Activity,
        now: i64,
    ) -> Result<Option<i64>, DeadlineError> {
        let Some(timeout) = &self.state.timeout_seconds else {
            return Ok(None);
        };
        let description = format!(
            "the TimeoutSeconds of {:?}",
            activity.spec.state.state_name()
        );
        let seconds = match timeout {
            CompiledTaskTimeoutSeconds::Literal(seconds) => *seconds,
            CompiledTaskTimeoutSeconds::Expr(expression) => {
                let value = evaluator
                    .evaluate_field(
                        activity,
                        &description,
                        &Value::String(expression.as_str().to_string()),
                    )
                    .map_err(DeadlineError::Evaluation)?;
                evaluated_seconds(&value, 1, MAX_TASK_SECONDS).ok_or_else(|| {
                    DeadlineError::Evaluation(format!(
                        "{description} evaluated to {value}, which is not a positive integer no greater than {MAX_TASK_SECONDS}"
                    ))
                })?
            }
        };
        if !(1..=MAX_TASK_SECONDS).contains(&seconds) {
            return Err(DeadlineError::Runtime(format!(
                "{description} is {seconds}, which is not a positive integer no greater than {MAX_TASK_SECONDS}"
            )));
        }
        now.checked_add(seconds).map(Some).ok_or_else(|| {
            DeadlineError::Runtime(format!(
                "{description} moves the deadline beyond the supported range"
            ))
        })
    }
}
