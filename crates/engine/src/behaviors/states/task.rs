use async_trait::async_trait;
use serde_json::Value;
use spica_asl::{CompiledTaskState, CompiledTaskTimeoutSeconds, MAX_TASK_SECONDS};
use spica_protocol::{
    Activity, ActivityState, Continuation, Fiber, Job, JobKind, JobSpec, JobState, JobStatus,
    ObjectMeta, ObjectName, StopCause, Termination, TerminationCode,
};
use tracing::{debug, info};

use crate::behaviors::activity::terminate_activity;
use crate::error::ExecutionError;
use crate::evaluator::{Evaluator, QUERY_EVALUATION_ERROR};
use crate::runtime::ReconcileCtx;

use super::{StateReconciler, owned_jobs, settle_stop, to_continuation};

/// The error ASL reports when a task runs past its `TimeoutSeconds`.
const TIMEOUT_ERROR: &str = "States.Timeout";

/// Runs a Task state: creates the Job a worker claims, waits for its outcome, and records the step's end.
pub(crate) struct TaskStateReconciler<'a> {
    pub(super) state: &'a CompiledTaskState,
}

enum DeadlineError {
    Inconsistent(String),
    Evaluation(String),
}

#[async_trait]
impl StateReconciler for TaskStateReconciler<'_> {
    async fn reconcile(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
        fiber: &Fiber,
    ) -> Result<(), ExecutionError> {
        let task = self.state;
        let execution = fiber.spec.execution.name();
        let continuation = to_continuation(&task.transition);
        // A step under a stop settled before reaching here, and running the state would overwrite that.
        if activity.status.state != ActivityState::Running {
            return Ok(());
        }
        let mut jobs = owned_jobs(ctx, &activity).await?;
        let Some(job) = jobs.pop() else {
            return Self::create(ctx, activity, task, execution).await;
        };
        if !jobs.is_empty() {
            let reason = format!(
                "the state {:?} owns {} jobs, but one task is one job",
                activity.spec.state.state_name(),
                jobs.len() + 1
            );
            return terminate_activity(ctx, activity, Termination::inconsistent(reason)).await;
        }
        Self::advance(ctx, activity, task, job, continuation).await
    }

    /// A marked Task marks the job it created and stays until the job has removed itself.
    async fn reconcile_deletion(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
    ) -> Result<(), ExecutionError> {
        let jobs = owned_jobs(ctx, &activity).await?;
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
            job.meta.updated_at = now;
            info!(activity = %activity.meta.key(), job = %job.meta.key(), "marked an owned job for deletion");
            ctx.txn().update_job(job).await;
        }
        Ok(())
    }

    /// A stop on a Task ends the job it handed work to in the same batch and holds the step in its stopping
    /// state until the job settles.
    async fn reconcile_stop(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
        cause: StopCause,
    ) -> Result<(), ExecutionError> {
        if activity.status.state.is_terminal() {
            return Ok(());
        }
        let now = ctx.now();
        let mut moving = false;
        for mut job in owned_jobs(ctx, &activity).await? {
            if job.status.state.is_terminal() {
                continue;
            }
            moving = true;
            info!(activity = %activity.meta.key(), job = %job.meta.key(), ?cause, "a job was stopped");
            match &cause {
                StopCause::Cancel => job.enter_cancelled(now),
                StopCause::Terminate(termination) => job.enter_terminated(termination.clone(), now),
            }
            ctx.txn().update_job(job).await;
        }
        settle_stop(ctx, activity, cause, moving).await
    }
}

impl TaskStateReconciler<'_> {
    /// Freeze the state's request into a Job and let a worker find it. The step records its timeout beside
    /// the job, so a job a worker never claims still ends the step.
    async fn create(
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        task: &CompiledTaskState,
        execution: &ObjectName,
    ) -> Result<(), ExecutionError> {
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
        let deadline = match Self::deadline(ctx.evaluator(), &activity, task, ctx.now()) {
            Ok(deadline) => deadline,
            Err(DeadlineError::Inconsistent(reason)) => {
                return terminate_activity(ctx, activity, Termination::inconsistent(reason)).await;
            }
            Err(DeadlineError::Evaluation(cause)) => {
                return ctx
                    .complete_activity_as_failure(
                        activity,
                        Some(QUERY_EVALUATION_ERROR.to_string()),
                        Some(cause),
                    )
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
                ObjectName::generated_sequence(execution.base(), ctx.next_sequence()),
                uid,
                now,
                activity.meta.reference(),
            ),
            spec: JobSpec {
                resource: task.resource.clone(),
                arguments,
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
            activity.enter_waiting(deadline, now);
            ctx.txn().update_activity(activity).await;
        }
        Ok(())
    }

    /// Read the job's outcome and act on it. A job still waiting or running keeps the step waiting, unless
    /// the step's deadline has passed; a settled one ends the step.
    async fn advance(
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
        task: &CompiledTaskState,
        job: Job,
        continuation: Continuation,
    ) -> Result<(), ExecutionError> {
        match &job.status.state {
            JobState::Pending | JobState::Running { .. } => {
                // TODO：这里为什么要有一个 wait_until？
                let Some(deadline) = activity.status.wait_until else {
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
                Self::time_out(ctx, activity, job, deadline).await
            }
            JobState::Completed { output } => {
                Self::complete(ctx, activity, task, output, continuation).await
            }
            JobState::Failed { error, cause } => {
                // TODO: Retry and Catch are not implemented; a failed job ends its step as a failure.
                ctx.complete_activity_as_failure(activity, Some(error.clone()), cause.clone())
                    .await
            }
            JobState::Terminated { termination } => {
                terminate_activity(ctx, activity, termination.clone()).await
            }
            JobState::Cancelled => {
                terminate_activity(
                    ctx,
                    activity,
                    Termination::inconsistent(format!(
                        "the job {} was cancelled without a stop of its step",
                        job.meta.key()
                    )),
                )
                .await
            }
        }
    }

    /// End the step as `States.Timeout` and stop the job in the same batch: a worker may still be running
    /// it, and the job must not stay claimed by a step that is gone.
    async fn time_out(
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
        job.enter_terminated(termination, ctx.now());
        ctx.txn().update_job(job).await;
        Ok(())
    }

    /// The state's data boundary: `Output` and `Assign` read the job's result as `$states.result`, and a
    /// state without an `Output` hands the result on.
    async fn complete(
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        task: &CompiledTaskState,
        result: &Value,
        continuation: Continuation,
    ) -> Result<(), ExecutionError> {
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
        activity.enter_completed(output, continuation, assigned, ctx.now());
        ctx.txn().update_activity(activity).await;
        Ok(())
    }

    /// The instant the job must settle by, evaluated when the job is created so every look reads the same
    /// deadline.
    fn deadline(
        evaluator: &Evaluator,
        activity: &Activity,
        task: &CompiledTaskState,
        now: i64,
    ) -> Result<Option<i64>, DeadlineError> {
        let Some(timeout) = &task.timeout_seconds else {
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
                evaluated_seconds(&value).ok_or_else(|| {
                    DeadlineError::Evaluation(format!(
                        "{description} evaluated to {value}, which is not a positive integer no greater than {MAX_TASK_SECONDS}"
                    ))
                })?
            }
        };
        if !(1..=MAX_TASK_SECONDS).contains(&seconds) {
            return Err(DeadlineError::Inconsistent(format!(
                "{description} is {seconds}, which is not a positive integer no greater than {MAX_TASK_SECONDS}"
            )));
        }
        now.checked_add(seconds).map(Some).ok_or_else(|| {
            DeadlineError::Inconsistent(format!(
                "{description} moves the deadline beyond the supported range"
            ))
        })
    }
}

/// JSONata yields numbers as floats, so an integral float is an integer here as well. A task's timeout,
/// unlike a Wait's, must be positive.
fn evaluated_seconds(value: &Value) -> Option<i64> {
    let Value::Number(number) = value else {
        return None;
    };
    if let Some(seconds) = number.as_i64() {
        return (1..=MAX_TASK_SECONDS).contains(&seconds).then_some(seconds);
    }
    let seconds = number.as_f64()?;
    if !seconds.is_finite()
        || seconds.fract() != 0.0
        || !(1.0..=MAX_TASK_SECONDS as f64).contains(&seconds)
    {
        return None;
    }
    Some(seconds as i64)
}
