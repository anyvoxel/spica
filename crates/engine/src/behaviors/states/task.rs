use serde_json::{Map, Value};
use spica_asl::{CompiledTaskState, CompiledTaskTimeoutSeconds, MAX_TASK_SECONDS};
use spica_jsonata::EvaluationContext;
use spica_protocol::{
    Activity, ActivityState, Continuation, Job, JobSpec, JobState, JobStatus, ObjectKey,
    ObjectKind, ObjectMeta, ObjectName, ObjectRef, StopCause, Termination, TerminationCode,
};
use tracing::{debug, info};

use crate::behaviors::activity::{owned_jobs, terminate_activity};
use crate::error::ExecutionError;
use crate::request::Request;
use crate::runtime::ReconcileCtx;

use super::{
    complete_failed_step, evaluate_field, fail_query_evaluation, terminate_inconsistent,
    to_continuation,
};

/// The error ASL reports when a task runs past its `TimeoutSeconds`.
const TIMEOUT_ERROR: &str = "States.Timeout";

/// Runs a Task state: creates the Job a worker claims, waits for its outcome, and records the step's end.
pub(crate) struct TaskStateReconciler;

enum DeadlineError {
    Inconsistent(String),
    Evaluation(String),
}

impl TaskStateReconciler {
    pub(crate) async fn reconcile(
        ctx: &mut ReconcileCtx,
        activity: Activity,
        task: &CompiledTaskState,
        execution: &ObjectName,
    ) -> Result<(), ExecutionError> {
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
            return terminate_inconsistent(ctx, activity, reason).await;
        }
        Self::advance(ctx, activity, task, job, continuation).await
    }

    /// Freeze the state's request into a Job and let a worker find it. The step records its timeout beside
    /// the job, so a job a worker never claims still ends the step.
    async fn create(
        ctx: &mut ReconcileCtx,
        mut activity: Activity,
        task: &CompiledTaskState,
        execution: &ObjectName,
    ) -> Result<(), ExecutionError> {
        let arguments = match &task.arguments {
            Some(arguments) => match evaluate_field(
                &activity,
                format!("the Arguments of {:?}", activity.spec.state.state_name()),
                arguments,
            ) {
                Ok(arguments) => arguments,
                Err(cause) => return fail_query_evaluation(ctx, activity, cause),
            },
            // ASL hands the effective input to the task when the state gives no Arguments.
            None => activity.spec.input.clone(),
        };
        let deadline = match Self::deadline(&activity, task, ctx.now()) {
            Ok(deadline) => deadline,
            Err(DeadlineError::Inconsistent(reason)) => {
                return terminate_inconsistent(ctx, activity, reason).await;
            }
            Err(DeadlineError::Evaluation(cause)) => {
                return fail_query_evaluation(ctx, activity, cause);
            }
        };
        let now = ctx.now();
        let uid = ctx.next_uid();
        // TODO: a Resource written as a JSONata expression is not evaluated yet: the pool name is taken
        // literally.
        // TODO: `HeartbeatSeconds` is not implemented: a claim runs under the lease the worker chose, and
        // nothing extends it from the state's heartbeat interval.
        let job = Job {
            meta: ObjectMeta::new(
                ObjectKey::new(
                    ObjectKind::Job,
                    ObjectName::generated_sequence(execution.base(), ctx.next_sequence()),
                ),
                uid,
                now,
            )
            .with_owner(ObjectRef {
                kind: ObjectKind::Activity,
                name: activity.meta.name.clone(),
                uid: activity.meta.uid,
            }),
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
            ctx.txn().update_activity(activity);
        }
        Ok(())
    }

    /// Read the job's outcome and act on it. A job still waiting or running keeps the step waiting, unless
    /// the step's deadline has passed; a settled one ends the step.
    async fn advance(
        ctx: &mut ReconcileCtx,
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
                Self::time_out(ctx, activity, job, deadline)
            }
            JobState::Completed { output } => {
                Self::complete(ctx, activity, task, output, continuation)
            }
            JobState::Failed { error, cause } => {
                // TODO: Retry and Catch are not implemented; a failed job ends its step as a failure.
                complete_failed_step(ctx, activity, Some(error.clone()), cause.clone())
            }
            JobState::Terminated { termination } => {
                terminate_activity(ctx, activity, termination.clone()).await
            }
            JobState::Cancelled => {
                terminate_inconsistent(
                    ctx,
                    activity,
                    format!(
                        "the job {} was cancelled without a stop of its step",
                        job.meta.key()
                    ),
                )
                .await
            }
        }
    }

    /// End the step as `States.Timeout` and ask for the job to stop: a worker may still be running it, and
    /// the job must not stay claimed by a step that is gone.
    fn time_out(
        ctx: &mut ReconcileCtx,
        activity: Activity,
        job: Job,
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
        ctx.send_request(Request::StopObject {
            key: job.meta.key(),
            cause: StopCause::Terminate(termination.clone()),
        });
        complete_failed_step(
            ctx,
            activity,
            Some(TIMEOUT_ERROR.to_string()),
            Some(termination.reason),
        )
    }

    /// The state's data boundary: `Output` and `Assign` read the job's result as `$states.result`, and a
    /// state without an `Output` hands the result on.
    fn complete(
        ctx: &mut ReconcileCtx,
        mut activity: Activity,
        task: &CompiledTaskState,
        result: &Value,
        continuation: Continuation,
    ) -> Result<(), ExecutionError> {
        let context = EvaluationContext {
            input: &activity.spec.input,
            variables: &activity.spec.variables,
            result: Some(result),
        };
        let output = match &task.output {
            Some(output) => match spica_jsonata::evaluate_value(output, context) {
                Ok(output) => output,
                Err(error) => {
                    let cause = format!(
                        "the Output of {:?} could not be evaluated: {error}",
                        activity.spec.state.state_name()
                    );
                    return fail_query_evaluation(ctx, activity, cause);
                }
            },
            None => result.clone(),
        };
        let assigned = match &task.assign {
            Some(assign) => {
                let mut assigned = Map::with_capacity(assign.0.len());
                for (name, value) in &assign.0 {
                    match spica_jsonata::evaluate_value(value, context) {
                        Ok(value) => {
                            assigned.insert(name.clone(), value);
                        }
                        Err(error) => {
                            let cause = format!(
                                "the Assign of {:?} for the variable {name:?} could not be evaluated: {error}",
                                activity.spec.state.state_name()
                            );
                            return fail_query_evaluation(ctx, activity, cause);
                        }
                    }
                }
                Some(assigned)
            }
            None => None,
        };
        info!(activity = %activity.meta.key(), "a task completed");
        activity.enter_completed(output, continuation, assigned, ctx.now());
        ctx.txn().update_activity(activity);
        Ok(())
    }

    /// The instant the job must settle by, evaluated when the job is created so every look reads the same
    /// deadline.
    fn deadline(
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
                let value = evaluate_field(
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
