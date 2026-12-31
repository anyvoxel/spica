use async_trait::async_trait;
use serde_json::{Map, Value};
use spica_asl::{
    CompiledCatcher, CompiledRetrier, CompiledTaskHeartbeatSeconds, CompiledTaskState,
    CompiledTaskTimeoutSeconds, MAX_TIMEOUT_SECONDS,
};
use spica_protocol::{
    Activity, ActivityRuntime, ActivityState, Continuation, Ending, Job, JobKind, JobSpec,
    JobState, JobStatus, ObjectMeta, ObjectName, StopCause, TaskActivityRuntime, Termination,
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
pub(crate) struct TaskStateReconciler {
    pub(super) state: CompiledTaskState,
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
impl StateReconciler for TaskStateReconciler {
    async fn reconcile(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
    ) -> Result<(), ExecutionError> {
        let task = &self.state;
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
        let job = jobs.pop();
        if let Some(job) = &job
            && job.spec.attempt != job.status.attempt
        {
            debug!(
                activity = %activity.meta.key(),
                job = %job.meta.key(),
                attempt = job.spec.attempt,
                status_attempt = job.status.attempt,
                "a task waits for its job to reset to the next attempt"
            );
            return Ok(());
        }
        let runtime = match &activity.status.runtime {
            Some(ActivityRuntime::Task(runtime)) => runtime.clone(),
            _ => TaskActivityRuntime {
                deadline: None,
                attempt: job.as_ref().map_or(1, |job| job.spec.attempt),
                retrier_attempts: Vec::new(),
                next_attempt_at: None,
            },
        };
        if let Some(next_attempt_at) = runtime.next_attempt_at {
            let now = ctx.now();
            if now < next_attempt_at {
                ctx.schedule_activity_wakeup(activity.meta.key(), next_attempt_at);
                debug!(
                    activity = %activity.meta.key(),
                    attempt = runtime.attempt,
                    next_attempt_at,
                    "a task retry is waiting for its backoff"
                );
                return Ok(());
            }
            return self.start_attempt(ctx, activity, runtime, job).await;
        }
        match job {
            None => self.start_attempt(ctx, activity, runtime, None).await,
            Some(job) => {
                self.sync_job_status(ctx, activity, job, continuation, runtime)
                    .await
            }
        }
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
        let mut terminal_jobs = Vec::new();
        let jobs = ctx
            .txn()
            .list_jobs(JobFilter::owned_by(activity.meta.reference()))
            .await?;
        for mut job in jobs {
            if job.status.state.is_terminal() {
                terminal_jobs.push(job);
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
        for job in terminal_jobs {
            mark_consumed_job_for_deletion(ctx, Some(job)).await;
        }
        Ok(())
    }

    /// A completing Task settles once its owned Job is terminal, removing the Job in the same batch; a Job
    /// still running after a timeout is stopped first and keeps the Activity waiting.
    async fn reconcile_completing(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
    ) -> Result<(), ExecutionError> {
        let ActivityState::Completing {
            output,
            continuation,
            assigned,
        } = activity.status.state.clone()
        else {
            return Ok(());
        };
        let mut jobs = ctx
            .txn()
            .list_jobs(JobFilter::owned_by(activity.meta.reference()))
            .await?;
        if jobs.iter().any(|job| !job.status.state.is_terminal()) {
            for mut job in jobs {
                if job.status.state.is_terminal() || job.spec.stop.is_some() {
                    continue;
                }
                let reason = format!(
                    "the task state {:?} is completing and no longer needs its job",
                    activity.spec.state.state_name()
                );
                job.spec.stop = Some(StopCause::Terminate(Termination::cleanup(reason)));
                info!(activity = %activity.meta.key(), job = %job.meta.key(), "a completing task asked its job to stop");
                ctx.txn().update_job(job).await;
            }
            return Ok(());
        }
        jobs.sort_by(|job, right| job.meta.key_parts().cmp(&right.meta.key_parts()));
        info!(activity = %activity.meta.key(), "a completing task settled after its job ended");
        activity.enter_completed(output, continuation, assigned);
        ctx.txn().update_activity(activity).await;
        for job in jobs {
            mark_consumed_job_for_deletion(ctx, Some(job)).await;
        }
        Ok(())
    }
}

impl TaskStateReconciler {
    /// Evaluate this attempt's request and timeout, then create or re-arm the task's one Job. A failed
    /// evaluation goes through retry/catch like any other attempt failure.
    async fn start_attempt(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        mut runtime: TaskActivityRuntime,
        job: Option<Job>,
    ) -> Result<(), ExecutionError> {
        let task = &self.state;
        let arguments = match &task.arguments {
            Some(arguments) => match ctx.evaluator().evaluate_field(
                &activity,
                format!("the Arguments of {:?}", activity.spec.state.state_name()),
                arguments,
            ) {
                Ok(arguments) => arguments,
                Err(cause) => {
                    warn!(
                        activity = %activity.meta.key(),
                        attempt = runtime.attempt,
                        cause = %cause,
                        "a task Arguments evaluation failed"
                    );
                    return self
                        .process_failed_attempt(
                            ctx,
                            activity,
                            runtime,
                            job,
                            Some(QUERY_EVALUATION_ERROR.to_string()),
                            Some(cause),
                        )
                        .await;
                }
            },
            // ASL hands the effective input to the task when the state gives no Arguments.
            None => activity.spec.input.clone(),
        };
        let now = ctx.now();
        let limits = match self.resolve_limits(ctx.evaluator(), &activity, now) {
            Ok(limits) => limits,
            Err(error) => {
                let (code, cause) = error.into_error();
                warn!(
                    activity = %activity.meta.key(),
                    attempt = runtime.attempt,
                    cause = %cause,
                    "a task timeout or heartbeat evaluation failed"
                );
                return self
                    .process_failed_attempt(
                        ctx,
                        activity,
                        runtime,
                        job,
                        Some(code.to_string()),
                        Some(cause),
                    )
                    .await;
            }
        };
        runtime.deadline = limits.deadline;
        runtime.next_attempt_at = None;
        let attempt = runtime.attempt;
        let activity_key = activity.meta.key();
        let execution = activity.spec.execution.clone();
        match job {
            Some(mut job) => {
                job.spec.arguments = arguments;
                job.spec.attempt = attempt;
                job.spec.stop = None;
                job.spec.heartbeat_seconds = limits.heartbeat_seconds;
                let job_key = job.meta.key();
                ctx.txn().update_job(job).await;
                info!(
                    activity = %activity_key,
                    job = %job_key,
                    attempt,
                    "a task re-armed its job for another attempt"
                );
            }
            None => {
                let uid = ctx.next_uid();
                let job = Job {
                    meta: ObjectMeta::<JobKind>::new(
                        ObjectName::generated_sequence(
                            execution.name().base(),
                            ctx.next_sequence(),
                        ),
                        uid,
                        now,
                        activity.meta.reference(),
                    ),
                    spec: JobSpec {
                        resource: task.resource.clone(),
                        arguments,
                        execution,
                        stop: None,
                        attempt,
                        heartbeat_seconds: limits.heartbeat_seconds,
                    },
                    status: JobStatus {
                        attempt,
                        state: JobState::Pending,
                    },
                };
                info!(
                    activity = %activity_key,
                    job = %job.meta.key(),
                    resource = %job.spec.resource,
                    attempt,
                    "a task handed work to a job"
                );
                ctx.txn().create_job(job);
            }
        }
        activity.status.runtime = Some(ActivityRuntime::Task(runtime));
        ctx.txn().update_activity(activity).await;
        Ok(())
    }

    /// Read the job's outcome and act on it. A job still waiting or running keeps the step waiting, unless
    /// the step's deadline has passed; a settled one ends or retries the step.
    async fn sync_job_status(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
        job: Job,
        continuation: Continuation,
        runtime: TaskActivityRuntime,
    ) -> Result<(), ExecutionError> {
        match job.status.state.clone() {
            JobState::Pending | JobState::Running { .. } => {
                let Some(deadline) = runtime.deadline else {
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
                self.fail_on_timeout(ctx, activity, job, runtime, deadline)
                    .await
            }
            JobState::Completed { output } => {
                self.complete_with_result(ctx, activity, job, &output, continuation, runtime)
                    .await
            }
            JobState::Failed { error, cause } => {
                self.process_failed_attempt(ctx, activity, runtime, Some(job), Some(error), cause)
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

    /// End or retry the attempt as `States.Timeout` and stop the job in the same batch: a worker may still
    /// be running it, and the job must not stay claimed once the attempt is gone.
    async fn fail_on_timeout(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
        mut job: Job,
        runtime: TaskActivityRuntime,
        deadline: i64,
    ) -> Result<(), ExecutionError> {
        info!(
            activity = %activity.meta.key(),
            job = %job.meta.key(),
            deadline,
            attempt = runtime.attempt,
            "a task ran past its timeout"
        );
        let termination = Termination {
            code: TerminationCode::Timeout,
            reason: format!(
                "the task state {:?} exceeded its deadline at {deadline}",
                activity.spec.state.state_name()
            ),
        };
        let cause = termination.reason.clone();
        job.spec.stop = Some(StopCause::Terminate(termination));
        self.process_failed_attempt(
            ctx,
            activity,
            runtime,
            None,
            Some(TIMEOUT_ERROR.to_string()),
            Some(cause),
        )
        .await?;
        ctx.txn().update_job(job).await;
        Ok(())
    }

    /// The state's data boundary: `Output` and `Assign` read the job's result as `$states.result`, and a
    /// state without an `Output` hands the result on.
    async fn complete_with_result(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        job: Job,
        result: &Value,
        continuation: Continuation,
        runtime: TaskActivityRuntime,
    ) -> Result<(), ExecutionError> {
        let task = &self.state;
        let description = format!("the Output of {:?}", activity.spec.state.state_name());
        let output = match ctx.evaluator().evaluate_output_with_result(
            &activity,
            result,
            &task.output,
            description,
        ) {
            Ok(output) => output,
            Err(cause) => {
                return self
                    .process_failed_attempt(
                        ctx,
                        activity,
                        runtime,
                        Some(job),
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
                return self
                    .process_failed_attempt(
                        ctx,
                        activity,
                        runtime,
                        Some(job),
                        Some(QUERY_EVALUATION_ERROR.to_string()),
                        Some(cause),
                    )
                    .await;
            }
        };
        info!(activity = %activity.meta.key(), "a task completed");
        activity.enter_completed(output, continuation, assigned);
        ctx.txn().update_activity(activity).await;
        mark_consumed_job_for_deletion(ctx, Some(job)).await;
        Ok(())
    }

    /// Process a failed attempt through Task Retry, then Catch; without either, the step enters
    /// `Completing` to fail. Scheduling a retry moves `attempt` forward and records the backoff; the next
    /// attempt re-arms the same Job once `next_attempt_at` arrives.
    async fn process_failed_attempt(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        mut runtime: TaskActivityRuntime,
        mut job: Option<Job>,
        error: Option<String>,
        cause: Option<String>,
    ) -> Result<(), ExecutionError> {
        if let Some(retrier) = self.matching_retrier(error.as_deref(), &runtime) {
            let (index, retrier, used) = retrier;
            if i64::from(used) < retrier.max_attempts {
                let delay = retry_delay_seconds(retrier, used);
                let next_attempt_at = ctx.now().saturating_add(delay);
                let used_after = used.saturating_add(1);
                let attempt = runtime.attempt;
                let next_attempt = attempt.saturating_add(1);
                if runtime.retrier_attempts.len() <= index {
                    runtime.retrier_attempts.resize(index + 1, 0);
                }
                runtime.retrier_attempts[index] = used_after;
                runtime.attempt = next_attempt;
                runtime.next_attempt_at = Some(next_attempt_at);
                let max_attempts = retrier.max_attempts;
                let activity_key = activity.meta.key();
                activity.status.runtime = Some(ActivityRuntime::Task(runtime));
                ctx.txn().update_activity(activity).await;
                info!(
                    activity = %activity_key,
                    attempt,
                    next_attempt,
                    retrier = index,
                    used = used_after,
                    max_attempts,
                    next_attempt_at,
                    failure = %failure_detail(&error, &cause),
                    "a task state scheduled a retry"
                );
                return Ok(());
            }
            info!(
                activity = %activity.meta.key(),
                retrier = index,
                used,
                max_attempts = retrier.max_attempts,
                "a task retrier is exhausted; evaluating catch"
            );
        }

        if let Some(catcher) = self.matching_catcher(error.as_deref()) {
            let error_output = caught_error_output(error, cause);
            let state_name = activity.spec.state.state_name();
            let output = match ctx.evaluator().evaluate_catcher_output(
                &activity,
                &error_output,
                &catcher.output,
                format!("the Output of the Catch for {state_name:?}"),
            ) {
                Ok(output) => output,
                Err(cause) => {
                    return enter_failure_after_cleanup(
                        ctx,
                        activity,
                        job.take(),
                        QUERY_EVALUATION_ERROR,
                        cause,
                    )
                    .await;
                }
            };
            let assigned = match ctx.evaluator().evaluate_catcher_assign(
                &activity,
                &error_output,
                &catcher.assign,
                format!("the Assign of the Catch for {state_name:?}"),
            ) {
                Ok(assigned) => assigned,
                Err(cause) => {
                    return enter_failure_after_cleanup(
                        ctx,
                        activity,
                        job.take(),
                        QUERY_EVALUATION_ERROR,
                        cause,
                    )
                    .await;
                }
            };
            info!(
                activity = %activity.meta.key(),
                next = ?catcher.next,
                "a task state matched a catcher"
            );
            activity.enter_completing(output, Continuation::Next(catcher.next.clone()), assigned);
            ctx.txn().update_activity(activity).await;
            mark_consumed_job_for_deletion(ctx, job.take()).await;
            return Ok(());
        }

        info!(
            activity = %activity.meta.key(),
            attempt = runtime.attempt,
            "a task attempt failed with no retry or catch left"
        );
        activity.enter_completing(
            Value::Null,
            Continuation::End(Ending::Fail { error, cause }),
            None,
        );
        ctx.txn().update_activity(activity).await;
        mark_consumed_job_for_deletion(ctx, job.take()).await;
        Ok(())
    }

    fn matching_retrier<'a>(
        &'a self,
        error: Option<&str>,
        runtime: &TaskActivityRuntime,
    ) -> Option<(usize, &'a CompiledRetrier, u32)> {
        self.state
            .retry
            .iter()
            .enumerate()
            .find(|(_, retrier)| error_matches(error, &retrier.error_equals))
            .map(|(index, retrier)| {
                (
                    index,
                    retrier,
                    runtime.retrier_attempts.get(index).copied().unwrap_or(0),
                )
            })
    }

    fn matching_catcher(&self, error: Option<&str>) -> Option<&CompiledCatcher> {
        self.state
            .catch
            .iter()
            .find(|catcher| error_matches(error, &catcher.error_equals))
    }

    /// The instant the job must settle by and the heartbeat window, evaluated when each attempt starts so
    /// every look reads the same deadline for that attempt.
    fn resolve_limits(
        &self,
        evaluator: &Evaluator,
        activity: &Activity,
        now: i64,
    ) -> Result<TaskAttemptLimits, DeadlineError> {
        let timeout_seconds = self.resolve_timeout_seconds(evaluator, activity)?;
        let deadline = match timeout_seconds {
            Some(seconds) => Some(now.checked_add(seconds).ok_or_else(|| {
                DeadlineError::Runtime(format!(
                    "the TimeoutSeconds of {:?} moves the deadline beyond the supported range",
                    activity.spec.state.state_name()
                ))
            })?),
            None => None,
        };
        let heartbeat_seconds = self.resolve_heartbeat_seconds(evaluator, activity)?;
        if let (Some(heartbeat), Some(timeout)) = (heartbeat_seconds, timeout_seconds)
            && heartbeat >= timeout
        {
            return Err(DeadlineError::Runtime(format!(
                "the HeartbeatSeconds of {:?} is {heartbeat}, which is not less than its TimeoutSeconds {timeout}",
                activity.spec.state.state_name()
            )));
        }
        Ok(TaskAttemptLimits {
            deadline,
            heartbeat_seconds,
        })
    }

    fn resolve_timeout_seconds(
        &self,
        evaluator: &Evaluator,
        activity: &Activity,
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
                evaluated_seconds(&value, 1, MAX_TIMEOUT_SECONDS).ok_or_else(|| {
                    DeadlineError::Evaluation(format!(
                        "{description} evaluated to {value}, which is not a positive integer no greater than {MAX_TIMEOUT_SECONDS}"
                    ))
                })?
            }
        };
        if !(1..=MAX_TIMEOUT_SECONDS).contains(&seconds) {
            return Err(DeadlineError::Runtime(format!(
                "{description} is {seconds}, which is not a positive integer no greater than {MAX_TIMEOUT_SECONDS}"
            )));
        }
        Ok(Some(seconds))
    }

    fn resolve_heartbeat_seconds(
        &self,
        evaluator: &Evaluator,
        activity: &Activity,
    ) -> Result<Option<i64>, DeadlineError> {
        let Some(heartbeat) = &self.state.heartbeat_seconds else {
            return Ok(None);
        };
        let description = format!(
            "the HeartbeatSeconds of {:?}",
            activity.spec.state.state_name()
        );
        let seconds = match heartbeat {
            CompiledTaskHeartbeatSeconds::Literal(seconds) => *seconds,
            CompiledTaskHeartbeatSeconds::Expr(expression) => {
                let value = evaluator
                    .evaluate_field(
                        activity,
                        &description,
                        &Value::String(expression.as_str().to_string()),
                    )
                    .map_err(DeadlineError::Evaluation)?;
                evaluated_seconds(&value, 1, MAX_TIMEOUT_SECONDS).ok_or_else(|| {
                    DeadlineError::Evaluation(format!(
                        "{description} evaluated to {value}, which is not a positive integer no greater than {MAX_TIMEOUT_SECONDS}"
                    ))
                })?
            }
        };
        if !(1..=MAX_TIMEOUT_SECONDS).contains(&seconds) {
            return Err(DeadlineError::Runtime(format!(
                "{description} is {seconds}, which is not a positive integer no greater than {MAX_TIMEOUT_SECONDS}"
            )));
        }
        Ok(Some(seconds))
    }
}

/// The evaluated per-attempt limits: the instant the job must settle by, and the heartbeat window a claim
/// must be renewed within.
struct TaskAttemptLimits {
    deadline: Option<i64>,
    heartbeat_seconds: Option<i64>,
}

fn error_matches(error: Option<&str>, error_equals: &[String]) -> bool {
    error_equals
        .iter()
        .any(|candidate| match candidate.as_str() {
            "States.ALL" => true,
            "States.TaskFailed" => error != Some("States.Timeout"),
            name => error == Some(name),
        })
}

/// Delay before the retry that follows `used` prior retries, capped by `MaxDelaySeconds`.
fn retry_delay_seconds(retrier: &CompiledRetrier, used: u32) -> i64 {
    let interval = retrier.interval_seconds.max(0) as f64;
    let rate = retrier
        .backoff_rate
        .as_f64()
        .filter(|rate| rate.is_finite() && *rate >= 0.0)
        .unwrap_or(1.0);
    let mut delay = interval * rate.powi(used.min(i32::MAX as u32) as i32);
    if let Some(max_delay) = retrier.max_delay_seconds.filter(|max| *max >= 0) {
        delay = delay.min(max_delay as f64);
    }
    if !delay.is_finite() || delay <= 0.0 {
        return 0;
    }
    delay.min(i64::MAX as f64) as i64
}

fn caught_error_output(error: Option<String>, cause: Option<String>) -> Value {
    let mut output = Map::new();
    if let Some(error) = error {
        output.insert("Error".to_string(), Value::String(error));
    }
    if let Some(cause) = cause {
        output.insert("Cause".to_string(), Value::String(cause));
    }
    Value::Object(output)
}

fn failure_detail(error: &Option<String>, cause: &Option<String>) -> String {
    match (error, cause) {
        (Some(error), Some(cause)) => format!("{error}: {cause}"),
        (Some(error), None) => error.clone(),
        (None, Some(cause)) => cause.clone(),
        (None, None) => "the attempt failed".to_string(),
    }
}

async fn enter_failure_after_cleanup(
    ctx: &mut ReconcileCtx<'_>,
    mut activity: Activity,
    job: Option<Job>,
    error: &str,
    cause: String,
) -> Result<(), ExecutionError> {
    info!(
        activity = %activity.meta.key(),
        error,
        "a task catch expression could not be evaluated"
    );
    activity.enter_completing(
        Value::Null,
        Continuation::End(Ending::Fail {
            error: Some(error.to_string()),
            cause: Some(cause),
        }),
        None,
    );
    ctx.txn().update_activity(activity).await;
    mark_consumed_job_for_deletion(ctx, job).await;
    Ok(())
}

async fn mark_consumed_job_for_deletion(ctx: &mut ReconcileCtx<'_>, job: Option<Job>) {
    let Some(mut job) = job else {
        return;
    };
    if !job.status.state.is_terminal() {
        return;
    }
    if job.meta.deletion_timestamp.is_some() {
        return;
    }
    let now = ctx.now();
    job.meta.deletion_timestamp = Some(now);
    info!(job = %job.meta.key(), "marked a consumed job for deletion");
    ctx.txn().update_job(job).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn retrier(interval: i64, backoff: f64, max_delay: Option<i64>) -> CompiledRetrier {
        CompiledRetrier {
            error_equals: vec!["States.ALL".to_string()],
            interval_seconds: interval,
            max_attempts: 5,
            backoff_rate: serde_json::Number::from_f64(backoff).expect("a finite rate"),
            max_delay_seconds: max_delay,
            jitter_strategy: None,
        }
    }

    #[test]
    fn retry_delay_applies_exponential_backoff_and_max_delay() {
        let retrier = retrier(2, 3.0, Some(10));

        assert_eq!(retry_delay_seconds(&retrier, 0), 2);
        assert_eq!(retry_delay_seconds(&retrier, 1), 6);
        assert_eq!(retry_delay_seconds(&retrier, 2), 10);
        assert_eq!(retry_delay_seconds(&retrier, 30), 10);
    }

    #[test]
    fn error_matching_honors_wildcards_and_exact_names() {
        assert!(error_matches(Some("Boom"), &["States.ALL".to_string()]));
        assert!(error_matches(
            Some("Boom"),
            &["States.TaskFailed".to_string()]
        ));
        assert!(!error_matches(
            Some("States.Timeout"),
            &["States.TaskFailed".to_string()]
        ));
        assert!(error_matches(Some("Boom"), &["Boom".to_string()]));
        assert!(!error_matches(Some("Other"), &["Boom".to_string()]));
    }
}
