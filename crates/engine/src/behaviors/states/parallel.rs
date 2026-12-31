use async_trait::async_trait;
use serde_json::{Map, Value};
use spica_asl::{CompiledCatcher, CompiledParallelState, CompiledRetrier};
use spica_protocol::{
    Activity, ActivityRuntime, ActivityState, Completion, Continuation, Ending, ExecutionState,
    Fiber, FiberOwner, FiberSpec, FiberStatus, ObjectKey, ObjectKind, ObjectMeta, ObjectName,
    ParallelActivityProgress, ParallelActivityRuntime, StopCause, Termination,
};
use spica_storage::FiberFilter;
use tracing::{debug, error, info, warn};

use crate::error::ExecutionError;
use crate::evaluator::QUERY_EVALUATION_ERROR;
use crate::runtime::ReconcileCtx;

use super::{StateReconciler, to_continuation};

/// Runs a Parallel state: opens one child frame per branch, lets each run the branch's own state
/// machine, and completes the step with the branches' results once all of them settled.
///
/// Like a Map step, the step owns the work instead of doing it: a branch frame is an object of its own, so
/// its progress, stop and deletion follow the same rules as a run's, and the step is woken by its
/// children's changes to aggregate them. A look advances one phase, paced by `attempt` and
/// `progress.attempt`, so retries clean up earlier branch frames before launching the next attempt.
pub(crate) struct ParallelStateReconciler {
    pub(super) state: CompiledParallelState,
}

#[async_trait]
impl StateReconciler for ParallelStateReconciler {
    async fn reconcile(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
    ) -> Result<(), ExecutionError> {
        if activity.status.state != ActivityState::Running {
            return Ok(());
        }
        let parallel = &self.state;
        let continuation = to_continuation(&parallel.transition);

        // Phase 0: the first look only records the attempt being headed for; every later phase reads
        // it as the durable cursor that paces cleanup, backoff and launch.
        let mut runtime = match activity.status.runtime.take() {
            Some(ActivityRuntime::Parallel(runtime)) => runtime,
            None => {
                activity.status.runtime = Some(ActivityRuntime::Parallel(Self::initial_runtime()));
                info!(activity = %activity.meta.key(), "a parallel state initialized its runtime");
                ctx.txn().update_activity(activity).await;
                return Ok(());
            }
            Some(other) => {
                // TODO: fail the step once a runtime belonging to another state is treated as an error.
                warn!(
                    activity = %activity.meta.key(),
                    ?other,
                    "a running parallel carried another state's runtime; leaving the step alone"
                );
                return Ok(());
            }
        };
        let all_children = ctx
            .txn()
            .list_fibers(FiberFilter::owned_by(FiberOwner::Activity(
                activity.meta.reference(),
            )))
            .await?;

        // Phase 1: stop every branch frame an earlier attempt left behind and wait until all of them
        // are terminal before recording this attempt as started. `progress.attempt` is written last,
        // so a crash before it re-enters this phase and repeats the idempotent stop marking.
        if runtime.progress.attempt != runtime.attempt {
            let stale = self
                .cleanup_stale_children(ctx, &activity, &all_children, runtime.attempt)
                .await?;
            if stale > 0 {
                debug!(
                    activity = %activity.meta.key(),
                    attempt = runtime.attempt,
                    stale,
                    "waiting for branch frames of an earlier attempt to settle"
                );
                return Ok(());
            }
            runtime.progress = ParallelActivityProgress {
                attempt: runtime.attempt,
                started: 0,
                succeeded: 0,
                failed: 0,
            };
            info!(
                activity = %activity.meta.key(),
                attempt = runtime.attempt,
                "a parallel state is starting this attempt"
            );
            activity.status.runtime = Some(ActivityRuntime::Parallel(runtime));
            ctx.txn().update_activity(activity).await;
            return Ok(());
        }

        // Phase 2: wait out the retry backoff before reading or opening this attempt's branch frames.
        let mut runtime_changed = false;
        if let Some(next_attempt_at) = runtime.next_attempt_at {
            let now = ctx.now();
            if now < next_attempt_at {
                ctx.schedule_activity_wakeup(activity.meta.key(), next_attempt_at);
                debug!(
                    activity = %activity.meta.key(),
                    attempt = runtime.attempt,
                    next_attempt_at,
                    "a parallel retry is waiting for its backoff"
                );
                return Ok(());
            }
            runtime.next_attempt_at = None;
            runtime_changed = true;
        }

        // Phase 3: read this attempt's branch frames, settle the attempt when its outcome is known,
        // and open any branch frames still missing for this attempt.
        let children: Vec<Fiber> = all_children
            .into_iter()
            .filter(|child| child.spec.attempt == runtime.attempt)
            .collect();
        let total = parallel.branches.len();
        let mut outputs = vec![None; total];
        let mut progress = ParallelActivityProgress {
            attempt: runtime.attempt,
            started: children.len() as u64,
            succeeded: 0,
            failed: 0,
        };
        let mut active = 0u64;
        let mut first_failure: Option<(Option<String>, Option<String>)> = None;
        for child in &children {
            match &child.status.state {
                ExecutionState::Running
                | ExecutionState::Cancelling
                | ExecutionState::Terminating { .. } => active += 1,
                ExecutionState::Completed(Completion::Succeeded { output }) => {
                    progress.succeeded += 1;
                    let Some(index) = child.spec.index else {
                        warn!(
                            activity = %activity.meta.key(),
                            fiber = %child.meta.key(),
                            "a branch frame carries no index"
                        );
                        continue;
                    };
                    let Some(branch_result) = outputs.get_mut(index as usize) else {
                        warn!(
                            activity = %activity.meta.key(),
                            fiber = %child.meta.key(),
                            index,
                            branches = total,
                            "a branch frame is indexed outside the branches the state opened"
                        );
                        continue;
                    };
                    if branch_result.replace(output.clone()).is_some() {
                        warn!(
                            activity = %activity.meta.key(),
                            fiber = %child.meta.key(),
                            index,
                            "two branch frames share an index"
                        );
                    }
                }
                ExecutionState::Completed(Completion::Failed { error, cause }) => {
                    progress.failed += 1;
                    first_failure.get_or_insert_with(|| (error.clone(), cause.clone()));
                }
                ExecutionState::Terminated { termination } => {
                    error!(
                        activity = %activity.meta.key(),
                        fiber = %child.meta.key(),
                        ?termination,
                        "a branch frame was terminated without a stop of its parallel"
                    );
                    progress.failed += 1;
                    first_failure.get_or_insert_with(|| {
                        (
                            Some(RUNTIME_ERROR.to_string()),
                            Some(format!(
                                "the branch frame {} was terminated: {}",
                                child.meta.key(),
                                termination.reason
                            )),
                        )
                    });
                }
                ExecutionState::Cancelled => {
                    error!(
                        activity = %activity.meta.key(),
                        fiber = %child.meta.key(),
                        "a branch frame was cancelled without a stop of its parallel"
                    );
                    progress.failed += 1;
                    first_failure.get_or_insert_with(|| {
                        (
                            Some(RUNTIME_ERROR.to_string()),
                            Some(format!(
                                "the branch frame {} was cancelled",
                                child.meta.key()
                            )),
                        )
                    });
                }
            }
        }
        if progress.failed > 0 {
            let Some((error, cause)) = first_failure else {
                return Ok(());
            };
            runtime.progress = progress;
            return self
                .process_failed_attempt(ctx, activity, runtime, error, cause)
                .await;
        }
        if progress.started as usize > total {
            error!(
                activity = %activity.meta.key(),
                started = progress.started,
                branches = total,
                "a parallel has more branch frames than its definition contains"
            );
            return Ok(());
        }

        let mut dirty = runtime_changed;
        if runtime.progress != progress {
            runtime.progress = progress.clone();
            dirty = true;
        }

        if progress.started as usize == total && active == 0 {
            let missing = outputs.iter().filter(|output| output.is_none()).count() as u64;
            if missing != progress.failed {
                warn!(
                    activity = %activity.meta.key(),
                    branches = total,
                    failed = progress.failed,
                    missing,
                    "some branches the Parallel state opened have no result"
                );
            }
            let outputs = outputs.into_iter().flatten().collect();
            return self
                .complete_activity_as_succeed(ctx, activity, outputs, continuation, runtime)
                .await;
        }

        if active == 0 && (progress.started as usize) < total {
            return self
                .start_child_fibers(ctx, activity, runtime, progress)
                .await;
        }

        debug!(
            activity = %activity.meta.key(),
            active,
            started = progress.started,
            branches = total,
            "waiting for a parallel branch to settle"
        );
        if dirty {
            activity.status.runtime = Some(ActivityRuntime::Parallel(runtime));
            ctx.txn().update_activity(activity).await;
        }
        Ok(())
    }

    /// A marked Parallel marks the branch frames it owns and stays until each has removed itself.
    async fn reconcile_deletion(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
    ) -> Result<(), ExecutionError> {
        let children = ctx
            .txn()
            .list_fibers(FiberFilter::owned_by(FiberOwner::Activity(
                activity.meta.reference(),
            )))
            .await?;
        if children.is_empty() {
            info!(activity = %activity.meta.key(), "an activity was removed");
            ctx.txn().delete_activity(activity).await;
            return Ok(());
        }
        let now = ctx.now();
        for mut child in children {
            if child.meta.deletion_timestamp.is_some() {
                debug!(activity = %activity.meta.key(), fiber = %child.meta.key(), "waiting for a marked frame to be removed");
                continue;
            }
            child.meta.deletion_timestamp = Some(now);
            info!(activity = %activity.meta.key(), fiber = %child.meta.key(), "marked an owned frame for deletion");
            ctx.txn().update_fiber(child).await;
        }
        Ok(())
    }

    /// A stop enters the step's stopping state first, asks every unfinished branch frame to stop through
    /// its spec, and settles the step once every branch frame is terminal.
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
        for mut child in ctx
            .txn()
            .list_fibers(FiberFilter::owned_by(FiberOwner::Activity(
                activity.meta.reference(),
            )))
            .await?
        {
            if child.status.state.is_terminal() {
                continue;
            }
            moving = true;
            if child.spec.stop.as_ref() == Some(&cause) {
                debug!(activity = %activity.meta.key(), fiber = %child.meta.key(), "waiting for a stopped frame to settle");
                continue;
            }
            child.spec.stop = Some(cause.clone());
            info!(activity = %activity.meta.key(), fiber = %child.meta.key(), "asked a branch frame to stop");
            ctx.txn().update_fiber(child).await;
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

impl ParallelStateReconciler {
    /// Ask every unfinished branch frame that does not belong to the coming attempt to stop and mark
    /// terminal frames already settled by a failed attempt for deletion, in bounded batches, reporting how
    /// many still need a look. A stopped or deleted frame settles through its own reconcile and its change
    /// wakes this step to look again.
    async fn cleanup_stale_children(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: &Activity,
        children: &[Fiber],
        attempt: u32,
    ) -> Result<usize, ExecutionError> {
        let stale: Vec<&Fiber> = children
            .iter()
            .filter(|child| child.spec.attempt != attempt && !child.status.state.is_terminal())
            .collect();
        // A frame of an earlier attempt is no longer read once it is terminal, so marking it lets its
        // own reconciler remove it while this attempt goes on. The marks are bounded like the stops.
        let settled: Vec<&Fiber> = children
            .iter()
            .filter(|child| {
                child.spec.attempt != attempt
                    && child.status.state.is_terminal()
                    && child.meta.deletion_timestamp.is_none()
            })
            .collect();
        let marked_settled: Vec<&Fiber> = settled
            .iter()
            .copied()
            .take(MAX_PARALLEL_RETRY_CHILD_STOPS_PER_LOOK)
            .collect();
        let settled_remaining = settled.len() - marked_settled.len();
        if !marked_settled.is_empty() {
            let now = ctx.now();
            let marked = marked_settled.len();
            for child in marked_settled {
                let mut child = child.clone();
                child.meta.deletion_timestamp = Some(now);
                ctx.txn().update_fiber(child).await;
            }
            info!(
                activity = %activity.meta.key(),
                attempt,
                marked,
                "marked settled frames from an earlier branch attempt for deletion"
            );
        }
        let unmarked: Vec<&Fiber> = stale
            .iter()
            .copied()
            .filter(|child| child.spec.stop.is_none())
            .take(MAX_PARALLEL_RETRY_CHILD_STOPS_PER_LOOK)
            .collect();
        if !unmarked.is_empty() {
            let reason = format!(
                "the Parallel state {:?} is preparing attempt {attempt} and no longer needs its branch frames",
                activity.spec.state.state_name()
            );
            let cause = StopCause::Terminate(Termination::cleanup(reason));
            let marked = unmarked.len();
            for child in unmarked {
                let mut child = child.clone();
                child.spec.stop = Some(cause.clone());
                ctx.txn().update_fiber(child).await;
            }
            info!(
                activity = %activity.meta.key(),
                attempt,
                stale = stale.len(),
                marked,
                "marked branch frames from an earlier parallel attempt to stop"
            );
        }
        Ok(stale.len() + settled_remaining)
    }

    /// Process a failed attempt through Parallel Retry, then Catch; without either, the step enters
    /// `Completing` to fail. Scheduling a retry only moves `attempt` forward: the next look's cleanup
    /// phase stops the frames this attempt left behind before the next attempt may start. Entering
    /// `Completing` lets that flow stop any branch frames still in flight before the step ends.
    async fn process_failed_attempt(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        mut runtime: ParallelActivityRuntime,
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
                activity.status.runtime = Some(ActivityRuntime::Parallel(runtime));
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
                    "a parallel state scheduled a retry"
                );
                return Ok(());
            }
            info!(
                activity = %activity.meta.key(),
                retrier = index,
                used,
                max_attempts = retrier.max_attempts,
                "a parallel retrier is exhausted; evaluating catch"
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
                        QUERY_EVALUATION_ERROR,
                        cause,
                    )
                    .await;
                }
            };
            info!(
                activity = %activity.meta.key(),
                next = ?catcher.next,
                "a parallel state matched a catcher"
            );
            activity.enter_completing(output, Continuation::Next(catcher.next.clone()), assigned);
            ctx.txn().update_activity(activity).await;
            return Ok(());
        }

        info!(
            activity = %activity.meta.key(),
            failed = runtime.progress.failed,
            "a parallel attempt failed with no retry or catch left"
        );
        activity.enter_completing(
            Value::Null,
            Continuation::End(Ending::Fail { error, cause }),
            None,
        );
        ctx.txn().update_activity(activity).await;
        Ok(())
    }

    fn matching_retrier<'a>(
        &'a self,
        error: Option<&str>,
        runtime: &ParallelActivityRuntime,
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

    /// The runtime an Activity starts with: `attempt` begins at 1 so that the zero-initialized
    /// `progress.attempt` cannot be mistaken for an attempt already in flight.
    fn initial_runtime() -> ParallelActivityRuntime {
        ParallelActivityRuntime {
            progress: ParallelActivityProgress {
                attempt: 0,
                started: 0,
                succeeded: 0,
                failed: 0,
            },
            attempt: 1,
            retrier_attempts: Vec::new(),
            next_attempt_at: None,
        }
    }

    /// Open one child frame per branch. Each frame carries the branches' input and its branch index, so the
    /// frame runs the branch's machine like a run runs a definition and its result keeps its place. The
    /// `Arguments` are evaluated on each attempt, before any branch frame of that attempt opens.
    async fn start_child_fibers(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        mut runtime: ParallelActivityRuntime,
        mut progress: ParallelActivityProgress,
    ) -> Result<(), ExecutionError> {
        let parallel = &self.state;
        let input = match &parallel.arguments {
            Some(value) => match ctx.evaluator().evaluate_field(
                &activity,
                format!("the Arguments of {:?}", activity.spec.state.state_name()),
                value,
            ) {
                Ok(input) => input,
                Err(cause) => {
                    warn!(
                        activity = %activity.meta.key(),
                        attempt = runtime.attempt,
                        cause = %cause,
                        "a parallel Arguments evaluation failed"
                    );
                    runtime.progress = progress;
                    return self
                        .process_failed_attempt(
                            ctx,
                            activity,
                            runtime,
                            Some(QUERY_EVALUATION_ERROR.to_string()),
                            Some(cause),
                        )
                        .await;
                }
            },
            // Every branch starts from what the state itself entered with — not from the frame's input,
            // which is the run's own and may have been transformed by the states before this one.
            None => activity.spec.input.clone(),
        };

        let total = parallel.branches.len();
        let first_index = progress.started as usize;
        let launched: Vec<(u64, _)> = parallel.branches[first_index..]
            .iter()
            .cloned()
            .enumerate()
            .map(|(offset, start_at)| ((first_index + offset) as u64, start_at))
            .collect();
        progress.started = total as u64;
        let attempt = runtime.attempt;
        runtime.progress = progress;
        let activity_key = activity.meta.key();
        let execution = activity.spec.execution.clone();
        let owner = activity.meta.reference();
        let variables = activity.spec.variables.clone();
        activity.status.runtime = Some(ActivityRuntime::Parallel(runtime));
        ctx.txn().update_activity(activity).await;

        let now = ctx.now();
        let count = launched.len();
        for (index, start_at) in launched {
            let uid = ctx.next_uid();
            let key = ObjectKey::new(
                ObjectKind::Fiber,
                ObjectName::generated_sequence(execution.name().base(), ctx.next_sequence()),
            );
            ctx.txn().create_fiber(Fiber {
                meta: ObjectMeta::new(key.name, uid, now, FiberOwner::Activity(owner.clone())),
                spec: FiberSpec {
                    execution: execution.clone(),
                    input: Some(input.clone()),
                    variables: variables.clone(),
                    index: Some(index),
                    start_at: Some(start_at),
                    attempt,
                    stop: None,
                },
                status: FiberStatus {
                    state: ExecutionState::Running,
                    current_activity: None,
                    variables: Map::new(),
                },
            });
        }
        info!(activity = %activity_key, branches = count, "a parallel state opened its branch frames");
        Ok(())
    }

    /// Evaluate the state's data boundary over the branch results and record the step's completion.
    async fn complete_activity_as_succeed(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        outputs: Vec<Value>,
        continuation: Continuation,
        runtime: ParallelActivityRuntime,
    ) -> Result<(), ExecutionError> {
        let parallel = &self.state;
        let count = outputs.len();
        let result = Value::Array(outputs);
        let output = match ctx.evaluator().evaluate_output_with_result(
            &activity,
            &result,
            &parallel.output,
            format!("the Output of {:?}", activity.spec.state.state_name()),
        ) {
            Ok(output) => output,
            Err(cause) => {
                return self
                    .process_failed_attempt(
                        ctx,
                        activity,
                        runtime,
                        Some(QUERY_EVALUATION_ERROR.to_string()),
                        Some(cause),
                    )
                    .await;
            }
        };
        let assigned = match ctx.evaluator().evaluate_assign_with_result(
            &activity,
            &result,
            &parallel.assign,
            format!("the Assign of {:?}", activity.spec.state.state_name()),
        ) {
            Ok(assigned) => assigned,
            Err(cause) => {
                return self
                    .process_failed_attempt(
                        ctx,
                        activity,
                        runtime,
                        Some(QUERY_EVALUATION_ERROR.to_string()),
                        Some(cause),
                    )
                    .await;
            }
        };
        debug!(activity = %activity.meta.key(), branches = count, "a parallel state completed");
        activity.enter_completed(output, continuation, assigned);
        ctx.txn().update_activity(activity).await;
        Ok(())
    }
}

/// The error a branch frame's abnormal end is reported under, matching the other states' runtime errors.
const RUNTIME_ERROR: &str = "States.Runtime";

/// How many old branch frames one look asks to stop while preparing a retry.
const MAX_PARALLEL_RETRY_CHILD_STOPS_PER_LOOK: usize = 100;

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
    error: &str,
    cause: String,
) -> Result<(), ExecutionError> {
    info!(
        activity = %activity.meta.key(),
        error,
        "a parallel catch expression could not be evaluated"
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
    Ok(())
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
    fn retry_delay_truncates_fractional_seconds_like_the_reference() {
        let retrier = retrier(1, 1.5, None);

        assert_eq!(retry_delay_seconds(&retrier, 0), 1);
        assert_eq!(retry_delay_seconds(&retrier, 1), 1);
        assert_eq!(retry_delay_seconds(&retrier, 2), 2);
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
