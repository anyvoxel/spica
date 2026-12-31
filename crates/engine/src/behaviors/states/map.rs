use async_trait::async_trait;
use serde_json::{Map, Value};
use spica_asl::{
    CompiledCatcher, CompiledMapMaxConcurrency, CompiledMapState, CompiledRetrier, IntOrExpr,
    MapItems, MapToleratedFailurePercentage,
};
use spica_protocol::{
    Activity, ActivityRuntime, ActivityState, Completion, Continuation, Ending, ExecutionState,
    Fiber, FiberOwner, FiberSpec, FiberStatus, MapActivityPlan, MapActivityProgress,
    MapActivityRuntime, ObjectKey, ObjectKind, ObjectMeta, ObjectName, StopCause, Termination,
};
use spica_storage::FiberFilter;
use tracing::{debug, error, info, warn};

use crate::error::ExecutionError;
use crate::evaluator::{Evaluator, QUERY_EVALUATION_ERROR};
use crate::runtime::ReconcileCtx;

use super::{StateReconciler, to_continuation};

/// Runs a Map state: opens one child frame per item, lets each run the state's `ItemProcessor`, and
/// completes the step with the items' results once all of them settled.
///
/// A look advances one phase, ordered by two durable cursors: `attempt` is the attempt the step is
/// heading for, and `progress.attempt` is the attempt whose item frames may be opened. An absent
/// runtime is initialized first, item frames of earlier attempts are stopped and waited out until
/// `progress.attempt` catches up, and only then does the attempt wait out its retry backoff, evaluate
/// the plan, launch what fits, and read the frames back.
pub(crate) struct MapStateReconciler {
    pub(super) state: CompiledMapState,
}

#[async_trait]
impl StateReconciler for MapStateReconciler {
    async fn reconcile(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
    ) -> Result<(), ExecutionError> {
        if activity.status.state != ActivityState::Running {
            return Ok(());
        }
        let map = &self.state;
        let continuation = to_continuation(&map.transition);

        // Phase 0: the first look only records the attempt being headed for; every later phase reads
        // it as the durable cursor that paces the cleanup, planning and launch phases.
        let mut runtime = match activity.status.runtime.take() {
            Some(ActivityRuntime::Map(runtime)) => runtime,
            None => {
                activity.status.runtime = Some(ActivityRuntime::Map(Self::initial_runtime()));
                info!(activity = %activity.meta.key(), "a map state initialized its runtime");
                ctx.txn().update_activity(activity).await;
                return Ok(());
            }
            Some(other) => {
                // TODO: fail the step once a runtime belonging to another state is treated as an error.
                warn!(
                    activity = %activity.meta.key(),
                    ?other,
                    "a running map carried another state's runtime; leaving the step alone"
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

        // Phase 1: stop every item frame an earlier attempt left behind and wait until all of them are
        // terminal before recording this attempt as started. `progress.attempt` is written last, so a
        // crash before it re-enters this phase and repeats the idempotent stop marking.
        if runtime.progress.attempt != runtime.attempt {
            let stale = self
                .cleanup_stale_children(ctx, &activity, &all_children, runtime.attempt)
                .await?;
            if stale > 0 {
                debug!(
                    activity = %activity.meta.key(),
                    attempt = runtime.attempt,
                    stale,
                    "waiting for item frames of an earlier attempt to settle"
                );
                return Ok(());
            }
            runtime.progress = MapActivityProgress {
                attempt: runtime.attempt,
                started: 0,
                succeeded: 0,
                failed: 0,
            };
            info!(
                activity = %activity.meta.key(),
                attempt = runtime.attempt,
                "a map state is starting this attempt"
            );
            activity.status.runtime = Some(ActivityRuntime::Map(runtime));
            ctx.txn().update_activity(activity).await;
            return Ok(());
        }

        // Phase 2: wait out the retry backoff and evaluate the plan once per Activity, keeping it for
        // every later attempt. A failed evaluation goes through the same retry/catch path as a failed
        // item, so a retried attempt evaluates again while the plan is still missing.
        let mut runtime_changed = false;
        if let Some(next_attempt_at) = runtime.next_attempt_at {
            let now = ctx.now();
            if now < next_attempt_at {
                ctx.schedule_activity_wakeup(activity.meta.key(), next_attempt_at);
                debug!(
                    activity = %activity.meta.key(),
                    attempt = runtime.attempt,
                    next_attempt_at,
                    "a map retry is waiting for its backoff"
                );
                return Ok(());
            }
            runtime.next_attempt_at = None;
            runtime_changed = true;
        }
        if runtime.plan.is_none() {
            match self.evaluate_plan(ctx.evaluator(), &activity) {
                Ok(plan) => {
                    runtime.plan = Some(plan);
                    runtime_changed = true;
                }
                Err(cause) => {
                    warn!(
                        activity = %activity.meta.key(),
                        attempt = runtime.attempt,
                        cause = %cause,
                        "a map plan evaluation failed"
                    );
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
            }
        }

        // Phase 3: read this attempt's item frames, settle the attempt when its outcome is known, and
        // open as many planned items as the concurrency limit leaves room for.
        let plan = runtime
            .plan
            .as_ref()
            .expect("a map runtime has an evaluated plan before use");
        let children: Vec<Fiber> = all_children
            .into_iter()
            .filter(|child| child.spec.attempt == runtime.attempt)
            .collect();

        let total = plan.selected_items.len();
        let mut outputs = vec![None; total];
        let mut progress = MapActivityProgress {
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
                            "an item frame carries no index"
                        );
                        continue;
                    };
                    let Some(item_result) = outputs.get_mut(index as usize) else {
                        warn!(
                            activity = %activity.meta.key(),
                            fiber = %child.meta.key(),
                            index,
                            items = total,
                            "an item frame is indexed outside the items the state planned"
                        );
                        continue;
                    };
                    if item_result.replace(output.clone()).is_some() {
                        warn!(
                            activity = %activity.meta.key(),
                            fiber = %child.meta.key(),
                            index,
                            "two item frames share an index"
                        );
                    }
                }
                ExecutionState::Completed(Completion::Failed { error, cause }) => {
                    progress.failed += 1;
                    first_failure.get_or_insert_with(|| (error.clone(), cause.clone()));
                }
                // A frame stopped by anything but this Map cannot deliver a result, so it counts as a
                // failed item: the attempt then settles through retry/catch instead of stalling forever.
                ExecutionState::Terminated { termination } => {
                    error!(
                        activity = %activity.meta.key(),
                        fiber = %child.meta.key(),
                        ?termination,
                        "an item frame was terminated without a stop of its map"
                    );
                    progress.failed += 1;
                    first_failure.get_or_insert_with(|| {
                        (
                            Some(RUNTIME_ERROR.to_string()),
                            Some(format!(
                                "the item frame {} was terminated: {}",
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
                        "an item frame was cancelled without a stop of its map"
                    );
                    progress.failed += 1;
                    first_failure.get_or_insert_with(|| {
                        (
                            Some(RUNTIME_ERROR.to_string()),
                            Some(format!("the item frame {} was cancelled", child.meta.key())),
                        )
                    });
                }
            }
        }
        if progress.failed > plan.tolerated_failures {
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
                planned = total,
                "a map has more item frames than its plan contains"
            );
            return Ok(());
        }

        let failed = progress.failed;
        let mut dirty = runtime_changed;
        if runtime.progress != progress {
            runtime.progress = progress;
            dirty = true;
        }

        if runtime.progress.started as usize == total && active == 0 {
            let missing = outputs.iter().filter(|output| output.is_none()).count() as u64;
            if missing != failed {
                warn!(
                    activity = %activity.meta.key(),
                    items = total,
                    failed = failed,
                    missing,
                    "some planned map items have no result"
                );
            }
            let outputs = outputs.into_iter().flatten().collect();
            return self
                .complete_activity_as_succeed(ctx, activity, outputs, continuation, runtime)
                .await;
        }

        let pending = total - runtime.progress.started as usize;
        let free = match plan.max_concurrency {
            Some(limit) => usize::try_from(limit.saturating_sub(active)).unwrap_or(usize::MAX),
            None => pending,
        };
        let to_launch = pending.min(free);
        if to_launch == 0 {
            debug!(
                activity = %activity.meta.key(),
                active,
                started = runtime.progress.started,
                planned = total,
                "waiting for a map item to settle"
            );
            if dirty {
                activity.status.runtime = Some(ActivityRuntime::Map(runtime));
                ctx.txn().update_activity(activity).await;
            }
            return Ok(());
        }

        let first_index = runtime.progress.started as usize;
        let launched: Vec<(u64, Value)> = plan.selected_items[first_index..first_index + to_launch]
            .iter()
            .cloned()
            .enumerate()
            .map(|(offset, item)| ((first_index + offset) as u64, item))
            .collect();
        runtime.progress.started += to_launch as u64;
        let attempt = runtime.attempt;
        let activity_key = activity.meta.key();
        let execution = activity.spec.execution.clone();
        let owner = activity.meta.reference();
        let variables = activity.spec.variables.clone();
        activity.status.runtime = Some(ActivityRuntime::Map(runtime));
        ctx.txn().update_activity(activity).await;

        let now = ctx.now();
        let count = launched.len();
        for (index, item) in launched {
            let uid = ctx.next_uid();
            let key = ObjectKey::new(
                ObjectKind::Fiber,
                ObjectName::generated_sequence(execution.name().base(), ctx.next_sequence()),
            );
            ctx.txn().create_fiber(Fiber {
                meta: ObjectMeta::new(key.name, uid, now, FiberOwner::Activity(owner.clone())),
                spec: FiberSpec {
                    execution: execution.clone(),
                    input: Some(item),
                    variables: variables.clone(),
                    index: Some(index),
                    start_at: Some(map.item_processor.clone()),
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
        info!(activity = %activity_key, items = count, "a map state opened its item frames");
        Ok(())
    }

    /// A marked Map marks the item frames it owns and stays until each has removed itself.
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

    /// A stop enters the step's stopping state first, asks every unfinished item frame to stop through its
    /// spec, and settles the step once every item frame is terminal.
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
            info!(activity = %activity.meta.key(), fiber = %child.meta.key(), "asked an item frame to stop");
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

impl MapStateReconciler {
    /// Ask every unfinished item frame that does not belong to the coming attempt to stop and mark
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
            .take(MAX_MAP_RETRY_CHILD_STOPS_PER_LOOK)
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
                "marked settled frames from an earlier item attempt for deletion"
            );
        }
        let unmarked: Vec<&Fiber> = stale
            .iter()
            .copied()
            .filter(|child| child.spec.stop.is_none())
            .take(MAX_MAP_RETRY_CHILD_STOPS_PER_LOOK)
            .collect();
        if !unmarked.is_empty() {
            let reason = format!(
                "the Map state {:?} is preparing attempt {attempt} and no longer needs its item frames",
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
                "marked item frames from an earlier map attempt to stop"
            );
        }
        Ok(stale.len() + settled_remaining)
    }

    /// Process a failed attempt through Map Retry, then Catch; without either, the step enters
    /// `Completing` to fail. Scheduling a retry only moves `attempt` forward: the next look's cleanup
    /// phase stops the frames this attempt left behind before the next attempt may start. Entering
    /// `Completing` lets that flow stop any item frames still in flight before the step ends.
    async fn process_failed_attempt(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        mut runtime: MapActivityRuntime,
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
                activity.status.runtime = Some(ActivityRuntime::Map(runtime));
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
                    "a map state scheduled a retry"
                );
                return Ok(());
            }
            info!(
                activity = %activity.meta.key(),
                retrier = index,
                used,
                max_attempts = retrier.max_attempts,
                "a map retrier is exhausted; evaluating catch"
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
                "a map state matched a catcher"
            );
            activity.enter_completing(output, Continuation::Next(catcher.next.clone()), assigned);
            ctx.txn().update_activity(activity).await;
            return Ok(());
        }

        info!(
            activity = %activity.meta.key(),
            failed = runtime.progress.failed,
            "a map attempt failed with no retry or catch left"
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
        runtime: &MapActivityRuntime,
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

    /// Evaluate the state's plan once for the Activity, before any item frame exists.
    fn evaluate_plan(
        &self,
        evaluator: &Evaluator,
        activity: &Activity,
    ) -> Result<MapActivityPlan, String> {
        let items = self.evaluate_items(evaluator, activity)?;
        if items.is_empty() {
            return Ok(MapActivityPlan {
                selected_items: Vec::new(),
                max_concurrency: None,
                tolerated_failures: 0,
            });
        }
        let selected_items = self.select_items(evaluator, activity, items)?;
        let max_concurrency = self.resolve_max_concurrency(evaluator, activity)?;
        let tolerated_failures =
            self.resolve_tolerated_failures(evaluator, activity, selected_items.len())?;
        Ok(MapActivityPlan {
            selected_items,
            max_concurrency,
            tolerated_failures,
        })
    }

    /// The runtime an Activity starts with: `attempt` begins at 1 so that the zero-initialized
    /// `progress.attempt` cannot be mistaken for an attempt already in flight.
    fn initial_runtime() -> MapActivityRuntime {
        MapActivityRuntime {
            plan: None,
            progress: MapActivityProgress {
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

    fn resolve_max_concurrency(
        &self,
        evaluator: &Evaluator,
        activity: &Activity,
    ) -> Result<Option<u64>, String> {
        let description = format!(
            "the MaxConcurrency of {:?}",
            activity.spec.state.state_name()
        );
        let limit = match &self.state.max_concurrency {
            CompiledMapMaxConcurrency::Literal(limit) => {
                if *limit < 0 {
                    return Err(format!(
                        "{description} is {limit}, which is not a non-negative integer"
                    ));
                }
                *limit as u64
            }
            CompiledMapMaxConcurrency::Expr(expression) => {
                let value = evaluator.evaluate_field(
                    activity,
                    &description,
                    &Value::String(expression.as_str().to_string()),
                )?;
                evaluated_non_negative_integer(&value).ok_or_else(|| {
                    format!(
                        "{description} evaluated to {value}, which is not a non-negative integer"
                    )
                })?
            }
        };
        Ok((limit > 0).then_some(limit))
    }

    /// Evaluate the two tolerated-failure fields once and normalize them against the planned item count.
    fn resolve_tolerated_failures(
        &self,
        evaluator: &Evaluator,
        activity: &Activity,
        total: usize,
    ) -> Result<u64, String> {
        let state_name = activity.spec.state.state_name();
        let count = match &self.state.tolerated_failure_count {
            None => None,
            Some(IntOrExpr::Int(count)) => {
                if *count < 0 {
                    return Err(format!(
                        "the ToleratedFailureCount of {state_name:?} is {count}, which is not a non-negative integer"
                    ));
                }
                Some(*count as u64)
            }
            Some(IntOrExpr::Expr(expression)) => {
                let description = format!("the ToleratedFailureCount of {state_name:?}");
                let value = evaluator.evaluate_field(
                    activity,
                    &description,
                    &Value::String(expression.as_str().to_string()),
                )?;
                Some(evaluated_non_negative_integer(&value).ok_or_else(|| {
                    format!(
                        "{description} evaluated to {value}, which is not a non-negative integer"
                    )
                })?)
            }
        };
        let percentage = match &self.state.tolerated_failure_percentage {
            None => None,
            Some(MapToleratedFailurePercentage::Number(number)) => {
                let description = format!("the ToleratedFailurePercentage of {state_name:?}");
                Some(
                    evaluated_percentage(&Value::Number(number.clone())).ok_or_else(|| {
                        format!(
                            "{description} is {number}, which is not a number between 0 and 100"
                        )
                    })?,
                )
            }
            Some(MapToleratedFailurePercentage::Expr(expression)) => {
                let description = format!("the ToleratedFailurePercentage of {state_name:?}");
                let value = evaluator.evaluate_field(
                    activity,
                    &description,
                    &Value::String(expression.as_str().to_string()),
                )?;
                Some(evaluated_percentage(&value).ok_or_else(|| {
                    format!("{description} evaluated to {value}, which is not a number between 0 and 100")
                })?)
            }
        };
        let tolerated_by_percentage = percentage.map(|percentage| {
            let tolerated = (percentage * total as f64 / 100.0).floor();
            if tolerated <= 0.0 {
                0
            } else if tolerated >= total as f64 {
                total as u64
            } else {
                tolerated as u64
            }
        });
        let tolerated = match (count, tolerated_by_percentage) {
            (Some(count), Some(percentage)) => count.min(percentage),
            (Some(count), None) => count,
            (None, Some(percentage)) => percentage,
            (None, None) => 0,
        };
        Ok(tolerated.min(total as u64))
    }

    /// Evaluate the state's data boundary over the item results — the declared `Output` or the results
    /// themselves, which is the empty array when there are no items — and record the step's completion.
    async fn complete_activity_as_succeed(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        outputs: Vec<Value>,
        continuation: Continuation,
        runtime: MapActivityRuntime,
    ) -> Result<(), ExecutionError> {
        let map = &self.state;
        let count = outputs.len();
        let result = Value::Array(outputs);
        let output = match ctx.evaluator().evaluate_output_with_result(
            &activity,
            &result,
            &map.output,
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
            &map.assign,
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
        debug!(activity = %activity.meta.key(), items = count, "a map state completed");
        activity.enter_completed(output, continuation, assigned);
        ctx.txn().update_activity(activity).await;
        Ok(())
    }

    /// Transform each item through the state's `ItemSelector`, when it declares one. `$states.input` stays
    /// the Map state's input; the item and its original index travel in `$states.context.Map.Item`.
    fn select_items(
        &self,
        evaluator: &Evaluator,
        activity: &Activity,
        items: Vec<Value>,
    ) -> Result<Vec<Value>, String> {
        let Some(selector) = &self.state.item_selector else {
            return Ok(items);
        };
        let state_name = activity.spec.state.state_name();
        items
            .into_iter()
            .enumerate()
            .map(|(index, item)| {
                let description = format!("the ItemSelector of {state_name:?} for item {index}");
                evaluator.evaluate_item_selector(
                    activity,
                    index as u64,
                    &item,
                    selector,
                    description,
                )
            })
            .collect()
    }

    /// The items the state processes: its literal or evaluated `Items`, or its input array when it declares
    /// none. Anything else makes the state one whose query cannot be evaluated.
    fn evaluate_items(
        &self,
        evaluator: &Evaluator,
        activity: &Activity,
    ) -> Result<Vec<Value>, String> {
        match &self.state.items {
            Some(MapItems::Array(items)) => Ok(items.clone()),
            Some(MapItems::Expr(expression)) => {
                let description = format!("the Items of {:?}", activity.spec.state.state_name());
                let value = evaluator.evaluate_field(
                    activity,
                    &description,
                    &Value::String(expression.as_str().to_string()),
                )?;
                match value {
                    Value::Array(items) => Ok(items),
                    other => Err(format!(
                        "{description} evaluated to {other}, which is not an array"
                    )),
                }
            }
            None => match &activity.spec.input {
                Value::Array(items) => Ok(items.clone()),
                other => Err(format!(
                    "the Map state {:?} declares no Items and its input {other} is not an array",
                    activity.spec.state.state_name()
                )),
            },
        }
    }
}

/// The error an item frame's abnormal end is reported under, matching the other states' runtime errors.
const RUNTIME_ERROR: &str = "States.Runtime";

/// How many old item frames one look asks to stop while preparing a retry.
const MAX_MAP_RETRY_CHILD_STOPS_PER_LOOK: usize = 100;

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
        "a map catch expression could not be evaluated"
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

/// JSONata yields numbers as floats, so an integral float is accepted as a non-negative integer too.
fn evaluated_non_negative_integer(value: &Value) -> Option<u64> {
    let Value::Number(number) = value else {
        return None;
    };
    if let Some(value) = number.as_u64() {
        return Some(value);
    }
    let value = number.as_f64()?;
    if !value.is_finite() || value.fract() != 0.0 || value < 0.0 || value > i64::MAX as f64 {
        return None;
    }
    Some(value as u64)
}

/// A tolerated-failure percentage is a finite number in `0..=100`.
fn evaluated_percentage(value: &Value) -> Option<f64> {
    let Value::Number(number) = value else {
        return None;
    };
    let percentage = number.as_f64()?;
    (percentage.is_finite() && (0.0..=100.0).contains(&percentage)).then_some(percentage)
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
