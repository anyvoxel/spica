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
/// The step owns the work instead of doing it: a child frame is an object of its own, so an item's
/// progress, stop and deletion follow the same rules as a run's, and the step is woken by its children's
/// changes to aggregate them.
pub(crate) struct MapStateReconciler<'a> {
    pub(super) state: &'a CompiledMapState,
}

/// The failure that ends one Map attempt, and the item frames that attempt leaves behind.
struct MapAttemptFailure<'a> {
    error: Option<String>,
    cause: Option<String>,
    children: &'a [Fiber],
    cleanup_before_end: bool,
}

#[async_trait]
impl StateReconciler for MapStateReconciler<'_> {
    async fn reconcile(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
    ) -> Result<(), ExecutionError> {
        let map = self.state;
        if activity.status.state != ActivityState::Running {
            return Ok(());
        }
        let continuation = to_continuation(&map.transition);

        let mut all_children = ctx
            .txn()
            .list_fibers(FiberFilter::owned_by(FiberOwner::Activity(
                activity.meta.reference(),
            )))
            .await?;
        all_children.sort_by_key(|child| child.spec.index.unwrap_or(u64::MAX));

        let (mut runtime, mut runtime_new) = match activity.status.runtime.take() {
            Some(ActivityRuntime::Map(runtime)) => {
                let Some(runtime) = self
                    .advance_retry_wait(ctx, &activity, runtime, &all_children)
                    .await?
                else {
                    return Ok(());
                };
                (runtime, false)
            }
            None if all_children.is_empty() => (Self::unplanned_runtime(), true),
            Some(other) => {
                warn!(
                    activity = %activity.meta.key(),
                    ?other,
                    "a running map carried another state's runtime; restoring an unlimited plan from its item frames"
                );
                (Self::runtime_from_children(&all_children), true)
            }
            None => {
                warn!(
                    activity = %activity.meta.key(),
                    items = all_children.len(),
                    "a running map had no runtime plan; restoring an unlimited plan from its item frames"
                );
                (Self::runtime_from_children(&all_children), true)
            }
        };
        if runtime.plan.is_none() {
            match self.evaluate_plan(ctx.evaluator(), &activity) {
                Ok(plan) => {
                    runtime.plan = Some(plan);
                    runtime_new = true;
                }
                Err(cause) => {
                    warn!(
                        activity = %activity.meta.key(),
                        attempt = runtime.attempt,
                        cause = %cause,
                        "a map plan evaluation failed"
                    );
                    return self
                        .fail_map_attempt(
                            ctx,
                            activity,
                            runtime,
                            MapAttemptFailure {
                                error: Some(QUERY_EVALUATION_ERROR.to_string()),
                                cause: Some(cause),
                                children: &all_children,
                                cleanup_before_end: false,
                            },
                        )
                        .await;
                }
            }
        }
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
        let mut first_failure = None;
        let mut unexpected_stop = false;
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
                ExecutionState::Terminated { termination } => {
                    error!(
                        activity = %activity.meta.key(),
                        fiber = %child.meta.key(),
                        ?termination,
                        "an item frame was terminated without a stop of its map"
                    );
                    unexpected_stop = true;
                }
                ExecutionState::Cancelled => {
                    error!(
                        activity = %activity.meta.key(),
                        fiber = %child.meta.key(),
                        "an item frame was cancelled without a stop of its map"
                    );
                    unexpected_stop = true;
                }
            }
        }
        if progress.failed > plan.tolerated_failures {
            let Some((error, cause)) = first_failure else {
                return Ok(());
            };
            runtime.progress = progress;
            return self
                .fail_map_attempt(
                    ctx,
                    activity,
                    runtime,
                    MapAttemptFailure {
                        error,
                        cause,
                        children: &children,
                        cleanup_before_end: true,
                    },
                )
                .await;
        }
        if unexpected_stop {
            return Ok(());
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
        let mut dirty = runtime_new;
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

impl MapStateReconciler<'_> {
    /// Wait out a scheduled retry: item frames from earlier attempts are asked to stop in bounded
    /// batches, and the prepared attempt starts only after every one is terminal and the backoff has
    /// elapsed.
    async fn advance_retry_wait(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: &Activity,
        mut runtime: MapActivityRuntime,
        all_children: &[Fiber],
    ) -> Result<Option<MapActivityRuntime>, ExecutionError> {
        let Some(next_attempt_at) = runtime.next_attempt_at else {
            return Ok(Some(runtime));
        };
        let now = ctx.now();
        if now < next_attempt_at {
            ctx.schedule_activity_wakeup(activity.meta.key(), next_attempt_at);
        }
        let unfinished: Vec<&Fiber> = all_children
            .iter()
            .filter(|child| {
                child.spec.attempt < runtime.attempt && !child.status.state.is_terminal()
            })
            .collect();
        if !unfinished.is_empty() {
            let failed_attempt = runtime.attempt.saturating_sub(1);
            let reason = format!(
                "the Map state {:?} attempt {} is preparing attempt {} and no longer needs its item frames",
                activity.spec.state.state_name(),
                failed_attempt,
                runtime.attempt
            );
            let marked =
                mark_unfinished_children_for_cleanup(ctx, all_children, runtime.attempt, &reason)
                    .await?;
            if marked > 0 {
                info!(
                    activity = %activity.meta.key(),
                    failed_attempt,
                    attempt = runtime.attempt,
                    next_attempt_at,
                    unfinished = unfinished.len(),
                    marked,
                    "marked item frames from a failed map attempt for cleanup"
                );
            } else {
                debug!(
                    activity = %activity.meta.key(),
                    failed_attempt,
                    attempt = runtime.attempt,
                    unfinished = unfinished.len(),
                    "waiting for marked item frames to settle before retrying a map"
                );
            }
            return Ok(None);
        }
        if now < next_attempt_at {
            debug!(
                activity = %activity.meta.key(),
                attempt = runtime.attempt,
                next_attempt_at,
                "a map retry is waiting for its backoff"
            );
            return Ok(None);
        }
        runtime.progress = MapActivityProgress {
            attempt: runtime.attempt,
            started: 0,
            succeeded: 0,
            failed: 0,
        };
        runtime.next_attempt_at = None;
        info!(
            activity = %activity.meta.key(),
            attempt = runtime.attempt,
            "a map state started its next attempt"
        );
        Ok(Some(runtime))
    }

    /// Apply Map Retry and Catch to a failed attempt; without either, the step completes as a failure.
    async fn fail_map_attempt(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        mut runtime: MapActivityRuntime,
        failure: MapAttemptFailure<'_>,
    ) -> Result<(), ExecutionError> {
        let MapAttemptFailure {
            error,
            cause,
            children,
            cleanup_before_end,
        } = failure;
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
                let state_name = activity.spec.state.state_name().to_string();
                let activity_key = activity.meta.key();
                activity.status.runtime = Some(ActivityRuntime::Map(runtime));
                ctx.txn().update_activity(activity).await;
                let detail = failure_detail(&error, &cause);
                let reason = format!(
                    "the Map state {state_name:?} attempt {attempt} failed and is preparing attempt {next_attempt}: {detail}"
                );
                let marked =
                    mark_unfinished_children_for_cleanup(ctx, children, next_attempt, &reason)
                        .await?;
                info!(
                    activity = %activity_key,
                    attempt,
                    next_attempt,
                    retrier = index,
                    used = used_after,
                    max_attempts,
                    next_attempt_at,
                    marked,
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
        if cleanup_before_end {
            activity.enter_completing(
                Value::Null,
                Continuation::End(Ending::Fail { error, cause }),
                None,
            );
            ctx.txn().update_activity(activity).await;
            Ok(())
        } else {
            ctx.complete_activity_as_failure(activity, error, cause)
                .await
        }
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

    fn unplanned_runtime() -> MapActivityRuntime {
        MapActivityRuntime {
            plan: None,
            progress: MapActivityProgress {
                attempt: 0,
                started: 0,
                succeeded: 0,
                failed: 0,
            },
            attempt: 0,
            retrier_attempts: Vec::new(),
            next_attempt_at: None,
        }
    }

    /// A running Map from before runtime plans existed has already opened every item frame, so its plan is
    /// the child inputs ordered by their original indices, with no concurrency limit.
    fn runtime_from_children(children: &[Fiber]) -> MapActivityRuntime {
        let mut selected_items = vec![Value::Null; children.len()];
        for child in children {
            let Some(index) = child.spec.index else {
                continue;
            };
            let Some(slot) = selected_items.get_mut(index as usize) else {
                continue;
            };
            *slot = child.spec.input.clone().unwrap_or(Value::Null);
        }
        MapActivityRuntime {
            plan: Some(MapActivityPlan {
                selected_items,
                max_concurrency: None,
                tolerated_failures: 0,
            }),
            progress: MapActivityProgress {
                attempt: 0,
                started: children.len() as u64,
                succeeded: 0,
                failed: 0,
            },
            attempt: 0,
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
        let map = self.state;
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
                    .fail_map_attempt(
                        ctx,
                        activity,
                        runtime,
                        MapAttemptFailure {
                            error: Some(QUERY_EVALUATION_ERROR.to_string()),
                            cause: Some(cause),
                            children: &[],
                            cleanup_before_end: false,
                        },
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
                    .fail_map_attempt(
                        ctx,
                        activity,
                        runtime,
                        MapAttemptFailure {
                            error: Some(QUERY_EVALUATION_ERROR.to_string()),
                            cause: Some(cause),
                            children: &[],
                            cleanup_before_end: false,
                        },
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

async fn mark_unfinished_children_for_cleanup(
    ctx: &mut ReconcileCtx<'_>,
    children: &[Fiber],
    before_attempt: u32,
    reason: &str,
) -> Result<usize, ExecutionError> {
    let cause = StopCause::Terminate(Termination::cleanup(reason.to_string()));
    let unmarked: Vec<&Fiber> = children
        .iter()
        .filter(|child| {
            child.spec.attempt < before_attempt
                && !child.status.state.is_terminal()
                && child.spec.stop.is_none()
        })
        .take(MAX_MAP_RETRY_CHILD_STOPS_PER_LOOK)
        .collect();
    let marked = unmarked.len();
    for child in unmarked {
        let mut child = child.clone();
        child.spec.stop = Some(cause.clone());
        ctx.txn().update_fiber(child).await;
    }
    Ok(marked)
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
