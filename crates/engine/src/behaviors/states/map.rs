use async_trait::async_trait;
use serde_json::{Map, Value};
use spica_asl::{
    CompiledMapMaxConcurrency, CompiledMapState, IntOrExpr, MapItems, MapToleratedFailurePercentage,
};
use spica_protocol::{
    Activity, ActivityRuntime, ActivityState, Completion, Continuation, Ending, ExecutionState,
    Fiber, FiberOwner, FiberSpec, FiberStatus, MapActivityPlan, MapActivityProgress,
    MapActivityRuntime, ObjectKey, ObjectKind, ObjectMeta, ObjectName, StopCause,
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

        let mut children = ctx
            .txn()
            .list_fibers(FiberFilter::owned_by(FiberOwner::Activity(
                activity.meta.reference(),
            )))
            .await?;
        children.sort_by_key(|child| child.spec.index.unwrap_or(u64::MAX));

        let (mut runtime, runtime_new) = match activity.status.runtime.take() {
            Some(ActivityRuntime::Map(runtime)) => (runtime, false),
            None if children.is_empty() => match self.build_runtime(ctx.evaluator(), &activity) {
                Ok(Some(runtime)) => (runtime, true),
                Ok(None) => {
                    return self
                        .complete_activity_as_succeed(ctx, activity, Vec::new(), continuation)
                        .await;
                }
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
            None => {
                warn!(
                    activity = %activity.meta.key(),
                    items = children.len(),
                    "a running map had no runtime plan; restoring an unlimited plan from its item frames"
                );
                (Self::runtime_from_children(&children), true)
            }
        };

        let total = runtime.plan.selected_items.len();
        let mut outputs = vec![None; total];
        let mut progress = MapActivityProgress {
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
        if progress.failed > runtime.plan.tolerated_failures {
            let Some((error, cause)) = first_failure else {
                return Ok(());
            };
            info!(
                activity = %activity.meta.key(),
                failed = progress.failed,
                tolerated = runtime.plan.tolerated_failures,
                "a map exceeded its tolerated failures and is completing"
            );
            activity.enter_completing(
                Value::Null,
                Continuation::End(Ending::Fail { error, cause }),
                None,
            );
            ctx.txn().update_activity(activity).await;
            return Ok(());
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
                .complete_activity_as_succeed(ctx, activity, outputs, continuation)
                .await;
        }

        let pending = total - runtime.progress.started as usize;
        let free = match runtime.plan.max_concurrency {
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
        let launched: Vec<(u64, Value)> = runtime.plan.selected_items
            [first_index..first_index + to_launch]
            .iter()
            .cloned()
            .enumerate()
            .map(|(offset, item)| ((first_index + offset) as u64, item))
            .collect();
        runtime.progress.started += to_launch as u64;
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
    /// Evaluate the state's plan once, before any item frame exists. `None` means there are no items and
    /// the state can complete immediately.
    fn build_runtime(
        &self,
        evaluator: &Evaluator,
        activity: &Activity,
    ) -> Result<Option<MapActivityRuntime>, String> {
        let items = self.evaluate_items(evaluator, activity)?;
        if items.is_empty() {
            return Ok(None);
        }
        let selected_items = self.select_items(evaluator, activity, items)?;
        let max_concurrency = self.resolve_max_concurrency(evaluator, activity)?;
        let tolerated_failures =
            self.resolve_tolerated_failures(evaluator, activity, selected_items.len())?;
        Ok(Some(MapActivityRuntime {
            plan: MapActivityPlan {
                selected_items,
                max_concurrency,
                tolerated_failures,
            },
            progress: MapActivityProgress {
                started: 0,
                succeeded: 0,
                failed: 0,
            },
        }))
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
            plan: MapActivityPlan {
                selected_items,
                max_concurrency: None,
                tolerated_failures: 0,
            },
            progress: MapActivityProgress {
                started: children.len() as u64,
                succeeded: 0,
                failed: 0,
            },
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
    ) -> Result<(), ExecutionError> {
        let map = self.state;
        let count = outputs.len();
        // TODO(map): `$states.result` is not in scope for this Output and Assign yet: a definition reading
        // the item results there is not supported.
        let output = match &map.output {
            Some(value) => match ctx.evaluator().evaluate_field(
                &activity,
                format!("the Output of {:?}", activity.spec.state.state_name()),
                value,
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
            },
            None => Value::Array(outputs),
        };
        let assigned = match ctx.evaluator().evaluate_assign(
            &activity,
            &map.assign,
            format!("the Assign of {:?}", activity.spec.state.state_name()),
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
