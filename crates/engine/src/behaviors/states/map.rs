use async_trait::async_trait;
use serde_json::Value;
use spica_asl::{CompiledMapState, MapItems};
use spica_protocol::{
    Activity, ActivityState, Completion, Continuation, ExecutionState, Fiber, FiberOwner,
    FiberSpec, FiberStatus, ObjectKey, ObjectKind, ObjectMeta, ObjectName, StopCause, Termination,
};
use tracing::{debug, info};

use crate::behaviors::activity::terminate_activity;
use crate::error::ExecutionError;
use crate::evaluator::{Evaluator, QUERY_EVALUATION_ERROR};
use crate::runtime::ReconcileCtx;

use super::{StateReconciler, child_fibers, settle_stop, to_continuation};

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
        fiber: &Fiber,
    ) -> Result<(), ExecutionError> {
        let map = self.state;
        if activity.status.state != ActivityState::Running {
            return Ok(());
        }
        let continuation = to_continuation(&map.transition);

        // Children exist once, all written by the look that translated the items, so their presence is what
        // tells a later look it has work to aggregate rather than work to open.
        let mut children = child_fibers(ctx, &activity).await?;
        if children.is_empty() {
            return Self::open_items(ctx, activity, map, fiber, continuation).await;
        }
        children.sort_by_key(|child| child.spec.slot.unwrap_or(u64::MAX));

        let mut outputs = Vec::with_capacity(children.len());
        for (index, child) in children.iter().enumerate() {
            // The slot is the array position the result belongs at; a gap or a duplicate means the rows
            // no longer describe the items this state opened.
            if child.spec.slot != Some(index as u64) {
                let reason = format!(
                    "the Map state {:?} opened an item at slot {:?} where slot {index} belongs",
                    activity.spec.state.state_name(),
                    child.spec.slot
                );
                return terminate_activity(ctx, activity, Termination::inconsistent(reason)).await;
            }
            match &child.status.state {
                ExecutionState::Running
                | ExecutionState::Cancelling
                | ExecutionState::Terminating { .. } => {
                    debug!(
                        activity = %activity.meta.key(),
                        fiber = %child.meta.key(),
                        "waiting for a map item to settle"
                    );
                    return Ok(());
                }
                ExecutionState::Completed(Completion::Succeeded { output }) => {
                    outputs.push(output.clone());
                }
                // ASL fails the Map unless failures are tolerated, and the tolerated thresholds are not
                // supported yet — so any item's failure is the state's failure, carrying that item's verdict.
                ExecutionState::Completed(Completion::Failed { error, cause }) => {
                    return Self::fail(ctx, activity, &children, error.clone(), cause.clone())
                        .await;
                }
                ExecutionState::Terminated { termination } => {
                    return terminate_activity(ctx, activity, termination.clone()).await;
                }
                ExecutionState::Cancelled => {
                    let reason = format!(
                        "the item at slot {index} of the Map state {:?} was cancelled while the state was running",
                        activity.spec.state.state_name()
                    );
                    return terminate_activity(ctx, activity, Termination::inconsistent(reason))
                        .await;
                }
            }
        }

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
        debug!(activity = %activity.meta.key(), items = children.len(), "a map state completed");
        activity.enter_completed(output, continuation, assigned, ctx.now());
        ctx.txn().update_activity(activity).await;
        Ok(())
    }

    /// A marked Map marks the item frames it owns and stays until each has removed itself.
    async fn reconcile_deletion(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
    ) -> Result<(), ExecutionError> {
        let children = child_fibers(ctx, &activity).await?;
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
            child.meta.updated_at = now;
            info!(activity = %activity.meta.key(), fiber = %child.meta.key(), "marked an owned frame for deletion");
            ctx.txn().update_fiber(child).await;
        }
        Ok(())
    }

    /// A stop on a Map reaches its item frames first and holds the step in its stopping state until they
    /// settle; a removal wakes it to look again.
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
        for mut child in child_fibers(ctx, &activity).await? {
            if child.status.state.is_terminal() {
                continue;
            }
            moving = true;
            if child.spec.stop.as_ref() == Some(&cause) {
                debug!(activity = %activity.meta.key(), fiber = %child.meta.key(), "waiting for a stopped frame to settle");
                continue;
            }
            child.spec.stop = Some(cause.clone());
            child.meta.updated_at = now;
            info!(activity = %activity.meta.key(), fiber = %child.meta.key(), "asked an item frame to stop");
            ctx.txn().update_fiber(child).await;
        }
        settle_stop(ctx, activity, cause, moving).await
    }
}

impl MapStateReconciler<'_> {
    /// End the state as its item's failure, and stop the items still running: ASL fails the Map on the first
    /// failure when none is tolerated, so a sibling left running would spend work nobody will read.
    async fn fail(
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
        children: &[Fiber],
        error: Option<String>,
        cause: Option<String>,
    ) -> Result<(), ExecutionError> {
        let now = ctx.now();
        for child in children {
            if child.status.state.is_terminal()
                || child.spec.stop.as_ref() == Some(&StopCause::Cancel)
            {
                continue;
            }
            let mut child = child.clone();
            child.spec.stop = Some(StopCause::Cancel);
            child.meta.updated_at = now;
            debug!(activity = %activity.meta.key(), fiber = %child.meta.key(), "cancelling an item frame of a failed map");
            ctx.txn().update_fiber(child).await;
        }
        ctx.complete_activity_as_failure(activity, error, cause)
            .await
    }

    /// Translate the state's items into one child frame each, or complete the state at once when there are
    /// none. Each frame carries its item as its input and its index as its slot, so the item runs the
    /// processor like a run runs a definition and its result keeps its place.
    async fn open_items(
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        map: &CompiledMapState,
        fiber: &Fiber,
        continuation: Continuation,
    ) -> Result<(), ExecutionError> {
        let items = match items(ctx.evaluator(), &activity, map) {
            Ok(items) => items,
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
        if items.is_empty() {
            // The default output of a Map is its results, which is the empty array when there is no item —
            // not the input, which a Pass would hand on.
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
                None => Value::Array(Vec::new()),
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
            activity.enter_completed(output, continuation, assigned, ctx.now());
            ctx.txn().update_activity(activity).await;
            return Ok(());
        }

        let now = ctx.now();
        let execution = fiber.spec.execution.clone();
        let owner = activity.meta.reference();
        let count = items.len();
        for (index, item) in items.into_iter().enumerate() {
            let uid = ctx.next_uid();
            let key = ObjectKey::new(
                ObjectKind::Fiber,
                ObjectName::generated_sequence(execution.name().base(), ctx.next_sequence()),
            );
            let slot = index as u64;
            ctx.txn().create_fiber(Fiber {
                meta: ObjectMeta::new(key.name, uid, now, FiberOwner::Activity(owner.clone())),
                spec: FiberSpec {
                    execution: execution.clone(),
                    input: Some(item),
                    slot: Some(slot),
                    start_at: Some(map.item_processor.clone()),
                    stop: None,
                },
                status: FiberStatus {
                    state: ExecutionState::Running,
                    current_activity: None,
                    variables: activity.spec.variables.clone(),
                },
            });
        }
        info!(activity = %activity.meta.key(), items = count, "a map state opened its item frames");
        Ok(())
    }
}

/// The items the state processes: its literal or evaluated `Items`, or its input array when it declares
/// none. Anything else makes the state one whose query cannot be evaluated.
fn items(
    evaluator: &Evaluator,
    activity: &Activity,
    map: &CompiledMapState,
) -> Result<Vec<Value>, String> {
    match &map.items {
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
