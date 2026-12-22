use serde_json::Value;
use spica_asl::{CompiledMapState, MapItems};
use spica_protocol::{
    Activity, ActivityState, Completion, Continuation, ExecutionState, Fiber, FiberSpec,
    FiberStatus, ObjectKey, ObjectKind, ObjectMeta, ObjectName, ObjectRef, StopCause,
};
use tracing::{debug, info};

use crate::behaviors::activity::{owned_fibers, terminate_activity};
use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

use super::{
    complete_failed_step, evaluate_assign, evaluate_field, fail_query_evaluation,
    terminate_inconsistent, to_continuation,
};

/// Runs a Map state: opens one child frame per item, lets each run the state's `ItemProcessor`, and
/// completes the step with the items' results once all of them settled.
///
/// The step owns the work instead of doing it: a child frame is an object of its own, so an item's
/// progress, stop and deletion follow the same rules as a run's, and the step is woken by its children's
/// changes to aggregate them.
pub(crate) struct MapStateReconciler;

impl MapStateReconciler {
    pub(crate) async fn reconcile(
        ctx: &mut ReconcileCtx,
        mut activity: Activity,
        map: &CompiledMapState,
        fiber: &Fiber,
    ) -> Result<(), ExecutionError> {
        if activity.status.state != ActivityState::Running {
            return Ok(());
        }
        let continuation = to_continuation(&map.transition);

        // Children exist once, all written by the look that translated the items, so their presence is what
        // tells a later look it has work to aggregate rather than work to open.
        let mut children = owned_fibers(ctx, &activity).await?;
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
                return terminate_inconsistent(ctx, activity, reason).await;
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
                    return terminate_inconsistent(ctx, activity, reason).await;
                }
            }
        }

        // TODO(map): `$states.result` is not in scope for this Output and Assign yet: a definition reading
        // the item results there is not supported.
        let output = match &map.output {
            Some(value) => match evaluate_field(
                &activity,
                format!("the Output of {:?}", activity.spec.state.state_name()),
                value,
            ) {
                Ok(output) => output,
                Err(cause) => return fail_query_evaluation(ctx, activity, cause),
            },
            None => Value::Array(outputs),
        };
        let assigned = match evaluate_assign(
            &activity,
            &map.assign,
            format!("the Assign of {:?}", activity.spec.state.state_name()),
        ) {
            Ok(assigned) => assigned,
            Err(cause) => return fail_query_evaluation(ctx, activity, cause),
        };
        debug!(activity = %activity.meta.key(), items = children.len(), "a map state completed");
        activity.enter_completed(output, continuation, assigned, ctx.now());
        ctx.txn().update_activity(activity);
        Ok(())
    }

    /// End the state as its item's failure, and stop the items still running: ASL fails the Map on the first
    /// failure when none is tolerated, so a sibling left running would spend work nobody will read.
    async fn fail(
        ctx: &mut ReconcileCtx,
        activity: Activity,
        children: &[Fiber],
        error: Option<String>,
        cause: Option<String>,
    ) -> Result<(), ExecutionError> {
        let now = ctx.now();
        for child in children {
            if child.status.state.is_terminal() || child.spec.stop.is_some() {
                continue;
            }
            let mut child = child.clone();
            child.spec.stop = Some(StopCause::Cancel);
            child.meta.generation += 1;
            child.meta.updated_at = now;
            debug!(activity = %activity.meta.key(), fiber = %child.meta.key(), "cancelling an item frame of a failed map");
            ctx.txn().update_fiber(child);
        }
        complete_failed_step(ctx, activity, error, cause)
    }

    // TODO：这个函数的名称有点奇怪
    /// Translate the state's items into one child frame each, or complete the state at once when there are
    /// none. Each frame carries its item as its input and its index as its slot, so the item runs the
    /// processor like a run runs a definition and its result keeps its place.
    async fn open_items(
        ctx: &mut ReconcileCtx,
        mut activity: Activity,
        map: &CompiledMapState,
        fiber: &Fiber,
        continuation: Continuation,
    ) -> Result<(), ExecutionError> {
        let items = match items(&activity, map) {
            Ok(items) => items,
            Err(cause) => return fail_query_evaluation(ctx, activity, cause),
        };
        if items.is_empty() {
            // The default output of a Map is its results, which is the empty array when there is no item —
            // not the input, which a Pass would hand on.
            let output = match &map.output {
                Some(value) => match evaluate_field(
                    &activity,
                    format!("the Output of {:?}", activity.spec.state.state_name()),
                    value,
                ) {
                    Ok(output) => output,
                    Err(cause) => return fail_query_evaluation(ctx, activity, cause),
                },
                None => Value::Array(Vec::new()),
            };
            let assigned = match evaluate_assign(
                &activity,
                &map.assign,
                format!("the Assign of {:?}", activity.spec.state.state_name()),
            ) {
                Ok(assigned) => assigned,
                Err(cause) => return fail_query_evaluation(ctx, activity, cause),
            };
            activity.enter_completed(output, continuation, assigned, ctx.now());
            ctx.txn().update_activity(activity);
            return Ok(());
        }

        let now = ctx.now();
        let execution = fiber.spec.execution.clone();
        let owner = ObjectRef {
            kind: ObjectKind::Activity,
            name: activity.meta.name.clone(),
            uid: activity.meta.uid,
        };
        let count = items.len();
        for (index, item) in items.into_iter().enumerate() {
            let uid = ctx.next_uid();
            let key = ObjectKey::new(
                ObjectKind::Fiber,
                ObjectName::generated_sequence(execution.name.base(), ctx.next_sequence()),
            );
            let slot = index as u64;
            ctx.txn().create_fiber(Fiber {
                meta: ObjectMeta::new(key, uid, now).with_owner(owner.clone()),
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
fn items(activity: &Activity, map: &CompiledMapState) -> Result<Vec<Value>, String> {
    match &map.items {
        Some(MapItems::Array(items)) => Ok(items.clone()),
        Some(MapItems::Expr(expression)) => {
            let description = format!("the Items of {:?}", activity.spec.state.state_name());
            let value = evaluate_field(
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
