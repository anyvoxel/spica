use async_trait::async_trait;
use serde_json::{Map, Value};
use spica_asl::{CompiledMapState, MapItems};
use spica_protocol::{
    Activity, ActivityState, Completion, Continuation, ExecutionState, Fiber, FiberOwner,
    FiberSpec, FiberStatus, ObjectKey, ObjectKind, ObjectMeta, ObjectName, StopCause,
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
        activity: Activity,
        fiber: &Fiber,
    ) -> Result<(), ExecutionError> {
        let map = self.state;
        if activity.status.state != ActivityState::Running {
            return Ok(());
        }
        let continuation = to_continuation(&map.transition);

        // Children exist once, all written by the look that translated the items, so their presence is what
        // tells a later look it has work to aggregate rather than work to open.
        let children = ctx
            .txn()
            .list_fibers(FiberFilter::owned_by(FiberOwner::Activity(
                activity.meta.reference(),
            )))
            .await?;
        if children.is_empty() {
            return self
                .start_child_fibers(ctx, activity, fiber, continuation)
                .await;
        }

        // Each result sits at the index its frame carries, so the array order comes from the indices
        // rather than the order the rows are read back in.
        let mut outputs = vec![None; children.len()];
        for child in &children {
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
                            items = children.len(),
                            "an item frame is indexed outside the items the state opened"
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
                // ASL fails the Map unless failures are tolerated, and the tolerated thresholds are not
                // supported yet — so any item's failure is the state's failure, carrying that item's verdict.
                ExecutionState::Completed(Completion::Failed { error, cause }) => {
                    return Self::complete_activity_as_failure_and_stop_siblings(
                        ctx,
                        activity,
                        &children,
                        error.clone(),
                        cause.clone(),
                    )
                    .await;
                }
                ExecutionState::Terminated { termination } => {
                    error!(
                        activity = %activity.meta.key(),
                        fiber = %child.meta.key(),
                        ?termination,
                        "an item frame was terminated without a stop of its map"
                    );
                    return Ok(());
                }
                ExecutionState::Cancelled => {
                    error!(
                        activity = %activity.meta.key(),
                        fiber = %child.meta.key(),
                        "an item frame was cancelled without a stop of its map"
                    );
                    return Ok(());
                }
            }
        }
        if outputs.iter().any(Option::is_none) {
            warn!(
                activity = %activity.meta.key(),
                items = children.len(),
                "some items the Map state opened have no result"
            );
        }

        let outputs = outputs.into_iter().flatten().collect();
        Self::complete_activity_as_succeed(ctx, activity, map, outputs, continuation).await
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
    /// End the state as its item's failure, and stop the items still running: ASL fails the Map on the first
    /// failure when none is tolerated, so a sibling left running would spend work nobody will read.
    async fn complete_activity_as_failure_and_stop_siblings(
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
        children: &[Fiber],
        error: Option<String>,
        cause: Option<String>,
    ) -> Result<(), ExecutionError> {
        for child in children {
            if child.status.state.is_terminal()
                || child.spec.stop.as_ref() == Some(&StopCause::Cancel)
            {
                continue;
            }
            let mut child = child.clone();
            child.spec.stop = Some(StopCause::Cancel);
            debug!(activity = %activity.meta.key(), fiber = %child.meta.key(), "cancelling an item frame of a failed map");
            ctx.txn().update_fiber(child).await;
        }
        ctx.complete_activity_as_failure(activity, error, cause)
            .await
    }

    /// Translate the state's items into one child frame each, or complete the state at once when there are
    /// none. Each frame carries its item as its input and its index, so the item runs the processor like a
    /// run runs a definition and its result keeps its place.
    async fn start_child_fibers(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
        fiber: &Fiber,
        continuation: Continuation,
    ) -> Result<(), ExecutionError> {
        let map = self.state;
        let items = match self.evaluate_items(ctx.evaluator(), &activity) {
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
            return Self::complete_activity_as_succeed(
                ctx,
                activity,
                map,
                Vec::new(),
                continuation,
            )
            .await;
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
            ctx.txn().create_fiber(Fiber {
                meta: ObjectMeta::new(key.name, uid, now, FiberOwner::Activity(owner.clone())),
                spec: FiberSpec {
                    execution: execution.clone(),
                    input: Some(item),
                    variables: activity.spec.variables.clone(),
                    index: Some(index as u64),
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
        info!(activity = %activity.meta.key(), items = count, "a map state opened its item frames");
        Ok(())
    }

    /// Evaluate the state's data boundary over the item results — the declared `Output` or the results
    /// themselves, which is the empty array when there are no items — and record the step's completion.
    async fn complete_activity_as_succeed(
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        map: &CompiledMapState,
        outputs: Vec<Value>,
        continuation: Continuation,
    ) -> Result<(), ExecutionError> {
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
