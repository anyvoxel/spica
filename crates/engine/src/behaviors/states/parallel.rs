use async_trait::async_trait;
use serde_json::Value;
use spica_asl::CompiledParallelState;
use spica_protocol::{
    Activity, ActivityState, Completion, ExecutionState, Fiber, FiberOwner, FiberSpec, FiberStatus,
    ObjectKey, ObjectKind, ObjectMeta, ObjectName, StopCause, Termination,
};
use tracing::{debug, info};

use crate::behaviors::activity::terminate_activity;
use crate::error::ExecutionError;
use crate::evaluator::QUERY_EVALUATION_ERROR;
use crate::runtime::ReconcileCtx;

use super::{StateReconciler, child_fibers, settle_stop, to_continuation};

/// Runs a Parallel state: opens one child frame per branch, lets each run the branch's own state machine,
/// and completes the step with the branches' results once all of them settled.
///
/// Like a Map step, the step owns the work instead of doing it: a branch frame is an object of its own, so
/// its progress, stop and deletion follow the same rules as a run's, and the step is woken by its
/// children's changes to aggregate them.
pub(crate) struct ParallelStateReconciler<'a> {
    pub(super) state: &'a CompiledParallelState,
}

#[async_trait]
impl StateReconciler for ParallelStateReconciler<'_> {
    async fn reconcile(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        fiber: &Fiber,
    ) -> Result<(), ExecutionError> {
        let parallel = self.state;
        if activity.status.state != ActivityState::Running {
            return Ok(());
        }
        let continuation = to_continuation(&parallel.transition);

        // Children exist once, all written by the look that opened them, so their presence is what tells a
        // later look it has work to aggregate rather than work to open.
        let mut children = child_fibers(ctx, &activity).await?;
        if children.is_empty() {
            return Self::open_branches(ctx, activity, parallel, fiber).await;
        }
        children.sort_by_key(|child| child.spec.slot.unwrap_or(u64::MAX));

        let mut outputs = Vec::with_capacity(children.len());
        for (index, child) in children.iter().enumerate() {
            // The slot is the branch position the result belongs at; a gap or a duplicate means the rows
            // no longer describe the branches this state opened.
            if child.spec.slot != Some(index as u64) {
                let reason = format!(
                    "the Parallel state {:?} opened a branch at slot {:?} where slot {index} belongs",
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
                        "waiting for a parallel branch to settle"
                    );
                    return Ok(());
                }
                ExecutionState::Completed(Completion::Succeeded { output }) => {
                    outputs.push(output.clone());
                }
                // ASL fails the Parallel on any branch failure, and the failing branch's verdict is the
                // state's: the branches still running would spend work nobody will read.
                ExecutionState::Completed(Completion::Failed { error, cause }) => {
                    return Self::fail(ctx, activity, &children, error.clone(), cause.clone())
                        .await;
                }
                ExecutionState::Terminated { termination } => {
                    return terminate_activity(ctx, activity, termination.clone()).await;
                }
                ExecutionState::Cancelled => {
                    let reason = format!(
                        "the branch at slot {index} of the Parallel state {:?} was cancelled while the state was running",
                        activity.spec.state.state_name()
                    );
                    return terminate_activity(ctx, activity, Termination::inconsistent(reason))
                        .await;
                }
            }
        }

        // TODO(parallel): `$states.result` is not in scope for this Output and Assign yet: a definition
        // reading the branch results there is not supported.
        let output = match &parallel.output {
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
            &parallel.assign,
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
        debug!(activity = %activity.meta.key(), branches = children.len(), "a parallel state completed");
        activity.enter_completed(output, continuation, assigned, ctx.now());
        ctx.txn().update_activity(activity).await;
        Ok(())
    }

    /// A marked Parallel marks the branch frames it owns and stays until each has removed itself.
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

    /// A stop on a Parallel reaches its branch frames first and holds the step in its stopping state until
    /// they settle; a removal wakes it to look again.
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

impl ParallelStateReconciler<'_> {
    /// End the state as its branch's failure, and stop the branches still running.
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
            debug!(activity = %activity.meta.key(), fiber = %child.meta.key(), "cancelling a branch frame of a failed parallel");
            ctx.txn().update_fiber(child).await;
        }
        ctx.complete_activity_as_failure(activity, error, cause)
            .await
    }

    /// Open one child frame per branch. Each frame carries the branches' input and its branch index as its
    /// slot, so the frame runs the branch's machine like a run runs a definition and its result keeps its
    /// place.
    async fn open_branches(
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
        parallel: &CompiledParallelState,
        fiber: &Fiber,
    ) -> Result<(), ExecutionError> {
        let input = match &parallel.arguments {
            Some(value) => match ctx.evaluator().evaluate_field(
                &activity,
                format!("the Arguments of {:?}", activity.spec.state.state_name()),
                value,
            ) {
                Ok(input) => input,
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
            // Every branch starts from what the state itself entered with — not from the frame's input,
            // which is the run's own and may have been transformed by the states before this one.
            None => activity.spec.input.clone(),
        };

        let now = ctx.now();
        let execution = fiber.spec.execution.clone();
        let owner = activity.meta.reference();
        let count = parallel.branches.len();
        for (index, start_at) in parallel.branches.iter().enumerate() {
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
                    input: Some(input.clone()),
                    slot: Some(slot),
                    start_at: Some(start_at.clone()),
                    stop: None,
                },
                status: FiberStatus {
                    state: ExecutionState::Running,
                    current_activity: None,
                    variables: activity.spec.variables.clone(),
                },
            });
        }
        info!(activity = %activity.meta.key(), branches = count, "a parallel state opened its branch frames");
        Ok(())
    }
}
