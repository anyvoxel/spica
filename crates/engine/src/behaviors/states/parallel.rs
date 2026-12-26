use async_trait::async_trait;
use serde_json::{Map, Value};
use spica_asl::CompiledParallelState;
use spica_protocol::{
    Activity, ActivityState, Completion, ExecutionState, Fiber, FiberOwner, FiberSpec, FiberStatus,
    ObjectKey, ObjectKind, ObjectMeta, ObjectName, StopCause,
};
use spica_storage::FiberFilter;
use tracing::{debug, error, info, warn};

use crate::error::ExecutionError;
use crate::evaluator::QUERY_EVALUATION_ERROR;
use crate::runtime::ReconcileCtx;

use super::{StateReconciler, to_continuation};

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
        let children = ctx
            .txn()
            .list_fibers(FiberFilter::owned_by(FiberOwner::Activity(
                activity.meta.reference(),
            )))
            .await?;
        if children.is_empty() {
            return Self::start_child_fibers(ctx, activity, parallel, fiber).await;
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
                        "waiting for a parallel branch to settle"
                    );
                    return Ok(());
                }
                ExecutionState::Completed(Completion::Succeeded { output }) => {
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
                            branches = children.len(),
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
                // ASL fails the Parallel on any branch failure, and the failing branch's verdict is the
                // state's: the branches still running would spend work nobody will read.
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
                        "a branch frame was terminated without a stop of its parallel"
                    );
                    return Ok(());
                }
                ExecutionState::Cancelled => {
                    error!(
                        activity = %activity.meta.key(),
                        fiber = %child.meta.key(),
                        "a branch frame was cancelled without a stop of its parallel"
                    );
                    return Ok(());
                }
            }
        }
        if outputs.iter().any(Option::is_none) {
            warn!(
                activity = %activity.meta.key(),
                branches = children.len(),
                "some branches the Parallel state opened have no result"
            );
        }
        let outputs = outputs.into_iter().flatten().collect();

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
        activity.enter_completed(output, continuation, assigned);
        ctx.txn().update_activity(activity).await;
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

impl ParallelStateReconciler<'_> {
    /// End the state as its branch's failure, and stop the branches still running.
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
            debug!(activity = %activity.meta.key(), fiber = %child.meta.key(), "cancelling a branch frame of a failed parallel");
            ctx.txn().update_fiber(child).await;
        }
        ctx.complete_activity_as_failure(activity, error, cause)
            .await
    }

    /// Open one child frame per branch. Each frame carries the branches' input and its branch index, so the
    /// frame runs the branch's machine like a run runs a definition and its result keeps its place.
    async fn start_child_fibers(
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
            ctx.txn().create_fiber(Fiber {
                meta: ObjectMeta::new(key.name, uid, now, FiberOwner::Activity(owner.clone())),
                spec: FiberSpec {
                    execution: execution.clone(),
                    input: Some(input.clone()),
                    variables: activity.spec.variables.clone(),
                    index: Some(index as u64),
                    start_at: Some(start_at.clone()),
                    stop: None,
                },
                status: FiberStatus {
                    state: ExecutionState::Running,
                    current_activity: None,
                    variables: Map::new(),
                },
            });
        }
        info!(activity = %activity.meta.key(), branches = count, "a parallel state opened its branch frames");
        Ok(())
    }
}
