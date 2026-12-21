use serde_json::Value;
use spica_asl::{ParallelState, StateMachine};
use spica_protocol::{
    Activity, ActivityState, Completion, Continuation, ExecutionState, Fiber, FiberSpec,
    FiberStatus, ObjectKind, ObjectMeta, ObjectRef, StopCause,
};
use tracing::{debug, info};

use crate::behaviors::activity::{owned_fibers, terminate_activity};
use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

use super::{
    complete_failed_step, evaluate_assign, evaluate_field, fail_query_evaluation, require_defined,
    terminate_inconsistent, to_continuation,
};

/// Runs a Parallel state: opens one child frame per branch, lets each run the branch's own state machine,
/// and completes the step with the branches' results once all of them settled.
///
/// Like a Map step, the step owns the work instead of doing it: a branch frame is an object of its own, so
/// its progress, stop and deletion follow the same rules as a run's, and the step is woken by its
/// children's changes to aggregate them.
pub(crate) struct ParallelStateReconciler;

impl ParallelStateReconciler {
    pub(crate) async fn reconcile(
        ctx: &mut ReconcileCtx,
        mut activity: Activity,
        parallel: &ParallelState,
        machine: &StateMachine,
        fiber: &Fiber,
    ) -> Result<(), ExecutionError> {
        if activity.status.state != ActivityState::Running {
            return Ok(());
        }
        let continuation = to_continuation(&parallel.transition);
        if let Continuation::Next(next) = &continuation
            && let Err(reason) = require_defined(machine, &activity.spec.state, next)
        {
            return terminate_inconsistent(ctx, activity, reason).await;
        }
        if parallel.branches.is_empty() {
            let reason = format!(
                "the Parallel state {:?} defines no branch",
                activity.spec.state
            );
            return terminate_inconsistent(ctx, activity, reason).await;
        }
        for (index, branch) in parallel.branches.iter().enumerate() {
            if !branch.states.contains_key(&branch.start_at) {
                let reason = format!(
                    "the branch {index} of the Parallel state {:?} starts at {:?}, which it does not define",
                    activity.spec.state, branch.start_at
                );
                return terminate_inconsistent(ctx, activity, reason).await;
            }
        }

        // Children exist once, all written by the look that opened them, so their presence is what tells a
        // later look it has work to aggregate rather than work to open.
        let mut children = owned_fibers(ctx, &activity).await?;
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
                    activity.spec.state, child.spec.slot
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
                        activity.spec.state
                    );
                    return terminate_inconsistent(ctx, activity, reason).await;
                }
            }
        }

        // TODO(parallel): ASL exposes `$states.result` to this Output and Assign; the evaluator only knows
        // the state's input and its variables, so a definition reading the results there is not supported.
        let output = match &parallel.output {
            Some(value) => match evaluate_field(
                &activity,
                format!("the Output of {:?}", activity.spec.state),
                value,
            ) {
                Ok(output) => output,
                Err(cause) => return fail_query_evaluation(ctx, activity, cause),
            },
            None => Value::Array(outputs),
        };
        let assigned = match evaluate_assign(
            &activity,
            &parallel.assign,
            format!("the Assign of {:?}", activity.spec.state),
        ) {
            Ok(assigned) => assigned,
            Err(cause) => return fail_query_evaluation(ctx, activity, cause),
        };
        debug!(activity = %activity.meta.key(), branches = children.len(), "a parallel state completed");
        activity.enter_completed(output, continuation, assigned, ctx.now());
        ctx.txn().update_activity(activity);
        Ok(())
    }

    /// End the state as its branch's failure, and stop the branches still running.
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
            debug!(activity = %activity.meta.key(), fiber = %child.meta.key(), "cancelling a branch frame of a failed parallel");
            ctx.txn().update_fiber(child);
        }
        complete_failed_step(ctx, activity, error, cause)
    }

    /// Open one child frame per branch. Each frame carries the branches' input and its branch index as its
    /// slot, so the frame runs the branch's machine like a run runs a definition and its result keeps its
    /// place.
    async fn open_branches(
        ctx: &mut ReconcileCtx,
        activity: Activity,
        parallel: &ParallelState,
        fiber: &Fiber,
    ) -> Result<(), ExecutionError> {
        let input = match &parallel.arguments {
            Some(value) => match evaluate_field(
                &activity,
                format!("the Arguments of {:?}", activity.spec.state),
                value,
            ) {
                Ok(input) => input,
                Err(cause) => return fail_query_evaluation(ctx, activity, cause),
            },
            // Every branch starts from what the state itself entered with — not from the frame's input,
            // which is the run's own and may have been transformed by the states before this one.
            None => activity.spec.input.clone(),
        };

        let now = ctx.now();
        let execution = fiber.spec.execution.clone();
        let owner = ObjectRef {
            kind: ObjectKind::Activity,
            name: activity.meta.name.clone(),
            uid: activity.meta.uid,
        };
        let count = parallel.branches.len();
        for index in 0..count {
            let uid = ctx.next_uid();
            let slot = index as u64;
            ctx.txn().create_fiber(Fiber {
                meta: ObjectMeta::new(Fiber::child_key(&execution.name, &uid), uid, now)
                    .with_owner(owner.clone()),
                spec: FiberSpec {
                    execution: execution.clone(),
                    scope_path: format!("{}/{slot}", fiber.spec.scope_path),
                    input: Some(input.clone()),
                    slot: Some(slot),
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
