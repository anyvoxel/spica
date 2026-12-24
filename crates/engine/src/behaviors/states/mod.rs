//! What each state type does. An Activity page carries the compiled definition of the state it runs, and
//! this module hands it to the reconciler for its type; it also owns the dispatch and the stop settling
//! every type shares.

pub(crate) mod choice;
pub(crate) mod fail;
pub(crate) mod map;
pub(crate) mod parallel;
pub(crate) mod pass;
pub(crate) mod succeed;
pub(crate) mod task;
pub(crate) mod wait;

use async_trait::async_trait;
use spica_asl::{CompiledState, CompiledTransition};
use spica_protocol::{
    Activity, ActivityState, Continuation, Ending, Fiber, FiberOwner, Job, StopCause,
};
use tracing::info;

use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

use self::choice::ChoiceStateReconciler;
use self::fail::FailStateReconciler;
use self::map::MapStateReconciler;
use self::parallel::ParallelStateReconciler;
use self::pass::PassStateReconciler;
use self::succeed::SucceedStateReconciler;
use self::task::TaskStateReconciler;
use self::wait::WaitStateReconciler;

/// What every state's reconciler does: run the state, remove the step, or carry out a stop on it.
///
/// States that own no work use the defaults: they remove themselves outright and only record the stop
/// until the next look settles it. `Map`, `Parallel` and `Task` override both for the frames or job they
/// own, since those must be removed or stopped before the step can leave.
#[async_trait]
pub(crate) trait StateReconciler: Send + Sync {
    async fn reconcile(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
        fiber: &Fiber,
    ) -> Result<(), ExecutionError>;

    async fn reconcile_deletion(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
    ) -> Result<(), ExecutionError> {
        info!(activity = %activity.meta.key(), "an activity was removed");
        ctx.txn().delete_activity(activity).await;
        Ok(())
    }

    async fn reconcile_stop(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
        cause: StopCause,
    ) -> Result<(), ExecutionError> {
        settle_stop(ctx, activity, cause, false).await
    }
}

/// Runs the operations of one step's compiled state through the reconciler for its type.
pub(crate) struct StateMachine {
    definition: Box<CompiledState>,
}

impl StateMachine {
    pub(crate) fn for_activity(activity: &Activity) -> Self {
        Self {
            definition: activity.spec.definition.clone(),
        }
    }

    pub(crate) async fn reconcile(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
        fiber: &Fiber,
    ) -> Result<(), ExecutionError> {
        reconciler(self.definition.as_ref())
            .reconcile(ctx, activity, fiber)
            .await
    }

    pub(crate) async fn reconcile_deletion(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
    ) -> Result<(), ExecutionError> {
        reconciler(self.definition.as_ref())
            .reconcile_deletion(ctx, activity)
            .await
    }

    pub(crate) async fn reconcile_stop(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
        cause: StopCause,
    ) -> Result<(), ExecutionError> {
        reconciler(self.definition.as_ref())
            .reconcile_stop(ctx, activity, cause)
            .await
    }
}

fn reconciler(state: &CompiledState) -> Box<dyn StateReconciler + '_> {
    match state {
        CompiledState::Pass(state) => Box::new(PassStateReconciler { state }),
        CompiledState::Wait(state) => Box::new(WaitStateReconciler { state }),
        CompiledState::Choice(state) => Box::new(ChoiceStateReconciler { state }),
        CompiledState::Succeed(state) => Box::new(SucceedStateReconciler { state }),
        CompiledState::Fail(state) => Box::new(FailStateReconciler { state }),
        CompiledState::Map(state) => Box::new(MapStateReconciler { state }),
        CompiledState::Parallel(state) => Box::new(ParallelStateReconciler { state }),
        CompiledState::Task(state) => Box::new(TaskStateReconciler { state }),
    }
}

/// Accept the stop on the first look and settle it on the next, once nothing the state owns is still
/// moving. The two are separate entries so a crash between them replays the half that is missing, and so
/// a step with work in flight has somewhere to wait for that work to stop.
pub(crate) async fn settle_stop(
    ctx: &mut ReconcileCtx<'_>,
    mut activity: Activity,
    cause: StopCause,
    moving: bool,
) -> Result<(), ExecutionError> {
    // A terminal step keeps the outcome it recorded: a stop arriving afterwards has nothing left to end.
    if activity.status.state.is_terminal() {
        return Ok(());
    }
    let now = ctx.now();
    match (&cause, &activity.status.state) {
        (StopCause::Cancel, ActivityState::Cancelling) => {
            if moving {
                return Ok(());
            }
            info!(activity = %activity.meta.key(), "an activity was cancelled");
            activity.enter_cancelled(now);
        }
        (StopCause::Cancel, _) => {
            info!(activity = %activity.meta.key(), "an activity is cancelling");
            activity.enter_cancelling(now);
        }
        (StopCause::Terminate(termination), ActivityState::Terminating { .. }) => {
            if moving {
                return Ok(());
            }
            info!(activity = %activity.meta.key(), reason = %termination.reason, "an activity was terminated");
            activity.enter_terminated(termination.clone(), now);
        }
        (StopCause::Terminate(termination), _) => {
            info!(activity = %activity.meta.key(), "an activity is terminating");
            activity.enter_terminating(termination.clone(), now);
        }
    }
    ctx.txn().update_activity(activity).await;
    Ok(())
}

/// Every frame this step opened for its items, addressed by the step's own reference so a recreated step's
/// children are not taken for this one's.
pub(super) async fn child_fibers(
    ctx: &mut ReconcileCtx<'_>,
    activity: &Activity,
) -> Result<Vec<Fiber>, ExecutionError> {
    let owner = activity.meta.reference();
    Ok(ctx
        .txn()
        .list_fibers()
        .await?
        .into_iter()
        .filter(
            |fiber| matches!(&fiber.meta.owner, FiberOwner::Activity(parent) if parent == &owner),
        )
        .collect())
}

/// Every Job this step created, addressed by the step's own reference so a recreated step's jobs are not
/// taken for this one's.
pub(super) async fn owned_jobs(
    ctx: &mut ReconcileCtx<'_>,
    activity: &Activity,
) -> Result<Vec<Job>, ExecutionError> {
    let owner = activity.meta.reference();
    Ok(ctx
        .txn()
        .list_jobs()
        .await?
        .into_iter()
        .filter(|job| job.meta.owner == owner)
        .collect())
}

/// What a compiled transition tells the frame to do after the step: follow it to the target path, or end
/// the path successfully.
pub(crate) fn to_continuation(transition: &CompiledTransition) -> Continuation {
    match transition {
        CompiledTransition::Next(next) => Continuation::Next(next.clone()),
        CompiledTransition::End => Continuation::End(Ending::Succeed),
    }
}
