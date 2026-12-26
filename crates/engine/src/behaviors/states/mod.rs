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
use serde_json::Value;
use spica_asl::{CompiledState, CompiledTransition};
use spica_protocol::{
    Activity, ActivityState, Continuation, Ending, FiberOwner, StopCause, Termination,
};
use spica_storage::FiberFilter;
use tracing::{debug, info};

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
    ) -> Result<(), ExecutionError> {
        reconciler(self.definition.as_ref())
            .reconcile(ctx, activity)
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
    match (&cause, &activity.status.state) {
        (StopCause::Cancel, ActivityState::Cancelling) => {
            if moving {
                return Ok(());
            }
            info!(activity = %activity.meta.key(), "an activity was cancelled");
            activity.enter_cancelled();
        }
        (StopCause::Cancel, _) => {
            info!(activity = %activity.meta.key(), "an activity is cancelling");
            activity.enter_cancelling();
        }
        (StopCause::Terminate(termination), ActivityState::Terminating { .. }) => {
            if moving {
                return Ok(());
            }
            info!(activity = %activity.meta.key(), reason = %termination.reason, "an activity was terminated");
            activity.enter_terminated(termination.clone());
        }
        (StopCause::Terminate(termination), _) => {
            info!(activity = %activity.meta.key(), "an activity is terminating");
            activity.enter_terminating(termination.clone());
        }
    }
    ctx.txn().update_activity(activity).await;
    Ok(())
}

/// How many child frames one look asks to stop. A state can own arbitrarily many, so completion
/// converges over several looks instead of writing one unbounded batch.
const MAX_COMPLETING_CHILD_STOPS_PER_LOOK: usize = 100;

/// Bring an activity in `Completing` to `Completed`: mark a bounded batch of unfinished children to stop,
/// wait for those events, and complete once every child is terminal. Child frames are never written to a
/// terminal state here; each settles its own stop and its event wakes this activity again.
pub(crate) async fn settle_completing(
    ctx: &mut ReconcileCtx<'_>,
    mut activity: Activity,
) -> Result<(), ExecutionError> {
    let ActivityState::Completing {
        output,
        continuation,
        assigned,
    } = activity.status.state.clone()
    else {
        return Ok(());
    };
    let mut children = ctx
        .txn()
        .list_fibers(FiberFilter::owned_by(FiberOwner::Activity(
            activity.meta.reference(),
        )))
        .await?;
    children.sort_by_key(|child| child.spec.index.unwrap_or(u64::MAX));
    let unfinished: Vec<_> = children
        .into_iter()
        .filter(|child| !child.status.state.is_terminal())
        .collect();
    if unfinished.is_empty() {
        info!(activity = %activity.meta.key(), "a completing activity settled after its children ended");
        activity.enter_completed(output, continuation, assigned);
        ctx.txn().update_activity(activity).await;
        return Ok(());
    }
    let unmarked: Vec<_> = unfinished
        .iter()
        .filter(|child| child.spec.stop.is_none())
        .collect();
    if unmarked.is_empty() {
        debug!(
            activity = %activity.meta.key(),
            waiting = unfinished.len(),
            "a completing activity is waiting for its marked children to settle"
        );
        return Ok(());
    }
    let reason = match &continuation {
        Continuation::End(Ending::Fail { error, cause }) => {
            let detail = match (error, cause) {
                (Some(error), Some(cause)) => format!("{error}: {cause}"),
                (Some(error), None) => error.clone(),
                (None, Some(cause)) => cause.clone(),
                (None, None) => "an item failed".to_string(),
            };
            format!(
                "the ancestor state {:?} failed and no longer needs its child work: {detail}",
                activity.spec.state.state_name()
            )
        }
        _ => format!(
            "the ancestor state {:?} is completing and no longer needs its child work",
            activity.spec.state.state_name()
        ),
    };
    let cause = StopCause::Terminate(Termination::cleanup(reason));
    let mut marked = 0;
    for child in unmarked
        .into_iter()
        .take(MAX_COMPLETING_CHILD_STOPS_PER_LOOK)
    {
        let mut child = child.clone();
        child.spec.stop = Some(cause.clone());
        ctx.txn().update_fiber(child).await;
        marked += 1;
    }
    info!(
        activity = %activity.meta.key(),
        marked,
        unfinished = unfinished.len(),
        "marked child frames to stop before completing"
    );
    Ok(())
}

/// JSONata yields numbers as floats, so an integral float in `min..=max` is an integer here as well.
pub(super) fn evaluated_seconds(value: &Value, min: i64, max: i64) -> Option<i64> {
    let Value::Number(number) = value else {
        return None;
    };
    if let Some(seconds) = number.as_i64() {
        return (min..=max).contains(&seconds).then_some(seconds);
    }
    let seconds = number.as_f64()?;
    if !seconds.is_finite()
        || seconds.fract() != 0.0
        || !(min as f64..=max as f64).contains(&seconds)
    {
        return None;
    }
    Some(seconds as i64)
}

/// What a compiled transition tells the frame to do after the step: follow it to the target path, or end
/// the path successfully.
pub(crate) fn to_continuation(transition: &CompiledTransition) -> Continuation {
    match transition {
        CompiledTransition::Next(next) => Continuation::Next(next.clone()),
        CompiledTransition::End => Continuation::End(Ending::Succeed),
    }
}
