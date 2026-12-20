//! What each state type does. An Activity resolves the definition its state comes from, then hands the
//! parsed state to the reconciler for its type; this module owns the dispatch and the outcome shared by
//! every type that cannot run.

pub(crate) mod pass;

use spica_asl::{State, StateMachine};
use spica_protocol::Activity;
use tracing::info;

use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

use self::pass::PassStateReconciler;

/// Run one state of the machine to its end, through the Activity that activated it.
pub(crate) fn reconcile_state(
    ctx: &mut ReconcileCtx,
    activity: Activity,
    state: &State,
    machine: &StateMachine,
) -> Result<(), ExecutionError> {
    match state {
        State::Pass(pass) => PassStateReconciler::reconcile(ctx, activity, pass, machine),
        other => {
            let reason = format!(
                "the state {:?} is a {}, but only Pass is supported",
                activity.spec.state,
                state_type(other)
            );
            fail_activity(ctx, activity, reason)
        }
    }
}

/// Record that the Activity cannot run: it enters `Failed` and carries the reason.
///
/// Every shape the engine does not support lands here rather than in an error: a definition the engine
/// cannot run is a fact about the run, not a fault of the engine.
pub(crate) fn fail_activity(
    ctx: &mut ReconcileCtx,
    mut activity: Activity,
    reason: String,
) -> Result<(), ExecutionError> {
    info!(activity = %activity.meta.key(), %reason, "an activity failed");
    activity.enter_failed(reason, ctx.now());
    ctx.txn().update_activity(activity);
    Ok(())
}

/// The ASL name of a state's type, for a failure message about a state the engine cannot run.
fn state_type(state: &State) -> &'static str {
    match state {
        State::Pass(_) => "Pass",
        State::Wait(_) => "Wait",
        State::Succeed(_) => "Succeed",
        State::Fail(_) => "Fail",
        State::Task(_) => "Task",
        State::Choice(_) => "Choice",
        State::Parallel(_) => "Parallel",
        State::Map(_) => "Map",
    }
}
