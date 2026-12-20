//! What each state type does. An Activity resolves the definition its state comes from, then hands the
//! parsed state to the reconciler for its type; this module owns the dispatch and the two outcomes every
//! type shares: the engine's verdict, and the definition's.

pub(crate) mod fail;
pub(crate) mod pass;
pub(crate) mod succeed;

use serde_json::Value;
use spica_asl::{State, StateMachine};
use spica_protocol::{Activity, Continuation, Ending, Termination};
use tracing::info;

use crate::behaviors::activity::terminate_activity;
use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

use self::fail::FailStateReconciler;
use self::pass::PassStateReconciler;
use self::succeed::SucceedStateReconciler;

/// Run one state of the machine to its end, through the Activity that activated it.
pub(crate) fn reconcile_state(
    ctx: &mut ReconcileCtx,
    activity: Activity,
    state: &State,
    machine: &StateMachine,
) -> Result<(), ExecutionError> {
    match state {
        State::Pass(pass) => PassStateReconciler::reconcile(ctx, activity, pass, machine),
        State::Succeed(succeed) => SucceedStateReconciler::reconcile(ctx, activity, succeed),
        State::Fail(fail) => FailStateReconciler::reconcile(ctx, activity, fail),
        other => {
            let reason = format!(
                "the state {:?} is a {}, but only Pass, Succeed and Fail are supported",
                activity.spec.state,
                state_type(other)
            );
            terminate_inconsistent(ctx, activity, reason)
        }
    }
}

/// Record that the definition ended the step as a failure: a `Fail` state, or an expression the state could
/// not evaluate.
///
/// The step itself completed — it ran and produced an ending — so what settles the run is the ending, not
/// the step's state.
pub(crate) fn complete_failed_step(
    ctx: &mut ReconcileCtx,
    mut activity: Activity,
    error: Option<String>,
    cause: Option<String>,
) -> Result<(), ExecutionError> {
    info!(activity = %activity.meta.key(), "an activity ended as a failure");
    activity.enter_completed(
        Value::Null,
        Continuation::End(Ending::Fail { error, cause }),
        None,
        ctx.now(),
    );
    ctx.txn().update_activity(activity);
    Ok(())
}

/// Record the engine's verdict that the Activity cannot run: it is terminated, and the reason reaches the
/// caller through the row it polls once the stop it implies has been carried out.
///
/// Every shape the engine does not support lands here rather than in an error: a definition the engine
/// cannot run is a fact about the run, not a fault of the engine.
pub(crate) fn terminate_inconsistent(
    ctx: &mut ReconcileCtx,
    activity: Activity,
    reason: String,
) -> Result<(), ExecutionError> {
    // The only termination code until a timeout controller exists: every current termination is the run
    // disagreeing with the definition it was given.
    terminate_activity(ctx, activity, Termination::inconsistent(reason))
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
