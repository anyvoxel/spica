use spica_asl::{PassState, StateMachine};
use spica_protocol::{Activity, Continuation};
use tracing::debug;

use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

use super::{
    evaluate_assign, evaluate_output, fail_query_evaluation, require_defined,
    terminate_inconsistent, to_continuation,
};

/// Runs a Pass state to its end: evaluates its output and assignments, and records where the run goes next.
pub(crate) struct PassStateReconciler;

impl PassStateReconciler {
    pub(crate) async fn reconcile(
        ctx: &mut ReconcileCtx,
        mut activity: Activity,
        pass: &PassState,
        machine: &StateMachine,
    ) -> Result<(), ExecutionError> {
        let continuation = to_continuation(&pass.transition);
        if let Continuation::Next(next) = &continuation
            && let Err(reason) = require_defined(machine, &activity.spec.state, next)
        {
            return terminate_inconsistent(ctx, activity, reason).await;
        }
        // ASL evaluates Output and Assign in parallel against what the state entered with, so neither
        // reads something the other produced, and an Assign cannot see a variable a sibling assigns.
        let output = match evaluate_output(
            &activity,
            &pass.output,
            format!("the Output of {:?}", activity.spec.state),
        ) {
            Ok(output) => output,
            Err(cause) => return fail_query_evaluation(ctx, activity, cause),
        };
        let assigned = match evaluate_assign(
            &activity,
            &pass.assign,
            format!("the Assign of {:?}", activity.spec.state),
        ) {
            Ok(assigned) => assigned,
            Err(cause) => return fail_query_evaluation(ctx, activity, cause),
        };
        debug!(activity = %activity.meta.key(), "an activity completed");
        activity.enter_completed(output, continuation, assigned, ctx.now());
        ctx.txn().update_activity(activity);
        Ok(())
    }
}
