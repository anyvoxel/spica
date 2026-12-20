use spica_asl::{PassState, StateMachine};
use spica_protocol::{Activity, Continuation, Ending};
use tracing::debug;

use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

use super::{evaluate_assign, evaluate_output, fail_query_evaluation, terminate_inconsistent};

/// Runs a Pass state to its end: evaluates its output and assignments, and records where the run goes next.
pub(crate) struct PassStateReconciler;

impl PassStateReconciler {
    pub(crate) fn reconcile(
        ctx: &mut ReconcileCtx,
        mut activity: Activity,
        pass: &PassState,
        machine: &StateMachine,
    ) -> Result<(), ExecutionError> {
        let continuation = match (&pass.next, pass.end) {
            (Some(next), None) => Continuation::Next(next.clone()),
            (None, Some(true)) => Continuation::End(Ending::Succeed),
            _ => {
                let reason = format!(
                    "the state {:?} must name exactly one of Next or End: true",
                    activity.spec.state
                );
                return terminate_inconsistent(ctx, activity, reason);
            }
        };
        if let Continuation::Next(next) = &continuation
            && !machine.states.contains_key(next)
        {
            let reason = format!(
                "the state {:?} goes to {next:?}, which is not defined",
                activity.spec.state
            );
            return terminate_inconsistent(ctx, activity, reason);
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
