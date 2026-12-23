use spica_asl::CompiledPassState;
use spica_protocol::Activity;
use tracing::debug;

use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

use super::{evaluate_assign, evaluate_output, fail_query_evaluation, to_continuation};

/// Runs a Pass state to its end: evaluates its output and assignments, and records where the run goes next.
pub(crate) struct PassStateReconciler;

impl PassStateReconciler {
    pub(crate) async fn reconcile(
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        pass: &CompiledPassState,
    ) -> Result<(), ExecutionError> {
        let continuation = to_continuation(&pass.transition);
        // ASL evaluates Output and Assign in parallel against what the state entered with, so neither
        // reads something the other produced, and an Assign cannot see a variable a sibling assigns.
        let output = match evaluate_output(
            &activity,
            &pass.output,
            format!("the Output of {:?}", activity.spec.state.state_name()),
        ) {
            Ok(output) => output,
            Err(cause) => return fail_query_evaluation(ctx, activity, cause).await,
        };
        let assigned = match evaluate_assign(
            &activity,
            &pass.assign,
            format!("the Assign of {:?}", activity.spec.state.state_name()),
        ) {
            Ok(assigned) => assigned,
            Err(cause) => return fail_query_evaluation(ctx, activity, cause).await,
        };
        debug!(activity = %activity.meta.key(), "an activity completed");
        activity.enter_completed(output, continuation, assigned, ctx.now());
        ctx.txn().update_activity(activity).await;
        Ok(())
    }
}
