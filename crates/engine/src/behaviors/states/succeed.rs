use spica_asl::CompiledSucceedState;
use spica_protocol::{Activity, Continuation, Ending};
use tracing::debug;

use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

use super::{evaluate_output, fail_query_evaluation};

/// Runs a Succeed state to its end: evaluates its output and ends the path successfully.
pub(crate) struct SucceedStateReconciler;

impl SucceedStateReconciler {
    pub(crate) async fn reconcile(
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        succeed: &CompiledSucceedState,
    ) -> Result<(), ExecutionError> {
        let output = match evaluate_output(
            &activity,
            &succeed.output,
            format!("the Output of {:?}", activity.spec.state.state_name()),
        ) {
            Ok(output) => output,
            Err(cause) => return fail_query_evaluation(ctx, activity, cause).await,
        };
        debug!(activity = %activity.meta.key(), "a succeed state ended the run");
        activity.enter_completed(output, Continuation::End(Ending::Succeed), None, ctx.now());
        ctx.txn().update_activity(activity).await;
        Ok(())
    }
}
