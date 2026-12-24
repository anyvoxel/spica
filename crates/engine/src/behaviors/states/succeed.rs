use async_trait::async_trait;
use spica_asl::CompiledSucceedState;
use spica_protocol::{Activity, Continuation, Ending, Fiber};
use tracing::debug;

use crate::error::ExecutionError;
use crate::evaluator::QUERY_EVALUATION_ERROR;
use crate::runtime::ReconcileCtx;

use super::StateReconciler;

/// Runs a Succeed state to its end: evaluates its output and ends the path successfully.
pub(crate) struct SucceedStateReconciler<'a> {
    pub(super) state: &'a CompiledSucceedState,
}

#[async_trait]
impl StateReconciler for SucceedStateReconciler<'_> {
    async fn reconcile(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        _fiber: &Fiber,
    ) -> Result<(), ExecutionError> {
        let succeed = self.state;
        let output = match ctx.evaluator().evaluate_output(
            &activity,
            &succeed.output,
            format!("the Output of {:?}", activity.spec.state.state_name()),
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
        };
        debug!(activity = %activity.meta.key(), "a succeed state ended the run");
        activity.enter_completed(output, Continuation::End(Ending::Succeed), None, ctx.now());
        ctx.txn().update_activity(activity).await;
        Ok(())
    }
}
