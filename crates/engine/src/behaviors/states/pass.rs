use async_trait::async_trait;
use spica_asl::CompiledPassState;
use spica_protocol::{Activity, Fiber};
use tracing::debug;

use crate::error::ExecutionError;
use crate::evaluator::QUERY_EVALUATION_ERROR;
use crate::runtime::ReconcileCtx;

use super::{StateReconciler, to_continuation};

/// Runs a Pass state to its end: evaluates its output and assignments, and records where the run goes next.
pub(crate) struct PassStateReconciler<'a> {
    pub(super) state: &'a CompiledPassState,
}

#[async_trait]
impl StateReconciler for PassStateReconciler<'_> {
    async fn reconcile(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        _fiber: &Fiber,
    ) -> Result<(), ExecutionError> {
        let pass = self.state;
        let continuation = to_continuation(&pass.transition);
        // ASL evaluates Output and Assign in parallel against what the state entered with, so neither
        // reads something the other produced, and an Assign cannot see a variable a sibling assigns.
        let output = match ctx.evaluator().evaluate_output(
            &activity,
            &pass.output,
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
        let assigned = match ctx.evaluator().evaluate_assign(
            &activity,
            &pass.assign,
            format!("the Assign of {:?}", activity.spec.state.state_name()),
        ) {
            Ok(assigned) => assigned,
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
        debug!(activity = %activity.meta.key(), "an activity completed");
        activity.enter_completed(output, continuation, assigned, ctx.now());
        ctx.txn().update_activity(activity).await;
        Ok(())
    }
}
