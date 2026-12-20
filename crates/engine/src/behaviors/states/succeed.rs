use spica_asl::SucceedState;
use spica_jsonata::EvaluationContext;
use spica_protocol::{Activity, Continuation, Ending};
use tracing::debug;

use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

use super::complete_failed_step;

/// Runs a Succeed state to its end: evaluates its output and ends the path successfully.
pub(crate) struct SucceedStateReconciler;

impl SucceedStateReconciler {
    pub(crate) fn reconcile(
        ctx: &mut ReconcileCtx,
        mut activity: Activity,
        succeed: &SucceedState,
    ) -> Result<(), ExecutionError> {
        let output = match &succeed.output {
            Some(value) => {
                let context = EvaluationContext {
                    input: &activity.spec.input,
                    variables: &activity.spec.variables,
                };
                match spica_jsonata::evaluate_value(value, context) {
                    Ok(output) => output,
                    Err(error) => {
                        let cause = format!(
                            "the Output of {:?} could not be evaluated: {error}",
                            activity.spec.state
                        );
                        return complete_failed_step(
                            ctx,
                            activity,
                            Some("States.QueryEvaluationError".to_string()),
                            Some(cause),
                        );
                    }
                }
            }
            None => activity.spec.input.clone(),
        };
        debug!(activity = %activity.meta.key(), "a succeed state ended the run");
        activity.enter_completed(output, Continuation::End(Ending::Succeed), None, ctx.now());
        ctx.txn().update_activity(activity);
        Ok(())
    }
}
