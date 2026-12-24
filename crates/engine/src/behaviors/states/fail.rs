use async_trait::async_trait;
use serde_json::Value;
use spica_asl::CompiledFailState;
use spica_protocol::{Activity, Fiber};
use tracing::debug;

use crate::error::ExecutionError;
use crate::evaluator::QUERY_EVALUATION_ERROR;
use crate::runtime::ReconcileCtx;

use super::StateReconciler;

/// Runs a Fail state: evaluates the `Error` and `Cause` it declares and ends the step as a failure.
pub(crate) struct FailStateReconciler<'a> {
    pub(super) state: &'a CompiledFailState,
}

#[async_trait]
impl StateReconciler for FailStateReconciler<'_> {
    async fn reconcile(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
        _fiber: &Fiber,
    ) -> Result<(), ExecutionError> {
        let fail = self.state;
        // The declared error and cause are what the caller reads, so an expression that cannot be evaluated
        // or does not yield a string is itself the failure — ASL reports both as an evaluation error.
        let evaluated = {
            let evaluate = |name: &str, field: &Option<String>| -> Result<Option<String>, String> {
                let Some(field) = field else {
                    return Ok(None);
                };
                let description = format!("the {name} of {:?}", activity.spec.state.state_name());
                match ctx.evaluator().evaluate_field(
                    &activity,
                    &description,
                    &Value::String(field.clone()),
                )? {
                    Value::String(text) => Ok(Some(text)),
                    _ => Err(format!("{description} is not a string")),
                }
            };
            (
                evaluate("Error", &fail.error),
                evaluate("Cause", &fail.cause),
            )
        };
        let (error, cause) = match evaluated {
            (Ok(error), Ok(cause)) => (error, cause),
            (Err(detail), _) | (_, Err(detail)) => {
                return ctx
                    .complete_activity_as_failure(
                        activity,
                        Some(QUERY_EVALUATION_ERROR.to_string()),
                        Some(detail),
                    )
                    .await;
            }
        };
        debug!(activity = %activity.meta.key(), "a fail state ended the step");
        ctx.complete_activity_as_failure(activity, error, cause)
            .await
    }
}
