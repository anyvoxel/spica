use serde_json::Value;
use spica_asl::CompiledFailState;
use spica_protocol::Activity;
use tracing::debug;

use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

use super::{complete_failed_step, evaluate_field, fail_query_evaluation};

/// Runs a Fail state: evaluates the `Error` and `Cause` it declares and ends the step as a failure.
pub(crate) struct FailStateReconciler;

impl FailStateReconciler {
    pub(crate) async fn reconcile(
        ctx: &mut ReconcileCtx<'_>,
        activity: Activity,
        fail: &CompiledFailState,
    ) -> Result<(), ExecutionError> {
        // The declared error and cause are what the caller reads, so an expression that cannot be evaluated
        // or does not yield a string is itself the failure — ASL reports both as an evaluation error.
        let evaluate = |name: &str, field: &Option<String>| -> Result<Option<String>, String> {
            let Some(field) = field else {
                return Ok(None);
            };
            let description = format!("the {name} of {:?}", activity.spec.state.state_name());
            match evaluate_field(&activity, &description, &Value::String(field.clone()))? {
                Value::String(text) => Ok(Some(text)),
                _ => Err(format!("{description} is not a string")),
            }
        };
        let (error, cause) = match (
            evaluate("Error", &fail.error),
            evaluate("Cause", &fail.cause),
        ) {
            (Ok(error), Ok(cause)) => (error, cause),
            (Err(detail), _) | (_, Err(detail)) => {
                return fail_query_evaluation(ctx, activity, detail).await;
            }
        };
        debug!(activity = %activity.meta.key(), "a fail state ended the step");
        complete_failed_step(ctx, activity, error, cause).await
    }
}
