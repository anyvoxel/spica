use serde_json::Value;
use spica_asl::FailState;
use spica_jsonata::EvaluationContext;
use spica_protocol::Activity;
use tracing::debug;

use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

use super::complete_failed_step;

/// Runs a Fail state: evaluates the `Error` and `Cause` it declares and ends the step as a failure.
pub(crate) struct FailStateReconciler;

impl FailStateReconciler {
    pub(crate) fn reconcile(
        ctx: &mut ReconcileCtx,
        activity: Activity,
        fail: &FailState,
    ) -> Result<(), ExecutionError> {
        // The declared error and cause are what the caller reads, so an expression that cannot be evaluated
        // or does not yield a string is itself the failure — ASL reports both as an evaluation error.
        let (error, cause) = {
            let context = EvaluationContext {
                input: &activity.spec.input,
                variables: &activity.spec.variables,
            };
            let evaluate = |name: &str, field: &Option<String>| match field {
                Some(field) => {
                    match spica_jsonata::evaluate_value(&Value::String(field.clone()), context) {
                        Ok(Value::String(text)) => Ok(Some(text)),
                        Ok(_) => Err(format!(
                            "the {name} of {:?} is not a string",
                            activity.spec.state
                        )),
                        Err(error) => Err(format!(
                            "the {name} of {:?} could not be evaluated: {error}",
                            activity.spec.state
                        )),
                    }
                }
                None => Ok(None),
            };
            match (
                evaluate("Error", &fail.error),
                evaluate("Cause", &fail.cause),
            ) {
                (Ok(error), Ok(cause)) => (error, cause),
                (Err(detail), _) | (_, Err(detail)) => (
                    Some("States.QueryEvaluationError".to_string()),
                    Some(detail),
                ),
            }
        };
        debug!(activity = %activity.meta.key(), "a fail state ended the step");
        complete_failed_step(ctx, activity, error, cause)
    }
}
