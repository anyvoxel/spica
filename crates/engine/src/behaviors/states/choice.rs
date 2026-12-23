use serde_json::Value;
use spica_asl::{CompiledChoiceCondition, CompiledChoiceState};
use spica_protocol::{Activity, Continuation};
use tracing::debug;

use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

use super::{
    complete_failed_step, evaluate_assign, evaluate_field, evaluate_output, fail_query_evaluation,
};

/// Runs a Choice state: selects the first rule whose condition holds and records where the run goes.
pub(crate) struct ChoiceStateReconciler;

impl ChoiceStateReconciler {
    pub(crate) async fn reconcile(
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        choice: &CompiledChoiceState,
    ) -> Result<(), ExecutionError> {
        let mut selected = None;
        for (index, rule) in choice.choices.iter().enumerate() {
            let matched = match &rule.condition {
                CompiledChoiceCondition::Bool(condition) => *condition,
                CompiledChoiceCondition::Expr(expression) => {
                    let description = format!(
                        "the Condition of rule {index} of {:?}",
                        activity.spec.state.state_name()
                    );
                    match evaluate_field(
                        &activity,
                        &description,
                        &Value::String(expression.as_str().to_string()),
                    ) {
                        Ok(Value::Bool(matched)) => matched,
                        Ok(_) => {
                            let cause = format!("{description} did not evaluate to a boolean");
                            return fail_query_evaluation(ctx, activity, cause).await;
                        }
                        Err(cause) => return fail_query_evaluation(ctx, activity, cause).await,
                    }
                }
            };
            if matched {
                selected = Some((index, rule));
                break;
            }
        }
        let (next, output, assigned) = match selected {
            Some((index, rule)) => {
                let output = match evaluate_output(
                    &activity,
                    &rule.output,
                    format!(
                        "the Output of rule {index} of {:?}",
                        activity.spec.state.state_name()
                    ),
                ) {
                    Ok(output) => output,
                    Err(cause) => return fail_query_evaluation(ctx, activity, cause).await,
                };
                let assigned = match evaluate_assign(
                    &activity,
                    &rule.assign,
                    format!(
                        "the Assign of rule {index} of {:?}",
                        activity.spec.state.state_name()
                    ),
                ) {
                    Ok(assigned) => assigned,
                    Err(cause) => return fail_query_evaluation(ctx, activity, cause).await,
                };
                (rule.next.clone(), output, assigned)
            }
            None => {
                let Some(default) = &choice.default else {
                    let cause = format!(
                        "no rule of the state {:?} matched and it declares no Default",
                        activity.spec.state.state_name()
                    );
                    return complete_failed_step(
                        ctx,
                        activity,
                        Some("States.NoChoiceMatched".to_string()),
                        Some(cause),
                    )
                    .await;
                };
                let output = match evaluate_output(
                    &activity,
                    &choice.output,
                    format!("the Output of {:?}", activity.spec.state.state_name()),
                ) {
                    Ok(output) => output,
                    Err(cause) => return fail_query_evaluation(ctx, activity, cause).await,
                };
                let assigned = match evaluate_assign(
                    &activity,
                    &choice.assign,
                    format!("the Assign of {:?}", activity.spec.state.state_name()),
                ) {
                    Ok(assigned) => assigned,
                    Err(cause) => return fail_query_evaluation(ctx, activity, cause).await,
                };
                (default.clone(), output, assigned)
            }
        };
        debug!(activity = %activity.meta.key(), "a choice state completed");
        activity.enter_completed(output, Continuation::Next(next), assigned, ctx.now());
        ctx.txn().update_activity(activity).await;
        Ok(())
    }
}
