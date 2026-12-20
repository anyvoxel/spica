use serde_json::Value;
use spica_asl::{ChoiceCondition, ChoiceState, StateMachine};
use spica_protocol::{Activity, Continuation};
use tracing::debug;

use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

use super::{
    complete_failed_step, evaluate_assign, evaluate_field, evaluate_output, fail_query_evaluation,
    terminate_inconsistent,
};

/// Runs a Choice state: selects the first rule whose condition holds and records where the run goes.
pub(crate) struct ChoiceStateReconciler;

impl ChoiceStateReconciler {
    pub(crate) fn reconcile(
        ctx: &mut ReconcileCtx,
        mut activity: Activity,
        choice: &ChoiceState,
        machine: &StateMachine,
    ) -> Result<(), ExecutionError> {
        let mut selected = None;
        for (index, rule) in choice.choices.iter().enumerate() {
            let matched = match &rule.condition {
                None => {
                    let reason = format!(
                        "the rule {index} of the state {:?} declares no Condition",
                        activity.spec.state
                    );
                    return terminate_inconsistent(ctx, activity, reason);
                }
                Some(ChoiceCondition::Bool(condition)) => *condition,
                Some(ChoiceCondition::Expr(expression)) => {
                    let description =
                        format!("the Condition of rule {index} of {:?}", activity.spec.state);
                    match evaluate_field(
                        &activity,
                        &description,
                        &Value::String(expression.as_str().to_string()),
                    ) {
                        Ok(Value::Bool(matched)) => matched,
                        Ok(_) => {
                            let cause = format!("{description} did not evaluate to a boolean");
                            return fail_query_evaluation(ctx, activity, cause);
                        }
                        Err(cause) => return fail_query_evaluation(ctx, activity, cause),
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
                if !machine.states.contains_key(&rule.next) {
                    let reason = format!(
                        "the state {:?} goes to {:?}, which is not defined",
                        activity.spec.state, rule.next
                    );
                    return terminate_inconsistent(ctx, activity, reason);
                }
                let output = match evaluate_output(
                    &activity,
                    &rule.output,
                    format!("the Output of rule {index} of {:?}", activity.spec.state),
                ) {
                    Ok(output) => output,
                    Err(cause) => return fail_query_evaluation(ctx, activity, cause),
                };
                let assigned = match evaluate_assign(
                    &activity,
                    &rule.assign,
                    format!("the Assign of rule {index} of {:?}", activity.spec.state),
                ) {
                    Ok(assigned) => assigned,
                    Err(cause) => return fail_query_evaluation(ctx, activity, cause),
                };
                (rule.next.clone(), output, assigned)
            }
            None => {
                let Some(default) = &choice.default else {
                    let cause = format!(
                        "no rule of the state {:?} matched and it declares no Default",
                        activity.spec.state
                    );
                    return complete_failed_step(
                        ctx,
                        activity,
                        Some("States.NoChoiceMatched".to_string()),
                        Some(cause),
                    );
                };
                if !machine.states.contains_key(default) {
                    let reason = format!(
                        "the state {:?} goes to {default:?}, which is not defined",
                        activity.spec.state
                    );
                    return terminate_inconsistent(ctx, activity, reason);
                }
                let output = match evaluate_output(
                    &activity,
                    &choice.output,
                    format!("the Output of {:?}", activity.spec.state),
                ) {
                    Ok(output) => output,
                    Err(cause) => return fail_query_evaluation(ctx, activity, cause),
                };
                let assigned = match evaluate_assign(
                    &activity,
                    &choice.assign,
                    format!("the Assign of {:?}", activity.spec.state),
                ) {
                    Ok(assigned) => assigned,
                    Err(cause) => return fail_query_evaluation(ctx, activity, cause),
                };
                (default.clone(), output, assigned)
            }
        };
        debug!(activity = %activity.meta.key(), "a choice state completed");
        activity.enter_completed(output, Continuation::Next(next), assigned, ctx.now());
        ctx.txn().update_activity(activity);
        Ok(())
    }
}
