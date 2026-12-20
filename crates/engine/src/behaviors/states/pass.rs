use serde_json::Map;
use spica_asl::{PassState, StateMachine};
use spica_jsonata::EvaluationContext;
use spica_protocol::{Activity, Continuation, Ending};
use tracing::debug;

use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

use super::{complete_failed_step, terminate_inconsistent};

/// Runs a Pass state to its end: evaluates its output and assignments, and records where the run goes next.
pub(crate) struct PassStateReconciler;

impl PassStateReconciler {
    pub(crate) fn reconcile(
        ctx: &mut ReconcileCtx,
        mut activity: Activity,
        pass: &PassState,
        machine: &StateMachine,
    ) -> Result<(), ExecutionError> {
        let continuation = match (&pass.next, pass.end) {
            (Some(next), None) => Continuation::Next(next.clone()),
            (None, Some(true)) => Continuation::End(Ending::Succeed),
            _ => {
                let reason = format!(
                    "the state {:?} must name exactly one of Next or End: true",
                    activity.spec.state
                );
                return terminate_inconsistent(ctx, activity, reason);
            }
        };
        if let Continuation::Next(next) = &continuation
            && !machine.states.contains_key(next)
        {
            let reason = format!(
                "the state {:?} goes to {next:?}, which is not defined",
                activity.spec.state
            );
            return terminate_inconsistent(ctx, activity, reason);
        }
        // ASL evaluates Output and Assign in parallel against what the state entered with, so neither
        // reads something the other produced, and an Assign cannot see a variable a sibling assigns.
        let context = EvaluationContext {
            input: &activity.spec.input,
            variables: &activity.spec.variables,
        };
        let output = match &pass.output {
            Some(value) => match spica_jsonata::evaluate_value(value, context) {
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
            },
            None => activity.spec.input.clone(),
        };
        let assigned = match &pass.assign {
            Some(assign) => {
                let mut assigned = Map::with_capacity(assign.0.len());
                for (name, value) in &assign.0 {
                    match spica_jsonata::evaluate_value(value, context) {
                        Ok(value) => {
                            assigned.insert(name.clone(), value);
                        }
                        Err(error) => {
                            let cause = format!(
                                "the Assign of {:?} for the variable {name:?} could not be evaluated: {error}",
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
                Some(assigned)
            }
            None => None,
        };
        debug!(activity = %activity.meta.key(), "an activity completed");
        activity.enter_completed(output, continuation, assigned, ctx.now());
        ctx.txn().update_activity(activity);
        Ok(())
    }
}
