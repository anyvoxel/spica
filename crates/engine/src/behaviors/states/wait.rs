use serde_json::Value;
use spica_asl::{StateMachine, WaitSeconds, WaitState, WaitTimestamp};
use spica_protocol::{Activity, ActivityState, Continuation, Ending};
use tracing::debug;

use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

use super::{
    evaluate_assign, evaluate_field, evaluate_output, fail_query_evaluation, terminate_inconsistent,
};

/// The upper bound ASL places on a relative Wait duration, in seconds.
const MAX_WAIT_SECONDS: i64 = 99_999_999;

/// Runs a Wait state: records the instant its step can continue, and completes it once the clock reaches it.
pub(crate) struct WaitStateReconciler;

enum DeadlineError {
    Inconsistent(String),
    Evaluation(String),
}

impl WaitStateReconciler {
    pub(crate) fn reconcile(
        ctx: &mut ReconcileCtx,
        mut activity: Activity,
        wait: &WaitState,
        machine: &StateMachine,
    ) -> Result<(), ExecutionError> {
        let continuation = match (&wait.next, wait.end) {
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
        if activity.status.state != ActivityState::Running {
            return Ok(());
        }
        if let Some(until) = activity.status.wait_until {
            let now = ctx.now();
            if now < until {
                // Registering on every look re-arms the in-memory timer after a restart, since the
                // waiting row is the durable record of when the wake is due.
                ctx.schedule_activity_wakeup(activity.meta.key(), until);
                debug!(activity = %activity.meta.key(), until, "an activity is waiting");
                return Ok(());
            }
            return Self::complete(ctx, activity, wait, continuation);
        }
        let now = ctx.now();
        let until = match Self::deadline(&activity, wait, now) {
            Ok(until) => until,
            Err(DeadlineError::Inconsistent(reason)) => {
                return terminate_inconsistent(ctx, activity, reason);
            }
            Err(DeadlineError::Evaluation(cause)) => {
                return fail_query_evaluation(ctx, activity, cause);
            }
        };
        if until <= now {
            return Self::complete(ctx, activity, wait, continuation);
        }
        debug!(activity = %activity.meta.key(), until, "an activity entered waiting");
        activity.enter_waiting(until, now);
        ctx.txn().update_activity(activity);
        Ok(())
    }

    fn complete(
        ctx: &mut ReconcileCtx,
        mut activity: Activity,
        wait: &WaitState,
        continuation: Continuation,
    ) -> Result<(), ExecutionError> {
        let output = match evaluate_output(
            &activity,
            &wait.output,
            format!("the Output of {:?}", activity.spec.state),
        ) {
            Ok(output) => output,
            Err(cause) => return fail_query_evaluation(ctx, activity, cause),
        };
        let assigned = match evaluate_assign(
            &activity,
            &wait.assign,
            format!("the Assign of {:?}", activity.spec.state),
        ) {
            Ok(assigned) => assigned,
            Err(cause) => return fail_query_evaluation(ctx, activity, cause),
        };
        debug!(activity = %activity.meta.key(), "a wait state completed");
        activity.enter_completed(output, continuation, assigned, ctx.now());
        ctx.txn().update_activity(activity);
        Ok(())
    }

    fn deadline(activity: &Activity, wait: &WaitState, now: i64) -> Result<i64, DeadlineError> {
        match (&wait.seconds, &wait.timestamp) {
            (Some(seconds), None) => {
                let seconds = match seconds {
                    WaitSeconds::Int(seconds) => Self::checked_seconds(*seconds).ok_or_else(|| {
                        DeadlineError::Inconsistent(format!(
                            "the Seconds of {:?} is {seconds}, which is not an integer from 0 to {MAX_WAIT_SECONDS}",
                            activity.spec.state
                        ))
                    })?,
                    WaitSeconds::Expr(expression) => {
                        let description = format!("the Seconds of {:?}", activity.spec.state);
                        let value = evaluate_field(
                            activity,
                            &description,
                            &Value::String(expression.as_str().to_string()),
                        )
                        .map_err(DeadlineError::Evaluation)?;
                        Self::evaluated_seconds(&value).ok_or_else(|| {
                            DeadlineError::Evaluation(format!(
                                "{description} evaluated to {value}, which is not an integer from 0 to {MAX_WAIT_SECONDS}"
                            ))
                        })?
                    }
                };
                now.checked_add(seconds).ok_or_else(|| {
                    DeadlineError::Inconsistent(format!(
                        "the Seconds of {:?} moves the deadline beyond the supported range",
                        activity.spec.state
                    ))
                })
            }
            (None, Some(timestamp)) => match timestamp {
                WaitTimestamp::Literal(text) => {
                    parse_timestamp(text).map_err(|error| {
                        DeadlineError::Inconsistent(format!(
                            "the Timestamp of {:?} is {text:?}, which is not an RFC3339 timestamp: {error}",
                            activity.spec.state
                        ))
                    })
                }
                WaitTimestamp::Expr(expression) => {
                    let description = format!("the Timestamp of {:?}", activity.spec.state);
                    let value = evaluate_field(
                        activity,
                        &description,
                        &Value::String(expression.as_str().to_string()),
                    )
                    .map_err(DeadlineError::Evaluation)?;
                    let Value::String(text) = value else {
                        return Err(DeadlineError::Evaluation(format!(
                            "{description} evaluated to {value}, which is not an RFC3339 timestamp string"
                        )));
                    };
                    parse_timestamp(&text).map_err(|error| {
                        DeadlineError::Evaluation(format!(
                            "{description} evaluated to {text:?}, which is not an RFC3339 timestamp: {error}"
                        ))
                    })
                }
            },
            _ => Err(DeadlineError::Inconsistent(format!(
                "the state {:?} must name exactly one of Seconds or Timestamp",
                activity.spec.state
            ))),
        }
    }

    fn checked_seconds(value: i64) -> Option<i64> {
        (0..=MAX_WAIT_SECONDS).contains(&value).then_some(value)
    }

    /// JSONata yields numbers as floats, so an integral float is an integer here as well.
    fn evaluated_seconds(value: &Value) -> Option<i64> {
        let Value::Number(number) = value else {
            return None;
        };
        if let Some(seconds) = number.as_i64() {
            return Self::checked_seconds(seconds);
        }
        let seconds = number.as_f64()?;
        if !seconds.is_finite()
            || seconds.fract() != 0.0
            || !(0.0..=MAX_WAIT_SECONDS as f64).contains(&seconds)
        {
            return None;
        }
        Some(seconds as i64)
    }
}

fn parse_timestamp(text: &str) -> Result<i64, chrono::ParseError> {
    chrono::DateTime::parse_from_rfc3339(text).map(|instant| instant.timestamp())
}
