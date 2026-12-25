use async_trait::async_trait;
use serde_json::Value;
use spica_asl::{
    CompiledWaitDelay, CompiledWaitSeconds, CompiledWaitState, CompiledWaitTimestamp,
    MAX_WAIT_SECONDS,
};
use spica_protocol::{Activity, ActivityState, Fiber};
use tracing::debug;

use crate::error::ExecutionError;
use crate::evaluator::{Evaluator, QUERY_EVALUATION_ERROR};
use crate::runtime::ReconcileCtx;

use super::{StateReconciler, to_continuation};

const RUNTIME_ERROR: &str = "States.Runtime";

/// Runs a Wait state: records the instant its step can continue, and completes it once the clock reaches it.
pub(crate) struct WaitStateReconciler<'a> {
    pub(super) state: &'a CompiledWaitState,
}

enum WaitUntilError {
    Runtime(String),
    Evaluation(String),
}

impl WaitUntilError {
    fn into_error(self) -> (&'static str, String) {
        match self {
            Self::Runtime(cause) => (RUNTIME_ERROR, cause),
            Self::Evaluation(cause) => (QUERY_EVALUATION_ERROR, cause),
        }
    }
}

#[async_trait]
impl StateReconciler for WaitStateReconciler<'_> {
    async fn reconcile(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut activity: Activity,
        _fiber: &Fiber,
    ) -> Result<(), ExecutionError> {
        let wait = self.state;
        let continuation = to_continuation(&wait.transition);
        if activity.status.state != ActivityState::Running {
            return Ok(());
        }
        let now = ctx.now();
        let Some(until) = activity.status.wait_until else {
            let until = match Self::resolve_wait_until(ctx.evaluator(), &activity, wait, now) {
                Ok(until) => until,
                Err(error) => {
                    let (code, cause) = error.into_error();
                    return ctx
                        .complete_activity_as_failure(activity, Some(code.to_string()), Some(cause))
                        .await;
                }
            };
            debug!(activity = %activity.meta.key(), until, "an activity entered waiting");
            activity.enter_waiting(until);
            ctx.txn().update_activity(activity).await;
            return Ok(());
        };
        if now < until {
            // Registering on every look re-arms the in-memory timer after a restart, since the
            // waiting row is the durable record of when the wake is due.
            ctx.schedule_activity_wakeup(activity.meta.key(), until);
            debug!(activity = %activity.meta.key(), until, "an activity is waiting");
            return Ok(());
        }
        let output = match ctx.evaluator().evaluate_output(
            &activity,
            &wait.output,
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
            &wait.assign,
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
        debug!(activity = %activity.meta.key(), "a wait state completed");
        activity.enter_completed(output, continuation, assigned);
        ctx.txn().update_activity(activity).await;
        Ok(())
    }
}

impl WaitStateReconciler<'_> {
    fn resolve_wait_until(
        evaluator: &Evaluator,
        activity: &Activity,
        wait: &CompiledWaitState,
        now: i64,
    ) -> Result<i64, WaitUntilError> {
        let state = activity.spec.state.state_name();
        match &wait.delay {
            CompiledWaitDelay::Seconds(CompiledWaitSeconds::Literal(seconds)) => {
                now.checked_add(*seconds).ok_or_else(|| {
                    WaitUntilError::Runtime(format!(
                        "the Seconds of {state:?} moves the deadline beyond the supported range"
                    ))
                })
            }
            CompiledWaitDelay::Seconds(CompiledWaitSeconds::Expr(expression)) => {
                let description = format!("the Seconds of {state:?}");
                let value = evaluator
                    .evaluate_field(
                        activity,
                        &description,
                        &Value::String(expression.as_str().to_string()),
                    )
                    .map_err(WaitUntilError::Evaluation)?;
                let seconds = Self::evaluated_seconds(&value).ok_or_else(|| {
                    WaitUntilError::Evaluation(format!(
                        "{description} evaluated to {value}, which is not an integer from 0 to {MAX_WAIT_SECONDS}"
                    ))
                })?;
                now.checked_add(seconds).ok_or_else(|| {
                    WaitUntilError::Runtime(format!(
                        "the Seconds of {state:?} moves the deadline beyond the supported range"
                    ))
                })
            }
            CompiledWaitDelay::Timestamp(CompiledWaitTimestamp::Literal(instant)) => Ok(*instant),
            CompiledWaitDelay::Timestamp(CompiledWaitTimestamp::Expr(expression)) => {
                let description = format!("the Timestamp of {state:?}");
                let value = evaluator
                    .evaluate_field(
                        activity,
                        &description,
                        &Value::String(expression.as_str().to_string()),
                    )
                    .map_err(WaitUntilError::Evaluation)?;
                let Value::String(text) = value else {
                    return Err(WaitUntilError::Evaluation(format!(
                        "{description} evaluated to {value}, which is not an RFC3339 timestamp string"
                    )));
                };
                parse_timestamp(&text).map_err(|error| {
                    WaitUntilError::Evaluation(format!(
                        "{description} evaluated to {text:?}, which is not an RFC3339 timestamp: {error}"
                    ))
                })
            }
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
