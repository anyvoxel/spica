//! What each state type does. An Activity resolves the definition its state comes from, then hands the
//! parsed state to the reconciler for its type; this module owns the dispatch, the outcomes every type
//! shares, and the evaluation the definitions' expressions go through.

pub(crate) mod choice;
pub(crate) mod fail;
pub(crate) mod map;
pub(crate) mod parallel;
pub(crate) mod pass;
pub(crate) mod succeed;
pub(crate) mod wait;

use std::fmt::Display;

use serde_json::{Map, Value};
use spica_asl::{AssignObject, State, StateMachine, Transition};
use spica_jsonata::EvaluationContext;
use spica_protocol::{Activity, Continuation, Ending, Fiber, Termination};
use tracing::info;

use crate::behaviors::activity::terminate_activity;
use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

use self::choice::ChoiceStateReconciler;
use self::fail::FailStateReconciler;
use self::map::MapStateReconciler;
use self::parallel::ParallelStateReconciler;
use self::pass::PassStateReconciler;
use self::succeed::SucceedStateReconciler;
use self::wait::WaitStateReconciler;

/// The error ASL reports when a state's expression cannot be evaluated.
pub(crate) const QUERY_EVALUATION_ERROR: &str = "States.QueryEvaluationError";

/// Run one state of the machine to its end, through the Activity that activated it.
pub(crate) async fn reconcile_state(
    ctx: &mut ReconcileCtx,
    activity: Activity,
    state: &State,
    machine: &StateMachine,
    fiber: &Fiber,
) -> Result<(), ExecutionError> {
    match state {
        State::Pass(pass) => PassStateReconciler::reconcile(ctx, activity, pass, machine).await,
        State::Wait(wait) => WaitStateReconciler::reconcile(ctx, activity, wait, machine).await,
        State::Choice(choice) => {
            ChoiceStateReconciler::reconcile(ctx, activity, choice, machine).await
        }
        State::Succeed(succeed) => SucceedStateReconciler::reconcile(ctx, activity, succeed),
        State::Fail(fail) => FailStateReconciler::reconcile(ctx, activity, fail),
        State::Map(map) => MapStateReconciler::reconcile(ctx, activity, map, machine, fiber).await,
        State::Parallel(parallel) => {
            ParallelStateReconciler::reconcile(ctx, activity, parallel, machine, fiber).await
        }
        other => {
            let reason = format!(
                "the state {:?} is a {}, but only Pass, Wait, Choice, Map, Parallel, Succeed and Fail are supported",
                activity.spec.state,
                state_type(other)
            );
            terminate_inconsistent(ctx, activity, reason).await
        }
    }
}

/// The expressions of a state are evaluated against what the state entered with.
fn evaluation_context(activity: &Activity) -> EvaluationContext<'_> {
    EvaluationContext {
        input: &activity.spec.input,
        variables: &activity.spec.variables,
    }
}

/// What a definition's `Transition` tells the frame to do after the step: follow it to the named
/// state, or end the path successfully.
pub(crate) fn to_continuation(transition: &Transition) -> Continuation {
    match transition {
        Transition::Next(next) => Continuation::Next(next.clone()),
        Transition::End => Continuation::End(Ending::Succeed),
    }
}

/// A `Next` or `Default` must name a state the machine defines; anything else makes the definition
/// one the engine cannot run.
pub(crate) fn require_defined(
    machine: &StateMachine,
    state: &str,
    target: &str,
) -> Result<(), String> {
    if machine.states.contains_key(target) {
        Ok(())
    } else {
        Err(format!(
            "the state {state:?} goes to {target:?}, which is not defined"
        ))
    }
}

/// Evaluate one JSONata field, naming the field in the cause when it cannot be evaluated.
pub(crate) fn evaluate_field(
    activity: &Activity,
    description: impl Display,
    value: &Value,
) -> Result<Value, String> {
    spica_jsonata::evaluate_value(value, evaluation_context(activity))
        .map_err(|error| format!("{description} could not be evaluated: {error}"))
}

/// A state's or rule's `Output`: evaluated when it declares one, otherwise the input passes through.
pub(crate) fn evaluate_output(
    activity: &Activity,
    output: &Option<Value>,
    description: impl Display,
) -> Result<Value, String> {
    match output {
        Some(value) => evaluate_field(activity, description, value),
        None => Ok(activity.spec.input.clone()),
    }
}

/// The variables an `Assign` object declares, evaluated against what the state entered with. `owner`
/// names the Assign field, e.g. `the Assign of "Init"`.
pub(crate) fn evaluate_assign(
    activity: &Activity,
    assign: &Option<AssignObject>,
    owner: impl Display,
) -> Result<Option<Map<String, Value>>, String> {
    let Some(assign) = assign else {
        return Ok(None);
    };
    let mut assigned = Map::with_capacity(assign.0.len());
    for (name, value) in &assign.0 {
        let value = evaluate_field(
            activity,
            format!("{owner} for the variable {name:?}"),
            value,
        )?;
        assigned.insert(name.clone(), value);
    }
    Ok(Some(assigned))
}

/// End the step as ASL's query evaluation error, carrying the cause that names what failed.
pub(crate) fn fail_query_evaluation(
    ctx: &mut ReconcileCtx,
    activity: Activity,
    cause: String,
) -> Result<(), ExecutionError> {
    complete_failed_step(
        ctx,
        activity,
        Some(QUERY_EVALUATION_ERROR.to_string()),
        Some(cause),
    )
}

/// Record that the definition ended the step as a failure: a `Fail` state, or an expression the state could
/// not evaluate.
///
/// The step itself completed — it ran and produced an ending — so what settles the run is the ending, not
/// the step's state.
pub(crate) fn complete_failed_step(
    ctx: &mut ReconcileCtx,
    mut activity: Activity,
    error: Option<String>,
    cause: Option<String>,
) -> Result<(), ExecutionError> {
    info!(activity = %activity.meta.key(), "an activity ended as a failure");
    activity.enter_completed(
        Value::Null,
        Continuation::End(Ending::Fail { error, cause }),
        None,
        ctx.now(),
    );
    ctx.txn().update_activity(activity);
    Ok(())
}

/// Record the engine's verdict that the Activity cannot run: it is terminated, and the reason reaches the
/// caller through the row it polls once the stop it implies has been carried out.
///
/// Every shape the engine does not support lands here rather than in an error: a definition the engine
/// cannot run is a fact about the run, not a fault of the engine.
pub(crate) async fn terminate_inconsistent(
    ctx: &mut ReconcileCtx,
    activity: Activity,
    reason: String,
) -> Result<(), ExecutionError> {
    // The only termination code until a timeout controller exists: every current termination is the run
    // disagreeing with the definition it was given.
    terminate_activity(ctx, activity, Termination::inconsistent(reason)).await
}

/// The ASL name of a state's type, for a failure message about a state the engine cannot run.
fn state_type(state: &State) -> &'static str {
    match state {
        State::Pass(_) => "Pass",
        State::Wait(_) => "Wait",
        State::Succeed(_) => "Succeed",
        State::Fail(_) => "Fail",
        State::Task(_) => "Task",
        State::Choice(_) => "Choice",
        State::Parallel(_) => "Parallel",
        State::Map(_) => "Map",
    }
}
