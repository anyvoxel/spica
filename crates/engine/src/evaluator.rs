//! Evaluation of a state's data fields against the Activity it runs: JSONata walks the value, while this
//! module owns ASL's defaults for `Output` and `Assign` and the result a `Task` settles with.

use std::fmt::Display;

use serde_json::{Map, Value, json};
use spica_asl::AssignObject;
use spica_jsonata::EvaluationContext;
use spica_protocol::Activity;

/// The error ASL reports when a state's expression cannot be evaluated.
pub(crate) const QUERY_EVALUATION_ERROR: &str = "States.QueryEvaluationError";

/// Evaluates expressions against what a step entered with, with a `Task`'s result in scope once it settles.
pub(crate) struct Evaluator;

impl Evaluator {
    fn context<'a>(
        &self,
        activity: &'a Activity,
        result: Option<&'a Value>,
    ) -> EvaluationContext<'a> {
        EvaluationContext {
            input: &activity.spec.input,
            variables: &activity.spec.variables,
            result,
            error_output: None,
            context: None,
        }
    }

    fn error_context<'a>(
        &self,
        activity: &'a Activity,
        error_output: &'a Value,
    ) -> EvaluationContext<'a> {
        EvaluationContext {
            input: &activity.spec.input,
            variables: &activity.spec.variables,
            result: None,
            error_output: Some(error_output),
            context: None,
        }
    }

    fn evaluate_with(
        &self,
        context: EvaluationContext<'_>,
        description: impl Display,
        value: &Value,
    ) -> Result<Value, String> {
        spica_jsonata::evaluate_value(value, context)
            .map_err(|error| format!("{description} could not be evaluated: {error}"))
    }

    pub(crate) fn evaluate_field(
        &self,
        activity: &Activity,
        description: impl Display,
        value: &Value,
    ) -> Result<Value, String> {
        self.evaluate_with(self.context(activity, None), description, value)
    }

    pub(crate) fn evaluate_item_selector(
        &self,
        activity: &Activity,
        index: u64,
        item: &Value,
        selector: &Value,
        description: impl Display,
    ) -> Result<Value, String> {
        let context = json!({
            "Map": {
                "Item": {
                    "Index": index,
                    "Value": item,
                }
            }
        });
        self.evaluate_with(
            EvaluationContext {
                input: &activity.spec.input,
                variables: &activity.spec.variables,
                result: None,
                error_output: None,
                context: Some(&context),
            },
            description,
            selector,
        )
    }

    pub(crate) fn evaluate_output(
        &self,
        activity: &Activity,
        output: &Option<Value>,
        description: impl Display,
    ) -> Result<Value, String> {
        self.evaluate_output_in(self.context(activity, None), output, description)
    }

    pub(crate) fn evaluate_assign(
        &self,
        activity: &Activity,
        assign: &Option<AssignObject>,
        owner: impl Display,
    ) -> Result<Option<Map<String, Value>>, String> {
        self.evaluate_assign_in(self.context(activity, None), assign, owner)
    }

    pub(crate) fn evaluate_output_with_result(
        &self,
        activity: &Activity,
        result: &Value,
        output: &Option<Value>,
        description: impl Display,
    ) -> Result<Value, String> {
        match output {
            Some(value) => {
                self.evaluate_with(self.context(activity, Some(result)), description, value)
            }
            None => Ok(result.clone()),
        }
    }

    pub(crate) fn evaluate_assign_with_result(
        &self,
        activity: &Activity,
        result: &Value,
        assign: &Option<AssignObject>,
        owner: impl Display,
    ) -> Result<Option<Map<String, Value>>, String> {
        self.evaluate_assign_in(self.context(activity, Some(result)), assign, owner)
    }

    pub(crate) fn evaluate_catcher_output(
        &self,
        activity: &Activity,
        error_output: &Value,
        output: &Option<Value>,
        description: impl Display,
    ) -> Result<Value, String> {
        match output {
            Some(value) => self.evaluate_with(
                self.error_context(activity, error_output),
                description,
                value,
            ),
            None => Ok(error_output.clone()),
        }
    }

    pub(crate) fn evaluate_catcher_assign(
        &self,
        activity: &Activity,
        error_output: &Value,
        assign: &Option<AssignObject>,
        owner: impl Display,
    ) -> Result<Option<Map<String, Value>>, String> {
        self.evaluate_assign_in(self.error_context(activity, error_output), assign, owner)
    }

    fn evaluate_output_in(
        &self,
        context: EvaluationContext<'_>,
        output: &Option<Value>,
        description: impl Display,
    ) -> Result<Value, String> {
        match output {
            Some(value) => self.evaluate_with(context, description, value),
            None => Ok(context.input.clone()),
        }
    }

    fn evaluate_assign_in(
        &self,
        context: EvaluationContext<'_>,
        assign: &Option<AssignObject>,
        owner: impl Display,
    ) -> Result<Option<Map<String, Value>>, String> {
        let Some(assign) = assign else {
            return Ok(None);
        };
        let mut assigned = Map::with_capacity(assign.0.len());
        for (name, value) in &assign.0 {
            let description = format!("{owner} for the variable {name:?}");
            let value = self.evaluate_with(context, description, value)?;
            assigned.insert(name.clone(), value);
        }
        Ok(Some(assigned))
    }
}
