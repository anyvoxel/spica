//! Evaluation of the JSONata expressions a state's data fields carry.
//!
//! ASL does not mark an expression by field name: any string wrapped in `{% %}` is one, wherever it sits
//! inside a value, and a string that is *only* an expression yields the expression's result rather than a
//! stringified one. So a field is evaluated by walking it, not by special-casing the field.
//!
//! `$states.input` is the state's input, as in Step Functions' JSONata mode, and a workflow variable is
//! referenced by its own name (`$order`), not through `$states`. A `Task` state's result is
//! `$states.result`. The input is also handed to the evaluator
//! as its data root, so plain paths (`order.total`) resolve the same way, which is what a JSONata author
//! expects from `$`.

use std::fmt;

use jsonata_core::evaluator::{Context, Evaluator};
use jsonata_core::parser;
use jsonata_core::value::JValue;
use serde_json::{Map, Value};

/// The data a state's expressions can read: its input, the variables in scope when it entered, the context
/// a field is evaluated under when it provides one, and — for expressions evaluated after work settled —
/// the result or caught error it settled with.
#[derive(Clone, Copy)]
pub struct EvaluationContext<'a> {
    pub input: &'a Value,
    pub variables: &'a Map<String, Value>,
    pub result: Option<&'a Value>,
    pub error_output: Option<&'a Value>,
    pub context: Option<&'a Value>,
}

/// An expression inside a value that could not be parsed or evaluated.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JsonataError {
    expression: String,
    message: String,
}

impl JsonataError {
    fn new(expression: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            expression: expression.into(),
            message: message.into(),
        }
    }

    /// The expression text as written, without the `{% %}` delimiters.
    pub fn expression(&self) -> &str {
        &self.expression
    }
}

impl fmt::Display for JsonataError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the JSONata expression {:?} could not be evaluated: {}",
            self.expression, self.message
        )
    }
}

impl std::error::Error for JsonataError {}

/// Evaluate every JSONata expression inside `value` against the context.
///
/// Strings that are not entirely an expression, and every other JSON kind, are returned unchanged; arrays
/// and objects are walked so an expression is found at any depth.
pub fn evaluate_value(
    value: &Value,
    context: EvaluationContext<'_>,
) -> Result<Value, JsonataError> {
    match value {
        Value::String(text) if is_jsonata_expr(text) => evaluate_expression(text, context),
        Value::Array(values) => values
            .iter()
            .map(|value| evaluate_value(value, context))
            .collect::<Result<_, _>>()
            .map(Value::Array),
        Value::Object(fields) => fields
            .iter()
            .map(|(name, value)| Ok((name.clone(), evaluate_value(value, context)?)))
            .collect::<Result<Map<_, _>, _>>()
            .map(Value::Object),
        _ => Ok(value.clone()),
    }
}

/// Evaluate one expression string. Its expression text is everything between the delimiters.
fn evaluate_expression(
    wrapped: &str,
    context: EvaluationContext<'_>,
) -> Result<Value, JsonataError> {
    let trimmed = wrapped.trim();
    // The delimiters are ASCII and were just checked, so these are character boundaries.
    let expression = trimmed[2..trimmed.len() - 2].trim();
    let ast = parser::parse(expression)
        .map_err(|error| JsonataError::new(expression, error.to_string()))?;
    let mut jsonata = Context::new();
    for (name, value) in context.variables {
        jsonata.bind(name.clone(), JValue::from(value.clone()));
    }
    // `$states` is reserved by ASL, so binding it last keeps a variable of that name from shadowing it.
    let mut states = serde_json::Map::new();
    states.insert("input".to_string(), context.input.clone());
    if let Some(result) = context.result {
        states.insert("result".to_string(), result.clone());
    }
    if let Some(error_output) = context.error_output {
        states.insert("errorOutput".to_string(), error_output.clone());
    }
    if let Some(context) = context.context {
        states.insert("context".to_string(), context.clone());
    }
    jsonata.bind("states".to_string(), JValue::from(Value::Object(states)));
    let result = Evaluator::with_context(jsonata)
        .evaluate(&ast, &JValue::from(context.input.clone()))
        .map_err(|error| JsonataError::new(expression, error.to_string()))?;
    Ok(Value::from(&result))
}

// TODO：这个看起来应该是 asl 中的一个领域知识，不应该直接放在这里？
/// Whether a string is entirely a JSONata expression. This is the whole grammar ASL gives the wrapper,
/// so the crate carries its own copy: it is not worth a dependency on the state model that also spells
/// the same rule.
fn is_jsonata_expr(value: &str) -> bool {
    let trimmed = value.trim();
    trimmed.starts_with("{%") && trimmed.ends_with("%}")
}

#[cfg(test)]
mod tests {
    use serde_json::{Map, Value, json};

    use super::{EvaluationContext, JsonataError, evaluate_value};

    /// Evaluate with nothing assigned, the shape most tests need.
    fn evaluate(value: &Value, input: &Value) -> Result<Value, JsonataError> {
        let variables = Map::new();
        evaluate_value(
            value,
            EvaluationContext {
                input,
                variables: &variables,
                result: None,
                error_output: None,
                context: None,
            },
        )
    }

    /// A value with no expressions is returned as it was: the engine only evaluates strings that are
    /// entirely an expression, so surrounding text keeps its meaning.
    #[test]
    fn a_value_without_expressions_is_unchanged() {
        let value = json!({
            "order": "a",
            "note": "total is {% $states.input.total %}",
            "unclosed": "{% $states.input.total",
            "count": 2,
        });
        assert_eq!(
            evaluate(&value, &json!({"total": 3})).expect("nothing to evaluate"),
            value
        );
    }

    /// A string that is exactly an expression yields the expression's result, not a string containing it.
    #[test]
    fn an_expression_string_yields_its_result() {
        assert_eq!(
            evaluate(&json!("{% $states.input.order %}"), &json!({"order": "a"}))
                .expect("the expression evaluates"),
            json!("a")
        );
    }

    /// Expressions are evaluated at any depth, and literals beside them are kept.
    #[test]
    fn expressions_are_evaluated_at_every_depth() {
        let value = json!({
            "kept": true,
            "order": "{% $states.input.order %}",
            "list": [1, "{% $states.input.total %}"],
            "nested": {"memo": "{% $states.input.order & \"-memo\" %}"},
        });
        assert_eq!(
            evaluate(&value, &json!({"order": "a", "total": 3})).expect("all expressions evaluate"),
            json!({
                "kept": true,
                "order": "a",
                "list": [1, 3.0],
                "nested": {"memo": "a-memo"},
            })
        );
    }

    /// A top-level expression may produce a whole object, which is how a state projects a new output.
    #[test]
    fn a_top_level_expression_may_produce_an_object() {
        assert_eq!(
            evaluate(
                &json!("{% {\"order\": $states.input.order, \"total\": $states.input.total} %}"),
                &json!({"order": "a", "total": 3}),
            )
            .expect("the expression evaluates"),
            json!({"order": "a", "total": 3.0})
        );
    }

    /// A workflow variable is bound by its own name, as ASL spells it, while `$states.input` stays the
    /// state's input.
    #[test]
    fn variables_are_referenced_by_name() {
        let input = json!({"order": "a"});
        let mut variables = Map::new();
        variables.insert("memo".to_string(), json!("memo-a"));

        assert_eq!(
            evaluate_value(
                &json!("{% $memo & \"-\" & $states.input.order %}"),
                EvaluationContext {
                    input: &input,
                    variables: &variables,
                    result: None,
                    error_output: None,
                    context: None,
                },
            )
            .expect("the expression evaluates"),
            json!("memo-a-a")
        );
    }

    /// A field that supplies a context object exposes it as `$states.context` without changing how the
    /// state input and variables are bound.
    #[test]
    fn a_supplied_context_is_bound_as_states_context() {
        let input = json!({"order": "a"});
        let mut variables = Map::new();
        variables.insert("tag".to_string(), json!("memo"));

        assert_eq!(
            evaluate_value(
                &json!({
                    "sku": "{% $states.context.Map.Item.Value.sku %}",
                    "matched": "{% $states.context.Map.Item.Index = 1 %}",
                    "label": "{% $tag & \"-\" & $states.input.order %}"
                }),
                EvaluationContext {
                    input: &input,
                    variables: &variables,
                    result: None,
                    error_output: None,
                    context: Some(&json!({
                        "Map": {"Item": {"Index": 1, "Value": {"sku": "B"}}}
                    })),
                },
            )
            .expect("the expression evaluates"),
            json!({"sku": "B", "matched": true, "label": "memo-a"})
        );
    }

    /// A caught failure is exposed as `$states.errorOutput` for catcher output and assignment expressions.
    #[test]
    fn error_output_is_bound_as_states_error_output() {
        let input = json!({"order": "a"});
        let variables = Map::new();
        let error_output = json!({"Error": "Boom", "Cause": "rejected"});

        assert_eq!(
            evaluate_value(
                &json!({
                    "error": "{% $states.errorOutput.Error %}",
                    "cause": "{% $states.errorOutput.Cause %}",
                    "order": "{% $states.input.order %}"
                }),
                EvaluationContext {
                    input: &input,
                    variables: &variables,
                    result: None,
                    error_output: Some(&error_output),
                    context: None,
                },
            )
            .expect("the expression evaluates"),
            json!({"error": "Boom", "cause": "rejected", "order": "a"})
        );
    }

    /// `$states` is reserved: a variable that happens to share the name cannot shadow the input.
    #[test]
    fn the_reserved_states_binding_wins_over_a_same_named_variable() {
        let input = json!({"order": "a"});
        let mut variables = Map::new();
        variables.insert(
            "states".to_string(),
            json!({"input": {"order": "shadowed"}}),
        );

        assert_eq!(
            evaluate_value(
                &json!("{% $states.input.order %}"),
                EvaluationContext {
                    input: &input,
                    variables: &variables,
                    result: None,
                    error_output: None,
                    context: None,
                },
            )
            .expect("the expression evaluates"),
            json!("a")
        );
    }

    #[test]
    fn a_syntax_error_names_the_expression() {
        let error =
            evaluate(&json!("{% 1 + %}"), &json!({})).expect_err("the expression does not parse");
        assert_eq!(error.expression(), "1 +");
        assert!(
            error.to_string().contains("1 +"),
            "the message names the expression: {error}"
        );
    }

    #[test]
    fn an_evaluation_error_names_the_expression() {
        let error = evaluate(&json!("{% $missingFunction() %}"), &json!({}))
            .expect_err("the expression does not evaluate");
        assert_eq!(error.expression(), "$missingFunction()");
    }
}
