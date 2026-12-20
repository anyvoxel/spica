use serde::{Deserialize, Serialize};

use crate::{AssignObject, Transition};

/// A `Pass` state (`"Type": "Pass"`) passes its input to its output without performing work.
/// `Pass` states are useful when constructing and debugging state machines, and can also be
/// used to transform JSON state input using JSONata before passing it to the next state.
///
/// See:
/// - https://docs.aws.amazon.com/step-functions/latest/dg/state-pass.html
/// - https://states-language.net/spec.html#pass-state
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PassState {
    /// Optional. A human-readable description of the state.
    #[serde(rename = "Comment", skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,

    /// Optional. Used to specify and transform output from the state. When specified, the value
    /// overrides the state output default. Accepts any JSON value (object, array, string,
    /// number, boolean, null); strings surrounded by `{% %}` (and values inside objects/arrays)
    /// are evaluated as JSONata.
    #[serde(rename = "Output", skip_serializing_if = "Option::is_none")]
    pub output: Option<serde_json::Value>,

    /// Optional. A collection of key-value pairs to assign data to variables. Any string value
    /// surrounded by `{% %}` is evaluated as JSONata.
    #[serde(rename = "Assign", skip_serializing_if = "Option::is_none")]
    pub assign: Option<AssignObject>,

    /// Required. Where the run goes when the state finishes: `Next` (a state name) or
    /// `End: true` (the execution ends).
    #[serde(flatten)]
    pub transition: Transition,
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use crate::{AssignObject, State, Transition};

    fn assign(v: serde_json::Value) -> Option<AssignObject> {
        Some(AssignObject(
            v.as_object().expect("assign must be object").clone(),
        ))
    }

    #[test]
    fn test_pass_state_assign_jsonata() -> Result<(), Box<dyn Error>> {
        // JSONata example: assigns a `coords` variable whose `additional` field is a JSONata
        // expression that conditionally pulls `moreData` from the state input, then transitions
        // to the `End` state via `Next`.
        let content = r#"{
          "Type": "Pass",
          "Assign": {
            "coords": {
              "x-datum": 0.381018,
              "y-datum": 622.2269926397355,
              "additional": "{% $exists($states.input.moreData) ? $states.input.moreData : {} %}"
            }
          },
          "Next": "End"
        }"#;

        let value = serde_json::from_str::<State>(content)?;
        let State::Pass(ref pass) = value else {
            panic!("expected Pass state, got {:?}", value);
        };

        assert_eq!(pass.transition, Transition::Next("End".to_string()));
        assert_eq!(
            pass.assign,
            assign(serde_json::json!({
                "coords": {
                    "x-datum": 0.381018,
                    "y-datum": 622.2269926397355,
                    "additional": "{% $exists($states.input.moreData) ? $states.input.moreData : {} %}"
                }
            }))
        );

        // Round-trip: the JSONata Assign must be preserved.
        let reserialized = serde_json::to_string(&value)?;
        let reparsed: State = serde_json::from_str(&reserialized)?;
        assert_eq!(value, reparsed);

        Ok(())
    }

    #[test]
    fn test_pass_state_output_jsonata() -> Result<(), Box<dyn Error>> {
        // JSONata example: injects fixed coordinate data via `Output` (replacing the prior
        // JSONPath `Result` + `ResultPath` combination) and terminates with `End`.
        let content = r#"{
          "Type": "Pass",
          "Output": {
            "coords": {
              "x-datum": 0.381018,
              "y-datum": 622.2269926397355
            }
          },
          "End": true
        }"#;

        let value = serde_json::from_str::<State>(content)?;
        let State::Pass(pass) = value else {
            panic!("expected Pass state, got {:?}", value);
        };

        assert_eq!(pass.comment, None);
        assert_eq!(pass.transition, Transition::End);
        assert_eq!(
            pass.output,
            Some(serde_json::json!({
                "coords": {
                    "x-datum": 0.381018,
                    "y-datum": 622.2269926397355
                }
            }))
        );

        // Round-trip.
        let reserialized = serde_json::to_string(&State::Pass(pass))?;
        assert!(reserialized.contains(r#""End":true"#));

        Ok(())
    }

    #[test]
    fn test_pass_state_rejects_an_unknown_field() {
        // The flattened transition must not loosen `deny_unknown_fields` for the rest of the state.
        let content = r#"{"Type":"Pass","Next":"After","Nxt":"After"}"#;

        let err = serde_json::from_str::<State>(content).expect_err("Nxt is not a state field");

        assert!(err.to_string().contains("unknown field `Nxt`"), "{err}");
    }
}
