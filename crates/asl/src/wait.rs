use serde::{Deserialize, Serialize};

use crate::{
    AssignObject, Transition,
    utils::{IntOrExpr, JsonataExpr, parse_int_or_expr},
};

/// The value of a `Wait` state's `Seconds` field in the JSONata-only subset.
///
/// Per the spec, a JSONata Wait State MAY specify either:
/// - a non-negative integer literal, or
/// - a JSONata string whose evaluated value must be a non-negative integer.
pub type WaitSeconds = IntOrExpr;

fn deserialize_wait_seconds_option<'de, D>(deserializer: D) -> Result<Option<WaitSeconds>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<serde_json::Value>::deserialize(deserializer)?;
    match value {
        Some(value) => parse_int_or_expr(value, "Seconds").map(Some),
        None => Ok(None),
    }
}

/// The value of a `Wait` state's `Timestamp` field in the JSONata-only subset.
///
/// Per the spec, a JSONata Wait State MAY specify either:
/// - a string literal containing a valid timestamp, or
/// - a JSONata string whose evaluated value must be a string containing a valid timestamp.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum WaitTimestamp {
    Literal(String),
    Expr(JsonataExpr),
}

impl<'de> Deserialize<'de> for WaitTimestamp {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        match JsonataExpr::parse::<D::Error>(s.clone(), "Timestamp") {
            Ok(expr) => Ok(WaitTimestamp::Expr(expr)),
            Err(_) => Ok(WaitTimestamp::Literal(s)),
        }
    }
}

/// How a `Wait` state measures its delay: exactly one of `Seconds` (relative to the state's start)
/// or `Timestamp` (an absolute instant).
///
/// ASL spells these as two sibling fields, so a lenient parse would admit a wait that names both
/// or neither. One value keeps that shape unrepresentable: the definition fails where it is read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "WaitDelayRepr", into = "WaitDelayRepr")]
pub enum WaitDelay {
    /// Wait this many seconds from when the state begins.
    Seconds(WaitSeconds),
    /// Wait until this absolute instant.
    Timestamp(WaitTimestamp),
}

/// The wire form of `WaitDelay`, kept private so only the enum reaches consumers. `TryFrom`
/// enforces that exactly one field is set.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct WaitDelayRepr {
    #[serde(
        default,
        deserialize_with = "deserialize_wait_seconds_option",
        skip_serializing_if = "Option::is_none"
    )]
    seconds: Option<WaitSeconds>,
    #[serde(skip_serializing_if = "Option::is_none")]
    timestamp: Option<WaitTimestamp>,
}

impl TryFrom<WaitDelayRepr> for WaitDelay {
    type Error = &'static str;

    fn try_from(repr: WaitDelayRepr) -> Result<Self, Self::Error> {
        match (repr.seconds, repr.timestamp) {
            (Some(seconds), None) => Ok(Self::Seconds(seconds)),
            (None, Some(timestamp)) => Ok(Self::Timestamp(timestamp)),
            _ => Err("a Wait state must name exactly one of Seconds or Timestamp"),
        }
    }
}

impl From<WaitDelay> for WaitDelayRepr {
    fn from(delay: WaitDelay) -> Self {
        match delay {
            WaitDelay::Seconds(seconds) => Self {
                seconds: Some(seconds),
                timestamp: None,
            },
            WaitDelay::Timestamp(timestamp) => Self {
                seconds: None,
                timestamp: Some(timestamp),
            },
        }
    }
}

/// A `Wait` state (`"Type": "Wait"`) delays the state machine from continuing for a specified
/// time. The wait can be relative (a number of seconds from when the state begins) or absolute
/// (a timestamp). Exactly one of `seconds` or `timestamp` must be specified; both accept JSONata
/// expressions.
///
/// See:
/// - https://docs.aws.amazon.com/step-functions/latest/dg/state-wait.html
/// - https://states-language.net/spec.html#wait-state
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WaitState {
    /// Optional. A human-readable description of the state.
    #[serde(rename = "Comment", skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,

    /// Optional. Used to specify and transform output from the state. When specified, the value
    /// overrides the state output default. Accepts any JSON value; strings surrounded by
    /// `{% %}` are evaluated as JSONata.
    #[serde(rename = "Output", skip_serializing_if = "Option::is_none")]
    pub output: Option<serde_json::Value>,

    /// Optional. A collection of key-value pairs to assign data to variables. Any string value
    /// surrounded by `{% %}` is evaluated as JSONata.
    #[serde(rename = "Assign", skip_serializing_if = "Option::is_none")]
    pub assign: Option<AssignObject>,

    /// Required. Where the run goes when the wait ends: `Next` (a state name) or `End: true`
    /// (the execution ends).
    #[serde(flatten)]
    pub transition: Transition,

    /// Required. How long to wait before continuing: `Seconds` (a relative delay) or `Timestamp`
    /// (an absolute instant). Both accept JSONata expressions.
    #[serde(flatten)]
    pub delay: WaitDelay,
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use crate::{JsonataExpr, State, Transition, WaitDelay, WaitSeconds, WaitTimestamp};

    #[test]
    fn test_wait_state_seconds() -> Result<(), Box<dyn Error>> {
        // A 10-second delay before transitioning to `NextState`.
        let content = r#"{
          "Type": "Wait",
          "Seconds": 10,
          "Next": "NextState"
        }"#;

        let value = serde_json::from_str::<State>(content)?;
        let State::Wait(ref wait) = value else {
            panic!("expected Wait state, got {:?}", value);
        };

        assert_eq!(wait.delay, WaitDelay::Seconds(WaitSeconds::Int(10)));
        assert_eq!(wait.transition, Transition::Next("NextState".to_string()));

        // Round-trip.
        let reserialized = serde_json::to_string(&value)?;
        assert!(reserialized.contains(r#""Seconds":10"#));
        assert!(reserialized.contains(r#""Next":"NextState""#));
        let reparsed: State = serde_json::from_str(&reserialized)?;
        assert_eq!(value, reparsed);

        Ok(())
    }

    #[test]
    fn test_wait_state_seconds_jsonata_expr() -> Result<(), Box<dyn Error>> {
        // A JSONata Wait State may specify a JSONata string for `Seconds` whose value, when
        // evaluated, must be a non-negative integer.
        let content = r#"{
          "Type": "Wait",
          "Seconds": "{% $states.input.delaySeconds %}",
          "Next": "NextState"
        }"#;

        let value = serde_json::from_str::<State>(content)?;
        let State::Wait(ref wait) = value else {
            panic!("expected Wait state, got {:?}", value);
        };

        assert_eq!(
            wait.delay,
            WaitDelay::Seconds(WaitSeconds::Expr(
                JsonataExpr::new("{% $states.input.delaySeconds %}").unwrap()
            ))
        );
        assert_eq!(wait.transition, Transition::Next("NextState".to_string()));

        // Round-trip.
        let reserialized = serde_json::to_string(&value)?;
        let reparsed: State = serde_json::from_str(&reserialized)?;
        assert_eq!(value, reparsed);

        Ok(())
    }

    #[test]
    fn test_wait_state_timestamp() -> Result<(), Box<dyn Error>> {
        // Waits until the absolute time March 14, 2016, 1:59 AM UTC.
        let content = r#"{
          "Type": "Wait",
          "Timestamp": "2016-03-14T01:59:00Z",
          "Next": "NextState"
        }"#;

        let value = serde_json::from_str::<State>(content)?;
        let State::Wait(ref wait) = value else {
            panic!("expected Wait state, got {:?}", value);
        };

        assert_eq!(
            wait.delay,
            WaitDelay::Timestamp(WaitTimestamp::Literal("2016-03-14T01:59:00Z".to_string()))
        );
        assert_eq!(wait.transition, Transition::Next("NextState".to_string()));

        // Round-trip.
        let reserialized = serde_json::to_string(&value)?;
        assert!(reserialized.contains(r#""Timestamp":"2016-03-14T01:59:00Z""#));
        let reparsed: State = serde_json::from_str(&reserialized)?;
        assert_eq!(value, reparsed);

        Ok(())
    }

    #[test]
    fn test_wait_state_rejects_non_jsonata_seconds_string() {
        let content = r#"{
          "Type": "Wait",
          "Seconds": "ten",
          "Next": "NextState"
        }"#;

        let err = serde_json::from_str::<State>(content).expect_err("expected parse failure");
        assert!(
            err.to_string()
                .contains("Seconds string must be a JSONata expression wrapped in {% %}"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_wait_state_rejects_both_or_neither_deadline() {
        for content in [
            r#"{"Type":"Wait","Next":"NextState"}"#,
            r#"{"Type":"Wait","Seconds":1,"Timestamp":"2016-03-14T01:59:00Z","Next":"NextState"}"#,
        ] {
            let err = serde_json::from_str::<State>(content).expect_err("expected parse failure");
            assert!(
                err.to_string()
                    .contains("exactly one of Seconds or Timestamp"),
                "unexpected error for {content}: {err}"
            );
        }
    }

    #[test]
    fn test_wait_state_assign_jsonata() -> Result<(), Box<dyn Error>> {
        // In JSONata states the wait time fields accept JSONata expressions directly, so
        // `Timestamp` reads the absolute wait time from the state input.
        let content = r#"{
          "Type": "Wait",
          "Timestamp": "{% $states.input.expirydate %}",
          "Next": "NextState"
        }"#;

        let value = serde_json::from_str::<State>(content)?;
        let State::Wait(ref wait) = value else {
            panic!("expected Wait state, got {:?}", value);
        };

        assert_eq!(wait.transition, Transition::Next("NextState".to_string()));
        assert_eq!(
            wait.delay,
            WaitDelay::Timestamp(WaitTimestamp::Expr(
                JsonataExpr::new("{% $states.input.expirydate %}").unwrap()
            ))
        );

        // Round-trip: the JSONata Timestamp expression must be preserved.
        let reserialized = serde_json::to_string(&value)?;
        let reparsed: State = serde_json::from_str(&reserialized)?;
        assert_eq!(value, reparsed);

        Ok(())
    }
}
