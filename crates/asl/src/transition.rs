use serde::{Deserialize, Serialize};

/// Where a state that does not end the execution on its own goes once it finishes: exactly one of
/// `Next` (the state to run next) or `End: true` (the path ends successfully).
///
/// ASL spells these as two sibling fields, so a lenient parse would admit a state that names both
/// or neither. Making the pair one value keeps that shape unrepresentable: the definition is
/// rejected where it is read, and a reconciler never has to decide what an invalid pair means.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "TransitionRepr", into = "TransitionRepr")]
pub enum Transition {
    /// The state that runs next.
    Next(String),
    /// Nothing follows this state: the execution ends successfully.
    End,
}

/// The wire form of `Transition`, kept private so only the enum reaches consumers. `TryFrom`
/// enforces that exactly one field is set.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct TransitionRepr {
    #[serde(skip_serializing_if = "Option::is_none")]
    next: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    end: Option<bool>,
}

impl TryFrom<TransitionRepr> for Transition {
    type Error = &'static str;

    fn try_from(repr: TransitionRepr) -> Result<Self, Self::Error> {
        match (repr.next, repr.end) {
            (Some(next), None) => Ok(Self::Next(next)),
            (None, Some(true)) => Ok(Self::End),
            _ => Err("a state must name exactly one of Next or End: true"),
        }
    }
}

impl From<Transition> for TransitionRepr {
    fn from(transition: Transition) -> Self {
        match transition {
            Transition::Next(next) => Self {
                next: Some(next),
                end: None,
            },
            Transition::End => Self {
                next: None,
                end: Some(true),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Transition;

    fn parse(json: &str) -> Result<Transition, serde_json::Error> {
        serde_json::from_str(json)
    }

    #[test]
    fn next_and_end_each_parse_into_a_transition() {
        assert_eq!(
            parse(r#"{"Next":"After"}"#).unwrap(),
            Transition::Next("After".into())
        );
        assert_eq!(parse(r#"{"End":true}"#).unwrap(), Transition::End);
    }

    #[test]
    fn a_definition_must_name_exactly_one_of_next_and_end() {
        for json in [
            r#"{}"#,
            r#"{"Next":"After","End":true}"#,
            r#"{"End":false}"#,
        ] {
            let error = parse(json).expect_err("the pair is not exactly one of Next or End");
            assert!(
                error
                    .to_string()
                    .contains("exactly one of Next or End: true"),
                "the error states the rule for {json}: {error}"
            );
        }
    }

    #[test]
    fn a_transition_round_trips_through_its_wire_form() {
        for (transition, json) in [
            (Transition::Next("After".into()), r#"{"Next":"After"}"#),
            (Transition::End, r#"{"End":true}"#),
        ] {
            assert_eq!(serde_json::to_string(&transition).unwrap(), json);
            assert_eq!(parse(json).unwrap(), transition);
        }
    }

    #[test]
    fn a_transition_rejects_an_unknown_field() {
        let error = parse(r#"{"Nxt":"After"}"#).expect_err("Nxt is not a known field");
        assert!(
            error.to_string().contains("unknown field `Nxt`"),
            "the error names the field: {error}"
        );
    }
}
