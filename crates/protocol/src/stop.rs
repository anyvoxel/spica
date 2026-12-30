//! Why an object is being stopped, and the engine's machine-readable reason for it.
//!
//! The owner records the stop it wants on the child's spec; the cause travels down the ownership chain
//! verbatim, so every object the stop reaches ends according to the same decision instead of inventing a
//! local reason.

use serde::{Deserialize, Serialize};

/// The stop an owner asks of the objects it owns.
#[derive(
    Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, bilrost::Oneof, bilrost::Message,
)]
#[serde(rename_all = "snake_case")]
pub enum StopCause {
    /// The caller asked; the affected subtree ends `Cancelled`.
    #[default]
    Cancel,
    /// The engine decided the affected subtree cannot go on; it ends `Terminated`, carrying the reason.
    #[bilrost(1)]
    Terminate(Termination),
}

/// Why the engine stops an object.
///
/// `code` is what the engine and a caller branch on; `reason` is for people to read and travels with the
/// terminal `Terminated` state.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct Termination {
    #[bilrost(1)]
    pub code: TerminationCode,
    #[bilrost(2)]
    pub reason: String,
}

impl Termination {
    /// A run the engine cannot reconcile: a definition it cannot run, a row that vanished or was recreated,
    /// or a step the frame cannot follow. The reason names the exact case.
    pub fn inconsistent(reason: impl Into<String>) -> Self {
        Self {
            code: TerminationCode::Inconsistent,
            reason: reason.into(),
        }
    }

    /// A deadline the run or one of its steps was given passed.
    pub fn timeout(reason: impl Into<String>) -> Self {
        Self {
            code: TerminationCode::Timeout,
            reason: reason.into(),
        }
    }

    /// An ancestor no longer needs this subtree and is cleaning it up.
    pub fn cleanup(reason: impl Into<String>) -> Self {
        Self {
            code: TerminationCode::Cleanup,
            reason: reason.into(),
        }
    }
}

/// The kinds of engine-decided stop the protocol can express.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TerminationCode {
    /// A deadline the run or one of its steps was given passed.
    #[default]
    Timeout,
    /// The recorded state cannot be reconciled. See [`Termination::inconsistent`].
    Inconsistent,
    /// An ancestor no longer needs this subtree and is cleaning it up. See [`Termination::cleanup`].
    Cleanup,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The kind is what a machine branches on, so a termination round-trips with it intact; the reason
    /// rides along for people.
    #[test]
    fn a_termination_round_trips_with_its_code_and_reason() {
        let cause = StopCause::Terminate(Termination {
            code: TerminationCode::Timeout,
            reason: "the run exceeded its deadline".to_string(),
        });

        let encoded = serde_json::to_string(&cause).expect("the cause encodes");
        assert_eq!(
            encoded,
            r#"{"terminate":{"code":"timeout","reason":"the run exceeded its deadline"}}"#
        );
        assert_eq!(
            serde_json::from_str::<StopCause>(&encoded).expect("the cause decodes"),
            cause
        );
    }

    /// A caller's cancel carries no engine reason: it is a different decision, not a termination to explain.
    #[test]
    fn a_cancel_round_trips_without_a_termination() {
        let cause = StopCause::Cancel;

        let encoded = serde_json::to_string(&cause).expect("the cause encodes");
        assert_eq!(encoded, r#""cancel""#);
        assert_eq!(
            serde_json::from_str::<StopCause>(&encoded).expect("the cause decodes"),
            cause
        );
    }

    #[test]
    fn a_cleanup_termination_has_its_own_code() {
        let termination = Termination::cleanup("the Map exceeded its tolerated failures");

        assert_eq!(termination.code, TerminationCode::Cleanup);
        assert_eq!(
            termination.reason,
            "the Map exceeded its tolerated failures"
        );
    }

    /// Every failure path this stage can reach lands in the same bucket; the reason is what tells them apart.
    #[test]
    fn an_inconsistency_carries_the_reason_that_names_it() {
        let termination = Termination::inconsistent("the pinned version was recreated");

        assert_eq!(termination.code, TerminationCode::Inconsistent);
        assert_eq!(termination.reason, "the pinned version was recreated");
    }
}
