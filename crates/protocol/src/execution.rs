use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::flow_version::FlowVersionKind;
use crate::object::{NoOwner, ObjectKind, ObjectKindMarker, ObjectMeta, ObjectRef};
use crate::stop::{StopCause, Termination};

/// The [`ObjectKindMarker`] tying an [`Execution`]'s meta to [`ObjectKind::Execution`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExecutionKind;

impl ObjectKindMarker for ExecutionKind {
    const KIND: ObjectKind = ObjectKind::Execution;
    type OwnedBy = NoOwner;
}

/// One run of one FlowVersion (§5.2).
///
/// The row is split the way every mutable object is: `spec` is what the caller asked for, `status` is what
/// the engine has recorded about the run. The spec refers to the version, not to the flow: a version's owner
/// already names its Flow and pins that incarnation, so storing the flow here too would give two places to
/// disagree about which definition this run executes.
///
/// Input is the run's data boundary on the way in, and the output on the way out: the input is what the first
/// Activity is started with, and the output is read back from the Activity that ended the run — a completed
/// run does not re-derive a result its last state already produced.
// TODO(execution): only Pass states run, and a run cannot revisit a state: loops, choices, retries are
// still absent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct Execution {
    #[bilrost(1)]
    pub meta: ObjectMeta<ExecutionKind>,
    #[bilrost(2)]
    pub spec: ExecutionSpec,
    #[bilrost(3)]
    pub status: ExecutionStatus,
}

/// What the caller asked this run to do: the definition it pins, the data it starts with, the limit it
/// must finish within, and the stop the caller or the engine has asked for.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct ExecutionSpec {
    #[bilrost(1)]
    pub flow_version: ObjectRef<FlowVersionKind>,
    #[bilrost(tag(2), encoding(crate::bilrost_encoding::JsonValueEncoding))]
    pub input: Value,
    /// The longest the run may take, snapshotted from the pinned version's definition. The engine derives
    /// the deadline from this and the run's creation time and records it in the run's status.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[bilrost(3)]
    pub timeout_seconds: Option<i64>,
    /// The stop this run was asked for. A request only records the intent; moving the run — and everything
    /// it owns — to its end is the run's own reconcile.
    #[bilrost(4)]
    pub stop: Option<StopCause>,
}

/// Where the engine has taken the run: one state, carrying the result that state reached.
///
/// The variables in scope are not here: they belong to the frame that holds the scope (see [`Fiber`]),
/// and the run reads its result from that frame when it converges.
///
/// [`Fiber`]: crate::fiber::Fiber
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct ExecutionStatus {
    #[bilrost(oneof(1, 2, 3, 4, 5))]
    pub state: ExecutionState,
    /// The instant the run must finish by, derived by the reconciler from the run's creation time and the
    /// limit its spec declared. Absent when there is no timeout, and before the first reconcile records it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[bilrost(6)]
    pub deadline: Option<i64>,
}

/// Where a run stands. A run only moves forward, and reaches exactly one terminal state.
///
/// `Completed` is the definition reaching its end, and the completion says what that end was: the run adopts
/// the definition's verdict rather than judging it. `Cancelled` is the caller's verdict and `Terminated` the
/// engine's — a run stopped by either never completes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, bilrost::Oneof)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ExecutionState {
    #[default]
    Running,
    /// The run accepted a cancel and is stopping its Activities: no new state is activated, and every
    /// running one is asked to stop. The run reaches `Cancelled` once none are left.
    #[bilrost(tag(1), message)]
    Cancelling,
    /// The run accepted a stop the engine decided and is stopping its Activities. It reaches `Terminated`
    /// once none are left, carrying the termination it was stopped by.
    #[bilrost(2)]
    Terminating { termination: Termination },
    #[bilrost(tag(3), message)]
    Cancelled,
    /// The definition reached its end; what it ended as is the run's result.
    #[bilrost(tag(4), encoding(crate::bilrost_encoding::CompletionEncoding))]
    Completed(Completion),
    #[bilrost(5)]
    Terminated { termination: Termination },
}

impl ExecutionState {
    /// A terminal state records an outcome and never moves again.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Cancelled | Self::Completed(_) | Self::Terminated { .. }
        )
    }
}

/// What a completed run ended as.
///
/// The two verdicts are the pair a step declares through [`Ending`](crate::activity::Ending), so a run and
/// the step that ended it never disagree about how the path ended; each variant carries the result because
/// the run is the row a caller reads it from.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Oneof)]
#[serde(rename_all = "snake_case")]
pub enum Completion {
    /// The definition ended normally; the result is what its last state produced.
    #[bilrost(tag(1), encoding(crate::bilrost_encoding::JsonValueEncoding))]
    Succeeded { output: Value },
    /// The definition ended as a failure, with the error a `Fail` state declared or one nothing caught.
    #[bilrost(tag(2), message)]
    Failed {
        error: Option<String>,
        cause: Option<String>,
    },
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::object::{ObjectName, ObjectUid};

    /// The run's timeout is part of its spec: present when the definition declared one, and omitted from
    /// the encoded row when it did not.
    #[test]
    fn a_run_spec_round_trips_its_timeout() {
        let base = ObjectName::new("orders").expect("a fixture flow name");
        let flow_version = ObjectRef::<FlowVersionKind>::new(
            ObjectName::generated_version(base.base(), 1),
            ObjectUid::from(1u128),
        );
        let spec = ExecutionSpec {
            flow_version,
            input: json!({}),
            timeout_seconds: Some(30),
            stop: None,
        };

        let encoded = serde_json::to_value(&spec).expect("the spec encodes");
        assert_eq!(encoded["timeout_seconds"], json!(30));
        assert_eq!(
            serde_json::from_value::<ExecutionSpec>(encoded).expect("the spec decodes"),
            spec
        );

        let unlimited = ExecutionSpec {
            timeout_seconds: None,
            ..spec
        };
        let encoded = serde_json::to_value(&unlimited).expect("the spec encodes");
        assert!(
            encoded.get("timeout_seconds").is_none(),
            "an absent timeout is omitted from the row"
        );
        assert_eq!(
            serde_json::from_value::<ExecutionSpec>(encoded).expect("the spec decodes"),
            unlimited
        );
    }

    /// The state says the definition ran to its end and the completion says what it produced, so a caller
    /// reads whether the run succeeded and its result from the one row.
    #[test]
    fn a_successful_run_completes_with_its_output() {
        let status = ExecutionStatus {
            state: ExecutionState::Completed(Completion::Succeeded {
                output: json!({"total": 3}),
            }),
            deadline: None,
        };

        let encoded = serde_json::to_value(&status).expect("the status encodes");
        assert_eq!(
            encoded,
            json!({
                "state": {
                    "state": "completed",
                    "succeeded": {"output": {"total": 3}}
                }
            })
        );
        assert_eq!(
            serde_json::from_value::<ExecutionStatus>(encoded).expect("the status decodes"),
            status
        );
        assert!(status.state.is_terminal());
    }

    /// A failed definition is a completed run: the failure is the definition's verdict, not a stop, so it
    /// travels inside the completion rather than as a state of its own.
    #[test]
    fn a_failed_definition_completes_the_run_as_a_failure() {
        let status = ExecutionStatus {
            state: ExecutionState::Completed(Completion::Failed {
                error: Some("ErrorA".to_string()),
                cause: Some("Invalid response.".to_string()),
            }),
            deadline: None,
        };

        let encoded = serde_json::to_value(&status).expect("the status encodes");
        assert_eq!(
            encoded,
            json!({
                "state": {
                    "state": "completed",
                    "failed": {
                        "error": "ErrorA",
                        "cause": "Invalid response."
                    }
                }
            })
        );
        assert_eq!(
            serde_json::from_value::<ExecutionStatus>(encoded).expect("the status decodes"),
            status
        );
        assert!(status.state.is_terminal());
    }
}
