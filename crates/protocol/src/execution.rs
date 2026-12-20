use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::object::{ObjectMeta, ObjectRef};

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
// TODO(execution): only Pass states run, and a run cannot revisit a state: loops, choices, retries and
// timeouts are still absent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Execution {
    pub meta: ObjectMeta,
    pub spec: ExecutionSpec,
    pub status: ExecutionStatus,
}

/// What the caller asked this run to do: the definition it pins, the data it starts with, and whether it
/// should be cancelled.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionSpec {
    pub flow_version: ObjectRef,
    pub input: Value,
    /// The caller asked the run to stop. A request only records the intent; moving the run to its end is the
    /// run's own reconcile.
    pub cancel: bool,
}

/// Where the engine has taken the run: its phase, the variables in scope, and the result it reached.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionStatus {
    pub phase: ExecutionPhase,
    /// The variables the run has assigned so far.
    ///
    /// They belong to the run rather than to the definition, and live here so a restart resumes with them:
    /// an Activity is given a copy at activation, and hands back what it assigned on completion, which the
    /// Execution merges here.
    #[serde(default)]
    pub variables: Map<String, Value>,
    pub output: Option<Value>,
    /// Why it failed; only a `Failed` run carries one.
    pub reason: Option<String>,
}

/// Where a run stands. A run only moves forward, and reaches exactly one terminal phase.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExecutionPhase {
    Running,
    /// The run accepted a cancel and is stopping its Activities: no new state is activated, and the
    /// running one is asked to stop, but not every one of them has reached its end yet.
    Cancelling,
    Cancelled,
    Completed,
    Failed,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A run written before variables existed reads with an empty scope rather than failing to load.
    #[test]
    fn an_execution_status_without_variables_has_an_empty_scope() {
        let status: ExecutionStatus = serde_json::from_value(serde_json::json!({
            "phase": "Running",
            "output": null,
            "reason": null
        }))
        .expect("an older row reads");

        assert!(status.variables.is_empty());
    }
}
