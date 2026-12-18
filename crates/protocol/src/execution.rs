use serde::{Deserialize, Serialize};
use serde_json::Value;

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
// TODO(execution): a run ends when its first Activity does. Transitions through Next and timeouts are
// still absent.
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

/// Where the engine has taken the run: its phase, and the result it reached.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionStatus {
    pub phase: ExecutionPhase,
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
