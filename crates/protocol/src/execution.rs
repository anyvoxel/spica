use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::object::{ObjectMeta, ObjectRef};

/// One run of one FlowVersion (§5.2).
///
/// The row refers to the version, not to the flow: a version's owner already names its Flow and pins that
/// incarnation, so storing the flow here too would give two places to disagree about which definition this
/// run executes.
///
/// Input and output are the run's own data boundary: the input is what the first Activity is started with,
/// and the output is read back from the Activity that ended the run — a completed run does not re-derive a
/// result its last state already produced.
// TODO(execution): a run ends when its first Activity does. Transitions through Next, cancellation,
// deletion and timeouts are still absent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Execution {
    pub meta: ObjectMeta,
    pub flow_version: ObjectRef,
    pub status: ExecutionStatus,
    pub input: Value,
    pub output: Option<Value>,
    /// Why it failed; only a `Failed` run carries one.
    pub reason: Option<String>,
}

/// Where a run stands. A run only moves forward: `Running` reaches one of the two terminal states once.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExecutionStatus {
    Running,
    Completed,
    Failed,
}
