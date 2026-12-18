use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::object::{ObjectKey, ObjectKind, ObjectMeta, ObjectName};

/// One state activated by an Execution (§5.2): the unit a run makes progress through.
///
/// The row carries `input` and `output` because those are the state's data boundary: the Execution hands
/// its input in at activation, and what the state produced is what the Execution reads back out. `spec` is
/// what activation decided, `status` is what running the state recorded.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Activity {
    pub meta: ObjectMeta,
    pub spec: ActivitySpec,
    pub status: ActivityStatus,
}

/// What activating the state decided: which state of the pinned version runs, with what data, and whether
/// the run has asked it to stop.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivitySpec {
    /// The state this Activity runs. It is a state-machine state name, not a label, so it may contain any
    /// character.
    pub state: String,
    /// The input snapshot it was started with, taken from its Execution.
    pub input: Value,
    /// The owning Execution asked this Activity to stop. The Activity's own reconcile takes it to its end.
    pub cancel: bool,
}

/// Where the engine has taken the Activity: its phase, and the result it reached.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityStatus {
    pub phase: ActivityPhase,
    pub output: Option<Value>,
    /// Why it failed; only a `Failed` Activity carries one.
    pub reason: Option<String>,
}

/// Where an Activity stands. `Running` reaches one terminal phase once.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ActivityPhase {
    Running,
    /// The Activity accepted the stop it was asked for and is stopping: whatever the step has in flight is
    /// being ended, and the Activity records `Cancelled` once nothing is.
    Cancelling,
    Completed,
    Failed,
    Cancelled,
}

impl Activity {
    /// The address of the Activity running `state` for `execution`: `{execution}.{state}`.
    ///
    /// Unambiguous because an Execution name is a DNS-1123 label and therefore has no dot, so everything
    /// after the first one is the state — and the state is never split back out, since callers ask by the
    /// name they already hold.
    pub fn key(execution: &ObjectName, state: &str) -> ObjectKey {
        ObjectKey::new(
            ObjectKind::Activity,
            ObjectName::derived(format!("{execution}.{state}")),
        )
    }
}
