use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::object::{ObjectKey, ObjectKind, ObjectMeta, ObjectName};

/// One state activated by an Execution (§5.2): the unit a run makes progress through.
///
/// The row carries `input` and `output` because those are the state's data boundary: the Execution hands
/// its input in at activation, and what the state produced is what the Execution reads back out.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Activity {
    pub meta: ObjectMeta,
    /// The state this Activity runs. It is a state-machine state name, not a label, so it may contain any
    /// character.
    pub state: String,
    pub status: ActivityStatus,
    /// The input snapshot it was started with, taken from its Execution.
    pub input: Value,
    pub output: Option<Value>,
    /// Why it failed; only a `Failed` Activity carries one.
    pub reason: Option<String>,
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

/// Where an Activity stands. `Running` reaches one terminal state once.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ActivityStatus {
    Running,
    Completed,
    Failed,
}
