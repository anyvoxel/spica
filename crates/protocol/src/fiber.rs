use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::execution::ExecutionState;
use crate::object::{ObjectKey, ObjectKind, ObjectMeta, ObjectName, ObjectRef, ObjectUid};
use crate::stop::StopCause;

/// One control-flow frame of one Execution (§5.2).
///
/// A run is not re-derived from its definition each time it wakes: the frame records which step it waits
/// on (`current_activity`) and the scope that step reads (`variables`), so a wake-up reads only that step.
// TODO(fiber): `Parallel` will open child frames the way `Map` does, one per branch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fiber {
    pub meta: ObjectMeta,
    pub spec: FiberSpec,
    pub status: FiberStatus,
}

/// What the frame is attached to and where in the scope it stands.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FiberSpec {
    /// The run this frame belongs to. Resolution is by uid, so a recreated run is not followed.
    pub execution: ObjectRef,
    /// The JSON Pointer of the scope this frame holds. A root frame is `/root`; a nested frame extends its
    /// parent's path with the key it was entered under.
    pub scope_path: String,
    /// The input the frame's first step starts with. `None` means the run's own input: a child frame opened
    /// for a Map item overrides it with that item, so the same activation path serves a run and an item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
    /// The position of this frame in the array its owner assembles. Recorded on the frame rather than
    /// derived from its name, so results stay ordered however the children are read back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<u64>,
    /// The stop the owning run or frame asked for. The flag is recorded by the owner; the frame's own
    /// reconcile carries it out.
    pub stop: Option<StopCause>,
}

impl FiberSpec {
    /// The spec of a run's root frame: the frame the run itself stands in.
    pub fn root(execution: ObjectRef) -> Self {
        Self {
            execution,
            scope_path: "/root".to_string(),
            input: None,
            slot: None,
            stop: None,
        }
    }
}

/// The frame's state: the same vocabulary as the run it serves, named at the row that records it.
///
/// The frame is what actually moves a definition forward and the run converges by copying the frame's
/// terminal state, so a second enum would be a pure mapping that can drift. The alias keeps that intent at
/// the use site and leaves one place to turn into a distinct type if a frame ever needs a state a run does
/// not.
pub type FiberState = ExecutionState;

/// Where the frame stands: the state it reached, the step it points at, and the scope it holds.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FiberStatus {
    /// Where the frame is: running, stopping, or at an end.
    pub state: FiberState,
    /// The step the frame is waiting on, or `None` while it still has to activate its first one. It pins
    /// the Activity's uid, so a recreated Activity is caught instead of waited on.
    pub current_activity: Option<ObjectRef>,
    /// The variables this frame's scope holds: what its states assigned so far.
    ///
    /// They live here rather than on the run so a nested frame can keep a scope of its own, and so a
    /// restart resumes with them: an Activity is given a copy at activation and hands back what it assigned
    /// on completion, which the frame merges here.
    pub variables: Map<String, Value>,
}

impl Fiber {
    /// The root frame of a run is named after it, so its address is derived rather than chosen.
    pub fn key(execution: &ObjectName) -> ObjectKey {
        ObjectKey::new(ObjectKind::Fiber, execution.clone())
    }

    /// A frame opened inside `execution` by a Map or Parallel state: `{execution}.{uid}`.
    ///
    /// The frame's place in the tree lives in its owner reference, not in its name: nesting depth cannot
    /// make the address longer, and a parent is free to be recreated without invalidating the name.
    pub fn child_key(execution: &ObjectName, uid: &ObjectUid) -> ObjectKey {
        ObjectKey::new(
            ObjectKind::Fiber,
            ObjectName::derived(format!("{execution}.{uid}")),
        )
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::execution::Completion;
    use crate::object::ObjectUid;

    /// The root frame is addressed by the run's name: a run has one root, so no second name has to be
    /// chosen or kept in sync.
    #[test]
    fn a_root_fiber_is_addressed_by_the_run_it_frames() {
        let execution = ObjectName::new("run-1").expect("the fixture name is valid");

        let key = Fiber::key(&execution);

        assert_eq!(key.kind, ObjectKind::Fiber);
        assert_eq!(key.name, execution);
    }

    /// A root frame stands in `/root` and carries no stop of its own until its run asks.
    #[test]
    fn a_root_spec_names_the_run_and_its_scope() {
        let spec = FiberSpec::root(ObjectRef {
            kind: ObjectKind::Execution,
            name: ObjectName::new("run-1").expect("the fixture name is valid"),
            uid: ObjectUid::new(1),
        });

        assert_eq!(spec.scope_path, "/root");
        assert_eq!(spec.execution.kind, ObjectKind::Execution);
        assert!(spec.stop.is_none());
    }

    /// The frame's state is the run's own vocabulary, so a terminal frame records the same tag a run would —
    /// which is what lets the run converge by copying it.
    #[test]
    fn a_fiber_state_round_trips_as_the_runs_state() {
        let output = json!({"total": 3});
        let status = FiberStatus {
            state: FiberState::Completed(Completion::Succeeded {
                output: output.clone(),
            }),
            current_activity: None,
            variables: Map::new(),
        };

        let encoded = serde_json::to_value(&status).expect("the status encodes");
        assert_eq!(
            encoded["state"],
            serde_json::to_value(ExecutionState::Completed(Completion::Succeeded { output }))
                .expect("the state encodes")
        );
        assert_eq!(
            serde_json::from_value::<FiberStatus>(encoded).expect("the status decodes"),
            status
        );
    }
}
