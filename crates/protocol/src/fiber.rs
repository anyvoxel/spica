use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use spica_asl::StatePath;

use crate::activity::ActivityKind;
use crate::execution::{ExecutionKind, ExecutionState};
use crate::object::{
    ObjectKind, ObjectKindMarker, ObjectMeta, ObjectRef, OwnerKindMarker, RawObjectRef,
};
use crate::stop::StopCause;

/// The [`ObjectKindMarker`] tying a [`Fiber`]'s meta to [`ObjectKind::Fiber`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FiberKind;

impl ObjectKindMarker for FiberKind {
    const KIND: ObjectKind = ObjectKind::Fiber;
    type OwnedBy = FiberOwner;
}

/// What may own a Fiber: the Execution of a root frame, or the Activity that opened a child frame.
///
/// A frame's opening context is either the run itself or a Map/Parallel step, and the owner slot carries
/// which one it was so the frame is read back under the parent that created it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FiberOwner {
    Execution(ObjectRef<ExecutionKind>),
    Activity(ObjectRef<ActivityKind>),
}

impl OwnerKindMarker for FiberOwner {}

impl Serialize for FiberOwner {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Execution(owner) => owner.serialize(serializer),
            Self::Activity(owner) => owner.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for FiberOwner {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = RawObjectRef::deserialize(deserializer)?;
        match raw.kind {
            ObjectKind::Execution => ObjectRef::<ExecutionKind>::try_from(raw)
                .map(Self::Execution)
                .map_err(serde::de::Error::custom),
            ObjectKind::Activity => ObjectRef::<ActivityKind>::try_from(raw)
                .map(Self::Activity)
                .map_err(serde::de::Error::custom),
            other => Err(serde::de::Error::custom(format!(
                "a fiber is owned by an Execution or Activity, not a {other:?}"
            ))),
        }
    }
}

/// One control-flow frame of one Execution (§5.2).
///
/// A run is not re-derived from its definition each time it wakes: the frame records which step it waits
/// on (`current_activity`) and the scope that step reads (`variables`), so a wake-up reads only that step.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fiber {
    pub meta: ObjectMeta<FiberKind>,
    pub spec: FiberSpec,
    pub status: FiberStatus,
}

/// What the frame is attached to and what it starts with.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FiberSpec {
    /// The run this frame belongs to. Resolution is by uid, so a recreated run is not followed.
    pub execution: ObjectRef<ExecutionKind>,
    /// The input the frame's first step starts with. `None` means the run's own input: a child frame opened
    /// for a Map item overrides it with that item, so the same activation path serves a run and an item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,

    // TODO：不应该叫做 slot，我觉得叫做 index 是可以的，另外，这个怎么没有 variables？
    /// The position of this frame in the array its owner assembles. Recorded on the frame rather than
    /// derived from its name, so results stay ordered however the children are read back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<u64>,

    /// The compiled entry state of a child frame opened by a Map item or Parallel branch. A root frame
    /// leaves this unset and starts at the compiled machine's `start_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_at: Option<StatePath>,
    /// The stop this frame is under: the owning run or frame asked for it, or a look of the frame itself
    /// decided to terminate. An owner's request overwrites a self-issued cause; the frame's own reconcile
    /// carries it out.
    pub stop: Option<StopCause>,
}

impl FiberSpec {
    /// The spec of a run's root frame: the frame the run itself stands in.
    pub fn root(execution: ObjectRef<ExecutionKind>) -> Self {
        Self {
            execution,
            input: None,
            slot: None,
            start_at: None,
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
    pub current_activity: Option<ObjectRef<ActivityKind>>,
    /// The variables this frame's scope holds: what its states assigned so far.
    ///
    /// They live here rather than on the run so a nested frame can keep a scope of its own, and so a
    /// restart resumes with them: an Activity is given a copy at activation and hands back what it assigned
    /// on completion, which the frame merges here.
    pub variables: Map<String, Value>,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::execution::Completion;
    use crate::object::{ObjectKey, ObjectKind, ObjectName, ObjectUid};

    /// The root frame is addressed by the run's name: a run has one root, so no second name has to be
    /// chosen or kept in sync.
    #[test]
    fn a_root_fiber_is_addressed_by_the_run_it_frames() {
        let execution = ObjectName::new("run-1").expect("the fixture name is valid");

        let key = ObjectKey::new(ObjectKind::Fiber, execution.clone());

        assert_eq!(key.kind, ObjectKind::Fiber);
        assert_eq!(key.name, execution);
    }

    /// A root frame names its run and carries no stop of its own until its run asks.
    #[test]
    fn a_root_spec_names_the_run_and_carries_no_stop() {
        let execution = ObjectRef::<ExecutionKind>::new(
            ObjectName::new("run-1").expect("the fixture name is valid"),
            ObjectUid::from(1u128),
        );

        let spec = FiberSpec::root(execution);

        assert_eq!(spec.execution.into_raw().kind, ObjectKind::Execution);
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
