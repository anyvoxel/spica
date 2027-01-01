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
/// on (`current_activity`) and the scope that step reads (`spec.variables` overlaid with
/// `status.variables`), so a wake-up reads only that step.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct Fiber {
    #[bilrost(1)]
    pub meta: ObjectMeta<FiberKind>,
    #[bilrost(2)]
    pub spec: FiberSpec,
    #[bilrost(3)]
    pub status: FiberStatus,
}

impl Fiber {
    /// The variables the frame's states read: the snapshot it was created with, overlaid with the values its
    /// states updated since. The split keeps what the frame started with readable after `Assign` grows the
    /// scope.
    pub fn variables(&self) -> Map<String, Value> {
        let mut variables = self.spec.variables.clone();
        for (name, value) in &self.status.variables {
            variables.insert(name.clone(), value.clone());
        }
        variables
    }
}

/// What the frame is attached to and what it starts with.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct FiberSpec {
    /// The run this frame belongs to. Resolution is by uid, so a recreated run is not followed.
    #[bilrost(1)]
    pub execution: ObjectRef<ExecutionKind>,
    /// The input the frame's first step starts with: the run's input for a root frame, or the item or
    /// branch input a Map or Parallel step opened a child frame with.
    #[bilrost(tag(2), encoding(crate::bilrost_encoding::JsonValueEncoding))]
    pub input: Value,
    /// The variables in scope when the frame was created: what its states read before any `Assign` updates
    /// them. Updates the states make live in `status.variables`.
    #[serde(default)]
    #[bilrost(tag(3), encoding(crate::bilrost_encoding::JsonMapEncoding))]
    pub variables: Map<String, Value>,
    /// The position of this frame in the array its owner assembles. Recorded on the frame rather than
    /// derived from its name, so results stay ordered however the children are read back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[bilrost(4)]
    pub index: Option<u64>,

    /// The compiled entry state this frame starts at: the pinned machine's `start_at` for a root frame, or
    /// the item processor / branch state a Map or Parallel step opened a child frame at.
    #[bilrost(tag(5), encoding(crate::bilrost_encoding::StatePathEncoding))]
    pub start_at: StatePath,
    /// The owning state's attempt this frame belongs to. Frames from earlier attempts stay terminal and
    /// are excluded from the current attempt's results.
    #[serde(default)]
    #[bilrost(6)]
    pub attempt: u32,
    /// The stop this frame is under: the owning run or frame asked for it, or a look of the frame itself
    /// decided to terminate. An owner's request overwrites a self-issued cause; the frame's own reconcile
    /// carries it out.
    #[bilrost(7)]
    pub stop: Option<StopCause>,
}

impl FiberSpec {
    /// The spec of a run's root frame: the frame the run itself stands in, starting from the run's input at
    /// the pinned machine's entry state.
    pub fn root(execution: ObjectRef<ExecutionKind>, input: Value, start_at: StatePath) -> Self {
        Self {
            execution,
            input,
            variables: Map::new(),
            index: None,
            start_at,
            attempt: 0,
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

/// Where the frame stands: the state it reached, the step it points at, and what its states updated.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct FiberStatus {
    /// Where the frame is: running, stopping, or at an end.
    #[bilrost(oneof(1, 2, 3, 4, 5))]
    pub state: FiberState,
    /// The step the frame is waiting on, or `None` while it still has to activate its first one. It pins
    /// the Activity's uid, so a recreated Activity is caught instead of waited on.
    #[bilrost(6)]
    pub current_activity: Option<ObjectRef<ActivityKind>>,
    /// The variables the frame's states updated since it was created, merged over `spec.variables` when the
    /// next step is activated. Each frame carries updates here, so a nested frame's assignments stay its own.
    #[serde(default)]
    #[bilrost(tag(7), encoding(crate::bilrost_encoding::JsonMapEncoding))]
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

    /// A root frame names its run, starts from the run's input at its entry state, and carries no stop of
    /// its own until its run asks.
    #[test]
    fn a_root_spec_names_the_run_and_carries_no_stop() {
        let execution = ObjectRef::<ExecutionKind>::new(
            ObjectName::new("run-1").expect("the fixture name is valid"),
            ObjectUid::from(1u128),
        );
        let start_at = StatePath::root().state("Init");

        let spec = FiberSpec::root(execution, json!({"order": "a"}), start_at.clone());

        assert_eq!(spec.execution.into_raw().kind, ObjectKind::Execution);
        assert_eq!(spec.input, json!({"order": "a"}));
        assert_eq!(spec.start_at, start_at);
        assert!(spec.variables.is_empty());
        assert_eq!(spec.attempt, 0);
        assert!(spec.stop.is_none());
    }

    /// Fiber rows written before attempt tracking existed read as belonging to the initial attempt.
    #[test]
    fn a_fiber_spec_without_attempt_reads_as_zero() {
        let execution = ObjectRef::<ExecutionKind>::new(
            ObjectName::new("run-1").expect("the fixture name is valid"),
            ObjectUid::from(1u128),
        );
        let mut encoded =
            serde_json::to_value(FiberSpec::root(execution, Value::Null, StatePath::root()))
                .expect("the spec encodes");
        encoded
            .as_object_mut()
            .expect("the spec is an object")
            .remove("attempt");

        let spec: FiberSpec =
            serde_json::from_value(encoded).expect("a spec without attempt reads");

        assert_eq!(spec.attempt, 0);
    }

    /// The frame's scope is its creation variables overlaid with the values its states updated: a later
    /// update wins while variables never updated stay in scope.
    #[test]
    fn a_fiber_scope_overlays_updates_on_its_creation_variables() {
        let execution = ObjectRef::<ExecutionKind>::new(
            ObjectName::new("run-1").expect("the fixture name is valid"),
            ObjectUid::from(1u128),
        );
        let mut spec = FiberSpec::root(execution.clone(), Value::Null, StatePath::root());
        spec.variables.insert("memo".to_string(), json!("initial"));
        spec.variables.insert("keep".to_string(), json!("kept"));
        let mut updates = Map::new();
        updates.insert("memo".to_string(), json!("updated"));
        let fiber = Fiber {
            meta: ObjectMeta::new(
                ObjectName::new("run-1").expect("the fixture name is valid"),
                ObjectUid::from(2u128),
                100,
                FiberOwner::Execution(execution),
            ),
            spec,
            status: FiberStatus {
                state: FiberState::Running,
                current_activity: None,
                variables: updates,
            },
        };

        let variables = fiber.variables();

        assert_eq!(variables.get("memo"), Some(&json!("updated")));
        assert_eq!(variables.get("keep"), Some(&json!("kept")));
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
