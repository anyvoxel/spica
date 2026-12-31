use serde::{Deserialize, Serialize};

use crate::object::{NoOwner, ObjectKind, ObjectKindMarker, ObjectMeta};

/// The [`ObjectKindMarker`] tying a [`Flow`]'s meta to [`ObjectKind::Flow`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FlowKind;

impl ObjectKindMarker for FlowKind {
    const KIND: ObjectKind = ObjectKind::Flow;
    type OwnedBy = NoOwner;
}

/// A Flow: the definition layer's named entity (§5.2), which points at the version it currently runs.
///
/// Its spec is empty because a caller chooses nothing about it beyond its name: what it contains is the set
/// of versions published to it. The pointer to the live version is therefore status — the engine's record of
/// what the flow points at — and it moves in the same batch that appends the version it names, so a flow
/// never names a version that does not exist.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct Flow {
    #[bilrost(1)]
    pub meta: ObjectMeta<FlowKind>,
    #[bilrost(2)]
    pub spec: FlowSpec,
    #[bilrost(3)]
    pub status: FlowStatus,
}

/// What a caller chooses about a Flow. Nothing yet: keeping the field means every mutable object splits the
/// caller's intent from the engine's observation the same way, so a choice added later has a place to land.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct FlowSpec {}

/// What the engine has recorded about the Flow: the version it points at.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct FlowStatus {
    #[bilrost(1)]
    pub latest_version: u64,
}
