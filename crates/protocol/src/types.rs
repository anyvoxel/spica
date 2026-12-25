use serde::{Deserialize, Serialize};

use crate::object::Object;

/// Whether an event brought its object into existence, updated a row that already existed, or removed
/// one. Folding a create or an update is an upsert; a delete removes the row it names. The distinction
/// is what a dispatcher sees, and what a restart's synthetic events are labelled with.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChangeKind {
    Created,
    Modified,
    Deleted,
}

/// One durable state change. It carries the **full post-change value** of its object, so folding a
/// batch never has to reconstruct a field from an earlier event; a delete carries the row it removed.
///
/// The timestamp is when this change happened, and the object's `updated_at` is stamped from it so the
/// snapshot and the event always agree.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    pub kind: ChangeKind,
    pub object: Object,
    pub timestamp: i64,
}

impl Event {
    pub fn created(object: impl Into<Object>, timestamp: i64) -> Self {
        Self::new(ChangeKind::Created, object, timestamp)
    }

    pub fn modified(object: impl Into<Object>, timestamp: i64) -> Self {
        Self::new(ChangeKind::Modified, object, timestamp)
    }

    pub fn deleted(object: impl Into<Object>, timestamp: i64) -> Self {
        Self::new(ChangeKind::Deleted, object, timestamp)
    }

    fn new(kind: ChangeKind, object: impl Into<Object>, timestamp: i64) -> Self {
        let mut object = object.into();
        object.set_updated_at(timestamp);
        Self {
            kind,
            object,
            timestamp,
        }
    }
}

/// The events produced by one state boundary, appended as a **single log entry**.
///
/// The batch is the unit of atomicity: its entry is appended before the projection transaction
/// commits, so a crash can never leave half a boundary visible (§5.3).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Batch {
    events: Vec<Event>,
}

impl Batch {
    pub fn new(events: Vec<Event>) -> Self {
        Self { events }
    }

    pub fn events(&self) -> &[Event] {
        &self.events
    }
}
