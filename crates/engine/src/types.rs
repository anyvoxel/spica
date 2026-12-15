use crate::object::Object;

/// Whether an event brought its object into existence or updated a row that already existed. Folding
/// treats both as an upsert; the distinction is what a reconciler sees, and what a restart's
/// synthetic events are labelled with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChangeKind {
    Created,
    Modified,
}

/// One durable state change. It carries the **full post-change value** of its object, so folding a
/// batch is an upsert and replay never has to reconstruct a field from an earlier event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    pub kind: ChangeKind,
    pub object: Object,
}

impl Event {
    pub fn created(object: impl Into<Object>) -> Self {
        Self {
            kind: ChangeKind::Created,
            object: object.into(),
        }
    }

    pub fn modified(object: impl Into<Object>) -> Self {
        Self {
            kind: ChangeKind::Modified,
            object: object.into(),
        }
    }
}

/// The events produced by one state boundary, appended as a **single log entry**.
///
/// The batch is the unit of atomicity: its entry is appended before the projection transaction
/// commits, so a crash can never leave half a boundary visible (§5.3).
#[derive(Clone, Debug, PartialEq, Eq)]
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
