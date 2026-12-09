use crate::runtime::Task;
use crate::types::Event;

/// Watches committed changes and turns the ones it cares about into work (§5.3 item 1).
///
/// A reconciler has two duties and this trait is the first: decide whether a change concerns it. The
/// second is the reconcile itself, and it travels with the [`Task`] the reconciler returns — so what a
/// change leads to lives with the reconciler that knows the object, never in a central switch.
pub trait Reconciler: Send + Sync {
    /// `None` means this change is none of my business. `Some(task)` asks for exactly one look at the
    /// object that task names.
    fn changed(&self, event: &Event) -> Option<Box<dyn Task>>;
}
