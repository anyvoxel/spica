use crate::request::Request;
use crate::runtime::Enqueuer;
use crate::types::Event;

/// Watches what arrives and turns the parts it cares about into work.
///
/// A reconciler has two duties and this trait is the first: decide whether something concerns it, and queue
/// the look that follows from it. The second — the reconcile itself — travels with the task it queues, so
/// what an arrival leads to lives with the reconciler that knows the object, never in a central switch.
///
/// Changes and requests arrive here by different routes (§5.3 items 1 and 2) but by the same decision:
/// what a change and a request have in common is that a reconciler answers "is this mine" in one place.
pub trait Reconciler: Send + Sync {
    /// Look at one committed change, and queue whatever work it calls for. A change that is none of this
    /// reconciler's business queues nothing.
    fn changed(&self, event: &Event, queue: &Enqueuer);

    /// Look at one request a caller made, and queue whatever work answers it. A request that is none of
    /// this reconciler's business queues nothing.
    ///
    /// The reply travels inside the request: a task that takes it copies that reply into a side effect on
    /// its session, so the chain answers only once the write is durable — or at once, when the request is
    /// refused. `true` means this reconciler has taken the request, so the informer stops offering it;
    /// `false` means it is still nobody's.
    fn requested(&self, request: &Request, queue: &Enqueuer) -> bool;
}
