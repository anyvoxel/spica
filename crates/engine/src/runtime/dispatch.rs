use crate::request::Request;
use crate::runtime::Enqueuer;
use spica_protocol::Event;

/// Turns what arrives into the work it calls for: it decides whether an arrival is its business and, if it
/// is, which task the queue gets.
///
/// Changes and requests arrive here by different routes (§5.3 items 1 and 2) but by the same decision. What
/// an arrival leads to travels with the task, never through a central switch, so a new kind of work is a
/// new dispatcher rather than another branch in one place.
pub trait TaskDispatcher: Send + Sync {
    /// Look at one committed change, and queue whatever work it calls for. A change that is none of this
    /// dispatcher's business queues nothing.
    fn changed(&self, event: &Event, queue: &Enqueuer);

    /// Look at one request a caller made, and queue whatever work answers it. A request that is none of
    /// this dispatcher's business queues nothing.
    ///
    /// The reply travels inside the request: a task that takes it copies that reply into a side effect on
    /// its session, so the chain answers only once the write is durable — or at once, when the request is
    /// refused. `true` means this dispatcher has taken the request, so the informer stops offering it;
    /// `false` means it is still nobody's.
    fn requested(&self, request: &Request, queue: &Enqueuer) -> bool;
}
