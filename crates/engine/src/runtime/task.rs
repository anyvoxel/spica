use async_trait::async_trait;

use crate::deps::Deps;
use crate::error::ExecutionError;
use crate::runtime::StagedEvents;

/// One unit of work, bound to the reconciler that raised it.
///
/// The worker never matches on a concrete task — §5.3 gives it a single call, `reconcile` — so a new
/// kind of work is a new task type with its own reconciler, never another branch inside a worker.
#[async_trait]
pub trait Task: Send + Sync {
    /// The object this task targets. It is the scheduler's conflict key: two tasks naming the same
    /// object never run at once (§5.3 supplementary constraint 2).
    fn name(&self) -> &str;

    /// Compute the next step from the object's current state and stage whatever it writes. Staging is
    /// all a task can do — it is given no transaction and no log — so the commit boundary stays with the
    /// chain, outside the code that decides.
    async fn reconcile(&self, deps: &Deps, events: &mut StagedEvents)
    -> Result<(), ExecutionError>;
}
