use async_trait::async_trait;

use spica_protocol::ObjectKey;

use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

/// One unit of work, bound to the dispatcher that raised it.
///
/// The executor never matches on a concrete task — §5.3 gives it a single call, `reconcile` — so a new
/// kind of work is a new task type with its own dispatcher, never another branch inside an executor.
#[async_trait]
pub trait Task: Send + Sync {
    /// The object this task targets. It is the scheduler's conflict key: two tasks naming the same
    /// object never run at once (§5.3 supplementary constraint 2).
    fn key(&self) -> &ObjectKey;

    /// Compute the next step from the object's current state and stage whatever it writes.
    ///
    /// Staging is all a task can do: it holds no log and no cursor, so the commit boundary stays with the
    /// chain, outside the code that decides where it goes.
    async fn reconcile(&self, ctx: &mut ReconcileCtx<'_>) -> Result<(), ExecutionError>;
}
