use tracing::debug;

use crate::deps::Deps;
use crate::error::ExecutionError;
use crate::runtime::Task;
use crate::runtime::applier::{EventApplier, StagedEvents};

/// Run one task: stage what it writes, then hand that to the chain to commit.
///
/// Nothing comes back from here. Whether the work became durable is the applier's business, and the next
/// round of tasks arrives through the log, so a worker has nothing to return to whoever ran it (§5.3).
pub(crate) async fn run(
    task: &dyn Task,
    deps: &Deps,
    applier: &EventApplier,
) -> Result<(), ExecutionError> {
    let mut events = StagedEvents::default();
    task.reconcile(deps, &mut events).await?;
    if events.is_empty() {
        // A settle that keeps raising tasks must not append an entry that changes nothing, or the chain
        // would feed itself an unbounded tail of empty commits.
        debug!(name = task.name(), "nothing to write");
        return Ok(());
    }
    applier.commit(events.into_events()).await
}
