use async_trait::async_trait;
use tracing::debug;

use crate::counter::Counter;
use crate::deps::Deps;
use crate::error::ExecutionError;
use crate::reconcile::Reconciler;
use crate::runtime::{StagedEvents, Task};
use crate::types::Event;

/// Answers the request path of §5.3 item 2: an API/RPC/Callback request is mapped into a task bound to
/// this reconciler and enters the queue directly, bypassing the change side entirely.
///
/// Counting up and bringing an object into existence are different concerns, so they are different
/// reconcilers rather than one reconciler that branches on why it was called — creating is all this one
/// does, and it subscribes to nothing, because a request is not a change.
pub struct CreateRequestReconciler;

impl CreateRequestReconciler {
    /// Map a request for a counter into the task this reconciler answers it with.
    pub fn request(name: impl Into<String>, max: u64) -> Box<dyn Task> {
        Box::new(CreateCounter {
            name: name.into(),
            max,
        })
    }
}

impl Reconciler for CreateRequestReconciler {
    fn changed(&self, _event: &Event) -> Option<Box<dyn Task>> {
        None
    }
}

/// Bring one counter into existence, at zero, with the `max` its request asked for.
pub struct CreateCounter {
    pub name: String,
    pub max: u64,
}

#[async_trait]
impl Task for CreateCounter {
    fn name(&self) -> &str {
        &self.name
    }

    async fn reconcile(
        &self,
        deps: &Deps,
        events: &mut StagedEvents,
    ) -> Result<(), ExecutionError> {
        // Idempotent by construction: a second request for a name that exists writes nothing, so a
        // retried or duplicated request cannot reset a counter that is already running.
        if deps.storage.get(&self.name).await?.is_some() {
            return Ok(());
        }
        debug!(name = %self.name, max = self.max, "creating counter");
        events.apply(Event::created(Counter {
            name: self.name.clone(),
            value: 0,
            max: self.max,
        }));
        Ok(())
    }
}
