use async_trait::async_trait;
use tracing::debug;

use crate::counter::Counter;
use crate::error::ExecutionError;
use crate::reconcile::Reconciler;
use crate::request::Request;
use crate::runtime::{Enqueuer, ReconcileCtx, Task};
use crate::types::Event;

/// Answers the request side of the chain: a caller asks for a counter, the informer hands that request to
/// every reconciler, and this one turns it into the task that creates the counter.
///
/// Counting up and bringing an object into existence are different concerns, so they are different
/// reconcilers rather than one reconciler that branches on why it was called — creating is all this one
/// does, and it subscribes to no changes, because a request is not one.
pub struct CreateRequestReconciler;

impl Reconciler for CreateRequestReconciler {
    fn changed(&self, _event: &Event, _queue: &Enqueuer) {}

    fn requested(&self, request: &Request, queue: &Enqueuer) {
        match request {
            Request::CreateCounter { name, max } => queue.enqueue(Box::new(CreateCounter {
                name: name.clone(),
                max: *max,
            })),
        }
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

    async fn reconcile(&self, ctx: &mut ReconcileCtx) -> Result<(), ExecutionError> {
        // Idempotent by construction: a second request for a name that exists writes nothing, so a
        // retried or duplicated request cannot reset a counter that is already running.
        if ctx.get(&self.name).await?.is_some() {
            return Ok(());
        }
        debug!(name = %self.name, max = self.max, "creating counter");
        ctx.create(Counter {
            name: self.name.clone(),
            value: 0,
            max: self.max,
        });
        Ok(())
    }
}
