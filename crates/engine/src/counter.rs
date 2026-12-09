use async_trait::async_trait;
use tracing::debug;

use crate::error::ExecutionError;
use crate::reconcile::Reconciler;
use crate::request::Request;
use crate::runtime::{Enqueuer, ReconcileCtx, Task};
use crate::types::Event;

/// v1's only object: a counter that walks from zero to `max`, one step per reconcile.
///
/// It carries every input its next step needs — `max` belongs to the row, not to the reconciler — which
/// is what lets the next step follow from the row alone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Counter {
    pub name: String,
    pub value: u64,
    pub max: u64,
}

/// Watches counters and asks for one advance per change to one. It decides only *that* a look is due;
/// [`AdvanceCounter`] decides what the look does, and [`CreateRequestReconciler`] is what brings a
/// counter into existence in the first place.
pub struct CounterReconciler;

impl Reconciler for CounterReconciler {
    fn changed(&self, event: &Event, queue: &Enqueuer) {
        queue.enqueue(Box::new(AdvanceCounter {
            name: event.counter.name.clone(),
        }));
    }

    /// Advancing a counter that exists is all this one does, so a request is none of its business: the
    /// request reconciler is what brings counters into existence.
    fn requested(&self, _request: &Request, _queue: &Enqueuer) {}
}

/// One step of a counter: read the row, and write the next value unless it has arrived.
pub struct AdvanceCounter {
    pub name: String,
}

#[async_trait]
impl Task for AdvanceCounter {
    fn name(&self) -> &str {
        &self.name
    }

    async fn reconcile(&self, ctx: &mut ReconcileCtx) -> Result<(), ExecutionError> {
        // A counter that arrived keeps producing tasks — its own last change comes back around the
        // chain — and they all end here, writing nothing.
        let Some(mut counter) = ctx.get(&self.name).await? else {
            return Ok(());
        };
        if counter.value >= counter.max {
            return Ok(());
        }
        counter.value += 1;
        debug!(name = %counter.name, value = counter.value, max = counter.max, "advanced counter");
        ctx.update(counter);
        Ok(())
    }
}
