use std::sync::Arc;

use crate::reconcile::Reconciler;
use crate::request::Request;
use crate::runtime::Enqueuer;
use crate::types::Batch;

/// Tells the reconcilers what arrived. It carries no queue of its own: §5.3 gives the reconciler the job of
/// writing its task into the queue, and what it is handed to do that with is the [`Enqueuer`].
///
/// Everything the chain acts on enters here — a committed change, a request from a caller, a restart's
/// synthetic events — so "does this concern me" is answered in exactly one place no matter where it came
/// from.
pub(crate) struct Informer {
    reconcilers: Vec<Arc<dyn Reconciler>>,
    enqueuer: Enqueuer,
}

impl Informer {
    pub(crate) fn new(reconcilers: Vec<Arc<dyn Reconciler>>, enqueuer: Enqueuer) -> Self {
        Self {
            reconcilers,
            enqueuer,
        }
    }

    /// Hand one committed batch to every reconciler, in order.
    pub(crate) fn broadcast(&self, batch: &Batch) {
        for event in batch.events() {
            for reconciler in &self.reconcilers {
                reconciler.changed(event, &self.enqueuer);
            }
        }
    }

    /// Hand one request to every reconciler, in order. A request is not a change — nothing has happened
    /// yet, and §5.3 item 2 keeps it off the log — but it takes the same route through the reconcilers, so
    /// which one answers a request is decided the way which one answers a change is.
    pub(crate) fn request(&self, request: &Request) {
        for reconciler in &self.reconcilers {
            reconciler.requested(request, &self.enqueuer);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use async_channel::Receiver;

    use crate::counter::{Counter, CounterReconciler};
    use crate::create_request::CreateRequestReconciler;
    use crate::deps::Deps;
    use crate::logstream::InMemoryLogStream;
    use crate::runtime::job::Job;
    use crate::runtime::scheduler::Scheduler;
    use crate::storage::InMemoryStorage;
    use crate::types::Event;

    /// An informer over seams nothing here reaches through, plus the queue the work it raises lands in.
    fn informer() -> (Informer, Receiver<Job>) {
        let (scheduler, jobs) = Scheduler::new(
            Deps::new(Arc::new(InMemoryStorage::default())),
            Arc::new(InMemoryLogStream::default()),
        );
        let informer = Informer::new(
            vec![
                Arc::new(CounterReconciler),
                Arc::new(CreateRequestReconciler),
            ],
            Enqueuer::new(scheduler),
        );
        (informer, jobs)
    }

    /// The object a job was handed out for, which is what the reconciler's task turned into.
    fn handed_out(jobs: &Receiver<Job>) -> Option<String> {
        jobs.try_recv().ok().map(|job| job.name().to_string())
    }

    /// The informer is what turns an arrival into work: nothing outside it has to know that a change
    /// implies a look.
    #[test]
    fn a_broadcast_change_reaches_the_queue() {
        let (informer, jobs) = informer();
        let counter = Counter {
            name: "c".to_string(),
            value: 1,
            max: 2,
        };

        informer.broadcast(&Batch::new(vec![Event::modified(counter)]));

        assert_eq!(
            handed_out(&jobs),
            Some("c".to_string()),
            "the reconciler queued a task for it"
        );
        assert!(
            handed_out(&jobs).is_none(),
            "one change is one task, and the reconciler that answers requests says nothing about it"
        );
    }

    /// A request takes the same hop: the caller asks, and the reconciler that answers requests decides
    /// what work that is. The other reconciler leaves it alone.
    #[test]
    fn a_request_reaches_the_queue_through_the_reconciler_that_answers_requests() {
        let (informer, jobs) = informer();

        informer.request(&Request::CreateCounter {
            name: "c".to_string(),
            max: 2,
        });

        assert_eq!(
            handed_out(&jobs),
            Some("c".to_string()),
            "the request raised the task that answers it"
        );
        assert!(handed_out(&jobs).is_none(), "one request is one task");
    }
}
