use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

use crate::reconcile::Reconciler;
use crate::runtime::Task;
use crate::runtime::queue::Queue;
use crate::types::Batch;

/// Tells the reconcilers what changed, and puts whatever they make of it in the queue.
///
/// Enqueueing belongs here rather than to the controller because §5.3 gives the reconciler the job of
/// writing its task into the queue — the informer is the reconciler's hand. It is also where a restart's
/// synthetic events enter, so "does this concern me" is answered in exactly one place.
pub(crate) struct Informer {
    reconcilers: Vec<Arc<dyn Reconciler>>,
    queue: Arc<Mutex<Queue>>,
    wake: Arc<Notify>,
}

impl Informer {
    pub(crate) fn new(
        reconcilers: Vec<Arc<dyn Reconciler>>,
        queue: Arc<Mutex<Queue>>,
        wake: Arc<Notify>,
    ) -> Self {
        Self {
            reconcilers,
            queue,
            wake,
        }
    }

    /// Hand one committed batch to every reconciler, and enqueue each task they bind to it.
    pub(crate) fn broadcast(&self, batch: &Batch) {
        for event in batch.events() {
            for reconciler in &self.reconcilers {
                if let Some(task) = reconciler.changed(event) {
                    self.enqueue(task);
                }
            }
        }
    }

    /// Put one task in the queue, and wake the scheduler — which may be idle, or busy dispatching
    /// something else.
    pub(crate) fn enqueue(&self, task: Box<dyn Task>) {
        self.queue
            .lock()
            .expect("the queue lock is never poisoned")
            .push(task);
        self.wake.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::counter::{Counter, CounterReconciler};
    use crate::types::Event;

    /// The informer is what puts a reconcile in the queue: nothing outside it has to know that a change
    /// implies work.
    #[test]
    fn a_broadcast_change_reaches_the_queue() {
        let queue = Arc::new(Mutex::new(Queue::default()));
        let informer = Informer::new(
            vec![Arc::new(CounterReconciler)],
            Arc::clone(&queue),
            Arc::new(Notify::new()),
        );
        let counter = Counter {
            name: "c".to_string(),
            value: 1,
            max: 2,
        };

        informer.broadcast(&Batch::new(vec![Event::modified(counter)]));

        let mut queue = queue.lock().expect("the queue lock is never poisoned");
        let task = queue
            .pull(|_| true)
            .expect("the reconciler bound a task to the change");
        assert_eq!(task.name(), "c");
        assert!(queue.pull(|_| true).is_none(), "one change is one task");
    }
}
