use std::sync::Arc;

use crate::error::ExecutionError;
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

    /// Hand one request to every reconciler, in order, until one takes it. A request is not a change —
    /// nothing has happened yet, and §5.3 item 2 keeps it off the log — but it takes the same route through
    /// the reconcilers, so which one answers a request is decided the way which one answers a change is.
    ///
    /// A request nobody takes is still answered: the reply it carries is all the caller will ever hear, and
    /// silence would look like a hung engine.
    pub(crate) fn request(&self, request: &Request) {
        for reconciler in &self.reconcilers {
            if reconciler.requested(request, &self.enqueuer) {
                return;
            }
        }
        request.reject(ExecutionError::InvalidRequest(
            "no reconciler answers this request".to_string(),
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use async_channel::Receiver;

    use crate::deps::Deps;
    use crate::flow::FlowReconciler;
    use crate::logstream::InMemoryLogStream;
    use crate::object::{ObjectKey, ObjectName};
    use crate::runtime::Reply;
    use crate::runtime::job::Job;
    use crate::runtime::scheduler::Scheduler;
    use crate::storage::InMemoryStorage;
    use crate::testing::{RaisesTasks, flow, flow_key};
    use crate::types::Event;

    /// An informer over seams nothing here reaches through, plus the queue the work it raises lands in.
    fn informer(reconcilers: Vec<Arc<dyn Reconciler>>) -> (Informer, Receiver<Job>) {
        let (scheduler, jobs) = Scheduler::new(
            Deps::new(Arc::new(InMemoryStorage::default())),
            Arc::new(InMemoryLogStream::default()),
        );
        let informer = Informer::new(reconcilers, Enqueuer::new(scheduler));
        (informer, jobs)
    }

    /// The object a job was handed out for, which is what the reconciler's task turned into.
    fn handed_out(jobs: &Receiver<Job>) -> Option<ObjectKey> {
        jobs.try_recv().ok().map(|job| job.key().clone())
    }

    /// The informer is what turns an arrival into work: nothing outside it has to know that a change
    /// implies a look.
    #[test]
    fn a_broadcast_change_reaches_the_queue() {
        let (informer, jobs) = informer(vec![Arc::new(RaisesTasks)]);

        informer.broadcast(&Batch::new(vec![Event::modified(flow("c", 1))]));

        assert_eq!(
            handed_out(&jobs),
            Some(flow_key("c")),
            "the reconciler queued a task for it"
        );
        assert!(handed_out(&jobs).is_none(), "one change is one task");
    }

    /// A request takes the same hop: the caller asks, and the reconciler that answers requests decides
    /// what work that is.
    #[test]
    fn a_create_flow_request_reaches_the_queue_through_its_reconciler() {
        let (informer, jobs) = informer(vec![Arc::new(FlowReconciler)]);
        let (reply, _answer) = Reply::channel();

        informer.request(&Request::CreateFlow {
            name: ObjectName::new("c").expect("the name is valid"),
            definition: "{}".to_string(),
            reply,
        });

        assert_eq!(
            handed_out(&jobs),
            Some(flow_key("c")),
            "the request raised the task that answers it"
        );
        assert!(handed_out(&jobs).is_none(), "one request is one task");
    }

    /// A publish targets the flow rather than a version, which is what queues it behind other work on the
    /// same flow instead of running beside it.
    #[test]
    fn a_publish_request_reaches_the_queue_under_the_flows_key() {
        let (informer, jobs) = informer(vec![Arc::new(FlowReconciler)]);
        let (reply, _answer) = Reply::channel();

        informer.request(&Request::PublishFlowVersion {
            flow: ObjectName::new("c").expect("the name is valid"),
            definition: "{}".to_string(),
            reply,
        });

        assert_eq!(
            handed_out(&jobs),
            Some(flow_key("c")),
            "the publish is serialized by its flow's key"
        );
        assert!(handed_out(&jobs).is_none(), "one request is one task");
    }

    /// A request no reconciler takes is refused rather than left hanging: the caller waits on this answer,
    /// and nothing else will ever come.
    #[tokio::test]
    async fn an_unclaimed_request_is_refused() {
        let (informer, _jobs) = informer(vec![Arc::new(RaisesTasks)]);
        let (reply, answer) = Reply::channel();

        informer.request(&Request::CreateFlow {
            name: ObjectName::new("c").expect("the name is valid"),
            definition: "{}".to_string(),
            reply,
        });

        let error = answer
            .await
            .expect("the informer answered")
            .expect_err("nobody took the request");
        assert!(matches!(error, ExecutionError::InvalidRequest(_)));
    }
}
