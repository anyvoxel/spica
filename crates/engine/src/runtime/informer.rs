use std::sync::Arc;

use spica_protocol::{Batch, ExecutionError};

use crate::request::Request;
use crate::runtime::Enqueuer;
use crate::runtime::dispatch::TaskDispatcher;

/// Tells the dispatchers what arrived. It carries no queue of its own: §5.3 gives the dispatcher the job of
/// writing its task into the queue, and what it is handed to do that with is the [`Enqueuer`].
///
/// Everything the chain acts on enters here — a committed change, a request from a caller, a restart's
/// synthetic events — so "does this concern me" is answered in exactly one place no matter where it came
/// from.
pub(crate) struct Informer {
    dispatchers: Vec<Arc<dyn TaskDispatcher>>,
    enqueuer: Enqueuer,
}

impl Informer {
    pub(crate) fn new(dispatchers: Vec<Arc<dyn TaskDispatcher>>, enqueuer: Enqueuer) -> Self {
        Self {
            dispatchers,
            enqueuer,
        }
    }

    /// Hand one committed batch to every dispatcher, in order.
    pub(crate) fn broadcast(&self, batch: &Batch) {
        for event in batch.events() {
            for dispatcher in &self.dispatchers {
                dispatcher.changed(event, &self.enqueuer);
            }
        }
    }

    /// Hand one request to every dispatcher, in order, until one takes it. A request is not a change —
    /// nothing has happened yet, and §5.3 item 2 keeps it off the log — but it takes the same route through
    /// the dispatchers, so which one answers a request is decided the way which one answers a change is.
    ///
    /// A request nobody takes is still answered: the reply it carries is all the caller will ever hear, and
    /// silence would look like a hung engine.
    pub(crate) fn request(&self, request: &Request) {
        for dispatcher in &self.dispatchers {
            if dispatcher.requested(request, &self.enqueuer) {
                return;
            }
        }
        request.reject(ExecutionError::InvalidRequest(
            "no dispatcher answers this request".to_string(),
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use async_channel::Receiver;

    use crate::behaviors::flow::FlowTaskDispatcher;
    use crate::runtime::Reply;
    use crate::runtime::deps::Deps;
    use crate::runtime::runnable_task::RunnableTask;
    use crate::runtime::scheduler::Scheduler;
    use crate::testing::{RaisesTasks, flow, flow_key};
    use spica_logstream_memory::InMemoryLogStream;
    use spica_protocol::{Event, ObjectKey, ObjectName};
    use spica_storage_memory::InMemoryStorage;

    /// An informer over seams nothing here reaches through, plus the queue the work it raises lands in.
    fn informer(dispatchers: Vec<Arc<dyn TaskDispatcher>>) -> (Informer, Receiver<RunnableTask>) {
        let (scheduler, runnable_tasks) = Scheduler::new(
            Deps::new(Arc::new(InMemoryStorage::default())),
            Arc::new(InMemoryLogStream::default()),
        );
        let informer = Informer::new(dispatchers, Enqueuer::new(scheduler));
        (informer, runnable_tasks)
    }

    /// The object a runnable task was handed out for, which is what the dispatcher's task turned into.
    fn handed_out(runnable_tasks: &Receiver<RunnableTask>) -> Option<ObjectKey> {
        runnable_tasks
            .try_recv()
            .ok()
            .map(|runnable| runnable.key().clone())
    }

    /// The informer is what turns an arrival into work: nothing outside it has to know that a change
    /// implies a look.
    #[test]
    fn a_broadcast_change_reaches_the_queue() {
        let (informer, runnable_tasks) = informer(vec![Arc::new(RaisesTasks)]);

        informer.broadcast(&Batch::new(vec![Event::modified(flow("c", 1))]));

        assert_eq!(
            handed_out(&runnable_tasks),
            Some(flow_key("c")),
            "the dispatcher queued a task for it"
        );
        assert!(
            handed_out(&runnable_tasks).is_none(),
            "one change is one task"
        );
    }

    /// A request takes the same hop: the caller asks, and the dispatcher that answers requests decides
    /// what work that is.
    #[test]
    fn a_create_flow_request_reaches_the_queue_through_its_dispatcher() {
        let (informer, runnable_tasks) = informer(vec![Arc::new(FlowTaskDispatcher)]);
        let (reply, _answer) = Reply::channel();

        informer.request(&Request::CreateFlow {
            name: ObjectName::new("c").expect("the name is valid"),
            definition: "{}".to_string(),
            reply,
        });

        assert_eq!(
            handed_out(&runnable_tasks),
            Some(flow_key("c")),
            "the request raised the task that answers it"
        );
        assert!(
            handed_out(&runnable_tasks).is_none(),
            "one request is one task"
        );
    }

    /// A publish targets the flow rather than a version, which is what queues it behind other work on the
    /// same flow instead of running beside it.
    #[test]
    fn a_publish_request_reaches_the_queue_under_the_flows_key() {
        let (informer, runnable_tasks) = informer(vec![Arc::new(FlowTaskDispatcher)]);
        let (reply, _answer) = Reply::channel();

        informer.request(&Request::PublishFlowVersion {
            flow: ObjectName::new("c").expect("the name is valid"),
            definition: "{}".to_string(),
            reply,
        });

        assert_eq!(
            handed_out(&runnable_tasks),
            Some(flow_key("c")),
            "the publish is serialized by its flow's key"
        );
        assert!(
            handed_out(&runnable_tasks).is_none(),
            "one request is one task"
        );
    }

    /// A request no dispatcher takes is refused rather than left hanging: the caller waits on this answer,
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
