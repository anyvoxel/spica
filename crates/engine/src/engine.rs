use std::sync::{Arc, Mutex};

use tokio::sync::{Notify, mpsc};
use tracing::info;

use crate::counter::{Counter, CounterReconciler};
use crate::create_request::CreateRequestReconciler;
use crate::deps::Deps;
use crate::error::ExecutionError;
use crate::logstream::LogStream;
use crate::reconcile::Reconciler;
use crate::runtime::applier::EventApplier;
use crate::runtime::controller::Controller;
use crate::runtime::informer::Informer;
use crate::runtime::queue::Queue;
use crate::runtime::task::Task;
use crate::storage::Storage;

/// Builds a running [`Engine`] over a log stream and a projection.
pub struct EngineBuilder {
    logstream: Arc<dyn LogStream>,
    storage: Arc<dyn Storage>,
    reconcilers: Vec<Arc<dyn Reconciler>>,
}

impl EngineBuilder {
    /// Wire the engine to its durable seams. The reconcilers v1 ships — one that advances counters, one
    /// that answers create requests — are installed here, and
    /// [`reconciler`](EngineBuilder::reconciler) adds to them: an engine that does not recognize a
    /// subject is an engine that cannot maintain it.
    pub fn new(logstream: Arc<dyn LogStream>, storage: Arc<dyn Storage>) -> Self {
        Self {
            logstream,
            storage,
            reconcilers: vec![
                Arc::new(CounterReconciler),
                Arc::new(CreateRequestReconciler),
            ],
        }
    }

    pub fn reconciler(mut self, reconciler: Arc<dyn Reconciler>) -> Self {
        self.reconcilers.push(reconciler);
        self
    }

    /// Recover the object view from the log and start the runtime.
    pub async fn build(self) -> Result<Engine, ExecutionError> {
        let queue = Arc::new(Mutex::new(Queue::default()));
        let wake = Arc::new(Notify::new());
        let informer = Arc::new(Informer::new(
            self.reconcilers,
            Arc::clone(&queue),
            Arc::clone(&wake),
        ));
        let applier = Arc::new(EventApplier::new(
            self.logstream,
            Arc::clone(&self.storage),
            informer.clone(),
        ));
        // §5.3 item 3: replay to the end of the log first, so the projection holds the latest object
        // view before anything asks the reconcilers to look at it.
        applier.replay().await?;

        let controller = Controller::new(
            Deps::new(self.storage.clone()),
            applier,
            informer,
            queue,
            wake,
        );
        let (requests, incoming) = mpsc::unbounded_channel();
        let (shutdown, stopped) = mpsc::unbounded_channel();
        tokio::spawn(controller.run(incoming, stopped));
        info!("the engine runtime started");
        Ok(Engine {
            requests,
            storage: self.storage,
            _shutdown: shutdown,
        })
    }
}

/// A running engine: the handle a caller keeps to request objects and to observe them.
///
/// Dropping it stops the runtime, because nothing else keeps the chain alive.
#[derive(Clone)]
pub struct Engine {
    requests: mpsc::UnboundedSender<Box<dyn Task>>,
    storage: Arc<dyn Storage>,
    _shutdown: mpsc::UnboundedSender<()>,
}

impl Engine {
    /// Ask for a counter named `name` that walks up to `max`. §5.3 item 2 gives requests their own way
    /// in — the request is mapped into a task bound to [`CreateRequestReconciler`] and goes straight to
    /// the queue — so a request is scheduled, retried and made idempotent like any other work.
    pub fn submit(&self, name: impl Into<String>, max: u64) -> Result<(), ExecutionError> {
        self.requests
            .send(CreateRequestReconciler::request(name, max))
            .map_err(|_| ExecutionError::Stopped)
    }

    /// Read the object's current row. There is no completion notification by design: a request is
    /// answered by the state it eventually produces, so a caller observes progress by reading.
    pub async fn get(&self, name: &str) -> Result<Option<Counter>, ExecutionError> {
        self.storage.get(name).await
    }
}
