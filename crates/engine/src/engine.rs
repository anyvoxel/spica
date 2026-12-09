use std::sync::Arc;

use tokio::sync::mpsc;
use tracing::info;

use crate::counter::{Counter, CounterReconciler};
use crate::create_request::CreateRequestReconciler;
use crate::deps::Deps;
use crate::error::ExecutionError;
use crate::logstream::LogStream;
use crate::reconcile::Reconciler;
use crate::request::Request;
use crate::runtime::Enqueuer;
use crate::runtime::applier::EventApplier;
use crate::runtime::controller::Controller;
use crate::runtime::informer::Informer;
use crate::runtime::scheduler::Scheduler;
use crate::storage::Storage;

/// Builds a running [`Engine`] over a log stream and a projection.
pub struct EngineBuilder {
    logstream: Arc<dyn LogStream>,
    storage: Arc<dyn Storage>,
    reconcilers: Vec<Arc<dyn Reconciler>>,
    workers: usize,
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
            workers: default_workers(),
        }
    }

    pub fn reconciler(mut self, reconciler: Arc<dyn Reconciler>) -> Self {
        self.reconcilers.push(reconciler);
        self
    }

    /// How many executors the runtime runs. §5.3 lets them work in parallel, and the conflict rule — not
    /// the count — is what keeps one object to one task, so this only bounds how much the engine takes on
    /// at once. At least one: a runtime with no executor would never run anything.
    pub fn worker_count(mut self, workers: usize) -> Self {
        self.workers = workers.max(1);
        self
    }

    /// Recover the object view from the log and start the runtime.
    pub async fn build(self) -> Result<Engine, ExecutionError> {
        let deps = Deps::new(Arc::clone(&self.storage));
        // The queue the pool takes jobs from comes out of the scheduler: handing work out is its decision,
        // and the pool is handed the other end of it.
        let (scheduler, jobs) = Scheduler::new(deps.clone(), Arc::clone(&self.logstream));
        let enqueuer = Enqueuer::new(Arc::clone(&scheduler));
        let informer = Arc::new(Informer::new(self.reconcilers, enqueuer));
        let applier = EventApplier::new(
            deps.clone(),
            Arc::clone(&self.logstream),
            Arc::clone(&informer),
            scheduler,
        );
        let mut controller = Controller::new(deps, informer, applier, self.workers);
        // §5.3 item 3: the engine a caller gets back is already caught up with the log, so a restart is
        // complete before the first request can arrive — and a log that cannot be replayed is a build that
        // fails, rather than a runtime that serves from half a projection.
        controller.resync().await?;

        let (request_sender, request_receiver) = mpsc::unbounded_channel();
        let (shutdown_sender, shutdown_receiver) = mpsc::unbounded_channel();
        tokio::spawn(controller.run(request_receiver, shutdown_receiver, jobs));
        info!("the engine runtime started");
        Ok(Engine {
            request_sender,
            storage: self.storage,
            _shutdown: shutdown_sender,
        })
    }
}

/// One executor per core, when the platform will say how many there are.
fn default_workers() -> usize {
    std::thread::available_parallelism().map_or(4, usize::from)
}

/// A running engine: the handle a caller keeps to request objects and to observe them.
///
/// Dropping it stops the runtime, because nothing else keeps the chain alive.
#[derive(Clone)]
pub struct Engine {
    request_sender: mpsc::UnboundedSender<Request>,
    storage: Arc<dyn Storage>,
    _shutdown: mpsc::UnboundedSender<()>,
}

impl Engine {
    /// Ask for a counter named `name` that walks up to `max`. §5.3 item 2 gives requests their own way in,
    /// and they take the chain from the informer on: the request reaches
    /// [`CreateRequestReconciler`], which turns it into the task that creates the counter, and from there
    /// it is scheduled, retried and made idempotent like any other work.
    pub fn submit(&self, name: impl Into<String>, max: u64) -> Result<(), ExecutionError> {
        self.request_sender
            .send(Request::CreateCounter {
                name: name.into(),
                max,
            })
            .map_err(|_| ExecutionError::Stopped)
    }

    /// Read the object's current row. There is no completion notification by design: a request is
    /// answered by the state it eventually produces, so a caller observes progress by reading.
    pub async fn get(&self, name: &str) -> Result<Option<Counter>, ExecutionError> {
        self.storage.get(name).await
    }
}
