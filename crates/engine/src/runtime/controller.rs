use std::sync::{Arc, Mutex};

use tokio::sync::{Notify, mpsc};
use tracing::{error, info};

use crate::deps::Deps;
use crate::error::ExecutionError;
use crate::runtime::applier::EventApplier;
use crate::runtime::informer::Informer;
use crate::runtime::queue::Queue;
use crate::runtime::scheduler::Scheduler;
use crate::runtime::task::Task;
use crate::runtime::worker;
use crate::types::{Batch, Event};

/// Owns the chain and keeps it running.
///
/// Two things happen at once and neither waits for the other: requests are taken as they arrive, and the
/// scheduler dispatches whatever is runnable. A dispatched task is given a worker of its own, so the
/// commit it is waiting on never holds up the next request or the next dispatch — while the object it
/// targets stays occupied, so nothing conflicting can slip in behind it (§5.3 supplementary constraint
/// 3).
pub(crate) struct Controller {
    deps: Deps,
    applier: Arc<EventApplier>,
    informer: Arc<Informer>,
    scheduler: Scheduler,
    queue: Arc<Mutex<Queue>>,
    wake: Arc<Notify>,
}

impl Controller {
    pub(crate) fn new(
        deps: Deps,
        applier: Arc<EventApplier>,
        informer: Arc<Informer>,
        queue: Arc<Mutex<Queue>>,
        wake: Arc<Notify>,
    ) -> Self {
        Self {
            deps,
            applier,
            informer,
            scheduler: Scheduler::default(),
            queue,
            wake,
        }
    }

    pub(crate) async fn run(
        mut self,
        mut requests: mpsc::UnboundedReceiver<Box<dyn Task>>,
        mut shutdown: mpsc::UnboundedReceiver<()>,
    ) {
        if let Err(error) = self.bootstrap().await {
            error!(%error, "the restart scan failed; continuing without it");
        }

        // Intake runs on its own so that a request is queued the moment it arrives, never behind work it
        // has nothing to do with. It stops the dispatcher when it ends.
        let informer = Arc::clone(&self.informer);
        let (stop, mut stopping) = mpsc::unbounded_channel();
        let intake = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown.recv() => break,
                    task = requests.recv() => match task {
                        Some(task) => informer.enqueue(task),
                        None => break,
                    },
                }
            }
            let _ = stop.send(());
        });

        self.dispatch(&mut stopping).await;
        let _ = intake.await;
        info!("the engine runtime is stopping");
    }

    /// Ask the reconcilers to look at every object the projection holds. This is §5.3 item 3's restart
    /// path: a synthetic Created event per object, handed to the informer and not written back — the
    /// objects are already durable, so those events exist only to raise the work.
    pub(crate) async fn bootstrap(&self) -> Result<(), ExecutionError> {
        let objects = self.deps.storage.list().await?;
        if objects.is_empty() {
            return Ok(());
        }
        let synthetic = Batch::new(objects.into_iter().map(Event::created).collect());
        info!(
            objects = synthetic.events().len(),
            "resumed from the projection"
        );
        self.informer.broadcast(&synthetic);
        Ok(())
    }

    /// Dispatch runnable tasks until intake says the engine is stopping.
    // TODO(shutdown): in-flight workers are abandoned when the runtime stops; waiting for their commits
    // is what §5.3's commit-boundary constraint will need.
    async fn dispatch(&mut self, stopping: &mut mpsc::UnboundedReceiver<()>) {
        let (done, mut finished) = mpsc::unbounded_channel::<String>();
        loop {
            tokio::select! {
                _ = stopping.recv() => break,
                // A worker that failed still gives its object back: the next change to that object
                // retries the reconcile, whereas a task that failed forever would otherwise hold the
                // object forever.
                completed = finished.recv() => match completed {
                    Some(name) => self.scheduler.release(&name),
                    None => break,
                },
                _ = self.wake.notified() => {}
            }
            self.dispatch_ready(&done);
        }
    }

    /// Pull everything the scheduler can run right now, and give each task a worker of its own.
    fn dispatch_ready(&mut self, done: &mpsc::UnboundedSender<String>) {
        loop {
            let task = {
                let mut queue = self.queue.lock().expect("the queue lock is never poisoned");
                self.scheduler.dispatch(&mut queue)
            };
            let Some(task) = task else { return };
            let name = task.name().to_string();
            let deps = self.deps.clone();
            let applier = Arc::clone(&self.applier);
            let done = done.clone();
            tokio::spawn(async move {
                if let Err(error) = worker::run(task.as_ref(), &deps, &applier).await {
                    error!(name = %name, %error, "the reconcile failed");
                }
                let _ = done.send(name);
            });
        }
    }
}
