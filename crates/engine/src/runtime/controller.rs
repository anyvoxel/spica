use std::sync::Arc;
use std::time::Duration;

use async_channel::Receiver;
use tokio::sync::{mpsc, watch};
use tracing::info;

use crate::deps::Deps;
use crate::error::ExecutionError;
use crate::request::Request;
use crate::runtime::applier::EventApplier;
use crate::runtime::informer::Informer;
use crate::runtime::job::Job;
use crate::runtime::worker::Worker;
use crate::types::{Batch, Event};

/// How long the applier waits before reading the log again.
// TODO(durability): a clock is a guess about when the log will hold something — the log should be able to
// say it has an entry past a position. A follower taking over a partition has nobody appending locally to
// tell it, so this interval is what its progress would depend on too.
const READ_INTERVAL: Duration = Duration::from_millis(1);

/// Owns the chain and keeps it running.
///
/// Two kinds of loop share the runtime and neither waits for the other: the pool takes the jobs the
/// scheduler hands out, and the applier catches the projection up with the log. Appending is what writes the
/// projection — so a live change and a restart travel one route — and it is also where an object is given
/// back, once the entry its task wrote is visible.
pub(crate) struct Controller {
    deps: Deps,
    informer: Arc<Informer>,
    applier: EventApplier,
    workers: usize,
}

impl Controller {
    pub(crate) fn new(
        deps: Deps,
        informer: Arc<Informer>,
        applier: EventApplier,
        workers: usize,
    ) -> Self {
        Self {
            deps,
            informer,
            applier,
            workers,
        }
    }

    /// §5.3 item 3's restart path: replay the log into the projection, then raise the work a restart owes
    /// every object it holds.
    ///
    /// The synthetic events are never written back — those objects are already durable — so all this does
    /// is give each reconciler a look at what the log left behind: a counter that never reached its max
    /// carries on from where it stopped.
    pub(crate) async fn resync(&mut self) -> Result<(), ExecutionError> {
        self.applier.replay().await?;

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

    /// Start the runtime, and keep applying the log until it is told to stop.
    ///
    /// The pool and request intake run beside this loop rather than under it, so a request is queued the
    /// moment it arrives and a job never delays the next dispatch. They all stop together: whichever notices
    /// first tells the rest through `stopping`.
    pub(crate) async fn run(
        mut self,
        requests: mpsc::UnboundedReceiver<Request>,
        mut shutdown: mpsc::UnboundedReceiver<()>,
        jobs: Receiver<Job>,
    ) {
        let (stop, mut stopping) = watch::channel(false);
        let intake = tokio::spawn(receive_requests(
            requests,
            Arc::clone(&self.informer),
            stop.clone(),
            stopping.clone(),
        ));
        let workers: Vec<_> = (0..self.workers)
            .map(|_| tokio::spawn(Worker::new(jobs.clone()).run(stopping.clone())))
            .collect();

        loop {
            // Read the log whether or not anything appended locally: what the runtime owes its progress
            // to is the log, not this process's own writes.
            if let Err(error) = self.applier.apply().await {
                crate::error::fatal(&error, "applying the log failed");
            }
            tokio::select! {
                // Every handle is gone, so nothing will ever ask for work again.
                _ = shutdown.recv() => break,
                // Intake ended for the same reason, one hop earlier.
                _ = stopping.changed() => break,
                _ = tokio::time::sleep(READ_INTERVAL) => {}
            }
        }

        let _ = stop.send(true);
        let _ = intake.await;
        // An entry appended while this was stopping stays on the log unfolded; the next startup replays it.
        for worker in workers {
            let _ = worker.await;
        }
        info!("the engine runtime is stopping");
    }
}

/// Take requests as they arrive and hand them to the informer, so a request never waits behind work it has
/// nothing to do with, and so which reconciler answers it is decided in the one place that decides what a
/// change means (§5.3 item 2).
async fn receive_requests(
    mut requests: mpsc::UnboundedReceiver<Request>,
    informer: Arc<Informer>,
    stop: watch::Sender<bool>,
    mut stopping: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = stopping.changed() => break,
            request = requests.recv() => match request {
                Some(request) => informer.request(&request),
                None => {
                    let _ = stop.send(true);
                    break;
                }
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::counter::{Counter, CounterReconciler};
    use crate::logstream::{InMemoryLogStream, LogStream};
    use crate::runtime::Enqueuer;
    use crate::runtime::scheduler::Scheduler;
    use crate::storage::{InMemoryStorage, Storage};

    /// A controller over seams the test can watch, plus the queue its jobs land in: raising work hands it to
    /// the pool, so what a restart raised is what turns up there.
    fn controller(
        logstream: &Arc<dyn LogStream>,
        storage: &Arc<dyn Storage>,
    ) -> (Controller, Receiver<Job>) {
        let deps = Deps::new(Arc::clone(storage));
        let (scheduler, jobs) = Scheduler::new(deps.clone(), Arc::clone(logstream));
        let informer = Arc::new(Informer::new(
            vec![Arc::new(CounterReconciler)],
            Enqueuer::new(Arc::clone(&scheduler)),
        ));
        let applier = EventApplier::new(
            deps.clone(),
            Arc::clone(logstream),
            Arc::clone(&informer),
            scheduler,
        );
        (Controller::new(deps, informer, applier, 1), jobs)
    }

    /// §5.3 item 3: a restart replays history for the projection's sake, and the work it owes comes from the
    /// synthetic round — a task per change already on the log would be work for the past.
    #[tokio::test]
    async fn a_restart_raises_its_work_from_the_synthetic_round_alone() {
        let logstream: Arc<dyn LogStream> = Arc::new(InMemoryLogStream::default());
        let storage: Arc<dyn Storage> = Arc::new(InMemoryStorage::default());
        let (mut controller, jobs) = controller(&logstream, &storage);
        for value in 0..3 {
            logstream
                .append(&Batch::new(vec![Event::modified(Counter {
                    name: "c".to_string(),
                    value,
                    max: 3,
                })]))
                .await
                .expect("the append succeeds");
        }

        controller.resync().await.expect("the resync succeeds");

        assert_eq!(
            storage.get("c").await.expect("the read succeeds"),
            Some(Counter {
                name: "c".to_string(),
                value: 2,
                max: 3
            }),
            "the projection is caught up with the log"
        );
        let raised = jobs.try_recv().expect("the synthetic round raised a task");
        assert_eq!(raised.name(), "c");
        assert!(
            jobs.try_recv().is_err(),
            "three replayed changes raise one task, not one each"
        );
    }
}
