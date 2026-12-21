use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use async_channel::Receiver;
use tokio::sync::{mpsc, watch};
use tracing::info;

use spica_protocol::{Batch, Event, GeneratedSuffix};

use crate::error::ExecutionError;
use crate::request::Request;
use crate::runtime::applier::EventApplier;
use crate::runtime::deps::Deps;
use crate::runtime::informer::Informer;
use crate::runtime::runnable_task::RunnableTask;
use crate::runtime::worker::Worker;

/// How long the applier waits before reading the log again.
// TODO(durability): a clock is a guess about when the log will hold something — the log should be able to
// say it has an entry past a position. A follower taking over a partition has nobody appending locally to
// tell it, so this interval is what its progress would depend on too.
const READ_INTERVAL: Duration = Duration::from_millis(1);

/// Owns the chain and keeps it running.
///
/// Two kinds of loop share the runtime and neither waits for the other: the pool takes the runnable tasks
/// the scheduler hands out, and the applier catches the projection up with the log. Appending is what writes the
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
    /// is give each dispatcher a look at what the log left behind.
    ///
    /// Flows are scanned before versions, and each kind before the one that points at it, so the round keeps
    /// the order a replay produced: a kind sorts by its position in `ObjectKind`, which is what the
    /// projection used to yield in one pass.
    pub(crate) async fn resync(&mut self) -> Result<(), ExecutionError> {
        self.applier.replay().await?;

        let flows = self.deps.storage.list_flows().await?;
        let versions = self.deps.storage.list_flow_versions().await?;
        let executions = self.deps.storage.list_executions().await?;
        let fibers = self.deps.storage.list_fibers().await?;
        let activities = self.deps.storage.list_activities().await?;
        let jobs = self.deps.storage.list_jobs().await?;
        // The generator must not mint a sequence suffix the log already used, and it has to be raised before
        // any worker runs — the synthetic round below is what starts them looking, and replay has already
        // folded the high-water into the projection. The rows are scanned as well so a projection rebuilt
        // without its metadata still resumes above everything it holds.
        let mut last_sequence = self.deps.storage.last_generated_sequence().await?;
        for name in flows
            .iter()
            .map(|flow| &flow.meta.name)
            .chain(versions.iter().map(|version| &version.meta.name))
            .chain(executions.iter().map(|execution| &execution.meta.name))
            .chain(fibers.iter().map(|fiber| &fiber.meta.name))
            .chain(activities.iter().map(|activity| &activity.meta.name))
            .chain(jobs.iter().map(|job| &job.meta.name))
        {
            if let Some(GeneratedSuffix::Sequence(sequence)) = name.suffix() {
                last_sequence = last_sequence.max(sequence);
            }
        }
        self.deps.sequences.set_if_higher(last_sequence);
        if flows.is_empty()
            && versions.is_empty()
            && executions.is_empty()
            && fibers.is_empty()
            && activities.is_empty()
            && jobs.is_empty()
        {
            return Ok(());
        }
        let synthetic = Batch::new(
            flows
                .into_iter()
                .map(Event::created)
                .chain(versions.into_iter().map(Event::created))
                .chain(executions.into_iter().map(Event::created))
                .chain(fibers.into_iter().map(Event::created))
                .chain(activities.into_iter().map(Event::created))
                .chain(jobs.into_iter().map(Event::created))
                .collect(),
        );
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
        runnable_tasks: Receiver<RunnableTask>,
    ) {
        let (stop, mut stopping) = watch::channel(false);
        let intake = tokio::spawn(self.receive_requests(requests, stop.clone(), stopping.clone()));
        let timer = Arc::clone(&self.deps.timer);
        let timer_stopping = stopping.clone();
        let timer = tokio::spawn(async move { timer.run(timer_stopping).await });
        let workers: Vec<_> = (0..self.workers)
            .map(|_| tokio::spawn(Worker::new(runnable_tasks.clone()).run(stopping.clone())))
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
        let _ = timer.await;
        info!("the engine runtime is stopping");
    }

    /// Take requests as they arrive and hand them to the informer, so a request never waits behind work it
    /// has nothing to do with, and so which dispatcher answers it is decided in the one place that decides
    /// what a change means (§5.3 item 2).
    ///
    /// The loop returns a future rather than being one, because it outlives this call: the informer comes in
    /// through an `Arc`, so what the spawned task holds is the chain, not the controller.
    pub(crate) fn receive_requests(
        &self,
        mut requests: mpsc::UnboundedReceiver<Request>,
        stop: watch::Sender<bool>,
        mut stopping: watch::Receiver<bool>,
    ) -> impl Future<Output = ()> + 'static {
        let informer = Arc::clone(&self.informer);
        async move {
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
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::runtime::Enqueuer;
    use crate::runtime::scheduler::Scheduler;
    use crate::testing::{RaisesTasks, flow, flow_key};
    use serde_json::json;
    use spica_logstream::LogStream;
    use spica_logstream_memory::InMemoryLogStream;
    use spica_protocol::{
        Job, JobSpec, JobState, JobStatus, ObjectKey, ObjectKind, ObjectMeta, ObjectName, ObjectUid,
    };
    use spica_storage::Storage;
    use spica_storage_memory::InMemoryStorage;

    fn generated_job(sequence: u64) -> Job {
        let base = ObjectName::new("run-1").expect("the fixture name is valid");
        Job {
            meta: ObjectMeta::new(
                ObjectKey::new(
                    ObjectKind::Job,
                    ObjectName::generated_sequence(base.base(), sequence),
                ),
                ObjectUid::from(9u128),
                100,
            ),
            spec: JobSpec {
                resource: "pool".to_string(),
                arguments: json!({}),
            },
            status: JobStatus {
                state: JobState::Pending,
            },
        }
    }

    /// A controller over seams the test can watch, plus the queue its runnable tasks land in: raising work
    /// hands it to the pool, so what a restart raised is what turns up there.
    fn controller(
        logstream: &Arc<dyn LogStream>,
        storage: &Arc<dyn Storage>,
    ) -> (Controller, Receiver<RunnableTask>) {
        let deps = Deps::new(Arc::clone(storage));
        let (scheduler, runnable_tasks) = Scheduler::new(deps.clone(), Arc::clone(logstream));
        let informer = Arc::new(Informer::new(
            vec![Arc::new(RaisesTasks)],
            Enqueuer::new(Arc::clone(&scheduler)),
        ));
        let applier = EventApplier::new(
            deps.clone(),
            Arc::clone(logstream),
            Arc::clone(&informer),
            scheduler,
        );
        (Controller::new(deps, informer, applier, 1), runnable_tasks)
    }

    /// §5.3 item 3: a restart replays history for the projection's sake, and the work it owes comes from the
    /// synthetic round — a task per change already on the log would be work for the past.
    #[tokio::test]
    async fn a_restart_raises_its_work_from_the_synthetic_round_alone() {
        let logstream: Arc<dyn LogStream> = Arc::new(InMemoryLogStream::default());
        let storage: Arc<dyn Storage> = Arc::new(InMemoryStorage::default());
        let (mut controller, runnable_tasks) = controller(&logstream, &storage);
        for now in 0..3 {
            // The first entry brings the flow into existence; the rest update it.
            let event = if now == 0 {
                Event::created(flow("c", now))
            } else {
                Event::modified(flow("c", now))
            };
            logstream
                .append(&Batch::new(vec![event]))
                .await
                .expect("the append succeeds");
        }

        controller.resync().await.expect("the resync succeeds");

        assert_eq!(
            storage
                .get_flow(&flow_key("c"))
                .await
                .expect("the read succeeds"),
            Some(flow("c", 2)),
            "the projection is caught up with the log"
        );
        let raised = runnable_tasks
            .try_recv()
            .expect("the synthetic round raised a task");
        assert_eq!(raised.key(), &flow_key("c"));
        assert!(
            runnable_tasks.try_recv().is_err(),
            "three replayed changes raise one task, not one each"
        );
    }
    /// A projection that lost its high-water metadata still holds the generated names themselves, so the
    /// resync scans them and raises the sequence generator above the highest suffix it finds.
    #[tokio::test]
    async fn a_restart_raises_the_sequence_generator_above_scanned_rows() {
        let logstream: Arc<dyn LogStream> = Arc::new(InMemoryLogStream::default());
        let storage: Arc<dyn Storage> = Arc::new(InMemoryStorage::default());
        let mut txn = storage.begin();
        txn.create_job(generated_job(7));
        txn.commit().await.expect("the write succeeds");
        let (mut controller, _jobs) = controller(&logstream, &storage);

        controller.resync().await.expect("the resync succeeds");

        assert_eq!(
            controller.deps.sequences.next_sequence(),
            8,
            "the next generated name resumes above the scanned sequence"
        );
    }
}
