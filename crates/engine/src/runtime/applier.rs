use std::sync::Arc;

use tracing::debug;

use spica_logstream::{LogEntry, LogReadStream, LogStream, Lsn, ReadEnd, TailState};
use spica_protocol::{
    Batch, BatchHeader, ChangeKind, Event, GeneratedSuffix, Object, decode_event,
};

use crate::error::ExecutionError;
use crate::runtime::deps::Deps;
use crate::runtime::informer::Informer;
use crate::runtime::scheduler::Scheduler;

/// §5.3 item 1's applier: what turns durable log records into the object view, and — only once a whole
/// batch has been committed — hands the batch on.
///
/// It owns the cursor, because how far the projection has been caught up is its own bookkeeping.
/// Recovery (§5.3 item 3) is not a mode of this type: replaying history has nobody to inform, so it is a
/// separate operation that writes the projection and says nothing.
pub(crate) struct EventApplier<L: LogStream + ?Sized + 'static = dyn LogStream> {
    deps: Deps,
    logstream: Arc<L>,
    informer: Arc<Informer>,
    scheduler: Arc<Scheduler<L>>,
    /// The last LSN whose whole batch is applied. Positions count from 1, so 0 is "nothing yet".
    cursor: Lsn,
    buffer: BatchBuffer,
    live: Option<Box<dyn LogReadStream>>,
}

impl<L: LogStream + ?Sized + 'static> EventApplier<L> {
    pub(crate) fn new(
        deps: Deps,
        logstream: Arc<L>,
        informer: Arc<Informer>,
        scheduler: Arc<Scheduler<L>>,
    ) -> Self {
        Self {
            deps,
            logstream,
            informer,
            scheduler,
            cursor: Lsn::INVALID,
            buffer: BatchBuffer::default(),
            live: None,
        }
    }

    /// §5.3 item 3's replay: catch the projection up with the log, and say nothing to the dispatchers.
    ///
    /// Those changes are already durable, and a restart owes its work through the synthetic round raised
    /// after this — handing the replayed batches on would raise work for changes that already happened.
    pub(crate) async fn replay(&mut self) -> Result<(), ExecutionError> {
        // Where the projection stopped is what keeps a restart from applying a log it already has.
        self.cursor = Lsn::new(self.deps.storage.cursor().await?);
        self.buffer = BatchBuffer::default();
        self.live = None;

        let TailState::Open(tail) = self.logstream.find_tail().await?;
        let from = self.cursor.next();
        if from >= tail {
            return Ok(());
        }
        let mut reader = self
            .logstream
            .read_stream(from, ReadEnd::Inclusive(tail.prev()))
            .await?;
        while let Some(entry) = reader.next().await? {
            self.buffer_and_commit(entry).await?;
        }
        if self.buffer.has_pending() {
            return Err(ExecutionError::Log(
                "the log ended in the middle of a batch".to_string(),
            ));
        }
        Ok(())
    }

    /// §5.3 item 1: apply the next record from the tailing stream. A batch becomes visible to the
    /// projection, then dispatchers, and only then are the objects its writer held released.
    ///
    /// The order carries the invariants. Committing first is what lets a task read the change that raised
    /// it; releasing last is what keeps an object occupied until that change is visible, so no task can
    /// read the row as it was before (§5.3 supplementary constraint 2).
    pub(crate) async fn apply_next(&mut self) -> Result<(), ExecutionError> {
        if self.live.is_none() {
            self.live = Some(
                self.logstream
                    .read_stream(self.cursor.next(), ReadEnd::Tail)
                    .await?,
            );
        }
        let entry = self
            .live
            .as_mut()
            .expect("the live stream was just opened")
            .next()
            .await?
            .ok_or_else(|| {
                ExecutionError::Log("the tailing log stream ended unexpectedly".to_string())
            })?;
        if let Some((events, last_lsn)) = self.buffer_and_commit(entry).await? {
            self.informer.broadcast(&Batch::new(events));
            self.scheduler.applied(last_lsn);
        }
        Ok(())
    }

    async fn buffer_and_commit(
        &mut self,
        entry: LogEntry,
    ) -> Result<Option<(Vec<Event>, Lsn)>, ExecutionError> {
        let Some((events, last_lsn)) = self.buffer.push(entry)? else {
            return Ok(None);
        };
        self.commit_batch(&events, last_lsn).await?;
        Ok(Some((events, last_lsn)))
    }

    /// Make one whole batch visible, and move the cursor with it: the rows and the LSN they came from
    /// land in the same transaction, so the projection can never claim to have applied further than it
    /// has.
    ///
    /// This is where recorded events become typed rows again, and the only place that has to name every
    /// kind: folding a log is the one duty that cannot be written for a single kind.
    async fn commit_batch(
        &mut self,
        events: &[Event],
        last_lsn: Lsn,
    ) -> Result<(), ExecutionError> {
        let mut txn = self.deps.storage.begin();
        for event in events {
            match (&event.object, event.kind) {
                (Object::Flow(flow), ChangeKind::Created) => txn.create_flow(flow.clone()),
                (Object::Flow(flow), ChangeKind::Modified) => txn.update_flow(flow.clone()),
                (Object::Flow(flow), ChangeKind::Deleted) => txn.delete_flow(flow.clone()),
                (Object::FlowVersion(version), ChangeKind::Created) => {
                    txn.create_flow_version(version.clone())
                }
                (Object::FlowVersion(version), ChangeKind::Modified) => {
                    txn.update_flow_version(version.clone())
                }
                (Object::FlowVersion(version), ChangeKind::Deleted) => {
                    txn.delete_flow_version(version.clone())
                }
                (Object::Execution(execution), ChangeKind::Created) => {
                    txn.create_execution(execution.clone())
                }
                (Object::Execution(execution), ChangeKind::Modified) => {
                    txn.update_execution(execution.clone())
                }
                (Object::Execution(execution), ChangeKind::Deleted) => {
                    txn.delete_execution(execution.clone())
                }
                (Object::Fiber(fiber), ChangeKind::Created) => txn.create_fiber(fiber.clone()),
                (Object::Fiber(fiber), ChangeKind::Modified) => txn.update_fiber(fiber.clone()),
                (Object::Fiber(fiber), ChangeKind::Deleted) => txn.delete_fiber(fiber.clone()),
                (Object::Activity(activity), ChangeKind::Created) => {
                    txn.create_activity(activity.clone())
                }
                (Object::Activity(activity), ChangeKind::Modified) => {
                    txn.update_activity(activity.clone())
                }
                (Object::Activity(activity), ChangeKind::Deleted) => {
                    txn.delete_activity(activity.clone())
                }
                (Object::Job(job), ChangeKind::Created) => txn.create_job(job.clone()),
                (Object::Job(job), ChangeKind::Modified) => txn.update_job(job.clone()),
                (Object::Job(job), ChangeKind::Deleted) => txn.delete_job(job.clone()),
            }
        }
        if let Some(sequence) = events
            .iter()
            .filter_map(|event| match event.object.meta().name.suffix() {
                Some(GeneratedSuffix::Sequence(sequence)) => Some(sequence),
                _ => None,
            })
            .max()
        {
            txn.set_generated_sequence_if_higher(sequence);
        }
        txn.set_cursor(last_lsn.as_u64());
        txn.commit().await?;
        self.cursor = last_lsn;
        debug!(
            last_lsn = %last_lsn,
            events = events.len(),
            "committed a batch"
        );
        Ok(())
    }
}

#[derive(Default)]
struct BatchBuffer {
    pending: Option<PendingBatch>,
}

impl BatchBuffer {
    fn push(&mut self, entry: LogEntry) -> Result<Option<(Vec<Event>, Lsn)>, ExecutionError> {
        let lsn = entry.lsn;
        let header = BatchHeader::decode(&entry.record)
            .map_err(|error| ExecutionError::Log(format!("reading batch metadata: {error}")))?;
        let event = decode_event(&entry.record)
            .map_err(|error| ExecutionError::Log(format!("decoding a log event: {error}")))?;

        if self.pending.is_none() {
            if header.index() != 0 {
                return Err(ExecutionError::Log(format!(
                    "the batch at LSN {lsn} starts at index {}",
                    header.index()
                )));
            }
            self.pending = Some(PendingBatch {
                id: header.id(),
                count: header.count(),
                last_lsn: lsn,
                events: Vec::with_capacity(header.count() as usize),
            });
        }
        let pending = self
            .pending
            .as_mut()
            .expect("a pending batch was just opened");
        if header.id() != pending.id
            || header.count() != pending.count
            || header.index() as usize != pending.events.len()
        {
            return Err(ExecutionError::Log(format!(
                "batch record at LSN {lsn} does not continue the open batch"
            )));
        }
        if !pending.events.is_empty() && lsn != pending.last_lsn.next() {
            return Err(ExecutionError::Log(format!(
                "batch record at LSN {lsn} is not contiguous with {}",
                pending.last_lsn
            )));
        }
        pending.last_lsn = lsn;
        pending.events.push(event);
        if pending.events.len() == pending.count as usize {
            let completed = self.pending.take().expect("a pending batch was open");
            return Ok(Some((completed.events, completed.last_lsn)));
        }
        Ok(None)
    }

    fn has_pending(&self) -> bool {
        self.pending.is_some()
    }
}

struct PendingBatch {
    id: [u8; 16],
    count: u32,
    last_lsn: Lsn,
    events: Vec<Event>,
}

#[cfg(test)]
mod tests {
    use super::*;

    use async_channel::Receiver;

    use crate::runtime::Enqueuer;
    use crate::runtime::Task;
    use crate::runtime::runnable_task::RunnableTask;
    use crate::runtime::scheduler::Scheduler;
    use crate::testing::{NoopTask, TestSeams, flow, flow_key};
    use serde_json::json;
    use spica_logstream::Lsn;
    use spica_protocol::{
        Event, Job, JobSpec, JobState, JobStatus, ObjectKey, ObjectKind, ObjectMeta, ObjectName,
        ObjectUid, encode_batch,
    };
    use spica_storage::Storage;

    /// The chain's two seams, plus the scheduler over them and the queue its runnable tasks land in: an object
    /// being occupied is a runnable task handed out for it, so a test watches the queue the pool would.
    struct Seams {
        logstream: Arc<dyn LogStream>,
        storage: Arc<dyn Storage>,
        scheduler: Arc<Scheduler>,
        runnable_tasks: Receiver<RunnableTask>,
        // The directories the two handles above point into.
        _seams: TestSeams,
    }

    /// An applier wired to seams the test can watch, with no dispatchers: what these tests are about is the
    /// projection and what the scheduler is owed, not the work an entry raises.
    fn applier() -> (EventApplier, Seams) {
        let seams = TestSeams::open();
        let logstream = seams.logstream();
        let storage = seams.storage();
        let deps = seams.deps();
        let (scheduler, runnable_tasks) = Scheduler::new(deps.clone(), Arc::clone(&logstream));
        let applier = EventApplier::new(
            deps,
            Arc::clone(&logstream),
            Arc::new(Informer::new(
                Vec::new(),
                Enqueuer::new(Arc::clone(&scheduler)),
            )),
            Arc::clone(&scheduler),
        );
        (
            applier,
            Seams {
                logstream,
                storage,
                scheduler,
                runnable_tasks,
                _seams: seams,
            },
        )
    }

    /// A task for the Flow named `name`, the shape any change to one raises.
    fn change(name: &str) -> Box<dyn Task> {
        Box::new(NoopTask::new(flow_key(name)))
    }

    /// The object a runnable task was handed out for, which is what the scheduler occupying one looks like.
    fn handed_out(runnable_tasks: &Receiver<RunnableTask>) -> Option<ObjectKey> {
        runnable_tasks
            .try_recv()
            .ok()
            .map(|runnable| runnable.key().clone())
    }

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

    async fn append_events(logstream: &Arc<dyn LogStream>, events: Vec<Event>) -> Lsn {
        let records = encode_batch(&Batch::new(events), 100).expect("the batch encodes");
        logstream
            .append_batch(records)
            .await
            .expect("the append succeeds")
            .last()
    }

    async fn append(logstream: &Arc<dyn LogStream>, object: impl Into<Object>) -> Lsn {
        append_events(logstream, vec![Event::created(object)]).await
    }

    /// The order §5.3's chain rests on: an entry is visible in the projection before the object its task
    /// held is freed, so the task that takes the object next reads the change, not the state before it.
    #[tokio::test]
    async fn an_object_is_freed_only_after_its_change_is_visible() {
        let (mut applier, seams) = applier();
        // An executor is working on "c", and a second task for it is waiting for the object.
        seams.scheduler.push(change("c"));
        assert_eq!(
            handed_out(&seams.runnable_tasks),
            Some(flow_key("c")),
            "the first task takes the object"
        );
        seams.scheduler.push(change("c"));
        assert!(
            handed_out(&seams.runnable_tasks).is_none(),
            "the second task waits for the object"
        );

        // What that first task appended lands in the log, and applying it is what frees the object.
        let landed = flow("c", 100);
        let last_lsn = append(&seams.logstream, landed.clone()).await;
        seams.scheduler.appended(last_lsn, &flow_key("c"));
        applier.apply_next().await.expect("the apply succeeds");

        assert_eq!(
            seams
                .storage
                .get_flow(&flow_key("c"))
                .await
                .expect("the read succeeds"),
            Some(landed)
        );
        assert_eq!(
            seams.storage.cursor().await.expect("the read succeeds"),
            last_lsn.as_u64(),
            "the projection knows how far it has applied"
        );
        assert_eq!(
            handed_out(&seams.runnable_tasks),
            Some(flow_key("c")),
            "the object is free once its change is visible"
        );
    }

    /// What a batch owes is the object its writer held, so a batch naming a different object neither
    /// frees that one — it belongs to another task — nor leaves its own writer occupied forever.
    #[tokio::test]
    async fn applying_frees_the_object_the_entrys_writer_held() {
        let (mut applier, seams) = applier();
        // Two executors are working, holding different objects.
        seams.scheduler.push(change("c"));
        seams.scheduler.push(change("other"));
        assert!(handed_out(&seams.runnable_tasks).is_some());
        assert!(handed_out(&seams.runnable_tasks).is_some());

        // The one holding "c" appends an entry that names "other".
        let last_lsn = append(&seams.logstream, flow("other", 100)).await;
        seams.scheduler.appended(last_lsn, &flow_key("c"));
        applier.apply_next().await.expect("the apply succeeds");

        seams.scheduler.push(change("c"));
        assert!(
            handed_out(&seams.runnable_tasks).is_some(),
            "the entry's writer is done with the object it held"
        );
        seams.scheduler.push(change("other"));
        assert!(
            handed_out(&seams.runnable_tasks).is_none(),
            "an entry naming another object must not free the task that holds it"
        );
    }

    /// The cursor is what keeps an apply from repeating: a second pass over a log that has not grown writes
    /// nothing and raises nothing.
    #[tokio::test]
    async fn applying_again_applies_nothing() {
        let (mut applier, seams) = applier();
        let last_lsn = append(&seams.logstream, flow("c", 100)).await;

        applier.apply_next().await.expect("the apply succeeds");
        assert_eq!(
            seams.storage.cursor().await.expect("the read succeeds"),
            last_lsn.as_u64(),
            "the entry is applied once"
        );

        applier.replay().await.expect("the replay succeeds");
        assert_eq!(
            seams.storage.cursor().await.expect("the read succeeds"),
            last_lsn.as_u64(),
            "a log that has not grown applies nothing more"
        );
    }

    /// §5.3 item 3: replaying history is not the applier's business, so it stops at the projection and never
    /// touches the scheduler.
    #[tokio::test]
    async fn replaying_a_log_frees_nothing_and_raises_nothing() {
        let (mut applier, seams) = applier();
        let last_lsn = append(&seams.logstream, flow("c", 100)).await;

        applier.replay().await.expect("the replay succeeds");

        assert_eq!(
            seams.storage.cursor().await.expect("the read succeeds"),
            last_lsn.as_u64(),
            "the projection is caught up with the log"
        );
        seams.scheduler.push(change("c"));
        assert!(
            handed_out(&seams.runnable_tasks).is_some(),
            "nothing was occupied, so nothing had to be freed"
        );
    }

    /// The sequence high-water is folded from the generated names in an entry, not from its uids, so a
    /// restart can resume allocating suffixes above every derived name already recorded.
    #[tokio::test]
    async fn applying_a_generated_name_raises_the_sequence_high_water() {
        let (mut applier, seams) = applier();
        append(&seams.logstream, generated_job(7)).await;

        applier.apply_next().await.expect("the apply succeeds");

        assert_eq!(
            seams
                .storage
                .last_generated_sequence()
                .await
                .expect("the read succeeds"),
            7,
            "the entry's generated sequence is folded as the high-water"
        );
    }

    /// A batch's records share one atomic commit: nothing is visible and no object is released until the
    /// record carrying the final index lands.
    #[tokio::test]
    async fn a_multi_event_batch_is_committed_and_released_only_at_its_last_lsn() {
        let (mut applier, seams) = applier();
        seams.scheduler.push(change("first"));
        assert!(handed_out(&seams.runnable_tasks).is_some());

        let first = flow("first", 100);
        let second = flow("second", 100);
        let last_lsn = append_events(
            &seams.logstream,
            vec![
                Event::created(first.clone()),
                Event::created(second.clone()),
            ],
        )
        .await;
        seams.scheduler.appended(last_lsn, &flow_key("first"));

        applier
            .apply_next()
            .await
            .expect("the first record applies");
        assert!(
            seams
                .storage
                .get_flow(&flow_key("first"))
                .await
                .expect("the read succeeds")
                .is_none(),
            "no row is visible before the whole batch is buffered"
        );
        assert_eq!(
            seams.storage.cursor().await.expect("the read succeeds"),
            0,
            "the cursor advances only after the whole batch commits"
        );

        applier
            .apply_next()
            .await
            .expect("the second record applies");
        assert_eq!(
            seams
                .storage
                .get_flow(&flow_key("first"))
                .await
                .expect("the read succeeds"),
            Some(first)
        );
        assert_eq!(
            seams
                .storage
                .get_flow(&flow_key("second"))
                .await
                .expect("the read succeeds"),
            Some(second)
        );
        assert_eq!(
            seams.storage.cursor().await.expect("the read succeeds"),
            last_lsn.as_u64()
        );
        seams.scheduler.push(change("first"));
        assert!(
            handed_out(&seams.runnable_tasks).is_some(),
            "the writing task is released once the whole batch is visible"
        );
    }
}
