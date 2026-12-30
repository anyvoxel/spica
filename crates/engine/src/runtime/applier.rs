use std::sync::Arc;

use tracing::debug;

use spica_logstream::{LogEntry, LogReadStream, LogStream, Lsn, ReadEnd, TailState};
use spica_protocol::{Batch, BatchHeader, Event, GeneratedSuffix, decode_event};
use spica_storage::{Storage, Transaction};

use crate::error::ExecutionError;
use crate::runtime::deps::Deps;
use crate::runtime::informer::Informer;
use crate::runtime::scheduler::Scheduler;
use crate::runtime::txn::apply_event;

/// How many complete batches one projection transaction folds together. Bounds the work a single apply
/// step can hold back from shutdown and keeps a group transaction from growing unbounded.
const MAX_GROUP_BATCHES: usize = 64;
/// How many events one projection transaction stages, for the same bound when batches are large.
const MAX_GROUP_EVENTS: usize = 1024;

/// Fold one batch's events into a transaction, raising the generated-name high-water for any sequence it names.
fn fold_events<T: Transaction + ?Sized>(
    transaction: &mut T,
    events: &[Event],
    sequence: &mut u64,
) -> Result<(), ExecutionError> {
    for event in events {
        apply_event(transaction, event)?;
    }
    for event in events {
        if let Some(GeneratedSuffix::Sequence(value)) = event.object.name().suffix() {
            *sequence = (*sequence).max(value);
        }
    }
    Ok(())
}

/// Fold one batch's events into rows, the cursor and the generated-name high-water in one atomic commit.
#[cfg(test)]
pub(crate) async fn apply_events(
    storage: &Arc<dyn Storage>,
    events: &[Event],
    cursor: u64,
) -> Result<(), ExecutionError> {
    let mut sequence = storage.last_generated_sequence().await?;
    let mut transaction = storage.begin_write()?;
    fold_events(transaction.as_mut(), events, &mut sequence)?;
    transaction.commit(cursor, sequence).await
}

/// Fold several complete batches into one projection transaction, landing every row, the last batch's cursor
/// and the highest generated-name sequence together.
async fn apply_group(
    storage: &Arc<dyn Storage>,
    batches: &[CompletedBatch],
) -> Result<(), ExecutionError> {
    let Some(last) = batches.last() else {
        return Ok(());
    };
    let mut sequence = storage.last_generated_sequence().await?;
    let mut transaction = storage.begin_write()?;
    for batch in batches {
        fold_events(transaction.as_mut(), &batch.events, &mut sequence)?;
    }
    transaction.commit(last.last_lsn.as_u64(), sequence).await
}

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
        self.deps.committer.applied(self.cursor);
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
        loop {
            let mut group = Vec::new();
            let mut group_events = 0usize;
            while group.len() < MAX_GROUP_BATCHES && group_events < MAX_GROUP_EVENTS {
                let Some(entry) = reader.next().await? else {
                    break;
                };
                if let Some(batch) = self.buffer.push(entry)? {
                    group_events += batch.events.len();
                    group.push(batch);
                }
            }
            if group.is_empty() {
                break;
            }
            self.commit_group(&group).await?;
            for batch in &group {
                self.deps.committer.applied(batch.last_lsn);
            }
        }
        if self.buffer.has_pending() {
            return Err(ExecutionError::Log(
                "the log ended in the middle of a batch".to_string(),
            ));
        }
        Ok(())
    }

    /// §5.3 item 1: apply the next record from the tailing stream and every complete batch already durable
    /// behind it, in one projection transaction. A batch becomes visible to the projection, then dispatchers,
    /// and only then are the objects its writer held released, batch by batch in log order.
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
        let live = self.live.as_mut().expect("the live stream was just opened");
        let entry = live.next().await?.ok_or_else(|| {
            ExecutionError::Log("the tailing log stream ended unexpectedly".to_string())
        })?;
        let mut next_lsn = entry.lsn.next();
        let mut group = Vec::new();
        let mut group_events = 0usize;
        if let Some(batch) = self.buffer.push(entry)? {
            group_events += batch.events.len();
            group.push(batch);
        }
        // Only entries below the tail are durable, and the tail snapshot bounds the drain so a writer that
        // keeps appending cannot hold this step open.
        let TailState::Open(tail) = self.logstream.find_tail().await?;
        while next_lsn < tail && group.len() < MAX_GROUP_BATCHES && group_events < MAX_GROUP_EVENTS
        {
            let entry = live.next().await?.ok_or_else(|| {
                ExecutionError::Log("the tailing log stream ended unexpectedly".to_string())
            })?;
            next_lsn = entry.lsn.next();
            if let Some(batch) = self.buffer.push(entry)? {
                group_events += batch.events.len();
                group.push(batch);
            }
        }
        if group.is_empty() {
            return Ok(());
        }
        self.commit_group(&group).await?;
        for batch in group {
            // Handing on a whole group's notifications in one burst would dispatch hundreds of tasks before
            // executors drain any; yielding after each batch keeps the scheduler queue as short as per-batch apply.
            tokio::task::yield_now().await;
            self.deps.committer.applied(batch.last_lsn);
            self.informer.broadcast(&Batch::new(batch.events));
            self.scheduler.applied(batch.last_lsn);
        }
        Ok(())
    }

    /// Land one group's batches in the projection and move the cursor to the group's last batch: the rows
    /// and the LSN they came from land in the same write, so the projection can never claim to have applied
    /// further than it has.
    async fn commit_group(&mut self, group: &[CompletedBatch]) -> Result<(), ExecutionError> {
        let last_lsn = group
            .last()
            .expect("a committed group is never empty")
            .last_lsn;
        apply_group(&self.deps.storage, group).await?;
        self.cursor = last_lsn;
        debug!(
            last_lsn = %last_lsn,
            batches = group.len(),
            events = group.iter().map(|batch| batch.events.len()).sum::<usize>(),
            "committed a batch group"
        );
        Ok(())
    }
}

#[derive(Default)]
struct BatchBuffer {
    pending: Option<PendingBatch>,
}

// TODO：在 apply 的时候，其实不要求必须按照 batch 来应用？
impl BatchBuffer {
    fn push(&mut self, entry: LogEntry) -> Result<Option<CompletedBatch>, ExecutionError> {
        let lsn = entry.lsn;
        let header = BatchHeader::decode(&entry.record)
            .map_err(|error| ExecutionError::Log(format!("reading batch metadata: {error}")))?;
        let mut event = decode_event(&entry.record)
            .map_err(|error| ExecutionError::Log(format!("decoding a log event: {error}")))?;
        // The writer cannot know the position it will be appended at, so the log entry's LSN is what makes
        // the revision authoritative; stamping here keeps the projection and broadcast rows in step.
        event.object.set_resource_version(lsn.as_u64().to_string());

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
            return Ok(Some(CompletedBatch {
                events: completed.events,
                last_lsn: completed.last_lsn,
            }));
        }
        Ok(None)
    }

    fn has_pending(&self) -> bool {
        self.pending.is_some()
    }
}

struct CompletedBatch {
    events: Vec<Event>,
    last_lsn: Lsn,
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
    use crate::testing::{NoopTask, TestSeams, flow, flow_key, generated_job, handed_out};
    use spica_logstream::Lsn;
    use spica_protocol::{Event, Object, ObjectUid, encode_batch};
    use spica_storage::{JobFilter, Storage};
    use spica_storage_rocksdb::RocksDbStorage;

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

    async fn append_events(logstream: &Arc<dyn LogStream>, events: Vec<Event>) -> Lsn {
        let records = encode_batch(&Batch::new(events)).expect("the batch encodes");
        logstream
            .append_batch(records)
            .await
            .expect("the append succeeds")
            .last()
    }

    async fn append(logstream: &Arc<dyn LogStream>, object: impl Into<Object>) -> Lsn {
        let object = object.into();
        let timestamp = object.updated_at();
        append_events(logstream, vec![Event::created(object, timestamp)]).await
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

        let mut expected = landed;
        expected.meta.resource_version = last_lsn.as_u64().to_string();
        assert_eq!(
            seams
                .storage
                .get_flow(&flow_key("c"))
                .await
                .expect("the read succeeds"),
            Some(expected)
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

    /// A log entry is applied as written: the applier is a blind fold, and conflicts were settled before
    /// the entry reached the log.
    #[tokio::test]
    async fn applying_a_log_entry_replaces_the_row_under_its_key() {
        let (mut applier, seams) = applier();
        let original = flow("c", 100);
        append(&seams.logstream, original).await;
        applier.apply_next().await.expect("the apply succeeds");

        let mut other = flow("c", 100);
        other.meta.uid = ObjectUid::from(99u128);
        let mut missing = flow("missing", 100);
        missing.meta.uid = ObjectUid::from(99u128);
        append_events(
            &seams.logstream,
            vec![
                Event::modified(missing.clone(), 100),
                Event::modified(other.clone(), 100),
                Event::deleted(other, 100),
            ],
        )
        .await;
        applier.replay().await.expect("the replay succeeds");

        assert_eq!(
            seams
                .storage
                .get_flow(&flow_key("c"))
                .await
                .expect("the read succeeds"),
            None,
            "the deletion removes the key the entry names"
        );
        let mut stored = missing;
        stored.meta.resource_version = "2".to_string();
        assert_eq!(
            seams
                .storage
                .get_flow(&flow_key("missing"))
                .await
                .expect("the read succeeds"),
            Some(stored),
            "an update is a put for the key the entry names"
        );
    }

    /// An update carries the whole row, including the deletion mark it was computed with.
    #[tokio::test]
    async fn applying_an_update_lands_the_row_the_entry_carries() {
        let (mut applier, seams) = applier();
        append(&seams.logstream, flow("c", 100)).await;
        applier.replay().await.expect("the replay succeeds");

        let mut marked = flow("c", 100);
        marked.meta.deletion_timestamp = Some(200);
        append_events(&seams.logstream, vec![Event::modified(marked, 100)]).await;
        applier.replay().await.expect("the replay succeeds");

        let mut stale = flow("c", 100);
        stale.meta.resource_version = "from-the-entry".to_string();
        append_events(&seams.logstream, vec![Event::modified(stale.clone(), 100)]).await;
        applier.replay().await.expect("the replay succeeds");

        let mut stored = stale;
        stored.meta.resource_version = "3".to_string();
        assert_eq!(
            seams
                .storage
                .get_flow(&flow_key("c"))
                .await
                .expect("the read succeeds"),
            Some(stored),
            "the applier folds the entry without a second landing check and stamps its own LSN"
        );
    }

    /// A deletion removes the row and the cursor and high-water survive reopening with it, so a restart
    /// resumes where the projection stopped and generated names do not repeat.
    #[tokio::test]
    async fn applying_persists_rows_cursor_and_high_water_together() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage: Arc<dyn Storage> =
            Arc::new(RocksDbStorage::open(dir.path()).expect("the projection opens"));
        apply_events(&storage, &[Event::created(generated_job(7), 100)], 7)
            .await
            .expect("the write succeeds");
        drop(storage);

        let reopened = RocksDbStorage::open(dir.path()).expect("the projection reopens");
        assert_eq!(
            reopened
                .list_jobs(JobFilter::all())
                .await
                .expect("the read succeeds")
                .len(),
            1,
            "the row survived"
        );
        assert_eq!(reopened.cursor().await.expect("the read succeeds"), 7);
        assert_eq!(
            reopened
                .last_generated_sequence()
                .await
                .expect("the read succeeds"),
            7
        );
        let storage: Arc<dyn Storage> = Arc::new(reopened);
        apply_events(&storage, &[Event::created(generated_job(3), 100)], 8)
            .await
            .expect("the write succeeds");
        assert_eq!(
            storage
                .last_generated_sequence()
                .await
                .expect("the read succeeds"),
            7,
            "a lower sequence does not lower the high-water"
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
        let records = encode_batch(&Batch::new(vec![
            Event::created(first.clone(), 100),
            Event::created(second.clone(), 100),
        ]))
        .expect("the batch encodes");
        seams
            .logstream
            .append_batch(vec![records[0].clone()])
            .await
            .expect("the first record appends");

        applier
            .apply_next()
            .await
            .expect("the first record is buffered");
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

        let last_lsn = seams
            .logstream
            .append_batch(vec![records[1].clone()])
            .await
            .expect("the second record appends")
            .last();
        seams.scheduler.appended(last_lsn, &flow_key("first"));
        applier
            .apply_next()
            .await
            .expect("the second record applies");
        let mut expected_first = first;
        expected_first.meta.resource_version = "1".to_string();
        let mut expected_second = second;
        expected_second.meta.resource_version = "2".to_string();
        assert_eq!(
            seams
                .storage
                .get_flow(&flow_key("first"))
                .await
                .expect("the read succeeds"),
            Some(expected_first)
        );
        assert_eq!(
            seams
                .storage
                .get_flow(&flow_key("second"))
                .await
                .expect("the read succeeds"),
            Some(expected_second)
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

    /// Complete batches already durable when the applier wakes are folded into one projection transaction,
    /// advancing the cursor and the generated-name high-water to the group's last batch.
    #[tokio::test]
    async fn durable_batches_are_committed_as_one_group() {
        let (mut applier, seams) = applier();
        let first = flow("first", 100);
        let job = generated_job(9);
        let first_lsn = append(&seams.logstream, first.clone()).await;
        let last_lsn = append(&seams.logstream, job.clone()).await;

        applier
            .apply_next()
            .await
            .expect("one apply folds both batches");

        assert_eq!(
            seams.storage.cursor().await.expect("the read succeeds"),
            last_lsn.as_u64(),
            "the cursor covers the whole group"
        );
        assert_eq!(
            seams
                .storage
                .last_generated_sequence()
                .await
                .expect("the read succeeds"),
            9,
            "the group's highest sequence is folded"
        );
        let mut expected_flow = first;
        expected_flow.meta.resource_version = first_lsn.as_u64().to_string();
        assert_eq!(
            seams
                .storage
                .get_flow(&flow_key("first"))
                .await
                .expect("the read succeeds"),
            Some(expected_flow)
        );
        let mut expected_job = job;
        expected_job.meta.resource_version = last_lsn.as_u64().to_string();
        assert_eq!(
            seams
                .storage
                .get_job(&expected_job.meta.key())
                .await
                .expect("the read succeeds"),
            Some(expected_job)
        );
    }
}
