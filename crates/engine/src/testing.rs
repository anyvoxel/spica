//! Fixtures shared by the runtime's unit tests: a Flow at a known address, a task that does nothing, and a
//! dispatcher that answers every change with one — what the chain's seams need to see traffic without any
//! object's dispatcher existing yet.

use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use async_channel::Receiver;
use async_trait::async_trait;
use serde_json::json;
use tempfile::TempDir;

use spica_logstream::LogStream;
use spica_logstream_rocksdb::RocksDbLogStream;
use spica_protocol::{
    ActivityKind, Batch, Event, ExecutionKind, Flow, FlowKind, FlowSpec, FlowStatus, Job, JobKind,
    JobSpec, JobState, JobStatus, NoOwner, ObjectKey, ObjectKind, ObjectMeta, ObjectName,
    ObjectRef, ObjectUid,
};
use spica_storage::Storage;
use spica_storage_rocksdb::RocksDbStorage;

use crate::error::ExecutionError;
use crate::request::Request;
use crate::runtime::dispatch::TaskDispatcher;
use crate::runtime::runnable_task::RunnableTask;
use crate::runtime::scheduler::Scheduler;
use crate::runtime::{Clock, Deps, Enqueuer, ReconcileCtx, SideEffects, Task, Txn};

/// The seams a unit test runs on: a log and a projection over throwaway directories. Only the durable
/// backends exist, so a test reads and writes through the same code a run does. RocksDB keeps its files
/// open, so the guard owns the directories and must outlive every handle opened from them; it derefs to
/// [`Deps`] so a fixture can hand it back as the ambient inputs a reconcile reads.
pub(crate) struct TestSeams {
    deps: Deps,
    logstream: Arc<dyn LogStream>,
    // Dropped after the handles above them: the databases live in these directories.
    _log_dir: TempDir,
    _storage_dir: TempDir,
}

impl TestSeams {
    pub(crate) fn open() -> Self {
        let log_dir = TempDir::new().expect("a temporary directory is available");
        let storage_dir = TempDir::new().expect("a temporary directory is available");
        let logstream: Arc<dyn LogStream> = Arc::new(
            RocksDbLogStream::open(log_dir.path()).expect("the log opens in a fresh directory"),
        );
        let storage = RocksDbStorage::open(storage_dir.path())
            .expect("the projection opens in a fresh directory");
        Self {
            deps: Deps::new(Arc::new(storage)),
            logstream,
            _log_dir: log_dir,
            _storage_dir: storage_dir,
        }
    }

    pub(crate) fn logstream(&self) -> Arc<dyn LogStream> {
        Arc::clone(&self.logstream)
    }

    pub(crate) fn storage(&self) -> Arc<dyn Storage> {
        Arc::clone(&self.deps.storage)
    }

    /// The ambient inputs over the same handles. The clone shares them, not the directory guard, so it must
    /// not outlive this one.
    pub(crate) fn deps(&self) -> Deps {
        self.deps.clone()
    }

    pub(crate) fn use_fixed_clock(&mut self, now: i64) -> Arc<FixedClock> {
        let fixed = Arc::new(FixedClock::new(now));
        let clock: Arc<dyn Clock> = fixed.clone();
        self.clock = Arc::clone(&clock);
        self.timer = Arc::new(spica_timer::Timer::new(clock));
        fixed
    }
}

impl Deref for TestSeams {
    type Target = Deps;

    fn deref(&self) -> &Deps {
        &self.deps
    }
}

impl DerefMut for TestSeams {
    fn deref_mut(&mut self) -> &mut Deps {
        &mut self.deps
    }
}

/// The address of the Flow named `name`, in the default scope.
pub(crate) fn flow_key(name: &str) -> ObjectKey {
    ObjectKey::new(
        ObjectKind::Flow,
        ObjectName::new(name).expect("a fixture name is a valid label"),
    )
}

/// A Flow named `name` whose last recorded change was at `now`: a row a fixture can commit as-is, since an
/// entry holds the post-change object rather than a delta.
pub(crate) fn flow(name: &str, now: i64) -> Flow {
    let key = flow_key(name);
    Flow {
        meta: ObjectMeta::<FlowKind>::new(
            key.name,
            ObjectUid::from(name.len() as u128),
            now,
            NoOwner::new(),
        ),
        spec: FlowSpec {},
        status: FlowStatus { latest_version: 1 },
    }
}

/// A task that stages nothing, for tests about scheduling rather than reconciling.
pub(crate) struct NoopTask {
    key: ObjectKey,
}

impl NoopTask {
    pub(crate) fn new(key: ObjectKey) -> Self {
        Self { key }
    }
}

#[async_trait]
impl Task for NoopTask {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, _ctx: &mut ReconcileCtx<'_>) -> Result<(), ExecutionError> {
        Ok(())
    }
}

/// A dispatcher that answers every change with a task for the changed object, and every request with
/// nothing. It is the smallest dispatcher that still reaches the queue, so a test can watch an arrival turn
/// into work without an object's own dispatcher existing yet.
pub(crate) struct RaisesTasks;

impl TaskDispatcher for RaisesTasks {
    fn changed(&self, event: &Event, queue: &Enqueuer) {
        queue.enqueue(Box::new(NoopTask::new(event.object.key())));
    }

    fn requested(&self, _request: &Request, _queue: &Enqueuer) -> bool {
        false
    }
}

pub(crate) struct FixedClock(AtomicI64);

impl FixedClock {
    pub(crate) fn new(now: i64) -> Self {
        Self(AtomicI64::new(now))
    }

    pub(crate) fn set(&self, now: i64) {
        self.0.store(now, Ordering::SeqCst);
    }
}

impl Clock for FixedClock {
    fn now(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

pub(crate) fn txn(storage: &Arc<dyn Storage>) -> Txn<'_> {
    Txn::new(storage.as_ref()).expect("the session opens")
}

pub(crate) async fn apply_events(storage: &Arc<dyn Storage>, events: &[Event]) {
    crate::runtime::applier::apply_events(storage, events, 0)
        .await
        .expect("the write succeeds");
}

pub(crate) async fn stage_with_effects(task: &dyn Task, deps: &Deps) -> (Batch, SideEffects) {
    let mut ctx = ReconcileCtx::new(deps).expect("the session opens");
    task.reconcile(&mut ctx)
        .await
        .expect("the reconcile succeeds");
    let side_effects = ctx.take_side_effects();
    (ctx.into_batch(), side_effects)
}

pub(crate) async fn stage(task: &dyn Task, deps: &Deps) -> Batch {
    stage_with_effects(task, deps).await.0
}

/// An enqueuer over seams nothing here reaches through, plus the queue the work it raises lands in.
pub(crate) fn queue() -> (Enqueuer, Receiver<RunnableTask>, TestSeams) {
    let deps = TestSeams::open();
    let (scheduler, runnable_tasks) = Scheduler::new(deps.deps(), deps.logstream());
    (Enqueuer::new(scheduler), runnable_tasks, deps)
}

pub(crate) fn handed_out(runnable_tasks: &Receiver<RunnableTask>) -> Option<ObjectKey> {
    runnable_tasks
        .try_recv()
        .ok()
        .map(|runnable| runnable.key().clone())
}

pub(crate) fn generated_job(sequence: u64) -> Job {
    let base = ObjectName::new("run-1").expect("the fixture name is valid");
    let name = ObjectName::generated_sequence(base.base(), sequence);
    let execution = ObjectRef::<ExecutionKind>::new(base.clone(), ObjectUid::from(1u128));
    let activity = ObjectRef::<ActivityKind>::new(
        ObjectName::generated_sequence(base.base(), sequence.saturating_sub(1)),
        ObjectUid::from(8u128),
    );
    Job {
        meta: ObjectMeta::<JobKind>::new(name, ObjectUid::from(9u128), 100, activity),
        spec: JobSpec {
            resource: "pool".to_string(),
            arguments: json!({}),
            execution,
            stop: None,
            attempt: 1,
            heartbeat_seconds: None,
        },
        status: JobStatus {
            attempt: 1,
            state: JobState::Pending,
        },
    }
}
