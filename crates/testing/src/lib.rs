//! Test support for Spica's integration tests: durable seams, pausable decorators around them, and
//! polling helpers over the engine's public API. The pause lives in decorators rather than in the engine:
//! what a crash test needs is a task parked at an exact instant, and wrapping the two seams it calls is
//! the whole mechanism. Nothing the engine ships knows it is being held.

#![allow(dead_code)]

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::{mpsc, oneshot};

use spica_engine::{
    Activity, Engine, EngineBuilder, Execution, ExecutionError, Fiber, Flow, FlowVersion, Job,
    LogStream, Object, ObjectKey, ObjectKind, Storage,
};
use spica_logstream::{LogError, LogReadStream, Lsn, LsnRange, ReadEnd, Record, TailState};
use spica_logstream_rocksdb::RocksDbLogStream;
use spica_protocol::{Event, decode_event};
use spica_storage::{ActivityFilter, FiberFilter, JobFilter, Transaction};
use spica_storage_rocksdb::RocksDbStorage;

/// The directories an engine's seams live in. RocksDB keeps its files open, so the guard owns the
/// directories and must outlive every handle and engine built on them.
pub struct TestDirs {
    pub log: tempfile::TempDir,
    pub storage: tempfile::TempDir,
}

impl TestDirs {
    pub fn open() -> Self {
        Self {
            log: tempfile::tempdir().expect("a temporary directory is available"),
            storage: tempfile::tempdir().expect("a temporary directory is available"),
        }
    }
}

/// A log over the directory `dir`, which must outlive it. Concrete rather than erased, so a test that builds
/// the engine also monomorphizes it over a real backend; a caller that needs the erased handle coerces it at
/// its own return.
pub fn open_log(dir: &tempfile::TempDir) -> Arc<RocksDbLogStream> {
    Arc::new(RocksDbLogStream::open(dir.path()).expect("the log opens in a fresh directory"))
}

/// A projection over the directory `dir`, which must outlive it.
pub fn open_storage(dir: &tempfile::TempDir) -> Arc<dyn Storage> {
    Arc::new(RocksDbStorage::open(dir.path()).expect("the projection opens in a fresh directory"))
}

/// Test-side lookup of an Activity by the state it ran: an address carries a uid, so a test scans the run's
/// rows instead of deriving one. A loop can activate a state twice; the latest activation is the current one.
#[allow(async_fn_in_trait)]
pub trait ActivityLookup {
    async fn activity(
        &self,
        execution: &str,
        state: &str,
    ) -> Result<Option<Activity>, ExecutionError>;
}

impl ActivityLookup for Engine {
    async fn activity(
        &self,
        execution: &str,
        state: &str,
    ) -> Result<Option<Activity>, ExecutionError> {
        Ok(self
            .list_activities(execution)
            .await?
            .into_iter()
            .filter(|activity| activity.spec.state.state_name() == state)
            .max_by_key(|activity| {
                activity
                    .meta
                    .name
                    .suffix()
                    .map_or(0, spica_protocol::GeneratedSuffix::value)
            }))
    }
}

/// The three moments a batch passes through on its way to the projection. A crash between any two of them
/// is a different question about the same invariant: what the engine may assume after it restarts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Point {
    /// Decided but not yet durable.
    BeforeAppend,
    /// Durable but possibly not answered and not yet folded.
    AfterAppend,
    /// Durable, with the projection commit about to start.
    BeforeApply,
    /// Folded into the projection but not yet announced to the engine.
    AfterApply,
}

/// One registered hold: the point, the object whose batch it waits for (`None` matches any), and which
/// occurrence to stop on, counted from registration so a test can name "the completion, not the creation".
struct Hold {
    point: Point,
    /// A batch naming this exact address.
    key: Option<ObjectKey>,
    /// A batch naming any object of this kind. A test that targets an Activity before its uid exists cannot
    /// name its address, and the kind plus the occurrence count is what it knows instead.
    kind: Option<ObjectKind>,
    nth: usize,
    seen: usize,
}

/// The point a seam stopped at, delivered to the test so it can decide what a crash looks like from there.
pub struct Hit {
    point: Point,
    key: Option<ObjectKey>,
    position: u64,
    release: oneshot::Sender<()>,
}

impl Hit {
    pub fn point(&self) -> Point {
        self.point
    }

    pub fn position(&self) -> u64 {
        self.position
    }

    /// Let the held task continue. Dropping the `Hit` instead is also a release — the parked task sees its
    /// sender gone — which is why a crash test must tear the runtime down before it drops the hit.
    pub fn release(self) {
        let _ = self.release.send(());
    }
}

/// A commit to refuse instead of performing, so a test can see what the engine does when the projection
/// cannot fold an entry.
struct Failure {
    nth: usize,
    seen: usize,
}

/// The holds, the refused commits, and the channel a test watches for them.
pub struct Gate {
    holds: Mutex<Vec<Hold>>,
    failures: Mutex<Vec<Failure>>,
    hits: mpsc::UnboundedSender<Hit>,
}

/// The test's end of a [`Gate`]. It stays alive across a crash, so the next engine is watched by the same
/// channel.
pub struct GateWatcher {
    hits: mpsc::UnboundedReceiver<Hit>,
}

impl GateWatcher {
    /// The next point a seam reached. A seam that reached a point nobody held never reports one.
    pub async fn next(&mut self) -> Hit {
        self.hits.recv().await.expect("the gate outlives every hit")
    }
}

impl Gate {
    pub fn new() -> (Arc<Self>, GateWatcher) {
        let (hits, watcher) = mpsc::unbounded_channel();
        (
            Arc::new(Self {
                holds: Mutex::new(Vec::new()),
                failures: Mutex::new(Vec::new()),
                hits,
            }),
            GateWatcher { hits: watcher },
        )
    }

    /// Stop a task the `nth` time `point` is reached by a batch naming `key`, counted from now. Each hold
    /// fires once: a later occurrence is left alone, so the test decides every other pause explicitly.
    pub fn hold(&self, point: Point, key: Option<ObjectKey>, nth: usize) {
        assert!(nth > 0, "occurrences count from one");
        self.holds
            .lock()
            .expect("the gate is never poisoned")
            .push(Hold {
                point,
                key,
                kind: None,
                nth,
                seen: 0,
            });
    }

    /// Stop a task the `nth` time `point` is reached by a batch naming any object of `kind`, counted from
    /// now. This is what targets an object whose address is only known once it exists.
    pub fn hold_kind(&self, point: Point, kind: ObjectKind, nth: usize) {
        assert!(nth > 0, "occurrences count from one");
        self.holds
            .lock()
            .expect("the gate is never poisoned")
            .push(Hold {
                point,
                key: None,
                kind: Some(kind),
                nth,
                seen: 0,
            });
    }

    /// Refuse the `nth` commit from now on, counted like [`hold`](Self::hold). The transaction returns the
    /// same error a failing backend would, without writing anything — a projection that could not fold an
    /// entry, rather than a crash.
    pub fn fail_commit(&self, nth: usize) {
        assert!(nth > 0, "occurrences count from one");
        self.failures
            .lock()
            .expect("the gate is never poisoned")
            .push(Failure { nth, seen: 0 });
    }

    /// Whether this commit is the one a test asked to fail.
    fn should_fail_commit(&self) -> bool {
        let mut failures = self.failures.lock().expect("the gate is never poisoned");
        let mut fail = false;
        for failure in failures.iter_mut() {
            failure.seen += 1;
            if failure.seen == failure.nth {
                fail = true;
            }
        }
        fail
    }

    /// Report the point and wait for the test to release it — or to crash instead, which drops the task.
    async fn reach(&self, point: Point, keys: &[ObjectKey], position: u64) {
        let matched = {
            let mut holds = self.holds.lock().expect("the gate is never poisoned");
            let mut matched = None;
            for hold in holds.iter_mut() {
                let names_it = match (&hold.key, hold.kind) {
                    (Some(key), _) => keys.contains(key),
                    (None, Some(kind)) => keys.iter().any(|key| key.kind == kind),
                    (None, None) => true,
                };
                if hold.point != point || !names_it {
                    continue;
                }
                hold.seen += 1;
                if hold.seen == hold.nth {
                    matched = Some(hold.key.clone());
                    break;
                }
            }
            matched
        };
        let Some(key) = matched else {
            return;
        };
        let (release, released) = oneshot::channel();
        // A send failure means no watcher is left, so there is nothing to stop for: the test is gone and the
        // engine should not be parked forever waiting for it.
        if self
            .hits
            .send(Hit {
                point,
                key,
                position,
                release,
            })
            .is_ok()
        {
            let _ = released.await;
        }
    }
}

/// A log that reports each batch to the gate before and after it is appended.
pub struct PausingLogStream {
    inner: RocksDbLogStream,
    gate: Arc<Gate>,
}

/// The keys a batch names, which is what a hold matches against.
fn keys_of(records: &[Record]) -> Result<Vec<ObjectKey>, LogError> {
    records
        .iter()
        .map(|record| {
            decode_event(record)
                .map(|event| event.object.key())
                .map_err(|error| LogError::Corrupt(format!("decoding a batch record: {error}")))
        })
        .collect()
}

#[async_trait]
impl LogStream for PausingLogStream {
    async fn append_batch(&self, records: Vec<Record>) -> Result<LsnRange, LogError> {
        let keys = keys_of(&records)?;
        self.gate.reach(Point::BeforeAppend, &keys, 0).await;
        let range = self.inner.append_batch(records).await?;
        self.gate
            .reach(Point::AfterAppend, &keys, range.last().as_u64())
            .await;
        Ok(range)
    }

    async fn find_tail(&self) -> Result<TailState, LogError> {
        self.inner.find_tail().await
    }

    async fn read_stream(
        &self,
        from: Lsn,
        end: ReadEnd,
    ) -> Result<Box<dyn LogReadStream>, LogError> {
        self.inner.read_stream(from, end).await
    }
}

/// The event one record carries, or `None` when the log has no record at `lsn`.
pub async fn read_event(logstream: &Arc<dyn LogStream>, lsn: u64) -> Option<Event> {
    let lsn = Lsn::new(lsn);
    let mut reader = logstream
        .read_stream(lsn, ReadEnd::Inclusive(lsn))
        .await
        .expect("the read opens");
    reader
        .next()
        .await
        .expect("the read succeeds")
        .map(|entry| decode_event(&entry.record).expect("the record carries an event"))
}

/// Every event currently on the log, in LSN order.
pub async fn log_events(logstream: &Arc<dyn LogStream>) -> Vec<Event> {
    let TailState::Open(tail) = logstream.find_tail().await.expect("the tail reads");
    let mut reader = logstream
        .read_stream(Lsn::OLDEST, ReadEnd::Inclusive(tail.prev()))
        .await
        .expect("the read opens");
    let mut events = Vec::new();
    while let Some(entry) = reader.next().await.expect("the read succeeds") {
        events.push(decode_event(&entry.record).expect("the record carries an event"));
    }
    events
}

/// A projection that reports each applied batch to the gate. Reads pass through untouched: a hold must not
/// change what the engine can observe while it is held.
pub struct PausingStorage {
    inner: RocksDbStorage,
    gate: Arc<Gate>,
}

impl PausingStorage {
    pub fn new(inner: RocksDbStorage, gate: Arc<Gate>) -> Self {
        Self { inner, gate }
    }
}

#[async_trait]
impl Storage for PausingStorage {
    async fn get_flow(&self, key: &ObjectKey) -> Result<Option<Flow>, ExecutionError> {
        self.inner.get_flow(key).await
    }

    async fn list_flows(&self) -> Result<Vec<Flow>, ExecutionError> {
        self.inner.list_flows().await
    }

    async fn get_flow_version(
        &self,
        key: &ObjectKey,
    ) -> Result<Option<FlowVersion>, ExecutionError> {
        self.inner.get_flow_version(key).await
    }

    async fn list_flow_versions(&self) -> Result<Vec<FlowVersion>, ExecutionError> {
        self.inner.list_flow_versions().await
    }

    async fn get_execution(&self, key: &ObjectKey) -> Result<Option<Execution>, ExecutionError> {
        self.inner.get_execution(key).await
    }

    async fn list_executions(&self) -> Result<Vec<Execution>, ExecutionError> {
        self.inner.list_executions().await
    }

    async fn get_fiber(&self, key: &ObjectKey) -> Result<Option<Fiber>, ExecutionError> {
        self.inner.get_fiber(key).await
    }

    async fn list_fibers(&self, filter: FiberFilter) -> Result<Vec<Fiber>, ExecutionError> {
        self.inner.list_fibers(filter).await
    }

    async fn get_activity(&self, key: &ObjectKey) -> Result<Option<Activity>, ExecutionError> {
        self.inner.get_activity(key).await
    }

    async fn list_activities(
        &self,
        filter: ActivityFilter,
    ) -> Result<Vec<Activity>, ExecutionError> {
        self.inner.list_activities(filter).await
    }

    async fn get_job(&self, key: &ObjectKey) -> Result<Option<Job>, ExecutionError> {
        self.inner.get_job(key).await
    }

    async fn list_jobs(&self, filter: JobFilter) -> Result<Vec<Job>, ExecutionError> {
        self.inner.list_jobs(filter).await
    }

    async fn cursor(&self) -> Result<u64, ExecutionError> {
        self.inner.cursor().await
    }

    async fn last_generated_sequence(&self) -> Result<u64, ExecutionError> {
        self.inner.last_generated_sequence().await
    }

    fn begin_write(&self) -> Result<Box<dyn Transaction + '_>, ExecutionError> {
        Ok(Box::new(PausingTransaction {
            inner: self.inner.begin_write()?,
            gate: Arc::clone(&self.gate),
            written: BTreeSet::new(),
        }))
    }
}

/// A transaction that reports its writes to the gate before and after committing them.
struct PausingTransaction<'a> {
    inner: Box<dyn Transaction + 'a>,
    gate: Arc<Gate>,
    written: BTreeSet<ObjectKey>,
}

#[async_trait]
impl Transaction for PausingTransaction<'_> {
    async fn get_flow(&mut self, key: &ObjectKey) -> Result<Option<Flow>, ExecutionError> {
        self.inner.get_flow(key).await
    }

    async fn list_flows(&mut self) -> Result<Vec<Flow>, ExecutionError> {
        self.inner.list_flows().await
    }

    async fn get_flow_version(
        &mut self,
        key: &ObjectKey,
    ) -> Result<Option<FlowVersion>, ExecutionError> {
        self.inner.get_flow_version(key).await
    }

    async fn list_flow_versions(&mut self) -> Result<Vec<FlowVersion>, ExecutionError> {
        self.inner.list_flow_versions().await
    }

    async fn get_execution(
        &mut self,
        key: &ObjectKey,
    ) -> Result<Option<Execution>, ExecutionError> {
        self.inner.get_execution(key).await
    }

    async fn list_executions(&mut self) -> Result<Vec<Execution>, ExecutionError> {
        self.inner.list_executions().await
    }

    async fn get_fiber(&mut self, key: &ObjectKey) -> Result<Option<Fiber>, ExecutionError> {
        self.inner.get_fiber(key).await
    }

    async fn list_fibers(&mut self, filter: FiberFilter) -> Result<Vec<Fiber>, ExecutionError> {
        self.inner.list_fibers(filter).await
    }

    async fn get_activity(&mut self, key: &ObjectKey) -> Result<Option<Activity>, ExecutionError> {
        self.inner.get_activity(key).await
    }

    async fn list_activities(
        &mut self,
        filter: ActivityFilter,
    ) -> Result<Vec<Activity>, ExecutionError> {
        self.inner.list_activities(filter).await
    }

    async fn get_job(&mut self, key: &ObjectKey) -> Result<Option<Job>, ExecutionError> {
        self.inner.get_job(key).await
    }

    async fn list_jobs(&mut self, filter: JobFilter) -> Result<Vec<Job>, ExecutionError> {
        self.inner.list_jobs(filter).await
    }

    async fn cursor(&mut self) -> Result<u64, ExecutionError> {
        self.inner.cursor().await
    }

    async fn last_generated_sequence(&mut self) -> Result<u64, ExecutionError> {
        self.inner.last_generated_sequence().await
    }

    fn snapshot(&self) -> u64 {
        self.inner.snapshot()
    }

    fn put_flow(&mut self, flow: &Flow) -> Result<(), ExecutionError> {
        let key = flow.meta.key();
        self.inner.put_flow(flow)?;
        self.written.insert(key);
        Ok(())
    }

    fn delete_flow(&mut self, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.inner.delete_flow(key)?;
        self.written.insert(key.clone());
        Ok(())
    }

    fn put_flow_version(&mut self, version: &FlowVersion) -> Result<(), ExecutionError> {
        let key = version.meta.key();
        self.inner.put_flow_version(version)?;
        self.written.insert(key);
        Ok(())
    }

    fn delete_flow_version(&mut self, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.inner.delete_flow_version(key)?;
        self.written.insert(key.clone());
        Ok(())
    }

    fn put_execution(&mut self, execution: &Execution) -> Result<(), ExecutionError> {
        let key = execution.meta.key();
        self.inner.put_execution(execution)?;
        self.written.insert(key);
        Ok(())
    }

    fn delete_execution(&mut self, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.inner.delete_execution(key)?;
        self.written.insert(key.clone());
        Ok(())
    }

    fn put_fiber(&mut self, fiber: &Fiber) -> Result<(), ExecutionError> {
        let key = fiber.meta.key();
        self.inner.put_fiber(fiber)?;
        self.written.insert(key);
        Ok(())
    }

    fn delete_fiber(&mut self, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.inner.delete_fiber(key)?;
        self.written.insert(key.clone());
        Ok(())
    }

    fn put_activity(&mut self, activity: &Activity) -> Result<(), ExecutionError> {
        let key = activity.meta.key();
        self.inner.put_activity(activity)?;
        self.written.insert(key);
        Ok(())
    }

    fn delete_activity(&mut self, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.inner.delete_activity(key)?;
        self.written.insert(key.clone());
        Ok(())
    }

    fn put_job(&mut self, job: &Job) -> Result<(), ExecutionError> {
        let key = job.meta.key();
        self.inner.put_job(job)?;
        self.written.insert(key);
        Ok(())
    }

    fn delete_job(&mut self, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.inner.delete_job(key)?;
        self.written.insert(key.clone());
        Ok(())
    }

    async fn commit(
        self: Box<Self>,
        cursor: u64,
        last_generated_sequence: u64,
    ) -> Result<(), ExecutionError> {
        let Self {
            inner,
            gate,
            written,
        } = *self;
        let keys: Vec<ObjectKey> = written.into_iter().collect();
        if gate.should_fail_commit() {
            inner.cancel();
            return Err(ExecutionError::Storage(
                "the projection was made to fail this commit".to_string(),
            ));
        }
        gate.reach(Point::BeforeApply, &keys, cursor).await;
        inner.commit(cursor, last_generated_sequence).await?;
        gate.reach(Point::AfterApply, &keys, cursor).await;
        Ok(())
    }

    fn cancel(self: Box<Self>) {
        let Self { inner, .. } = *self;
        inner.cancel();
    }
}

/// A running engine over the pausing seams, with the access a crash test needs from outside the gate.
pub struct Server {
    pub engine: Engine,
    pub gate: Arc<Gate>,
    logstream: Arc<dyn LogStream>,
}

impl Server {
    /// How many records the log holds. It reads around the gate, since a test may count while a task is held.
    pub async fn entries(&self) -> u64 {
        entry_count(&self.logstream).await
    }

    /// The last logged row for the Activity `state` of `execution`, after consumed rows leave the projection.
    pub async fn logged_activity(&self, execution: &str, state: &str) -> Activity {
        logged_activity(&self.logstream, execution, state).await
    }

    /// The last logged row for the root Fiber of `execution`, after a consumed frame leaves the projection.
    pub async fn logged_fiber(&self, execution: &str) -> Fiber {
        logged_fiber(&self.logstream, execution).await
    }
}

/// One thread, so every task the engine spawns runs on the thread the test controls: a crash is then just
/// stopping the runtime, with nothing left running behind it.
pub fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime can be built")
}

/// RocksDB releases a directory only once its last handle is dropped, and the runtime keeps its handles a
/// moment after the engine it served is gone — so a reopen waits for the lock instead of assuming the
/// shutdown has already run.
async fn reopen<T, E: std::fmt::Display>(mut open: impl FnMut() -> Result<T, E>) -> T {
    let mut last = String::new();
    for _ in 0..500 {
        match open() {
            Ok(seam) => return seam,
            Err(error) => last = error.to_string(),
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the durable seams did not reopen in time: {last}");
}

/// An engine over the durable seams at `log` and `storage`, wrapped so its tasks can be held.
pub async fn start(log: &Path, storage: &Path) -> (Server, GateWatcher) {
    let (gate, watcher) = Gate::new();
    (start_with(gate, log, storage).await, watcher)
}

/// The same engine over a gate the caller already holds and can register holds on before it builds. That is
/// what a test needs when the work it wants to stop happens during [`build`](EngineBuilder::build)'s replay.
pub async fn start_with(gate: Arc<Gate>, log: &Path, storage: &Path) -> Server {
    let logstream: Arc<dyn LogStream> = Arc::new(PausingLogStream {
        inner: reopen(|| RocksDbLogStream::open(log)).await,
        gate: Arc::clone(&gate),
    });
    let projection: Arc<dyn Storage> = Arc::new(PausingStorage::new(
        reopen(|| RocksDbStorage::open(storage)).await,
        Arc::clone(&gate),
    ));
    let engine = EngineBuilder::new(Arc::clone(&logstream), projection)
        .build()
        .await
        .expect("the engine builds");
    Server {
        engine,
        gate,
        logstream,
    }
}

/// Kill the engine and everything it spawned: dropping the runtime drops the parked tasks, which is as close
/// to losing the process as an in-process test can get. The caller must still be holding the `Hit` the engine
/// stopped at — dropping it first would release the task instead of losing it.
pub fn crash(server: Server, runtime: tokio::runtime::Runtime) {
    drop(server);
    kill(runtime);
}

/// Kill everything the runtime runs without a server to drop first — the case when the crash lands inside
/// [`build`](EngineBuilder::build), which never returned one.
pub fn kill(runtime: tokio::runtime::Runtime) {
    runtime.shutdown_timeout(Duration::from_secs(5));
}

/// The position the projection has folded up to, read straight from its directory.
pub async fn cursor(storage: &Path) -> u64 {
    let projection = reopen(|| RocksDbStorage::open(storage)).await;
    projection.cursor().await.expect("the cursor reads back")
}

/// Drop the projection's cursor so the next start replays the log from the beginning. This is the recovery a
/// projection that lost some of its rows would need, and it is safe precisely because every entry is a full
/// post-image: replaying an entry twice writes the same row twice.
pub fn reset_cursor(storage: &Path) {
    let mut options = rocksdb::Options::default();
    options.create_if_missing(false);
    for _ in 0..500 {
        let opened = rocksdb::DB::open_cf(
            &options,
            storage,
            [
                "flows",
                "flow_versions",
                "executions",
                "fibers",
                "activities",
                "jobs",
                "children",
                "meta",
            ],
        );
        if let Ok(db) = opened {
            let meta = db
                .cf_handle("meta")
                .expect("the projection keeps a meta column family");
            db.delete_cf(meta, b"cursor")
                .expect("the cursor is removed");
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("the projection did not reopen for the cursor reset");
}

/// An engine over fresh durable seams, with the log it was built on and the directories they live in.
pub async fn engine() -> (Engine, Arc<dyn LogStream>, TestDirs) {
    let dirs = TestDirs::open();
    let logstream = open_log(&dirs.log);
    let engine = EngineBuilder::new(Arc::clone(&logstream), open_storage(&dirs.storage))
        .build()
        .await
        .expect("the engine builds");
    (engine, logstream, dirs)
}

/// An engine over the durable seams at `log` and `storage`, with the log handle a test reads back.
pub async fn engine_over(log: &Path, storage: &Path) -> (Engine, Arc<dyn LogStream>) {
    let logstream: Arc<dyn LogStream> = Arc::new(reopen(|| RocksDbLogStream::open(log)).await);
    let projection: Arc<dyn Storage> = Arc::new(reopen(|| RocksDbStorage::open(storage)).await);
    let engine = EngineBuilder::new(Arc::clone(&logstream), projection)
        .build()
        .await
        .expect("the engine builds");
    (engine, logstream)
}

/// How many records the log holds.
pub async fn entry_count(logstream: &Arc<dyn LogStream>) -> u64 {
    let TailState::Open(tail) = logstream.find_tail().await.expect("the tail reads");
    tail.as_u64().saturating_sub(1)
}

/// Wait until `count` Flows read back. A request answers once its write is durable, but the projection
/// catches up a moment later, so what a caller waits on is still the state it produces.
pub async fn flows_once_there_are(engine: &Engine, count: usize) -> Vec<Flow> {
    for _ in 0..200 {
        let flows = engine.list_flows().await.expect("the read succeeds");
        if flows.len() == count {
            return flows;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the engine did not create {count} flows in time");
}

/// Wait until the named Flow reads back at all.
pub async fn flow_until(engine: &Engine, name: &str) -> Flow {
    for _ in 0..200 {
        if let Some(flow) = engine.get_flow(name).await.expect("the read succeeds") {
            return flow;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the engine did not create the flow {name:?} in time");
}

/// Wait until the named Flow points at `latest_version`.
pub async fn flow_once_at(engine: &Engine, name: &str, latest_version: u64) -> Flow {
    for _ in 0..200 {
        if let Some(flow) = engine.get_flow(name).await.expect("the read succeeds")
            && flow.status.latest_version == latest_version
        {
            return flow;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the engine did not move {name:?} to version {latest_version} in time");
}

/// Wait until the named Execution reads back in the state the run is expected to reach.
pub async fn execution_until(
    engine: &Engine,
    name: &str,
    done: impl Fn(&Execution) -> bool,
) -> Execution {
    for _ in 0..500 {
        if let Some(execution) = engine.get_execution(name).await.expect("the read succeeds")
            && done(&execution)
        {
            return execution;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the engine did not move the execution {name:?} to the expected state in time");
}

/// Wait until the named Execution is gone from the projection.
pub async fn execution_gone(engine: &Engine, name: &str) {
    for _ in 0..200 {
        if engine
            .get_execution(name)
            .await
            .expect("the read succeeds")
            .is_none()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the engine did not remove the execution {name:?} in time");
}

/// Wait until the named Execution's consumed Activity rows and root Fiber are gone from the projection.
pub async fn consumed_objects_gone(engine: &Engine, execution: &str) {
    for _ in 0..500 {
        let drained = engine
            .list_activities(execution)
            .await
            .expect("the read succeeds")
            .is_empty();
        let frameless = engine
            .get_fiber(execution)
            .await
            .expect("the read succeeds")
            .is_none();
        if drained && frameless {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the engine did not remove the consumed objects of {execution:?} in time");
}

/// The last row the log recorded for the Activity `state` of `execution`: consumed Activities leave the
/// projection, so their final status is read back from the log.
pub async fn logged_activity(
    logstream: &Arc<dyn LogStream>,
    execution: &str,
    state: &str,
) -> Activity {
    log_events(logstream)
        .await
        .into_iter()
        .rev()
        .find_map(|event| match event.object {
            Object::Activity(activity)
                if activity.meta.name.is_generated()
                    && activity.meta.name.base().as_str() == execution
                    && activity.spec.state.state_name() == state =>
            {
                Some(activity)
            }
            _ => None,
        })
        .expect("the log recorded the activity")
}

/// The last row the log recorded for the root Fiber of `execution`: a consumed Fiber leaves the projection,
/// so its final status is read back from the log.
pub async fn logged_fiber(logstream: &Arc<dyn LogStream>, execution: &str) -> Fiber {
    log_events(logstream)
        .await
        .into_iter()
        .rev()
        .find_map(|event| match event.object {
            Object::Fiber(fiber) if fiber.meta.name.as_str() == execution => Some(fiber),
            _ => None,
        })
        .expect("the log recorded the fiber")
}

/// Wait until the named Activity reads back in the state the test is looking for.
pub async fn activity_until(
    engine: &Engine,
    execution: &str,
    state: &str,
    done: impl Fn(&Activity) -> bool,
) -> Activity {
    for _ in 0..500 {
        if let Some(activity) = engine
            .activity(execution, state)
            .await
            .expect("the read succeeds")
            && done(&activity)
        {
            return activity;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "the engine did not move the activity {execution}.{state} to the expected state in time"
    );
}

/// Wait until the named Execution owns a Job in the state the test is looking for.
pub async fn job_until(engine: &Engine, execution: &str, done: impl Fn(&Job) -> bool) -> Job {
    for _ in 0..500 {
        for job in engine
            .list_jobs(execution)
            .await
            .expect("the read succeeds")
        {
            if done(&job) {
                return job;
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the engine did not create the job for {execution:?} in time");
}
