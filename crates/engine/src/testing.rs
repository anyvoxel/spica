//! Fixtures shared by the runtime's unit tests: a Flow at a known address, a task that does nothing, and a
//! dispatcher that answers every change with one — what the chain's seams need to see traffic without any
//! object's dispatcher existing yet.

use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use async_trait::async_trait;
use tempfile::TempDir;

use spica_logstream::LogStream;
use spica_logstream_rocksdb::RocksDbLogStream;
use spica_protocol::{
    Event, Flow, FlowSpec, FlowStatus, ObjectKey, ObjectKind, ObjectMeta, ObjectName, ObjectUid,
};
use spica_storage::Storage;
use spica_storage_rocksdb::RocksDbStorage;

use crate::error::ExecutionError;
use crate::request::Request;
use crate::runtime::dispatch::TaskDispatcher;
use crate::runtime::{Deps, Enqueuer, ReconcileCtx, Task};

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
    Flow {
        meta: ObjectMeta::new(flow_key(name), ObjectUid::from(name.len() as u128), now),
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

    async fn reconcile(&self, _ctx: &mut ReconcileCtx) -> Result<(), ExecutionError> {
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
