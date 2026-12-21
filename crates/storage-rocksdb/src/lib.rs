//! A durable [`Storage`] on RocksDB: one column family per kind, and a cursor that commits in the same
//! batch as the rows it describes.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use rocksdb::{ColumnFamily, DB, IteratorMode, Options, WriteBatch};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tracing::debug;

use spica_protocol::{
    Activity, Batch, Event, Execution, ExecutionError, Fiber, Flow, FlowVersion, Job, ObjectKey,
    ObjectMeta,
};
use spica_storage::{Storage, Txn};

const FLOWS: &str = "flows";
const FLOW_VERSIONS: &str = "flow_versions";
const EXECUTIONS: &str = "executions";
const FIBERS: &str = "fibers";
const ACTIVITIES: &str = "activities";
const JOBS: &str = "jobs";
/// The projection's own bookkeeping: the format marker and the cursor.
const META: &str = "meta";
const FORMAT_VERSION_KEY: &[u8] = b"format_version";
const CURSOR_KEY: &[u8] = b"cursor";
/// The highest generated-name sequence folded, so a restart resumes minting suffixes above every derived
/// name already recorded.
const LAST_GENERATED_SEQUENCE_KEY: &[u8] = b"last_generated_sequence";
/// Bumped whenever an existing directory would be misread by the code that opens it.
///
/// Format 6 stores ULID string uids and generated-name sequence high-water; format 5 stored numeric uids
/// and the compiled state machine, state paths, definitions, and scope entry paths on rows.
const FORMAT_VERSION: u64 = 6;

/// A projection kept in one RocksDB directory. It is a cache of the log, so it may be discarded at any
/// time; what it does have to do is commit its rows and its cursor together.
pub struct RocksDbStorage {
    db: Arc<DB>,
}

impl RocksDbStorage {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ExecutionError> {
        let path = path.as_ref();
        let mut options = Options::default();
        options.create_if_missing(true);
        options.create_missing_column_families(true);
        let db = DB::open_cf(
            &options,
            path,
            [
                FLOWS,
                FLOW_VERSIONS,
                EXECUTIONS,
                FIBERS,
                ACTIVITIES,
                JOBS,
                META,
            ],
        )
        .map_err(|error| {
            ExecutionError::Storage(format!(
                "opening the projection at {}: {error}",
                path.display()
            ))
        })?;
        // The database is wrapped before it is checked, so the format marker is answered by the projection
        // the caller gets — a failed check drops it and the directory it holds open.
        let storage = Self { db: Arc::new(db) };
        storage.check_format(path)?;
        Ok(storage)
    }

    /// One column family this projection opened with.
    fn cf(&self, name: &str) -> &ColumnFamily {
        self.db
            .cf_handle(name)
            .expect("the projection opens every column family it names")
    }

    /// Refuse a directory written in a format this build does not read, and stamp a new one so an older build
    /// refuses the data instead of misreading it.
    fn check_format(&self, path: &Path) -> Result<(), ExecutionError> {
        let meta = self.cf(META);
        let refuse = |detail: String| {
            ExecutionError::Storage(format!(
                "the projection at {} was not written in format {FORMAT_VERSION}: {detail}",
                path.display()
            ))
        };
        let Some(stored) = self
            .db
            .get_cf(meta, FORMAT_VERSION_KEY)
            .map_err(|error| refuse(format!("reading the format marker: {error}")))?
        else {
            self.db
                .put_cf(meta, FORMAT_VERSION_KEY, FORMAT_VERSION.to_be_bytes())
                .map_err(|error| refuse(format!("writing the format marker: {error}")))?;
            return Ok(());
        };
        let stored = u64::from_be_bytes(
            stored
                .as_slice()
                .try_into()
                .map_err(|_| refuse("the format marker is not a version number".to_string()))?,
        );
        if stored != FORMAT_VERSION {
            return Err(refuse(format!("it holds format {stored}")));
        }
        Ok(())
    }

    fn read_cursor(&self) -> Result<u64, ExecutionError> {
        let cursor = self
            .db
            .get_cf(self.cf(META), CURSOR_KEY)
            .map_err(|error| ExecutionError::Storage(format!("reading the cursor: {error}")))?;
        let Some(bytes) = cursor else {
            return Ok(0);
        };
        Ok(u64::from_be_bytes(bytes.as_slice().try_into().map_err(
            |_| ExecutionError::Storage("the cursor is not a position".to_string()),
        )?))
    }

    fn read_last_generated_sequence(&self) -> Result<u64, ExecutionError> {
        let sequence = self
            .db
            .get_cf(self.cf(META), LAST_GENERATED_SEQUENCE_KEY)
            .map_err(|error| {
                ExecutionError::Storage(format!("reading the last generated sequence: {error}"))
            })?;
        let Some(bytes) = sequence else {
            return Ok(0);
        };
        Ok(u64::from_be_bytes(bytes.as_slice().try_into().map_err(
            |_| ExecutionError::Storage("the last generated sequence is not a number".to_string()),
        )?))
    }

    fn encode<T: Serialize>(&self, value: &T) -> Result<Vec<u8>, ExecutionError> {
        serde_json::to_vec(value)
            .map_err(|error| ExecutionError::Storage(format!("encoding a row: {error}")))
    }

    fn read_row<T: DeserializeOwned>(
        &self,
        kind: &str,
        key: &ObjectKey,
    ) -> Result<Option<T>, ExecutionError> {
        let encoded = self.encode(key)?;
        let Some(bytes) = self
            .db
            .get_cf(self.cf(kind), encoded)
            .map_err(|error| ExecutionError::Storage(format!("reading {key}: {error}")))?
        else {
            return Ok(None);
        };
        serde_json::from_slice(&bytes)
            .map_err(|error| ExecutionError::Storage(format!("decoding {key}: {error}")))
    }

    fn list_rows<T: DeserializeOwned>(&self, kind: &str) -> Result<Vec<T>, ExecutionError> {
        self.db
            .iterator_cf(self.cf(kind), IteratorMode::Start)
            .map(|entry| {
                let (_, bytes) = entry
                    .map_err(|error| ExecutionError::Storage(format!("scanning rows: {error}")))?;
                serde_json::from_slice(&bytes)
                    .map_err(|error| ExecutionError::Storage(format!("decoding a row: {error}")))
            })
            .collect()
    }
}

#[async_trait]
impl Storage for RocksDbStorage {
    async fn get_flow(&self, key: &ObjectKey) -> Result<Option<Flow>, ExecutionError> {
        self.read_row(FLOWS, key)
    }

    async fn list_flows(&self) -> Result<Vec<Flow>, ExecutionError> {
        let mut flows: Vec<Flow> = self.list_rows(FLOWS)?;
        flows.sort_by_key(|flow| flow.meta.key());
        Ok(flows)
    }

    async fn get_flow_version(
        &self,
        key: &ObjectKey,
    ) -> Result<Option<FlowVersion>, ExecutionError> {
        self.read_row(FLOW_VERSIONS, key)
    }

    async fn list_flow_versions(&self) -> Result<Vec<FlowVersion>, ExecutionError> {
        let mut versions: Vec<FlowVersion> = self.list_rows(FLOW_VERSIONS)?;
        versions.sort_by_key(|version| version.meta.key());
        Ok(versions)
    }

    async fn get_execution(&self, key: &ObjectKey) -> Result<Option<Execution>, ExecutionError> {
        self.read_row(EXECUTIONS, key)
    }

    async fn list_executions(&self) -> Result<Vec<Execution>, ExecutionError> {
        let mut executions: Vec<Execution> = self.list_rows(EXECUTIONS)?;
        executions.sort_by_key(|execution| execution.meta.key());
        Ok(executions)
    }

    async fn get_fiber(&self, key: &ObjectKey) -> Result<Option<Fiber>, ExecutionError> {
        self.read_row(FIBERS, key)
    }

    async fn list_fibers(&self) -> Result<Vec<Fiber>, ExecutionError> {
        let mut fibers: Vec<Fiber> = self.list_rows(FIBERS)?;
        fibers.sort_by_key(|fiber| fiber.meta.key());
        Ok(fibers)
    }

    async fn get_activity(&self, key: &ObjectKey) -> Result<Option<Activity>, ExecutionError> {
        self.read_row(ACTIVITIES, key)
    }

    async fn list_activities(&self) -> Result<Vec<Activity>, ExecutionError> {
        let mut activities: Vec<Activity> = self.list_rows(ACTIVITIES)?;
        activities.sort_by_key(|activity| activity.meta.key());
        Ok(activities)
    }

    async fn get_job(&self, key: &ObjectKey) -> Result<Option<Job>, ExecutionError> {
        self.read_row(JOBS, key)
    }

    async fn list_jobs(&self) -> Result<Vec<Job>, ExecutionError> {
        let mut jobs: Vec<Job> = self.list_rows(JOBS)?;
        jobs.sort_by_key(|job| job.meta.key());
        Ok(jobs)
    }

    async fn cursor(&self) -> Result<u64, ExecutionError> {
        self.read_cursor()
    }

    async fn last_generated_sequence(&self) -> Result<u64, ExecutionError> {
        self.read_last_generated_sequence()
    }

    fn begin(&self) -> Box<dyn Txn> {
        // The cursor is read up front because a transaction that never moves it still commits it; defaulting
        // to 0 after a failed read would rewind the projection. The fault turns into a failed commit instead.
        let mut fault = None;
        let position = match self.read_cursor() {
            Ok(cursor) => cursor,
            Err(error) => {
                fault = Some(error.to_string());
                0
            }
        };
        let sequence = match self.read_last_generated_sequence() {
            Ok(sequence) => sequence,
            Err(error) => {
                fault.get_or_insert_with(|| error.to_string());
                0
            }
        };
        Box::new(RocksDbTxn {
            db: Arc::clone(&self.db),
            position,
            sequence,
            staged_flows: BTreeMap::new(),
            staged_flow_versions: BTreeMap::new(),
            staged_executions: BTreeMap::new(),
            staged_fibers: BTreeMap::new(),
            staged_activities: BTreeMap::new(),
            staged_jobs: BTreeMap::new(),
            events: Vec::new(),
            fault: Mutex::new(fault),
        })
    }
}

/// A transaction over [`RocksDbStorage`]. Staged rows are buffered typed, so the session reads its own
/// writes back, and as the ordered events [`into_batch`](Txn::into_batch) hands to the log.
///
/// Point reads are synchronous in RocksDB, so the landing rules are checked at stage time against what is
/// committed, exactly as an in-memory projection would check them — no guard has to wait for the commit.
struct RocksDbTxn {
    db: Arc<DB>,
    position: u64,
    sequence: u64,
    /// `Some` is a create or an update, `None` a removal: the log needs to know which of the two a staged
    /// key holds before the session commits.
    staged_flows: BTreeMap<ObjectKey, Option<Flow>>,
    staged_flow_versions: BTreeMap<ObjectKey, Option<FlowVersion>>,
    staged_executions: BTreeMap<ObjectKey, Option<Execution>>,
    staged_fibers: BTreeMap<ObjectKey, Option<Fiber>>,
    staged_activities: BTreeMap<ObjectKey, Option<Activity>>,
    staged_jobs: BTreeMap<ObjectKey, Option<Job>>,
    events: Vec<Event>,
    /// The first failure of a guard's read. A write that could not be guarded must not be staged, and a batch
    /// missing a write it was asked for must not commit silently, so the fault fails the whole transaction.
    fault: Mutex<Option<String>>,
}

impl RocksDbTxn {
    fn cf(&self, name: &str) -> &ColumnFamily {
        self.db
            .cf_handle(name)
            .expect("the projection opens every column family it names")
    }

    fn encode<T: Serialize>(&self, value: &T) -> Result<Vec<u8>, ExecutionError> {
        serde_json::to_vec(value)
            .map_err(|error| ExecutionError::Storage(format!("encoding a row: {error}")))
    }

    fn read_row<T: DeserializeOwned>(
        &self,
        kind: &str,
        key: &ObjectKey,
    ) -> Result<Option<T>, ExecutionError> {
        let encoded = self.encode(key)?;
        let Some(bytes) = self
            .db
            .get_cf(self.cf(kind), encoded)
            .map_err(|error| ExecutionError::Storage(format!("reading {key}: {error}")))?
        else {
            return Ok(None);
        };
        serde_json::from_slice(&bytes)
            .map_err(|error| ExecutionError::Storage(format!("decoding {key}: {error}")))
    }

    fn list_rows<T: DeserializeOwned>(&self, kind: &str) -> Result<Vec<T>, ExecutionError> {
        self.db
            .iterator_cf(self.cf(kind), IteratorMode::Start)
            .map(|entry| {
                let (_, bytes) = entry
                    .map_err(|error| ExecutionError::Storage(format!("scanning rows: {error}")))?;
                serde_json::from_slice(&bytes)
                    .map_err(|error| ExecutionError::Storage(format!("decoding a row: {error}")))
            })
            .collect()
    }

    /// The row this transaction can see at `key`: what it staged — including a staged removal, which hides
    /// the committed row — or else what is committed.
    fn current<T: DeserializeOwned + Clone>(
        &self,
        staged: &BTreeMap<ObjectKey, Option<T>>,
        column_family: &str,
        key: &ObjectKey,
    ) -> Option<T> {
        if let Some(row) = staged.get(key) {
            return row.clone();
        }
        match self.read_row(column_family, key) {
            Ok(row) => row,
            Err(error) => {
                self.fault
                    .lock()
                    .expect("the fault lock is never poisoned")
                    .get_or_insert_with(|| error.to_string());
                None
            }
        }
    }

    /// Deletion is sticky: a parent marks the Activity it owns through the parent's transaction, so an update
    /// computed before that mark must not clear it. The uid guard cannot catch this — both writes name the
    /// same incarnation.
    fn keep_deletion_timestamp(&self, meta: &mut ObjectMeta, committed: Option<i64>) {
        if committed.is_some() {
            meta.deletion_timestamp = committed;
        }
    }

    /// Apply one kind's staged rows to the batch: a create or an update puts, a removal deletes.
    fn fold_into_batch<T: Serialize>(
        &self,
        batch: &mut WriteBatch,
        kind: &str,
        staged: BTreeMap<ObjectKey, Option<T>>,
    ) -> Result<(), ExecutionError> {
        let column_family = self.cf(kind);
        for (key, row) in staged {
            let key = self.encode(&key)?;
            match row {
                Some(row) => batch.put_cf(column_family, key, self.encode(&row)?),
                None => batch.delete_cf(column_family, key),
            }
        }
        Ok(())
    }
}

#[async_trait]
impl Txn for RocksDbTxn {
    fn create_flow(&mut self, flow: Flow) {
        self.staged_flows
            .insert(flow.meta.key(), Some(flow.clone()));
        self.events.push(Event::created(flow));
    }

    fn update_flow(&mut self, flow: Flow) {
        let key = flow.meta.key();
        let Some(committed) = self.current(&self.staged_flows, FLOWS, &key) else {
            debug!(key = %key, "dropped an update: the row no longer exists");
            return;
        };
        if committed.meta.uid != flow.meta.uid {
            debug!(key = %key, "dropped an update: the row belongs to another incarnation");
            return;
        }
        let mut flow = flow;
        self.keep_deletion_timestamp(&mut flow.meta, committed.meta.deletion_timestamp);
        self.staged_flows.insert(key, Some(flow.clone()));
        self.events.push(Event::modified(flow));
    }

    fn delete_flow(&mut self, flow: Flow) {
        let key = flow.meta.key();
        let Some(committed) = self.current(&self.staged_flows, FLOWS, &key) else {
            debug!(key = %key, "dropped a delete: the row no longer exists");
            return;
        };
        if committed.meta.uid != flow.meta.uid {
            debug!(key = %key, "dropped a delete: the row belongs to another incarnation");
            return;
        }
        self.staged_flows.insert(key, None);
        self.events.push(Event::deleted(flow));
    }

    fn create_flow_version(&mut self, version: FlowVersion) {
        self.staged_flow_versions
            .insert(version.meta.key(), Some(version.clone()));
        self.events.push(Event::created(version));
    }

    fn update_flow_version(&mut self, version: FlowVersion) {
        let key = version.meta.key();
        let Some(committed) = self.current(&self.staged_flow_versions, FLOW_VERSIONS, &key) else {
            debug!(key = %key, "dropped an update: the row no longer exists");
            return;
        };
        if committed.meta.uid != version.meta.uid {
            debug!(key = %key, "dropped an update: the row belongs to another incarnation");
            return;
        }
        let mut version = version;
        self.keep_deletion_timestamp(&mut version.meta, committed.meta.deletion_timestamp);
        self.staged_flow_versions.insert(key, Some(version.clone()));
        self.events.push(Event::modified(version));
    }

    fn delete_flow_version(&mut self, version: FlowVersion) {
        let key = version.meta.key();
        let Some(committed) = self.current(&self.staged_flow_versions, FLOW_VERSIONS, &key) else {
            debug!(key = %key, "dropped a delete: the row no longer exists");
            return;
        };
        if committed.meta.uid != version.meta.uid {
            debug!(key = %key, "dropped a delete: the row belongs to another incarnation");
            return;
        }
        self.staged_flow_versions.insert(key, None);
        self.events.push(Event::deleted(version));
    }

    fn create_execution(&mut self, execution: Execution) {
        self.staged_executions
            .insert(execution.meta.key(), Some(execution.clone()));
        self.events.push(Event::created(execution));
    }

    fn update_execution(&mut self, execution: Execution) {
        let key = execution.meta.key();
        let Some(committed) = self.current(&self.staged_executions, EXECUTIONS, &key) else {
            debug!(key = %key, "dropped an update: the row no longer exists");
            return;
        };
        if committed.meta.uid != execution.meta.uid {
            debug!(key = %key, "dropped an update: the row belongs to another incarnation");
            return;
        }
        let mut execution = execution;
        self.keep_deletion_timestamp(&mut execution.meta, committed.meta.deletion_timestamp);
        self.staged_executions.insert(key, Some(execution.clone()));
        self.events.push(Event::modified(execution));
    }

    fn delete_execution(&mut self, execution: Execution) {
        let key = execution.meta.key();
        let Some(committed) = self.current(&self.staged_executions, EXECUTIONS, &key) else {
            debug!(key = %key, "dropped a delete: the row no longer exists");
            return;
        };
        if committed.meta.uid != execution.meta.uid {
            debug!(key = %key, "dropped a delete: the row belongs to another incarnation");
            return;
        }
        self.staged_executions.insert(key, None);
        self.events.push(Event::deleted(execution));
    }

    fn create_fiber(&mut self, fiber: Fiber) {
        self.staged_fibers
            .insert(fiber.meta.key(), Some(fiber.clone()));
        self.events.push(Event::created(fiber));
    }

    fn update_fiber(&mut self, fiber: Fiber) {
        let key = fiber.meta.key();
        let Some(committed) = self.current(&self.staged_fibers, FIBERS, &key) else {
            debug!(key = %key, "dropped an update: the row no longer exists");
            return;
        };
        if committed.meta.uid != fiber.meta.uid {
            debug!(key = %key, "dropped an update: the row belongs to another incarnation");
            return;
        }
        let mut fiber = fiber;
        self.keep_deletion_timestamp(&mut fiber.meta, committed.meta.deletion_timestamp);
        self.staged_fibers.insert(key, Some(fiber.clone()));
        self.events.push(Event::modified(fiber));
    }

    fn delete_fiber(&mut self, fiber: Fiber) {
        let key = fiber.meta.key();
        let Some(committed) = self.current(&self.staged_fibers, FIBERS, &key) else {
            debug!(key = %key, "dropped a delete: the row no longer exists");
            return;
        };
        if committed.meta.uid != fiber.meta.uid {
            debug!(key = %key, "dropped a delete: the row belongs to another incarnation");
            return;
        }
        self.staged_fibers.insert(key, None);
        self.events.push(Event::deleted(fiber));
    }

    fn create_activity(&mut self, activity: Activity) {
        self.staged_activities
            .insert(activity.meta.key(), Some(activity.clone()));
        self.events.push(Event::created(activity));
    }

    fn update_activity(&mut self, activity: Activity) {
        let key = activity.meta.key();
        let Some(committed) = self.current(&self.staged_activities, ACTIVITIES, &key) else {
            debug!(key = %key, "dropped an update: the row no longer exists");
            return;
        };
        if committed.meta.uid != activity.meta.uid {
            debug!(key = %key, "dropped an update: the row belongs to another incarnation");
            return;
        }
        let mut activity = activity;
        self.keep_deletion_timestamp(&mut activity.meta, committed.meta.deletion_timestamp);
        self.staged_activities.insert(key, Some(activity.clone()));
        self.events.push(Event::modified(activity));
    }

    fn delete_activity(&mut self, activity: Activity) {
        let key = activity.meta.key();
        let Some(committed) = self.current(&self.staged_activities, ACTIVITIES, &key) else {
            debug!(key = %key, "dropped a delete: the row no longer exists");
            return;
        };
        if committed.meta.uid != activity.meta.uid {
            debug!(key = %key, "dropped a delete: the row belongs to another incarnation");
            return;
        }
        self.staged_activities.insert(key, None);
        self.events.push(Event::deleted(activity));
    }

    fn create_job(&mut self, job: Job) {
        self.staged_jobs.insert(job.meta.key(), Some(job.clone()));
        self.events.push(Event::created(job));
    }

    fn update_job(&mut self, job: Job) {
        let key = job.meta.key();
        let Some(committed) = self.current(&self.staged_jobs, JOBS, &key) else {
            debug!(key = %key, "dropped an update: the row no longer exists");
            return;
        };
        if committed.meta.uid != job.meta.uid {
            debug!(key = %key, "dropped an update: the row belongs to another incarnation");
            return;
        }
        let mut job = job;
        self.keep_deletion_timestamp(&mut job.meta, committed.meta.deletion_timestamp);
        self.staged_jobs.insert(key, Some(job.clone()));
        self.events.push(Event::modified(job));
    }

    fn delete_job(&mut self, job: Job) {
        let key = job.meta.key();
        let Some(committed) = self.current(&self.staged_jobs, JOBS, &key) else {
            debug!(key = %key, "dropped a delete: the row no longer exists");
            return;
        };
        if committed.meta.uid != job.meta.uid {
            debug!(key = %key, "dropped a delete: the row belongs to another incarnation");
            return;
        }
        self.staged_jobs.insert(key, None);
        self.events.push(Event::deleted(job));
    }

    async fn get_flow(&self, key: &ObjectKey) -> Result<Option<Flow>, ExecutionError> {
        // Last staged write wins, so a row this transaction wrote twice reads back as it will be.
        if let Some(staged) = self.staged_flows.get(key) {
            return Ok(staged.clone());
        }
        self.read_row(FLOWS, key)
    }

    async fn get_flow_version(
        &self,
        key: &ObjectKey,
    ) -> Result<Option<FlowVersion>, ExecutionError> {
        if let Some(staged) = self.staged_flow_versions.get(key) {
            return Ok(staged.clone());
        }
        self.read_row(FLOW_VERSIONS, key)
    }

    async fn get_execution(&self, key: &ObjectKey) -> Result<Option<Execution>, ExecutionError> {
        if let Some(staged) = self.staged_executions.get(key) {
            return Ok(staged.clone());
        }
        self.read_row(EXECUTIONS, key)
    }

    async fn get_fiber(&self, key: &ObjectKey) -> Result<Option<Fiber>, ExecutionError> {
        if let Some(staged) = self.staged_fibers.get(key) {
            return Ok(staged.clone());
        }
        self.read_row(FIBERS, key)
    }

    async fn get_activity(&self, key: &ObjectKey) -> Result<Option<Activity>, ExecutionError> {
        if let Some(staged) = self.staged_activities.get(key) {
            return Ok(staged.clone());
        }
        self.read_row(ACTIVITIES, key)
    }

    async fn get_job(&self, key: &ObjectKey) -> Result<Option<Job>, ExecutionError> {
        if let Some(staged) = self.staged_jobs.get(key) {
            return Ok(staged.clone());
        }
        self.read_row(JOBS, key)
    }

    async fn list_jobs(&self) -> Result<Vec<Job>, ExecutionError> {
        let mut jobs: BTreeMap<ObjectKey, Job> = self
            .list_rows::<Job>(JOBS)?
            .into_iter()
            .map(|job| (job.meta.key(), job))
            .collect();
        for (key, staged) in &self.staged_jobs {
            match staged {
                Some(job) => {
                    jobs.insert(key.clone(), job.clone());
                }
                None => {
                    jobs.remove(key);
                }
            }
        }
        Ok(jobs.into_values().collect())
    }

    async fn list_activities(&self) -> Result<Vec<Activity>, ExecutionError> {
        let mut activities: BTreeMap<ObjectKey, Activity> = self
            .list_rows::<Activity>(ACTIVITIES)?
            .into_iter()
            .map(|activity| (activity.meta.key(), activity))
            .collect();
        for (key, staged) in &self.staged_activities {
            match staged {
                Some(activity) => {
                    activities.insert(key.clone(), activity.clone());
                }
                None => {
                    activities.remove(key);
                }
            }
        }
        Ok(activities.into_values().collect())
    }

    async fn list_fibers(&self) -> Result<Vec<Fiber>, ExecutionError> {
        let mut fibers: BTreeMap<ObjectKey, Fiber> = self
            .list_rows::<Fiber>(FIBERS)?
            .into_iter()
            .map(|fiber| (fiber.meta.key(), fiber))
            .collect();
        for (key, staged) in &self.staged_fibers {
            match staged {
                Some(fiber) => {
                    fibers.insert(key.clone(), fiber.clone());
                }
                None => {
                    fibers.remove(key);
                }
            }
        }
        Ok(fibers.into_values().collect())
    }

    fn set_cursor(&mut self, position: u64) {
        self.position = position;
    }

    fn set_generated_sequence_if_higher(&mut self, sequence: u64) {
        self.sequence = self.sequence.max(sequence);
    }

    fn into_batch(self: Box<Self>) -> Batch {
        Batch::new(self.events)
    }

    async fn commit(self: Box<Self>) -> Result<(), ExecutionError> {
        let mut txn = *self;
        if let Some(fault) = txn
            .fault
            .lock()
            .expect("the fault lock is never poisoned")
            .take()
        {
            return Err(ExecutionError::Storage(fault));
        }
        let mut batch = WriteBatch::default();
        let staged = std::mem::take(&mut txn.staged_flows);
        txn.fold_into_batch(&mut batch, FLOWS, staged)?;
        let staged = std::mem::take(&mut txn.staged_flow_versions);
        txn.fold_into_batch(&mut batch, FLOW_VERSIONS, staged)?;
        let staged = std::mem::take(&mut txn.staged_executions);
        txn.fold_into_batch(&mut batch, EXECUTIONS, staged)?;
        let staged = std::mem::take(&mut txn.staged_fibers);
        txn.fold_into_batch(&mut batch, FIBERS, staged)?;
        let staged = std::mem::take(&mut txn.staged_activities);
        txn.fold_into_batch(&mut batch, ACTIVITIES, staged)?;
        let staged = std::mem::take(&mut txn.staged_jobs);
        txn.fold_into_batch(&mut batch, JOBS, staged)?;
        batch.put_cf(txn.cf(META), CURSOR_KEY, txn.position.to_be_bytes());
        batch.put_cf(
            txn.cf(META),
            LAST_GENERATED_SEQUENCE_KEY,
            txn.sequence.to_be_bytes(),
        );
        // Deliberately not synced: the log is the truth and an entry that reached disk will be replayed, so a
        // crash that loses this batch loses only the cursor with it — the two can never diverge because they
        // land in one atomic write.
        txn.db
            .write(batch)
            .map_err(|error| ExecutionError::Storage(format!("committing the projection: {error}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use serde_json::{Map, json};

    use spica_protocol::{
        ActivitySpec, ActivityState, ActivityStatus, ExecutionSpec, ExecutionState,
        ExecutionStatus, JobClaim, JobSpec, JobState, JobStatus, ObjectKind, ObjectName, ObjectRef,
        ObjectUid,
    };

    fn key(name: &str) -> ObjectKey {
        ObjectKey::new(
            ObjectKind::Execution,
            ObjectName::new(name).expect("the fixture name is valid"),
        )
    }

    fn execution(name: &str, uid: u64) -> Execution {
        Execution {
            meta: ObjectMeta::new(key(name), ObjectUid::from(u128::from(uid)), 100),
            spec: ExecutionSpec {
                flow_version: ObjectRef {
                    kind: ObjectKind::FlowVersion,
                    name: ObjectName::new("f").expect("the fixture name is valid"),
                    uid: ObjectUid::from(2u128),
                },
                input: json!({}),
                stop: None,
            },
            status: ExecutionStatus {
                state: ExecutionState::Running,
            },
        }
    }

    fn compiled_state(state: &str) -> spica_asl::CompiledState {
        let definition = json!({
            "StartAt": state,
            "States": { state: { "Type": "Pass", "End": true } }
        })
        .to_string();
        let machine: spica_asl::StateMachine =
            serde_json::from_str(&definition).expect("the fixture definition parses");
        machine
            .compile()
            .expect("the fixture definition compiles")
            .states
            .get(&spica_asl::StatePath::root().state(state))
            .cloned()
            .expect("the fixture state is compiled")
    }

    fn activity(execution: &Execution, state: &str) -> Activity {
        let uid = ObjectUid::from(100u128);
        Activity {
            meta: ObjectMeta::new(
                ObjectKey::new(
                    ObjectKind::Activity,
                    ObjectName::generated_sequence(execution.meta.name.base(), 7),
                ),
                uid,
                100,
            )
            .with_owner(ObjectRef {
                kind: ObjectKind::Execution,
                name: execution.meta.name.clone(),
                uid: execution.meta.uid,
            }),
            spec: ActivitySpec {
                state: spica_asl::StatePath::root().state(state),
                definition: Box::new(compiled_state(state)),
                input: json!({}),
                variables: Map::new(),
                stop: None,
            },
            status: ActivityStatus {
                state: ActivityState::Running,
                wait_until: None,
            },
        }
    }

    /// A projection holding the rows a test starts from. The directory is returned with it so it lives as
    /// long as the test does.
    async fn seeded(rows: Vec<Execution>) -> (tempfile::TempDir, RocksDbStorage) {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        let mut txn = storage.begin();
        for row in rows {
            txn.create_execution(row);
        }
        txn.set_cursor(0);
        txn.commit().await.expect("the write succeeds");
        (dir, storage)
    }

    async fn read(storage: &RocksDbStorage, name: &str) -> Option<Execution> {
        storage
            .get_execution(&key(name))
            .await
            .expect("the read succeeds")
    }

    fn job(uid: u64) -> Job {
        Job {
            meta: ObjectMeta::new(
                {
                    let execution = ObjectName::new("run-1").expect("the fixture name is valid");
                    ObjectKey::new(
                        ObjectKind::Job,
                        ObjectName::generated_sequence(execution.base(), uid),
                    )
                },
                ObjectUid::from(u128::from(uid)),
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

    /// A Job is a row like any other kind: it lands, it is listed, and a removal takes it away.
    #[tokio::test]
    async fn a_job_lands_is_listed_and_is_removed() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        let mut txn = storage.begin();
        txn.create_job(job(7));
        txn.commit().await.expect("the write succeeds");

        let mut running = job(7);
        running.enter_running(
            JobClaim {
                worker: "workers-a".to_string(),
                lease_until: 160,
            },
            101,
        );
        let mut txn = storage.begin();
        txn.update_job(running.clone());
        txn.commit().await.expect("the write succeeds");
        assert_eq!(
            storage.list_jobs().await.expect("the read succeeds"),
            vec![running.clone()],
            "the update landed and the row is listed"
        );

        let mut txn = storage.begin();
        txn.delete_job(running);
        txn.commit().await.expect("the write succeeds");
        assert!(
            storage
                .list_jobs()
                .await
                .expect("the read succeeds")
                .is_empty(),
            "the removal took the row away"
        );
    }

    /// A deletion is one entry and one removal: the log records what left, and the row is gone.
    #[tokio::test]
    async fn a_delete_removes_the_row_and_records_a_deleted_entry() {
        let (_dir, storage) = seeded(vec![execution("run-1", 1)]).await;
        let row = execution("run-1", 1);

        let mut txn = storage.begin();
        txn.delete_execution(row.clone());
        assert_eq!(
            txn.into_batch().events()[0],
            Event::deleted(row),
            "the entry carries the row it removed"
        );

        let mut txn = storage.begin();
        txn.delete_execution(execution("run-1", 1));
        txn.commit().await.expect("the write succeeds");
        assert_eq!(read(&storage, "run-1").await, None, "the row is gone");
    }

    /// A write computed from a row that has since been removed must not bring it back: the delete wins.
    #[tokio::test]
    async fn an_update_after_the_delete_is_dropped() {
        let (_dir, storage) = seeded(vec![execution("run-1", 1)]).await;
        let mut txn = storage.begin();
        txn.delete_execution(execution("run-1", 1));
        txn.commit().await.expect("the write succeeds");

        let mut txn = storage.begin();
        txn.update_execution(execution("run-1", 1));
        assert!(
            txn.into_batch().events().is_empty(),
            "an update on a removed row stages nothing"
        );
    }

    /// The uid is what tells one incarnation from the next: a write naming the old one lands nowhere.
    #[tokio::test]
    async fn a_write_for_another_incarnation_is_dropped() {
        let (_dir, storage) = seeded(vec![execution("run-1", 1)]).await;

        let mut txn = storage.begin();
        txn.update_execution(execution("run-1", 99));
        txn.delete_execution(execution("run-1", 99));
        assert!(
            txn.into_batch().events().is_empty(),
            "neither the update nor the delete names the row that is there"
        );
        assert_eq!(
            read(&storage, "run-1").await.map(|row| row.meta.uid),
            Some(ObjectUid::from(1u128)),
            "the row that is there is untouched"
        );
    }

    /// A delete for a row that is already gone is a no-op, not a tombstone for nothing.
    #[tokio::test]
    async fn a_second_delete_is_dropped() {
        let (_dir, storage) = seeded(vec![execution("run-1", 1)]).await;
        let mut txn = storage.begin();
        txn.delete_execution(execution("run-1", 1));
        txn.commit().await.expect("the write succeeds");

        let mut txn = storage.begin();
        txn.delete_execution(execution("run-1", 1));
        assert!(txn.into_batch().events().is_empty());
    }

    /// The mark is written through the owning object's transaction, so an update computed before it must
    /// not clear it — while the rest of that update still lands.
    #[tokio::test]
    async fn an_update_cannot_clear_the_deletion_timestamp() {
        let (_dir, storage) = seeded(vec![execution("run-1", 1)]).await;

        let mut marked = execution("run-1", 1);
        marked.meta.deletion_timestamp = Some(200);
        let mut txn = storage.begin();
        txn.update_execution(marked);
        txn.commit().await.expect("the write succeeds");

        let mut stale = execution("run-1", 1);
        stale.meta.generation = 2;
        let mut txn = storage.begin();
        txn.update_execution(stale);
        txn.commit().await.expect("the write succeeds");

        let row = read(&storage, "run-1").await.expect("the row is there");
        assert_eq!(row.meta.deletion_timestamp, Some(200), "the mark survives");
        assert_eq!(row.meta.generation, 2, "the rest of the update landed");
    }

    /// A transaction's list is the projection plus its own staged writes: a staged removal hides a row and
    /// a staged create is visible before the commit.
    #[tokio::test]
    async fn listing_activities_sees_the_transactions_own_writes() {
        let (_dir, storage) = seeded(vec![execution("run-1", 1)]).await;
        let run = execution("run-1", 1);
        let init = activity(&run, "Init");
        let mut txn = storage.begin();
        txn.create_activity(init.clone());
        txn.commit().await.expect("the write succeeds");

        let mut txn = storage.begin();
        let listed = txn.list_activities().await.expect("the read succeeds");
        assert_eq!(listed, vec![init.clone()], "the committed row is listed");
        txn.delete_activity(init);
        assert!(
            txn.list_activities()
                .await
                .expect("the read succeeds")
                .is_empty(),
            "a staged removal hides the committed row"
        );
    }

    /// The projection is a cache of the log, but reopening it must hand back exactly what was committed —
    /// rows and cursor together, or a restart would replay entries it had already folded.
    #[tokio::test]
    async fn rows_and_cursor_survive_a_reopen() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        let mut txn = storage.begin();
        txn.create_execution(execution("run-1", 1));
        txn.set_cursor(7);
        txn.commit().await.expect("the write succeeds");
        drop(storage);

        let storage = RocksDbStorage::open(dir.path()).expect("the projection reopens");
        assert_eq!(
            read(&storage, "run-1").await,
            Some(execution("run-1", 1)),
            "the row is there"
        );
        assert_eq!(storage.cursor().await.expect("the read succeeds"), 7);
    }
    /// The sequence high-water is what keeps generated names unique across a restart, so it must survive
    /// reopening with the rows it was folded alongside.
    #[tokio::test]
    async fn the_generated_sequence_high_water_survives_a_reopen() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        let mut txn = storage.begin();
        txn.set_generated_sequence_if_higher(7);
        txn.commit().await.expect("the write succeeds");
        drop(storage);

        let storage = RocksDbStorage::open(dir.path()).expect("the projection reopens");
        assert_eq!(
            storage
                .last_generated_sequence()
                .await
                .expect("the read succeeds"),
            7
        );
        let mut txn = storage.begin();
        txn.set_generated_sequence_if_higher(3);
        txn.commit().await.expect("the write succeeds");
        assert_eq!(
            storage
                .last_generated_sequence()
                .await
                .expect("the read succeeds"),
            7,
            "a lower sequence never lowers the high-water"
        );
    }
}
