//! A durable [`Storage`] on RocksDB: one column family per kind, typed rows encoded with bilrost,
//! and the applier's cursor and generated-name high-water stored beside them.

use std::fmt::Display;
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use bilrost::{Message as BilrostMessage, OwnedMessage as BilrostOwnedMessage};
use rocksdb::{
    ColumnFamily, Direction, IteratorMode, OptimisticTransactionDB, Options, ReadOptions,
    SnapshotWithThreadMode, Transaction as RocksTransaction,
};
use serde::Serialize;

#[cfg(feature = "bench")]
use spica_protocol::PlainName;
use spica_protocol::{
    Activity, Execution, ExecutionError, Fiber, FiberOwner, Flow, FlowVersion, Job, ObjectKey,
    ObjectKind, ObjectName, RawObjectRef,
};
use spica_storage::{ActivityFilter, FiberFilter, JobFilter, Storage, Transaction};

const FLOWS: &str = "flows";
const FLOW_VERSIONS: &str = "flow_versions";
const EXECUTIONS: &str = "executions";
const FIBERS: &str = "fibers";
const ACTIVITIES: &str = "activities";
const JOBS: &str = "jobs";
/// Parent-to-children secondary index: `(parentRef, childKind, childKey)` maps to no value.
const CHILDREN: &str = "children";
/// The cursor and generated-name high-water, written together with the rows they describe.
const META: &str = "meta";
const CURSOR_KEY: &[u8] = b"cursor";
const LAST_GENERATED_SEQUENCE_KEY: &[u8] = b"last_generated_sequence";

/// A projection kept in one RocksDB directory. It is a cache of the log, so it may be discarded at any
/// time; what it does have to do is commit its rows, cursor and high-water together.
pub struct RocksDbStorage {
    db: Arc<OptimisticTransactionDB>,
}

impl RocksDbStorage {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ExecutionError> {
        let path = path.as_ref();
        let mut options = Options::default();
        options.create_if_missing(true);
        options.create_missing_column_families(true);
        let db = OptimisticTransactionDB::open_cf(
            &options,
            path,
            [
                FLOWS,
                FLOW_VERSIONS,
                EXECUTIONS,
                FIBERS,
                ACTIVITIES,
                JOBS,
                CHILDREN,
                META,
            ],
        )
        .map_err(|error| {
            ExecutionError::Storage(format!(
                "opening the projection at {}: {error}",
                path.display()
            ))
        })?;
        Ok(Self { db: Arc::new(db) })
    }

    /// One column family this projection opened with.
    fn cf(&self, name: &str) -> &ColumnFamily {
        column(&self.db, name)
    }

    fn read_row<T: BilrostOwnedMessage>(
        &self,
        kind: &str,
        key: &ObjectKey,
    ) -> Result<Option<T>, ExecutionError> {
        decode_row_opt(key, read_encoded(&self.db, self.cf(kind), key)?)
    }

    fn list_rows<T: BilrostOwnedMessage>(&self, kind: &str) -> Result<Vec<T>, ExecutionError> {
        let mut rows = Vec::new();
        for entry in self.db.iterator_cf(self.cf(kind), IteratorMode::Start) {
            let (_, bytes) = entry
                .map_err(|error| ExecutionError::Storage(format!("scanning rows: {error}")))?;
            rows.push(decode_row(&bytes, "a row")?);
        }
        Ok(rows)
    }

    fn list_children<T: BilrostOwnedMessage>(
        &self,
        parent: Option<&RawObjectRef>,
        child_kind: ObjectKind,
        primary_kind: &str,
    ) -> Result<Vec<T>, ExecutionError> {
        let Some(parent) = parent else {
            return self.list_rows(primary_kind);
        };
        let prefix = child_index_prefix(parent, child_kind)?;
        let mut child_keys = Vec::new();
        for entry in self.db.iterator_cf(
            self.cf(CHILDREN),
            IteratorMode::From(&prefix, Direction::Forward),
        ) {
            let (key, _) = entry
                .map_err(|error| ExecutionError::Storage(format!("scanning children: {error}")))?;
            if !key.starts_with(&prefix) {
                break;
            }
            child_keys.push(key[prefix.len()..].to_vec());
        }
        let primary = self.cf(primary_kind);
        let mut rows = Vec::with_capacity(child_keys.len());
        for child_key in child_keys {
            let bytes = self
                .db
                .get_cf(primary, &child_key)
                .map_err(|error| ExecutionError::Storage(format!("reading a child: {error}")))?
                .ok_or_else(|| {
                    ExecutionError::Storage(
                        "a child index entry points at a missing row".to_string(),
                    )
                })?;
            rows.push(decode_row(&bytes, "a row")?);
        }
        Ok(rows)
    }

    fn list_job_rows(&self, filter: &JobFilter) -> Result<Vec<Job>, ExecutionError> {
        let mut rows = Vec::new();
        for entry in self.db.iterator_cf(self.cf(JOBS), IteratorMode::Start) {
            let (_, bytes) = entry
                .map_err(|error| ExecutionError::Storage(format!("scanning rows: {error}")))?;
            let job = decode_row::<Job>(&bytes, "a job row")?;
            if !filter.matches(&job) {
                continue;
            }
            rows.push(job);
            if filter.limit().is_some_and(|limit| rows.len() >= limit) {
                break;
            }
        }
        Ok(rows)
    }

    fn list_job_children(
        &self,
        parent: Option<&RawObjectRef>,
        filter: &JobFilter,
    ) -> Result<Vec<Job>, ExecutionError> {
        let Some(parent) = parent else {
            return self.list_job_rows(filter);
        };
        let prefix = child_index_prefix(parent, ObjectKind::Job)?;
        let primary = self.cf(JOBS);
        let mut rows = Vec::new();
        for entry in self.db.iterator_cf(
            self.cf(CHILDREN),
            IteratorMode::From(&prefix, Direction::Forward),
        ) {
            let (key, _) = entry
                .map_err(|error| ExecutionError::Storage(format!("scanning children: {error}")))?;
            if !key.starts_with(&prefix) {
                break;
            }
            let bytes = self
                .db
                .get_cf(primary, &key[prefix.len()..])
                .map_err(|error| ExecutionError::Storage(format!("reading a child: {error}")))?
                .ok_or_else(|| {
                    ExecutionError::Storage(
                        "a child index entry points at a missing row".to_string(),
                    )
                })?;
            let job = decode_row::<Job>(&bytes, "a job row")?;
            if !filter.matches(&job) {
                continue;
            }
            rows.push(job);
            if filter.limit().is_some_and(|limit| rows.len() >= limit) {
                break;
            }
        }
        Ok(rows)
    }

    #[cfg(feature = "bench")]
    fn list_job_rows_scoped(&self, prefix: Option<&[u8]>) -> Result<Vec<Job>, ExecutionError> {
        let mode = match prefix {
            Some(prefix) => IteratorMode::From(prefix, Direction::Forward),
            None => IteratorMode::Start,
        };
        let mut rows = Vec::new();
        for entry in self.db.iterator_cf(self.cf(JOBS), mode) {
            let (key, bytes) = entry
                .map_err(|error| ExecutionError::Storage(format!("scanning rows: {error}")))?;
            if prefix.is_some_and(|prefix| !key.starts_with(prefix)) {
                break;
            }
            rows.push(decode_row::<Job>(&bytes, "a job row")?);
        }
        Ok(rows)
    }

    /// The retired execution-prefix query, kept behind the `bench` feature for side-by-side measurement.
    #[cfg(feature = "bench")]
    pub async fn list_jobs_with_execution_prefix(
        &self,
        filter: JobFilter,
    ) -> Result<Vec<Job>, ExecutionError> {
        let prefix = job_prefix(&filter)?;
        let mut jobs: Vec<Job> = self
            .list_job_rows_scoped(prefix.as_deref())?
            .into_iter()
            .filter(|job| filter.matches(job))
            .collect();
        jobs.sort_by(|job, right| job.meta.key_parts().cmp(&right.meta.key_parts()));
        Ok(jobs)
    }

    fn read_counter(&self, key: &[u8], what: &str) -> Result<u64, ExecutionError> {
        let Some(bytes) = self
            .db
            .get_cf(self.cf(META), key)
            .map_err(|error| ExecutionError::Storage(format!("reading the {what}: {error}")))?
        else {
            return Ok(0);
        };
        decode_counter(&bytes, what)
    }
}

fn column<'a>(db: &'a OptimisticTransactionDB, name: &str) -> &'a ColumnFamily {
    db.cf_handle(name)
        .expect("the projection opens every column family it names")
}

fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, ExecutionError> {
    serde_json::to_vec(value)
        .map_err(|error| ExecutionError::Storage(format!("encoding a key: {error}")))
}

fn encode_row<T: BilrostMessage>(row: &T) -> Vec<u8> {
    row.encode_fast().into_vec()
}

fn decode_row<T: BilrostOwnedMessage>(
    bytes: &[u8],
    what: impl Display,
) -> Result<T, ExecutionError> {
    T::decode(bytes).map_err(|error| ExecutionError::Storage(format!("decoding {what}: {error}")))
}

/// A row address serialized in the same JSON shape as [`ObjectKey`], borrowing a row's meta fields so
/// reads and writes need not clone the key first.
#[derive(Serialize)]
struct BorrowedObjectKey<'a> {
    tenant: &'a str,
    namespace: &'a str,
    kind: ObjectKind,
    name: &'a ObjectName,
}

impl<'a> BorrowedObjectKey<'a> {
    fn new(parts: (&'a str, &'a str, ObjectKind, &'a ObjectName)) -> Self {
        let (tenant, namespace, kind, name) = parts;
        Self {
            tenant,
            namespace,
            kind,
            name,
        }
    }
}

impl Display for BorrowedObjectKey<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}/{}/{}/{}",
            self.tenant, self.namespace, self.kind, self.name
        )
    }
}

fn decode_row_opt<K: Display, T: BilrostOwnedMessage>(
    key: &K,
    bytes: Option<Vec<u8>>,
) -> Result<Option<T>, ExecutionError> {
    let Some(bytes) = bytes else {
        return Ok(None);
    };
    decode_row(&bytes, key).map(Some)
}

fn read_encoded(
    db: &OptimisticTransactionDB,
    cf: &ColumnFamily,
    key: &ObjectKey,
) -> Result<Option<Vec<u8>>, ExecutionError> {
    db.get_cf(cf, encode(key)?)
        .map_err(|error| ExecutionError::Storage(format!("reading {key}: {error}")))
}

#[cfg(feature = "bench")]
fn execution_prefix(kind: ObjectKind, execution: &PlainName) -> Result<Vec<u8>, ExecutionError> {
    // The primary key serializes ObjectKey as JSON with the name last, so removing the closing quote and
    // brace before appending the dot selects exactly this execution's generated children.
    let mut prefix = encode(&ObjectKey::new(kind, ObjectName::Plain(execution.clone())))?;
    prefix.truncate(prefix.len() - 2);
    prefix.push(b'.');
    Ok(prefix)
}

#[cfg(feature = "bench")]
fn job_prefix(filter: &JobFilter) -> Result<Option<Vec<u8>>, ExecutionError> {
    let base = filter
        .execution()
        .map(|execution| execution.name().base())
        .or_else(|| {
            filter
                .owner()
                .and_then(|owner| owner.name().as_generated())
                .map(|name| name.base())
        });
    base.map(|base| execution_prefix(ObjectKind::Job, base))
        .transpose()
}

fn child_index_prefix(
    parent: &RawObjectRef,
    child_kind: ObjectKind,
) -> Result<Vec<u8>, ExecutionError> {
    // Parent and child JSON can share a prefix between incarnations or names, so NUL separators and the
    // child kind keep each parent/kind range exact; the suffix is the primary key bytes for a point read.
    let mut prefix = encode(parent)?;
    prefix.push(0);
    prefix.extend_from_slice(child_kind.as_str().as_bytes());
    prefix.push(0);
    Ok(prefix)
}

fn child_index_key<C: Serialize>(
    parent: &RawObjectRef,
    child_kind: ObjectKind,
    child_key: &C,
) -> Result<Vec<u8>, ExecutionError> {
    let mut key = child_index_prefix(parent, child_kind)?;
    key.extend_from_slice(&encode(child_key)?);
    Ok(key)
}

fn fiber_index_keys(fiber: &Fiber) -> Result<Vec<Vec<u8>>, ExecutionError> {
    let parent = match &fiber.meta.owner {
        FiberOwner::Execution(owner) => owner.as_raw(),
        FiberOwner::Activity(owner) => owner.as_raw(),
    };
    Ok(vec![child_index_key(
        parent,
        ObjectKind::Fiber,
        &BorrowedObjectKey::new(fiber.meta.key_parts()),
    )?])
}

fn activity_index_keys(activity: &Activity) -> Result<Vec<Vec<u8>>, ExecutionError> {
    let owner = activity.meta.owner.as_raw();
    let execution = activity.spec.execution.as_raw();
    let key = BorrowedObjectKey::new(activity.meta.key_parts());
    Ok(vec![
        child_index_key(owner, ObjectKind::Activity, &key)?,
        child_index_key(execution, ObjectKind::Activity, &key)?,
    ])
}

fn job_index_keys(job: &Job) -> Result<Vec<Vec<u8>>, ExecutionError> {
    let owner = job.meta.owner.as_raw();
    let execution = job.spec.execution.as_raw();
    let key = BorrowedObjectKey::new(job.meta.key_parts());
    Ok(vec![
        child_index_key(owner, ObjectKind::Job, &key)?,
        child_index_key(execution, ObjectKind::Job, &key)?,
    ])
}

fn fiber_child_parent(filter: &FiberFilter) -> Option<&RawObjectRef> {
    filter.owner().map(|owner| match owner {
        FiberOwner::Execution(execution) => execution.as_raw(),
        FiberOwner::Activity(activity) => activity.as_raw(),
    })
}

fn activity_child_parent(filter: &ActivityFilter) -> Option<&RawObjectRef> {
    filter
        .owner()
        .map(|owner| owner.as_raw())
        .or_else(|| filter.execution().map(|execution| execution.as_raw()))
}

fn job_child_parent(filter: &JobFilter) -> Option<&RawObjectRef> {
    filter
        .owner()
        .map(|owner| owner.as_raw())
        .or_else(|| filter.execution().map(|execution| execution.as_raw()))
}

#[derive(Default, bilrost::Message)]
struct ProjectionCounter {
    #[bilrost(1)]
    value: u64,
}

fn encode_counter(value: u64) -> Vec<u8> {
    encode_row(&ProjectionCounter { value })
}

fn decode_counter(bytes: &[u8], what: &str) -> Result<u64, ExecutionError> {
    decode_row::<ProjectionCounter>(bytes, what).map(|counter| counter.value)
}

#[async_trait]
impl Storage for RocksDbStorage {
    async fn get_flow(&self, key: &ObjectKey) -> Result<Option<Flow>, ExecutionError> {
        self.read_row(FLOWS, key)
    }

    async fn list_flows(&self) -> Result<Vec<Flow>, ExecutionError> {
        let mut flows: Vec<Flow> = self.list_rows(FLOWS)?;
        flows.sort_by(|flow, right| flow.meta.key_parts().cmp(&right.meta.key_parts()));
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
        versions.sort_by(|version, right| version.meta.key_parts().cmp(&right.meta.key_parts()));
        Ok(versions)
    }

    async fn get_execution(&self, key: &ObjectKey) -> Result<Option<Execution>, ExecutionError> {
        self.read_row(EXECUTIONS, key)
    }

    async fn list_executions(&self) -> Result<Vec<Execution>, ExecutionError> {
        let mut executions: Vec<Execution> = self.list_rows(EXECUTIONS)?;
        executions
            .sort_by(|execution, right| execution.meta.key_parts().cmp(&right.meta.key_parts()));
        Ok(executions)
    }

    async fn get_fiber(&self, key: &ObjectKey) -> Result<Option<Fiber>, ExecutionError> {
        self.read_row(FIBERS, key)
    }

    async fn list_fibers(&self, filter: FiberFilter) -> Result<Vec<Fiber>, ExecutionError> {
        let parent = fiber_child_parent(&filter);
        let mut fibers: Vec<Fiber> = self
            .list_children(parent, ObjectKind::Fiber, FIBERS)?
            .into_iter()
            .filter(|fiber| filter.matches(fiber))
            .collect();
        fibers.sort_by(|fiber, right| fiber.meta.key_parts().cmp(&right.meta.key_parts()));
        Ok(fibers)
    }

    async fn get_activity(&self, key: &ObjectKey) -> Result<Option<Activity>, ExecutionError> {
        self.read_row(ACTIVITIES, key)
    }

    async fn list_activities(
        &self,
        filter: ActivityFilter,
    ) -> Result<Vec<Activity>, ExecutionError> {
        let parent = activity_child_parent(&filter);
        let mut activities: Vec<Activity> = self
            .list_children(parent, ObjectKind::Activity, ACTIVITIES)?
            .into_iter()
            .filter(|activity| filter.matches(activity))
            .collect();
        activities
            .sort_by(|activity, right| activity.meta.key_parts().cmp(&right.meta.key_parts()));
        Ok(activities)
    }

    async fn get_job(&self, key: &ObjectKey) -> Result<Option<Job>, ExecutionError> {
        let Some(bytes) = read_encoded(&self.db, self.cf(JOBS), key)? else {
            return Ok(None);
        };
        decode_row::<Job>(&bytes, "a job row").map(Some)
    }

    async fn list_jobs(&self, filter: JobFilter) -> Result<Vec<Job>, ExecutionError> {
        if filter.limit() == Some(0) {
            return Ok(Vec::new());
        }
        let parent = job_child_parent(&filter);
        let mut jobs = self.list_job_children(parent, &filter)?;
        jobs.sort_by(|job, right| job.meta.key_parts().cmp(&right.meta.key_parts()));
        Ok(jobs)
    }

    async fn cursor(&self) -> Result<u64, ExecutionError> {
        self.read_counter(CURSOR_KEY, "cursor")
    }

    async fn last_generated_sequence(&self) -> Result<u64, ExecutionError> {
        self.read_counter(LAST_GENERATED_SEQUENCE_KEY, "last generated sequence")
    }

    fn begin_write(&self) -> Result<Box<dyn Transaction + '_>, ExecutionError> {
        let db: &OptimisticTransactionDB = &self.db;
        let base = db.snapshot();
        let transaction = db.transaction();
        let snapshot = read_counter_in(
            &transaction,
            db,
            CURSOR_KEY,
            "cursor",
            &snapshot_read_options(&base),
        )?;
        Ok(Box::new(RocksDbTransaction {
            db,
            transaction,
            base,
            snapshot,
        }))
    }
}

fn read_counter_in(
    transaction: &RocksTransaction<'_, OptimisticTransactionDB>,
    db: &OptimisticTransactionDB,
    key: &[u8],
    what: &str,
    options: &ReadOptions,
) -> Result<u64, ExecutionError> {
    let Some(bytes) = transaction
        .get_cf_opt(column(db, META), key, options)
        .map_err(|error| ExecutionError::Storage(format!("reading the {what}: {error}")))?
    else {
        return Ok(0);
    };
    decode_counter(&bytes, what)
}

fn snapshot_read_options(
    snapshot: &SnapshotWithThreadMode<'_, OptimisticTransactionDB>,
) -> ReadOptions {
    let mut options = ReadOptions::default();
    options.set_snapshot(snapshot);
    options
}

/// A transaction over the projection: reads see the snapshot taken at open plus its own staged writes,
/// and dropping or cancelling it discards those writes.
struct RocksDbTransaction<'a> {
    db: &'a OptimisticTransactionDB,
    transaction: RocksTransaction<'a, OptimisticTransactionDB>,
    base: SnapshotWithThreadMode<'a, OptimisticTransactionDB>,
    snapshot: u64,
}

impl RocksDbTransaction<'_> {
    fn cf(&self, name: &str) -> &ColumnFamily {
        column(self.db, name)
    }

    fn read_options(&self) -> ReadOptions {
        snapshot_read_options(&self.base)
    }

    fn read_row<T: BilrostOwnedMessage, K: Serialize + Display>(
        &mut self,
        kind: &str,
        key: &K,
    ) -> Result<Option<T>, ExecutionError> {
        let options = self.read_options();
        let bytes = self
            .transaction
            .get_cf_opt(self.cf(kind), encode(key)?, &options)
            .map_err(|error| ExecutionError::Storage(format!("reading {key}: {error}")))?;
        decode_row_opt(key, bytes)
    }

    fn list_rows<T: BilrostOwnedMessage>(&mut self, kind: &str) -> Result<Vec<T>, ExecutionError> {
        let mut rows = Vec::new();
        for entry in self.transaction.iterator_cf_opt(
            self.cf(kind),
            self.read_options(),
            IteratorMode::Start,
        ) {
            let (_, bytes) = entry
                .map_err(|error| ExecutionError::Storage(format!("scanning rows: {error}")))?;
            rows.push(decode_row(&bytes, "a row")?);
        }
        Ok(rows)
    }

    fn list_children<T: BilrostOwnedMessage>(
        &mut self,
        parent: Option<&RawObjectRef>,
        child_kind: ObjectKind,
        primary_kind: &str,
    ) -> Result<Vec<T>, ExecutionError> {
        let Some(parent) = parent else {
            return self.list_rows(primary_kind);
        };
        let prefix = child_index_prefix(parent, child_kind)?;
        let mut child_keys = Vec::new();
        for entry in self.transaction.iterator_cf_opt(
            self.cf(CHILDREN),
            self.read_options(),
            IteratorMode::From(&prefix, Direction::Forward),
        ) {
            let (key, _) = entry
                .map_err(|error| ExecutionError::Storage(format!("scanning children: {error}")))?;
            if !key.starts_with(&prefix) {
                break;
            }
            child_keys.push(key[prefix.len()..].to_vec());
        }
        let options = self.read_options();
        let primary = self.cf(primary_kind);
        let mut rows = Vec::with_capacity(child_keys.len());
        for child_key in child_keys {
            let bytes = self
                .transaction
                .get_cf_opt(primary, &child_key, &options)
                .map_err(|error| ExecutionError::Storage(format!("reading a child: {error}")))?
                .ok_or_else(|| {
                    ExecutionError::Storage(
                        "a child index entry points at a missing row".to_string(),
                    )
                })?;
            rows.push(decode_row(&bytes, "a row")?);
        }
        Ok(rows)
    }

    fn list_job_rows(&mut self, filter: &JobFilter) -> Result<Vec<Job>, ExecutionError> {
        let mut rows = Vec::new();
        for entry in self.transaction.iterator_cf_opt(
            self.cf(JOBS),
            self.read_options(),
            IteratorMode::Start,
        ) {
            let (_, bytes) = entry
                .map_err(|error| ExecutionError::Storage(format!("scanning rows: {error}")))?;
            let job = decode_row::<Job>(&bytes, "a job row")?;
            if !filter.matches(&job) {
                continue;
            }
            rows.push(job);
            if filter.limit().is_some_and(|limit| rows.len() >= limit) {
                break;
            }
        }
        Ok(rows)
    }

    fn list_job_children(
        &mut self,
        parent: Option<&RawObjectRef>,
        filter: &JobFilter,
    ) -> Result<Vec<Job>, ExecutionError> {
        let Some(parent) = parent else {
            return self.list_job_rows(filter);
        };
        let prefix = child_index_prefix(parent, ObjectKind::Job)?;
        let iterator_options = self.read_options();
        let options = self.read_options();
        let primary = self.cf(JOBS);
        let mut rows = Vec::new();
        for entry in self.transaction.iterator_cf_opt(
            self.cf(CHILDREN),
            iterator_options,
            IteratorMode::From(&prefix, Direction::Forward),
        ) {
            let (key, _) = entry
                .map_err(|error| ExecutionError::Storage(format!("scanning children: {error}")))?;
            if !key.starts_with(&prefix) {
                break;
            }
            let bytes = self
                .transaction
                .get_cf_opt(primary, &key[prefix.len()..], &options)
                .map_err(|error| ExecutionError::Storage(format!("reading a child: {error}")))?
                .ok_or_else(|| {
                    ExecutionError::Storage(
                        "a child index entry points at a missing row".to_string(),
                    )
                })?;
            let job = decode_row::<Job>(&bytes, "a job row")?;
            if !filter.matches(&job) {
                continue;
            }
            rows.push(job);
            if filter.limit().is_some_and(|limit| rows.len() >= limit) {
                break;
            }
        }
        Ok(rows)
    }

    fn put_row<T: BilrostMessage, K: Serialize + Display>(
        &mut self,
        kind: &str,
        row: &T,
        key: &K,
    ) -> Result<(), ExecutionError> {
        self.transaction
            .put_cf(self.cf(kind), encode(key)?, encode_row(row))
            .map_err(|error| ExecutionError::Storage(format!("staging {key}: {error}")))
    }

    fn delete_row(&mut self, kind: &str, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.transaction
            .delete_cf(self.cf(kind), encode(key)?)
            .map_err(|error| {
                ExecutionError::Storage(format!("staging the removal of {key}: {error}"))
            })
    }

    fn stage_child_index_changes(
        &mut self,
        old: &[Vec<u8>],
        new: &[Vec<u8>],
    ) -> Result<(), ExecutionError> {
        for key in old.iter().filter(|key| !new.contains(key)) {
            self.transaction
                .delete_cf(self.cf(CHILDREN), key.as_slice())
                .map_err(|error| {
                    ExecutionError::Storage(format!("staging a child index removal: {error}"))
                })?;
        }
        for key in new.iter().filter(|key| !old.contains(key)) {
            self.transaction
                .put_cf(self.cf(CHILDREN), key.as_slice(), b"")
                .map_err(|error| {
                    ExecutionError::Storage(format!("staging a child index entry: {error}"))
                })?;
        }
        Ok(())
    }

    fn put_indexed_job<K: Serialize + Display>(
        &mut self,
        job: &Job,
        key: &K,
    ) -> Result<(), ExecutionError> {
        let old_keys = match self.read_row::<Job, K>(JOBS, key)? {
            Some(old) => job_index_keys(&old)?,
            None => Vec::new(),
        };
        let new_keys = job_index_keys(job)?;
        self.stage_child_index_changes(&old_keys, &new_keys)?;
        self.put_row(JOBS, job, key)
    }

    fn delete_indexed_job(&mut self, key: &ObjectKey) -> Result<(), ExecutionError> {
        let old_keys = match self.read_row::<Job, ObjectKey>(JOBS, key)? {
            Some(old) => job_index_keys(&old)?,
            None => Vec::new(),
        };
        self.stage_child_index_changes(&old_keys, &[])?;
        self.delete_row(JOBS, key)
    }

    fn put_indexed_row<T: BilrostMessage + BilrostOwnedMessage, K: Serialize + Display>(
        &mut self,
        kind: &str,
        row: &T,
        key: &K,
        index_keys: fn(&T) -> Result<Vec<Vec<u8>>, ExecutionError>,
    ) -> Result<(), ExecutionError> {
        let old_keys = match self.read_row::<T, K>(kind, key)? {
            Some(old) => index_keys(&old)?,
            None => Vec::new(),
        };
        let new_keys = index_keys(row)?;
        self.stage_child_index_changes(&old_keys, &new_keys)?;
        self.put_row(kind, row, key)
    }

    fn delete_indexed_row<T: BilrostOwnedMessage>(
        &mut self,
        kind: &str,
        key: &ObjectKey,
        index_keys: fn(&T) -> Result<Vec<Vec<u8>>, ExecutionError>,
    ) -> Result<(), ExecutionError> {
        let old_keys = match self.read_row::<T, ObjectKey>(kind, key)? {
            Some(old) => index_keys(&old)?,
            None => Vec::new(),
        };
        self.stage_child_index_changes(&old_keys, &[])?;
        self.delete_row(kind, key)
    }
}

#[async_trait]
impl Transaction for RocksDbTransaction<'_> {
    async fn get_flow(&mut self, key: &ObjectKey) -> Result<Option<Flow>, ExecutionError> {
        self.read_row(FLOWS, key)
    }

    async fn list_flows(&mut self) -> Result<Vec<Flow>, ExecutionError> {
        let mut flows: Vec<Flow> = self.list_rows(FLOWS)?;
        flows.sort_by(|flow, right| flow.meta.key_parts().cmp(&right.meta.key_parts()));
        Ok(flows)
    }

    async fn get_flow_version(
        &mut self,
        key: &ObjectKey,
    ) -> Result<Option<FlowVersion>, ExecutionError> {
        self.read_row(FLOW_VERSIONS, key)
    }

    async fn list_flow_versions(&mut self) -> Result<Vec<FlowVersion>, ExecutionError> {
        let mut versions: Vec<FlowVersion> = self.list_rows(FLOW_VERSIONS)?;
        versions.sort_by(|version, right| version.meta.key_parts().cmp(&right.meta.key_parts()));
        Ok(versions)
    }

    async fn get_execution(
        &mut self,
        key: &ObjectKey,
    ) -> Result<Option<Execution>, ExecutionError> {
        self.read_row(EXECUTIONS, key)
    }

    async fn list_executions(&mut self) -> Result<Vec<Execution>, ExecutionError> {
        let mut executions: Vec<Execution> = self.list_rows(EXECUTIONS)?;
        executions
            .sort_by(|execution, right| execution.meta.key_parts().cmp(&right.meta.key_parts()));
        Ok(executions)
    }

    async fn get_fiber(&mut self, key: &ObjectKey) -> Result<Option<Fiber>, ExecutionError> {
        self.read_row(FIBERS, key)
    }

    async fn list_fibers(&mut self, filter: FiberFilter) -> Result<Vec<Fiber>, ExecutionError> {
        let parent = fiber_child_parent(&filter);
        let mut fibers: Vec<Fiber> = self
            .list_children(parent, ObjectKind::Fiber, FIBERS)?
            .into_iter()
            .filter(|fiber| filter.matches(fiber))
            .collect();
        fibers.sort_by(|fiber, right| fiber.meta.key_parts().cmp(&right.meta.key_parts()));
        Ok(fibers)
    }

    async fn get_activity(&mut self, key: &ObjectKey) -> Result<Option<Activity>, ExecutionError> {
        self.read_row(ACTIVITIES, key)
    }

    async fn list_activities(
        &mut self,
        filter: ActivityFilter,
    ) -> Result<Vec<Activity>, ExecutionError> {
        let parent = activity_child_parent(&filter);
        let mut activities: Vec<Activity> = self
            .list_children(parent, ObjectKind::Activity, ACTIVITIES)?
            .into_iter()
            .filter(|activity| filter.matches(activity))
            .collect();
        activities
            .sort_by(|activity, right| activity.meta.key_parts().cmp(&right.meta.key_parts()));
        Ok(activities)
    }

    async fn get_job(&mut self, key: &ObjectKey) -> Result<Option<Job>, ExecutionError> {
        self.read_row(JOBS, key)
    }

    async fn list_jobs(&mut self, filter: JobFilter) -> Result<Vec<Job>, ExecutionError> {
        if filter.limit() == Some(0) {
            return Ok(Vec::new());
        }
        let parent = job_child_parent(&filter);
        let mut jobs = self.list_job_children(parent, &filter)?;
        jobs.sort_by(|job, right| job.meta.key_parts().cmp(&right.meta.key_parts()));
        Ok(jobs)
    }

    async fn cursor(&mut self) -> Result<u64, ExecutionError> {
        read_counter_in(
            &self.transaction,
            self.db,
            CURSOR_KEY,
            "cursor",
            &self.read_options(),
        )
    }

    async fn last_generated_sequence(&mut self) -> Result<u64, ExecutionError> {
        read_counter_in(
            &self.transaction,
            self.db,
            LAST_GENERATED_SEQUENCE_KEY,
            "last generated sequence",
            &self.read_options(),
        )
    }

    fn snapshot(&self) -> u64 {
        self.snapshot
    }

    fn put_flow(&mut self, flow: &Flow) -> Result<(), ExecutionError> {
        self.put_row(FLOWS, flow, &BorrowedObjectKey::new(flow.meta.key_parts()))
    }

    fn delete_flow(&mut self, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.delete_row(FLOWS, key)
    }

    fn put_flow_version(&mut self, version: &FlowVersion) -> Result<(), ExecutionError> {
        self.put_row(
            FLOW_VERSIONS,
            version,
            &BorrowedObjectKey::new(version.meta.key_parts()),
        )
    }

    fn delete_flow_version(&mut self, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.delete_row(FLOW_VERSIONS, key)
    }

    fn put_execution(&mut self, execution: &Execution) -> Result<(), ExecutionError> {
        self.put_row(
            EXECUTIONS,
            execution,
            &BorrowedObjectKey::new(execution.meta.key_parts()),
        )
    }

    fn delete_execution(&mut self, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.delete_row(EXECUTIONS, key)
    }

    fn put_fiber(&mut self, fiber: &Fiber) -> Result<(), ExecutionError> {
        self.put_indexed_row(
            FIBERS,
            fiber,
            &BorrowedObjectKey::new(fiber.meta.key_parts()),
            fiber_index_keys,
        )
    }

    fn delete_fiber(&mut self, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.delete_indexed_row(FIBERS, key, fiber_index_keys)
    }

    fn put_activity(&mut self, activity: &Activity) -> Result<(), ExecutionError> {
        self.put_indexed_row(
            ACTIVITIES,
            activity,
            &BorrowedObjectKey::new(activity.meta.key_parts()),
            activity_index_keys,
        )
    }

    fn delete_activity(&mut self, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.delete_indexed_row(ACTIVITIES, key, activity_index_keys)
    }

    fn put_job(&mut self, job: &Job) -> Result<(), ExecutionError> {
        self.put_indexed_job(job, &BorrowedObjectKey::new(job.meta.key_parts()))
    }

    fn delete_job(&mut self, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.delete_indexed_job(key)
    }

    async fn commit(
        self: Box<Self>,
        cursor: u64,
        last_generated_sequence: u64,
    ) -> Result<(), ExecutionError> {
        let Self {
            db, transaction, ..
        } = *self;
        let meta = column(db, META);
        transaction
            .put_cf(meta, CURSOR_KEY, encode_counter(cursor))
            .map_err(|error| ExecutionError::Storage(format!("staging the cursor: {error}")))?;
        transaction
            .put_cf(
                meta,
                LAST_GENERATED_SEQUENCE_KEY,
                encode_counter(last_generated_sequence),
            )
            .map_err(|error| {
                ExecutionError::Storage(format!("staging the generated sequence: {error}"))
            })?;
        // Deliberately not synced: the log is the truth and an entry that reached disk will be replayed, so a
        // crash that loses this batch loses only the projection — and rows and counters land together.
        transaction
            .commit()
            .map_err(|error| ExecutionError::Storage(format!("committing a batch: {error}")))?;
        Ok(())
    }

    fn cancel(self: Box<Self>) {
        if let Err(error) = self.transaction.rollback() {
            tracing::warn!(%error, "rolling back a projection transaction failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use serde_json::{Map, Value, json};

    use spica_asl::{CompiledPassState, CompiledState, CompiledTransition, StatePath};
    use spica_protocol::{
        ActivityKind, ActivityRuntime, ActivitySpec, ActivityState, ActivityStatus, Completion,
        Continuation, Ending, ExecutionKind, ExecutionSpec, ExecutionState, ExecutionStatus,
        FiberKind, FiberOwner, FiberSpec, FiberStatus, FlowKind, FlowSpec, FlowStatus, JobClaim,
        JobKind, JobSpec, JobState, JobStatus, MapActivityPlan, MapActivityProgress,
        MapActivityRuntime, NoOwner, ObjectKind, ObjectMeta, ObjectName, ObjectRef, ObjectUid,
        ParallelActivityProgress, ParallelActivityRuntime, StopCause, TaskActivityRuntime,
        Termination, TerminationCode, WaitActivityRuntime,
    };

    fn key(name: &str) -> ObjectKey {
        ObjectKey::new(
            ObjectKind::Execution,
            ObjectName::new(name).expect("the fixture name is valid"),
        )
    }

    fn execution(name: &str, uid: u64) -> Execution {
        Execution {
            meta: ObjectMeta::<ExecutionKind>::new(
                ObjectName::new(name).expect("the fixture name is valid"),
                ObjectUid::from(u128::from(uid)),
                100,
                NoOwner::new(),
            ),
            spec: ExecutionSpec {
                flow_version: ObjectRef::<spica_protocol::FlowVersionKind>::new(
                    ObjectName::new("f").expect("the fixture name is valid"),
                    ObjectUid::from(2u128),
                ),
                input: json!({}),
                timeout_seconds: None,
                stop: None,
            },
            status: ExecutionStatus {
                state: ExecutionState::Running,
                deadline: None,
            },
        }
    }

    fn run_execution(uid: u64) -> ObjectRef<ExecutionKind> {
        ObjectRef::<ExecutionKind>::new(
            ObjectName::new("run-1").expect("the fixture name is valid"),
            ObjectUid::from(u128::from(uid)),
        )
    }

    fn generated(base: &str, sequence: u64) -> ObjectName {
        let base = ObjectName::new(base).expect("the fixture name is valid");
        ObjectName::generated_sequence(base.base(), sequence)
    }

    fn activity(owner: &ObjectRef<FiberKind>, name: &str, uid: u64) -> Activity {
        Activity {
            meta: ObjectMeta::<ActivityKind>::new(
                ObjectName::new(name).expect("the fixture name is valid"),
                ObjectUid::from(u128::from(uid)),
                100,
                owner.clone(),
            ),
            spec: ActivitySpec {
                state: StatePath::root().state("Work"),
                definition: Box::new(CompiledState::Pass(CompiledPassState {
                    output: None,
                    assign: None,
                    transition: CompiledTransition::End,
                })),
                input: json!({}),
                execution: run_execution(1),
                variables: Default::default(),
                stop: None,
            },
            status: ActivityStatus {
                state: ActivityState::Running,
                runtime: None,
            },
        }
    }

    fn fiber(owner: &FiberOwner, name: &str, uid: u64) -> Fiber {
        named_fiber(
            owner,
            ObjectName::new(name).expect("the fixture name is valid"),
            uid,
        )
    }

    fn named_fiber(owner: &FiberOwner, name: ObjectName, uid: u64) -> Fiber {
        Fiber {
            meta: ObjectMeta::<FiberKind>::new(
                name,
                ObjectUid::from(u128::from(uid)),
                100,
                owner.clone(),
            ),
            spec: FiberSpec::root(run_execution(1), Value::Null, StatePath::root()),
            status: FiberStatus {
                state: ExecutionState::Running,
                current_activity: None,
                variables: Default::default(),
            },
        }
    }

    fn job(uid: u64) -> Job {
        let execution = ObjectName::new("run-1").expect("the fixture name is valid");
        let name = ObjectName::generated_sequence(execution.base(), uid);
        let activity =
            ObjectRef::<ActivityKind>::new(name.clone(), ObjectUid::from(u128::from(uid)));
        Job {
            meta: ObjectMeta::<JobKind>::new(name, ObjectUid::from(u128::from(uid)), 100, activity),
            spec: JobSpec {
                resource: "pool".to_string(),
                arguments: json!({}),
                execution: run_execution(1),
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

    #[test]
    fn borrowed_object_keys_match_owned_key_encoding_and_order() {
        let left = job(1);
        let right = job(2);
        assert_eq!(
            encode(&BorrowedObjectKey::new(left.meta.key_parts()))
                .expect("the borrowed key encodes"),
            encode(&left.meta.key()).expect("the owned key encodes"),
        );
        assert_eq!(
            BorrowedObjectKey::new(left.meta.key_parts()).to_string(),
            left.meta.key().to_string(),
        );
        assert_eq!(
            left.meta.key_parts().cmp(&right.meta.key_parts()),
            left.meta.key().cmp(&right.meta.key()),
        );
    }

    fn job_owned_by(owner: &ObjectRef<ActivityKind>, uid: u64) -> Job {
        named_job(owner, run_execution(1), generated("run-1", uid), uid)
    }

    fn named_job(
        owner: &ObjectRef<ActivityKind>,
        execution: ObjectRef<ExecutionKind>,
        name: ObjectName,
        uid: u64,
    ) -> Job {
        Job {
            meta: ObjectMeta::<JobKind>::new(
                name,
                ObjectUid::from(u128::from(uid)),
                100,
                owner.clone(),
            ),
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

    /// Listing fibers by owner returns only that owner incarnation's rows, in address order.
    #[tokio::test]
    async fn fibers_can_be_listed_by_owner() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        let activity = ObjectRef::<ActivityKind>::new(
            ObjectName::new("activity-1").expect("the fixture name is valid"),
            ObjectUid::from(1u128),
        );
        let recreated = ObjectRef::<ActivityKind>::new(
            ObjectName::new("activity-1").expect("the fixture name is valid"),
            ObjectUid::from(2u128),
        );
        let owner = FiberOwner::Activity(activity);
        let other = FiberOwner::Activity(recreated);
        let first = fiber(&owner, "fiber-1", 1);
        let foreign = fiber(&other, "fiber-2", 2);
        let second = fiber(&owner, "fiber-3", 3);
        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction.put_fiber(&second).expect("the stage succeeds");
        transaction.put_fiber(&foreign).expect("the stage succeeds");
        transaction.put_fiber(&first).expect("the stage succeeds");
        transaction.commit(1, 0).await.expect("the commit succeeds");

        assert_eq!(
            storage
                .list_fibers(FiberFilter::owned_by(owner.clone()))
                .await
                .expect("the read succeeds"),
            vec![first.clone(), second.clone()]
        );
        assert_eq!(
            storage
                .list_fibers(FiberFilter::all())
                .await
                .expect("the read succeeds"),
            vec![first.clone(), foreign, second.clone()]
        );

        let staged = fiber(&owner, "fiber-4", 4);
        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction.put_fiber(&staged).expect("the stage succeeds");
        assert_eq!(
            transaction
                .list_fibers(FiberFilter::owned_by(owner))
                .await
                .expect("the read succeeds"),
            vec![first, second, staged],
            "a staged row of the owner is visible to the filtered list"
        );
    }

    /// Listing jobs by owner returns only that Activity incarnation's rows, in address order.
    #[tokio::test]
    async fn jobs_can_be_listed_by_owner() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        let owner = ObjectRef::<ActivityKind>::new(
            ObjectName::new("activity-1").expect("the fixture name is valid"),
            ObjectUid::from(1u128),
        );
        let recreated = ObjectRef::<ActivityKind>::new(
            ObjectName::new("activity-1").expect("the fixture name is valid"),
            ObjectUid::from(2u128),
        );
        let first = job_owned_by(&owner, 1);
        let foreign = job_owned_by(&recreated, 2);
        let second = job_owned_by(&owner, 3);
        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction.put_job(&second).expect("the stage succeeds");
        transaction.put_job(&foreign).expect("the stage succeeds");
        transaction.put_job(&first).expect("the stage succeeds");
        transaction.commit(1, 0).await.expect("the commit succeeds");

        assert_eq!(
            storage
                .list_jobs(JobFilter::owned_by(owner.clone()))
                .await
                .expect("the read succeeds"),
            vec![first.clone(), second.clone()]
        );
        assert_eq!(
            storage
                .list_jobs(JobFilter::all())
                .await
                .expect("the read succeeds"),
            vec![first.clone(), foreign, second.clone()]
        );

        let staged = job_owned_by(&owner, 4);
        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction.put_job(&staged).expect("the stage succeeds");
        assert_eq!(
            transaction
                .list_jobs(JobFilter::owned_by(owner))
                .await
                .expect("the read succeeds"),
            vec![first, second, staged],
            "a staged row of the owner is visible to the filtered list"
        );
    }

    /// Pending resource filtering and limit early-return the same address-ordered rows as a full list.
    #[tokio::test]
    async fn pending_jobs_can_be_listed_for_a_resource_with_a_limit() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        let owner = ObjectRef::<ActivityKind>::new(
            ObjectName::new("activity-1").expect("the fixture name is valid"),
            ObjectUid::from(1u128),
        );
        let pool = "pool".to_string();
        let first = named_job(
            &owner,
            run_execution(1),
            ObjectName::new("job-1").expect("the fixture name is valid"),
            1,
        );
        let mut claimed = named_job(
            &owner,
            run_execution(1),
            ObjectName::new("job-2").expect("the fixture name is valid"),
            2,
        );
        claimed.status.state = JobState::Running {
            claim: JobClaim {
                worker: "worker-1".to_string(),
                lease_until: None,
            },
        };
        let mut foreign = named_job(
            &owner,
            run_execution(1),
            ObjectName::new("job-3").expect("the fixture name is valid"),
            3,
        );
        foreign.spec.resource = "other".to_string();
        let second = named_job(
            &owner,
            run_execution(1),
            ObjectName::new("job-4").expect("the fixture name is valid"),
            4,
        );
        let mut failed = named_job(
            &owner,
            run_execution(1),
            ObjectName::new("job-5").expect("the fixture name is valid"),
            5,
        );
        failed.status.state = JobState::Failed {
            error: "Boom".to_string(),
            cause: None,
        };
        let mut transaction = storage.begin_write().expect("the transaction opens");
        for job in [&second, &failed, &foreign, &claimed, &first] {
            transaction.put_job(job).expect("the stage succeeds");
        }
        transaction.commit(1, 0).await.expect("the commit succeeds");

        let full = storage
            .list_jobs(JobFilter::pending_for(pool.clone()))
            .await
            .expect("the read succeeds");
        assert_eq!(full, vec![first.clone(), second.clone()]);
        assert_eq!(
            storage
                .list_jobs(JobFilter::pending_for(pool.clone()).with_limit(1))
                .await
                .expect("the read succeeds"),
            vec![first.clone()],
            "the limit stops after the first matching row in address order"
        );
        assert!(
            storage
                .list_jobs(JobFilter::pending_for(pool.clone()).with_limit(0))
                .await
                .expect("the read succeeds")
                .is_empty()
        );
        assert_eq!(
            storage
                .list_jobs(JobFilter::all().with_limit(2))
                .await
                .expect("the read succeeds"),
            vec![first.clone(), claimed.clone()]
        );

        let staged = named_job(
            &owner,
            run_execution(1),
            ObjectName::new("job-6").expect("the fixture name is valid"),
            6,
        );
        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction.put_job(&staged).expect("the stage succeeds");
        assert_eq!(
            transaction
                .list_jobs(JobFilter::pending_for(pool).with_limit(3))
                .await
                .expect("the read succeeds"),
            vec![first, second, staged],
            "a staged pending job participates in the filtered limited list"
        );
    }

    /// Listing activities by owner returns only that Fiber incarnation's rows, in address order.
    #[tokio::test]
    async fn activities_can_be_listed_by_owner() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        let run = ObjectName::new("run-1").expect("the fixture name is valid");
        let owner = ObjectRef::<FiberKind>::new(run.clone(), ObjectUid::from(1u128));
        let recreated = ObjectRef::<FiberKind>::new(run, ObjectUid::from(2u128));
        let first = activity(&owner, "activity-1", 1);
        let foreign = activity(&recreated, "activity-2", 2);
        let second = activity(&owner, "activity-3", 3);
        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction
            .put_activity(&second)
            .expect("the stage succeeds");
        transaction
            .put_activity(&foreign)
            .expect("the stage succeeds");
        transaction
            .put_activity(&first)
            .expect("the stage succeeds");
        transaction.commit(1, 0).await.expect("the commit succeeds");

        assert_eq!(
            storage
                .list_activities(ActivityFilter::owned_by(owner.clone()))
                .await
                .expect("the read succeeds"),
            vec![first.clone(), second.clone()]
        );
        assert_eq!(
            storage
                .list_activities(ActivityFilter::all())
                .await
                .expect("the read succeeds"),
            vec![first.clone(), foreign, second.clone()]
        );

        let staged = activity(&owner, "activity-4", 4);
        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction
            .put_activity(&staged)
            .expect("the stage succeeds");
        assert_eq!(
            transaction
                .list_activities(ActivityFilter::owned_by(owner))
                .await
                .expect("the read succeeds"),
            vec![first, second, staged],
            "a staged row of the owner is visible to the filtered list"
        );
    }

    /// Listing Jobs by execution returns only that Execution incarnation's rows, in address order.
    #[tokio::test]
    async fn jobs_can_be_listed_by_execution() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        let owner = ObjectRef::<ActivityKind>::new(
            ObjectName::new("activity-1").expect("the fixture name is valid"),
            ObjectUid::from(1u128),
        );
        let execution = run_execution(1);
        let recreated = run_execution(2);
        let first = job_owned_by(&owner, 1);
        let mut foreign = job_owned_by(&owner, 2);
        foreign.spec.execution = recreated;
        let second = job_owned_by(&owner, 3);
        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction.put_job(&second).expect("the stage succeeds");
        transaction.put_job(&foreign).expect("the stage succeeds");
        transaction.put_job(&first).expect("the stage succeeds");
        transaction.commit(1, 0).await.expect("the commit succeeds");

        assert_eq!(
            storage
                .list_jobs(JobFilter::in_execution(execution.clone()))
                .await
                .expect("the read succeeds"),
            vec![first.clone(), second.clone()]
        );

        let staged = job_owned_by(&owner, 4);
        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction.put_job(&staged).expect("the stage succeeds");
        assert_eq!(
            transaction
                .list_jobs(JobFilter::in_execution(execution))
                .await
                .expect("the read succeeds"),
            vec![first, second, staged],
            "a staged row of the execution is visible to the filtered list"
        );
    }

    /// Listing Activities by execution returns only that Execution incarnation's rows, in address order.
    #[tokio::test]
    async fn activities_can_be_listed_by_execution() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        let run = ObjectName::new("run-1").expect("the fixture name is valid");
        let owner = ObjectRef::<FiberKind>::new(run.clone(), ObjectUid::from(1u128));
        let recreated_fiber = ObjectRef::<FiberKind>::new(run, ObjectUid::from(2u128));
        let execution = run_execution(1);
        let recreated = run_execution(2);
        let mut first = activity(&owner, "activity-1", 1);
        first.meta.name = generated("run-1", 1);
        let mut foreign = activity(&recreated_fiber, "activity-2", 2);
        foreign.spec.execution = recreated;
        foreign.meta.name = generated("run-1", 2);
        let mut second = activity(&owner, "activity-3", 3);
        second.meta.name = generated("run-1", 3);
        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction
            .put_activity(&second)
            .expect("the stage succeeds");
        transaction
            .put_activity(&foreign)
            .expect("the stage succeeds");
        transaction
            .put_activity(&first)
            .expect("the stage succeeds");
        transaction.commit(1, 0).await.expect("the commit succeeds");

        assert_eq!(
            storage
                .list_activities(ActivityFilter::in_execution(execution.clone()))
                .await
                .expect("the read succeeds"),
            vec![first.clone(), second.clone()]
        );

        let mut staged = activity(&owner, "activity-4", 4);
        staged.meta.name = generated("run-1", 4);
        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction
            .put_activity(&staged)
            .expect("the stage succeeds");
        assert_eq!(
            transaction
                .list_activities(ActivityFilter::in_execution(execution))
                .await
                .expect("the read succeeds"),
            vec![first, second, staged],
            "a staged row of the execution is visible to the filtered list"
        );
    }

    /// Child index lookups select only the exact owner or execution reference, including its uid, while
    /// `matches` keeps enforcing the pinned references.
    #[tokio::test]
    async fn owner_and_execution_filters_match_only_the_pinned_incarnation() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        let execution = ObjectRef::<ExecutionKind>::new(
            ObjectName::new("run-1").expect("the fixture name is valid"),
            ObjectUid::from(1u128),
        );
        let same_name_other_incarnation = ObjectRef::<ExecutionKind>::new(
            ObjectName::new("run-1").expect("the fixture name is valid"),
            ObjectUid::from(2u128),
        );
        let other_execution = ObjectRef::<ExecutionKind>::new(
            ObjectName::new("run-10").expect("the fixture name is valid"),
            ObjectUid::from(3u128),
        );
        let owner = ObjectRef::<ActivityKind>::new(generated("run-1", 1), ObjectUid::from(1u128));
        let recreated_owner =
            ObjectRef::<ActivityKind>::new(generated("run-1", 1), ObjectUid::from(2u128));
        let other_owner =
            ObjectRef::<ActivityKind>::new(generated("run-10", 1), ObjectUid::from(3u128));

        let first = named_job(&owner, execution.clone(), generated("run-1", 2), 2);
        let second = named_job(&owner, execution.clone(), generated("run-1", 3), 3);
        let foreign_incarnation = named_job(
            &recreated_owner,
            same_name_other_incarnation,
            generated("run-1", 4),
            4,
        );
        let foreign_execution = named_job(&other_owner, other_execution, generated("run-10", 2), 5);

        let mut transaction = storage.begin_write().expect("the transaction opens");
        for job in [
            second.clone(),
            foreign_execution.clone(),
            first.clone(),
            foreign_incarnation,
        ] {
            transaction.put_job(&job).expect("the stage succeeds");
        }
        transaction.commit(1, 0).await.expect("the commit succeeds");

        assert_eq!(
            storage
                .list_jobs(JobFilter::owned_by(owner.clone()))
                .await
                .expect("the read succeeds"),
            vec![first.clone(), second.clone()]
        );
        assert_eq!(
            storage
                .list_jobs(JobFilter::in_execution(execution.clone()))
                .await
                .expect("the read succeeds"),
            vec![first.clone(), second.clone()]
        );

        let staged = named_job(&owner, execution, generated("run-1", 5), 6);
        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction.put_job(&staged).expect("the stage succeeds");
        assert_eq!(
            transaction
                .list_jobs(JobFilter::owned_by(owner))
                .await
                .expect("the read succeeds"),
            vec![first.clone(), second.clone(), staged.clone()],
            "a staged job of the execution is visible through the child index"
        );
        assert_eq!(
            transaction
                .list_jobs(JobFilter::in_execution(staged.spec.execution.clone()))
                .await
                .expect("the read succeeds"),
            vec![first, second, staged],
            "a staged job is visible to its execution filter"
        );
    }

    /// Fiber owner lookups select only the exact Activity reference; a fiber belonging to `run-10` must
    /// not be returned for a `run-1` Activity.
    #[tokio::test]
    async fn fiber_owner_filters_match_only_the_pinned_owner() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        let owner = ObjectRef::<ActivityKind>::new(generated("run-1", 1), ObjectUid::from(1u128));
        let other_owner =
            ObjectRef::<ActivityKind>::new(generated("run-10", 1), ObjectUid::from(2u128));
        let owner = FiberOwner::Activity(owner);
        let other_owner = FiberOwner::Activity(other_owner);

        let first = named_fiber(&owner, generated("run-1", 2), 2);
        let foreign = named_fiber(&other_owner, generated("run-10", 2), 3);
        let second = named_fiber(&owner, generated("run-1", 3), 4);

        let mut transaction = storage.begin_write().expect("the transaction opens");
        for fiber in [second.clone(), foreign, first.clone()] {
            transaction.put_fiber(&fiber).expect("the stage succeeds");
        }
        transaction.commit(1, 0).await.expect("the commit succeeds");

        assert_eq!(
            storage
                .list_fibers(FiberFilter::owned_by(owner.clone()))
                .await
                .expect("the read succeeds"),
            vec![first.clone(), second.clone()]
        );

        let staged = named_fiber(&owner, generated("run-1", 4), 5);
        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction.put_fiber(&staged).expect("the stage succeeds");
        assert_eq!(
            transaction
                .list_fibers(FiberFilter::owned_by(owner))
                .await
                .expect("the read succeeds"),
            vec![first, second, staged],
            "a staged fiber of the execution is visible through the child index"
        );
    }

    /// The child index follows owner and execution changes, removes entries on delete, and survives
    /// reopening beside the rows it was committed with.
    #[tokio::test]
    async fn child_index_tracks_updates_deletes_and_reopen() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        let first_execution = run_execution(1);
        let second_execution = run_execution(2);
        let first_owner =
            ObjectRef::<ActivityKind>::new(generated("run-1", 1), ObjectUid::from(1u128));
        let second_owner =
            ObjectRef::<ActivityKind>::new(generated("run-1", 2), ObjectUid::from(2u128));
        let first = named_job(
            &first_owner,
            first_execution.clone(),
            generated("run-1", 3),
            3,
        );
        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction.put_job(&first).expect("the stage succeeds");
        transaction.commit(1, 0).await.expect("the commit succeeds");
        drop(storage);

        let storage = RocksDbStorage::open(dir.path()).expect("the projection reopens");
        assert_eq!(
            storage
                .list_jobs(JobFilter::owned_by(first_owner.clone()))
                .await
                .expect("the read succeeds"),
            vec![first.clone()],
            "the owner index survived reopening"
        );
        assert_eq!(
            storage
                .list_jobs(JobFilter::in_execution(first_execution.clone()))
                .await
                .expect("the read succeeds"),
            vec![first.clone()],
            "the execution index survived reopening"
        );

        let updated = named_job(
            &second_owner,
            second_execution.clone(),
            generated("run-1", 3),
            3,
        );
        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction.put_job(&updated).expect("the stage succeeds");
        assert!(
            transaction
                .list_jobs(JobFilter::owned_by(first_owner.clone()))
                .await
                .expect("the read succeeds")
                .is_empty(),
            "the old owner entry is gone inside the transaction"
        );
        assert_eq!(
            transaction
                .list_jobs(JobFilter::owned_by(second_owner.clone()))
                .await
                .expect("the read succeeds"),
            vec![updated.clone()]
        );
        assert!(
            transaction
                .list_jobs(JobFilter::in_execution(first_execution.clone()))
                .await
                .expect("the read succeeds")
                .is_empty(),
            "the old execution entry is gone inside the transaction"
        );
        assert_eq!(
            transaction
                .list_jobs(JobFilter::in_execution(second_execution.clone()))
                .await
                .expect("the read succeeds"),
            vec![updated.clone()]
        );
        transaction.commit(2, 0).await.expect("the commit succeeds");
        assert!(
            storage
                .list_jobs(JobFilter::owned_by(first_owner.clone()))
                .await
                .expect("the read succeeds")
                .is_empty()
        );
        assert_eq!(
            storage
                .list_jobs(JobFilter::owned_by(second_owner.clone()))
                .await
                .expect("the read succeeds"),
            vec![updated.clone()]
        );

        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction
            .delete_job(&updated.meta.key())
            .expect("the stage succeeds");
        assert!(
            transaction
                .list_jobs(JobFilter::owned_by(second_owner.clone()))
                .await
                .expect("the read succeeds")
                .is_empty(),
            "a staged delete removes the owner entry"
        );
        assert!(
            transaction
                .list_jobs(JobFilter::in_execution(second_execution.clone()))
                .await
                .expect("the read succeeds")
                .is_empty(),
            "a staged delete removes the execution entry"
        );
        transaction.commit(3, 0).await.expect("the commit succeeds");
        assert!(
            storage
                .list_jobs(JobFilter::owned_by(second_owner.clone()))
                .await
                .expect("the read succeeds")
                .is_empty()
        );
        assert!(
            storage
                .list_jobs(JobFilter::in_execution(second_execution))
                .await
                .expect("the read succeeds")
                .is_empty()
        );

        let staged = named_job(
            &first_owner,
            first_execution.clone(),
            generated("run-1", 4),
            4,
        );
        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction.put_job(&staged).expect("the stage succeeds");
        transaction
            .delete_job(&staged.meta.key())
            .expect("the stage succeeds");
        assert!(
            transaction
                .list_jobs(JobFilter::owned_by(first_owner))
                .await
                .expect("the read succeeds")
                .is_empty(),
            "a row created and deleted in one transaction leaves no index entry"
        );
        assert!(
            transaction
                .list_jobs(JobFilter::in_execution(first_execution))
                .await
                .expect("the read succeeds")
                .is_empty()
        );
        transaction.commit(4, 0).await.expect("the commit succeeds");
    }

    /// Every Job state and its dynamic JSON payload survives a bilrost row round-trip and reopen.
    #[tokio::test]
    async fn job_states_and_dynamic_json_round_trip_through_storage() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        let owner = ObjectRef::<ActivityKind>::new(generated("run-1", 1), ObjectUid::from(1u128));
        let execution = run_execution(1);

        let mut pending = named_job(&owner, execution.clone(), generated("run-1", 10), 10);
        pending.spec.arguments =
            json!({"order": {"id": "ord-1", "items": [1, 2, 3]}, "express": true});
        pending.spec.heartbeat_seconds = Some(30);

        let mut running = named_job(&owner, execution.clone(), generated("run-1", 11), 11);
        running.status.state = JobState::Running {
            claim: JobClaim {
                worker: "workers-a".to_string(),
                lease_until: Some(200),
            },
        };

        let mut completed = named_job(&owner, execution.clone(), generated("run-1", 12), 12);
        completed.enter_completed(json!({"result": {"ok": true, "items": [1, 2, 3]}}));
        completed.spec.stop = Some(StopCause::Terminate(Termination::cleanup(
            "the Map exceeded its tolerated failures",
        )));

        let mut failed = named_job(&owner, execution.clone(), generated("run-1", 13), 13);
        failed.enter_failed(
            "States.TaskFailed".to_string(),
            Some("the worker timed out".to_string()),
        );

        let mut cancelled = named_job(&owner, execution.clone(), generated("run-1", 14), 14);
        cancelled.enter_cancelled();

        let mut terminated = named_job(&owner, execution.clone(), generated("run-1", 15), 15);
        terminated.enter_terminated(Termination {
            code: TerminationCode::Inconsistent,
            reason: "the definition is not runnable".to_string(),
        });

        let jobs = vec![pending, running, completed, failed, cancelled, terminated];
        let mut transaction = storage.begin_write().expect("the transaction opens");
        for job in &jobs {
            transaction.put_job(job).expect("the stage succeeds");
        }
        transaction.commit(1, 0).await.expect("the commit succeeds");
        drop(storage);

        let storage = RocksDbStorage::open(dir.path()).expect("the projection reopens");
        assert_eq!(
            storage
                .list_jobs(JobFilter::owned_by(owner))
                .await
                .expect("the read succeeds"),
            jobs
        );
        for job in &jobs {
            assert_eq!(
                storage
                    .get_job(&job.meta.key())
                    .await
                    .expect("the read succeeds"),
                Some(job.clone())
            );
        }
    }

    async fn read(storage: &RocksDbStorage, name: &str) -> Option<Execution> {
        storage
            .get_execution(&key(name))
            .await
            .expect("the read succeeds")
    }

    /// Rows of every kind, the cursor and the high-water commit together and read back as written; a
    /// delete removes the row it names.
    #[tokio::test]
    async fn rows_cursor_and_sequence_commit_and_delete_together() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        assert_eq!(storage.cursor().await.expect("the read succeeds"), 0);
        assert_eq!(
            storage
                .last_generated_sequence()
                .await
                .expect("the read succeeds"),
            0
        );
        let row = execution("run-1", 1);
        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction.put_execution(&row).expect("the stage succeeds");
        transaction.put_job(&job(7)).expect("the stage succeeds");
        transaction
            .commit(7, 11)
            .await
            .expect("the commit succeeds");

        assert_eq!(read(&storage, "run-1").await, Some(row));
        assert_eq!(
            storage
                .list_jobs(JobFilter::all())
                .await
                .expect("the read succeeds"),
            vec![job(7)],
            "each typed row lands in its own column family"
        );
        assert_eq!(storage.cursor().await.expect("the read succeeds"), 7);
        assert_eq!(
            storage
                .last_generated_sequence()
                .await
                .expect("the read succeeds"),
            11
        );

        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction
            .delete_execution(&key("run-1"))
            .expect("the stage succeeds");
        transaction
            .commit(8, 11)
            .await
            .expect("the commit succeeds");
        assert_eq!(read(&storage, "run-1").await, None, "the row is gone");
        assert_eq!(storage.cursor().await.expect("the read succeeds"), 8);
    }

    /// Reopening returns exactly what the last commit wrote: rows and counters in the same directory.
    #[tokio::test]
    async fn rows_cursor_and_sequence_survive_a_reopen() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction
            .put_execution(&execution("run-1", 1))
            .expect("the stage succeeds");
        transaction
            .commit(7, 11)
            .await
            .expect("the commit succeeds");
        drop(storage);

        let storage = RocksDbStorage::open(dir.path()).expect("the projection reopens");
        assert_eq!(
            read(&storage, "run-1").await,
            Some(execution("run-1", 1)),
            "the row survived"
        );
        assert_eq!(
            storage.cursor().await.expect("the read succeeds"),
            7,
            "the cursor survived beside the rows it committed with"
        );
        assert_eq!(
            storage
                .last_generated_sequence()
                .await
                .expect("the read succeeds"),
            11,
            "the high-water survived beside the rows it committed with"
        );
    }

    /// A transaction keeps reading the snapshot it opened on: commits that land afterwards are invisible to
    /// it, and a fresh transaction opened after them sees the new state and cursor.
    #[tokio::test]
    async fn a_transaction_keeps_its_snapshot_while_later_commits_land() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        let mut first_writer = storage.begin_write().expect("the transaction opens");
        first_writer
            .put_execution(&execution("run-1", 1))
            .expect("the stage succeeds");
        first_writer
            .commit(5, 0)
            .await
            .expect("the commit succeeds");

        let mut transaction = storage.begin_write().expect("the transaction opens");
        assert_eq!(transaction.snapshot(), 5);
        let mut second_writer = storage.begin_write().expect("the transaction opens");
        second_writer
            .put_execution(&execution("run-2", 2))
            .expect("the stage succeeds");
        second_writer
            .commit(6, 0)
            .await
            .expect("the commit succeeds");

        assert_eq!(
            transaction.cursor().await.expect("the read succeeds"),
            5,
            "the transaction reads the cursor of its snapshot"
        );
        assert_eq!(
            transaction
                .get_execution(&key("run-2"))
                .await
                .expect("the read succeeds"),
            None,
            "a row committed after the transaction opened is invisible to it"
        );
        assert_eq!(
            transaction
                .list_executions()
                .await
                .expect("the read succeeds"),
            vec![execution("run-1", 1)],
            "a list reads the same snapshot"
        );

        let mut fresh = storage.begin_write().expect("the transaction opens");
        assert_eq!(fresh.snapshot(), 6);
        assert_eq!(
            fresh
                .get_execution(&key("run-2"))
                .await
                .expect("the read succeeds"),
            Some(execution("run-2", 2)),
            "a transaction opened after the commit sees it"
        );
    }

    /// A transaction sees its own staged puts and removes through point reads and lists; cancelling it
    /// writes nothing to the projection.
    #[tokio::test]
    async fn a_transaction_reads_its_own_writes_and_cancel_leaves_them_uncommitted() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        let mut setup = storage.begin_write().expect("the transaction opens");
        setup
            .put_execution(&execution("run-1", 1))
            .expect("the stage succeeds");
        setup.commit(1, 0).await.expect("the commit succeeds");

        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction
            .put_execution(&execution("run-3", 3))
            .expect("the stage succeeds");
        transaction
            .delete_execution(&key("run-1"))
            .expect("the stage succeeds");

        assert_eq!(
            transaction
                .get_execution(&key("run-3"))
                .await
                .expect("the read succeeds"),
            Some(execution("run-3", 3)),
            "a staged put is visible to its own transaction"
        );
        assert_eq!(
            transaction
                .get_execution(&key("run-1"))
                .await
                .expect("the read succeeds"),
            None,
            "a staged delete hides the committed row"
        );
        assert_eq!(
            transaction
                .list_executions()
                .await
                .expect("the read succeeds"),
            vec![execution("run-3", 3)],
            "a list applies the staged writes on top of the snapshot"
        );
        transaction.cancel();

        assert_eq!(read(&storage, "run-1").await, Some(execution("run-1", 1)));
        assert_eq!(read(&storage, "run-3").await, None);
        assert_eq!(
            storage.cursor().await.expect("the read succeeds"),
            1,
            "a cancelled transaction commits nothing"
        );
    }

    /// Writing one key twice before committing leaves its last write as the row that lands.
    #[tokio::test]
    async fn a_transaction_keeps_only_the_last_write_per_key() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");

        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction
            .put_execution(&execution("run-2", 2))
            .expect("the stage succeeds");
        transaction
            .put_execution(&execution("run-2", 3))
            .expect("the stage succeeds");
        assert_eq!(
            transaction
                .get_execution(&key("run-2"))
                .await
                .expect("the read succeeds"),
            Some(execution("run-2", 3)),
            "a later staged write replaces an earlier one"
        );
        transaction.commit(1, 0).await.expect("the commit succeeds");

        assert_eq!(read(&storage, "run-2").await, Some(execution("run-2", 3)));
    }

    /// Every row kind and the state variants nested inside it survive a bilrost encode and decode.
    #[test]
    fn every_row_kind_and_state_variant_round_trips_through_bilrost() {
        fn assert_round_trip<T>(value: &T)
        where
            T: BilrostMessage + BilrostOwnedMessage + PartialEq + std::fmt::Debug,
        {
            let encoded = encode_row(value);
            let decoded: T = decode_row(&encoded, "a test row").expect("the row decodes");
            assert_eq!(&decoded, value);
        }

        let flow = Flow {
            meta: ObjectMeta::<FlowKind>::new(
                ObjectName::new("orders").expect("the fixture name is valid"),
                ObjectUid::from(1u128),
                100,
                NoOwner::new(),
            ),
            spec: FlowSpec {},
            status: FlowStatus { latest_version: 3 },
        };
        assert_round_trip(&flow);

        let flow_version = FlowVersion::new(
            ObjectMeta::<spica_protocol::FlowVersionKind>::new(
                ObjectName::generated_version(
                    ObjectName::new("orders")
                        .expect("the fixture name is valid")
                        .base(),
                    1,
                ),
                ObjectUid::from(2u128),
                100,
                ObjectRef::<FlowKind>::new(
                    ObjectName::new("orders").expect("the fixture name is valid"),
                    ObjectUid::from(1u128),
                ),
            ),
            1,
            r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","End":true}}}"#,
        )
        .expect("the fixture definition compiles");
        assert_round_trip(&flow_version);

        let termination = Termination {
            code: TerminationCode::Cleanup,
            reason: "the owner stopped".to_string(),
        };
        let execution_states = [
            ExecutionState::Running,
            ExecutionState::Cancelling,
            ExecutionState::Terminating {
                termination: termination.clone(),
            },
            ExecutionState::Cancelled,
            ExecutionState::Completed(Completion::Succeeded {
                output: Value::Null,
            }),
            ExecutionState::Completed(Completion::Succeeded {
                output: json!({"result": [1, true, null]}),
            }),
            ExecutionState::Completed(Completion::Failed {
                error: None,
                cause: None,
            }),
            ExecutionState::Completed(Completion::Failed {
                error: Some("bad input".to_string()),
                cause: Some("validation".to_string()),
            }),
            ExecutionState::Terminated {
                termination: termination.clone(),
            },
        ];
        for (index, state) in execution_states.into_iter().enumerate() {
            let mut row = execution(&format!("run-{index}"), index as u64 + 1);
            row.spec.input = json!({"nested": {"items": [1, 2]}, "empty": null});
            row.spec.timeout_seconds = Some(30);
            row.spec.stop = Some(StopCause::Terminate(termination.clone()));
            row.status.state = state;
            row.status.deadline = Some(120);
            assert_round_trip(&row);
        }

        let mut fiber_row = fiber(&FiberOwner::Execution(run_execution(1)), "fiber-rich", 1);
        fiber_row.spec.input = Value::Null;
        fiber_row.spec.variables = Map::from_iter([("a".to_string(), json!(1))]);
        fiber_row.spec.index = Some(7);
        fiber_row.spec.start_at = StatePath::root();
        fiber_row.spec.attempt = 2;
        fiber_row.spec.stop = Some(StopCause::Cancel);
        fiber_row.status.state = ExecutionState::Completed(Completion::Succeeded {
            output: json!("done"),
        });
        fiber_row.status.current_activity = Some(ObjectRef::<ActivityKind>::new(
            ObjectName::new("activity-1").expect("the fixture name is valid"),
            ObjectUid::from(5u128),
        ));
        fiber_row.status.variables = Map::from_iter([("b".to_string(), json!({"ok": true}))]);
        assert_round_trip(&fiber_row);

        let owner = ObjectRef::<FiberKind>::new(
            ObjectName::new("fiber-rich").expect("the fixture name is valid"),
            ObjectUid::from(1u128),
        );
        let runtimes = [
            None,
            Some(ActivityRuntime::Wait(WaitActivityRuntime { until: 42 })),
            Some(ActivityRuntime::Task(TaskActivityRuntime {
                deadline: Some(10),
                attempt: 2,
                retrier_attempts: vec![1, 2],
                next_attempt_at: Some(99),
            })),
            Some(ActivityRuntime::Map(MapActivityRuntime {
                plan: Some(MapActivityPlan {
                    selected_items: vec![json!(1), json!({"a": true})],
                    max_concurrency: Some(4),
                    tolerated_failures: 1,
                }),
                progress: MapActivityProgress {
                    attempt: 2,
                    started: 3,
                    succeeded: 1,
                    failed: 1,
                },
                attempt: 2,
                retrier_attempts: vec![0],
                next_attempt_at: None,
            })),
            Some(ActivityRuntime::Parallel(ParallelActivityRuntime {
                progress: ParallelActivityProgress {
                    attempt: 1,
                    started: 2,
                    succeeded: 2,
                    failed: 0,
                },
                attempt: 1,
                retrier_attempts: Vec::new(),
                next_attempt_at: Some(5),
            })),
        ];
        let assigned = Map::from_iter([("x".to_string(), json!({"value": 1}))]);
        let activity_states = [
            ActivityState::Running,
            ActivityState::Cancelling,
            ActivityState::Terminating {
                termination: termination.clone(),
            },
            ActivityState::Completing {
                output: Value::Null,
                continuation: Continuation::End(Ending::Succeed),
                assigned: None,
            },
            ActivityState::Completing {
                output: json!({"step": "work"}),
                continuation: Continuation::Next(StatePath::root().state("Next")),
                assigned: Some(assigned.clone()),
            },
            ActivityState::Completed {
                output: json!("done"),
                continuation: Continuation::End(Ending::Fail {
                    error: None,
                    cause: None,
                }),
                assigned: Some(assigned),
            },
            ActivityState::Completed {
                output: Value::Null,
                continuation: Continuation::End(Ending::Fail {
                    error: Some("bad".to_string()),
                    cause: Some("cleanup".to_string()),
                }),
                assigned: None,
            },
            ActivityState::Cancelled,
            ActivityState::Terminated {
                termination: termination.clone(),
            },
        ];
        for (index, state) in activity_states.into_iter().enumerate() {
            let mut row = activity(&owner, &format!("activity-{index}"), index as u64 + 1);
            row.spec.state = StatePath::root();
            row.spec.input = json!({"nested": {"items": [1, 2]}, "empty": null});
            row.spec.variables = Map::from_iter([("v".to_string(), json!("value"))]);
            row.spec.stop = Some(StopCause::Terminate(termination.clone()));
            row.status.state = state;
            row.status.runtime = runtimes[index % runtimes.len()].clone();
            assert_round_trip(&row);
        }

        for value in [0, 1, u64::MAX] {
            let encoded = encode_counter(value);
            assert_eq!(
                decode_counter(&encoded, "cursor").expect("the counter decodes"),
                value
            );
        }
    }
}
