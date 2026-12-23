//! A durable [`Storage`] on RocksDB: one column family per kind, typed rows encoded as JSON, and the
//! applier's cursor and generated-name high-water stored beside them.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use rocksdb::{
    ColumnFamily, IteratorMode, OptimisticTransactionDB, Options, ReadOptions,
    SnapshotWithThreadMode, Transaction, WriteBatchWithTransaction,
};
use serde::Serialize;
use serde::de::DeserializeOwned;

use spica_protocol::{
    Activity, Execution, ExecutionError, Fiber, Flow, FlowVersion, Job, ObjectKey, ObjectKind,
};
use spica_storage::{ActivityFilter, Mutation, ReadSet, Session, Storage, WriteSet};

const FLOWS: &str = "flows";
const FLOW_VERSIONS: &str = "flow_versions";
const EXECUTIONS: &str = "executions";
const FIBERS: &str = "fibers";
const ACTIVITIES: &str = "activities";
const JOBS: &str = "jobs";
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

    fn read_row<T: DeserializeOwned>(
        &self,
        kind: &str,
        key: &ObjectKey,
    ) -> Result<Option<T>, ExecutionError> {
        decode_row(key, read_encoded(&self.db, self.cf(kind), key)?)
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
        .map_err(|error| ExecutionError::Storage(format!("encoding a row: {error}")))
}

fn decode_row<T: DeserializeOwned>(
    key: &ObjectKey,
    bytes: Option<Vec<u8>>,
) -> Result<Option<T>, ExecutionError> {
    let Some(bytes) = bytes else {
        return Ok(None);
    };
    serde_json::from_slice(&bytes)
        .map_err(|error| ExecutionError::Storage(format!("decoding {key}: {error}")))
}

fn read_encoded(
    db: &OptimisticTransactionDB,
    cf: &ColumnFamily,
    key: &ObjectKey,
) -> Result<Option<Vec<u8>>, ExecutionError> {
    db.get_cf(cf, encode(key)?)
        .map_err(|error| ExecutionError::Storage(format!("reading {key}: {error}")))
}

fn decode_counter(bytes: &[u8], what: &str) -> Result<u64, ExecutionError> {
    let bytes: [u8; 8] = bytes
        .try_into()
        .map_err(|_| ExecutionError::Storage(format!("the {what} is not a number")))?;
    Ok(u64::from_be_bytes(bytes))
}

fn batch_put_row<T: Serialize>(
    batch: &mut WriteBatchWithTransaction<true>,
    cf: &ColumnFamily,
    row: &T,
    key: &ObjectKey,
) -> Result<(), ExecutionError> {
    batch.put_cf(cf, encode(key)?, encode(row)?);
    Ok(())
}

fn batch_delete_row(
    batch: &mut WriteBatchWithTransaction<true>,
    cf: &ColumnFamily,
    key: &ObjectKey,
) -> Result<(), ExecutionError> {
    batch.delete_cf(cf, encode(key)?);
    Ok(())
}

fn mutation_key(mutation: &Mutation) -> ObjectKey {
    match mutation {
        Mutation::PutFlow(row) => row.meta.key(),
        Mutation::DeleteFlow(key)
        | Mutation::DeleteFlowVersion(key)
        | Mutation::DeleteExecution(key)
        | Mutation::DeleteFiber(key)
        | Mutation::DeleteActivity(key)
        | Mutation::DeleteJob(key) => key.clone(),
        Mutation::PutFlowVersion(row) => row.meta.key(),
        Mutation::PutExecution(row) => row.meta.key(),
        Mutation::PutFiber(row) => row.meta.key(),
        Mutation::PutActivity(row) => row.meta.key(),
        Mutation::PutJob(row) => row.meta.key(),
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

    async fn list_activities(
        &self,
        filter: ActivityFilter,
    ) -> Result<Vec<Activity>, ExecutionError> {
        let mut activities: Vec<Activity> = self
            .list_rows::<Activity>(ACTIVITIES)?
            .into_iter()
            .filter(|activity| filter.matches(activity))
            .collect();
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
        self.read_counter(CURSOR_KEY, "cursor")
    }

    async fn last_generated_sequence(&self) -> Result<u64, ExecutionError> {
        self.read_counter(LAST_GENERATED_SEQUENCE_KEY, "last generated sequence")
    }

    fn begin(&self) -> Result<Box<dyn Session + '_>, ExecutionError> {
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
        Ok(Box::new(RocksDbSession {
            db,
            transaction,
            base,
            snapshot,
            reads: ReadSet::default(),
            writes: WriteSet::default(),
            staged: BTreeMap::new(),
        }))
    }

    async fn commit(
        &self,
        mutations: Vec<Mutation>,
        cursor: u64,
        last_generated_sequence: u64,
    ) -> Result<(), ExecutionError> {
        let mut batch = WriteBatchWithTransaction::<true>::default();
        for mutation in mutations {
            match mutation {
                Mutation::PutFlow(flow) => {
                    batch_put_row(&mut batch, self.cf(FLOWS), &flow, &flow.meta.key())?
                }
                Mutation::DeleteFlow(key) => batch_delete_row(&mut batch, self.cf(FLOWS), &key)?,
                Mutation::PutFlowVersion(version) => batch_put_row(
                    &mut batch,
                    self.cf(FLOW_VERSIONS),
                    &version,
                    &version.meta.key(),
                )?,
                Mutation::DeleteFlowVersion(key) => {
                    batch_delete_row(&mut batch, self.cf(FLOW_VERSIONS), &key)?
                }
                Mutation::PutExecution(execution) => batch_put_row(
                    &mut batch,
                    self.cf(EXECUTIONS),
                    &execution,
                    &execution.meta.key(),
                )?,
                Mutation::DeleteExecution(key) => {
                    batch_delete_row(&mut batch, self.cf(EXECUTIONS), &key)?
                }
                Mutation::PutFiber(fiber) => {
                    batch_put_row(&mut batch, self.cf(FIBERS), &fiber, &fiber.meta.key())?
                }
                Mutation::DeleteFiber(key) => batch_delete_row(&mut batch, self.cf(FIBERS), &key)?,
                Mutation::PutActivity(activity) => batch_put_row(
                    &mut batch,
                    self.cf(ACTIVITIES),
                    &activity,
                    &activity.meta.key(),
                )?,
                Mutation::DeleteActivity(key) => {
                    batch_delete_row(&mut batch, self.cf(ACTIVITIES), &key)?
                }
                Mutation::PutJob(job) => {
                    batch_put_row(&mut batch, self.cf(JOBS), &job, &job.meta.key())?
                }
                Mutation::DeleteJob(key) => batch_delete_row(&mut batch, self.cf(JOBS), &key)?,
            }
        }
        batch.put_cf(self.cf(META), CURSOR_KEY, cursor.to_be_bytes());
        batch.put_cf(
            self.cf(META),
            LAST_GENERATED_SEQUENCE_KEY,
            last_generated_sequence.to_be_bytes(),
        );
        // Deliberately not synced: the log is the truth and an entry that reached disk will be replayed, so a
        // crash that loses this batch loses only the projection — and rows and counters land together.
        self.db
            .write(batch)
            .map_err(|error| ExecutionError::Storage(format!("committing a batch: {error}")))
    }
}

fn read_counter_in(
    transaction: &Transaction<'_, OptimisticTransactionDB>,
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

/// A session's view: every read comes from the transaction's snapshot, every staged write is visible to
/// later reads through the same transaction, and dropping it rolls those writes back.
struct RocksDbSession<'a> {
    db: &'a OptimisticTransactionDB,
    transaction: Transaction<'a, OptimisticTransactionDB>,
    base: SnapshotWithThreadMode<'a, OptimisticTransactionDB>,
    snapshot: u64,
    reads: ReadSet,
    writes: WriteSet,
    staged: BTreeMap<ObjectKey, Mutation>,
}

impl RocksDbSession<'_> {
    fn cf(&self, name: &str) -> &ColumnFamily {
        column(self.db, name)
    }

    fn read_options(&self) -> ReadOptions {
        snapshot_read_options(&self.base)
    }

    fn read_row<T: DeserializeOwned>(
        &mut self,
        kind: &str,
        key: &ObjectKey,
    ) -> Result<Option<T>, ExecutionError> {
        self.reads.record_key(key.clone());
        let options = self.read_options();
        let bytes = self
            .transaction
            .get_cf_opt(self.cf(kind), encode(key)?, &options)
            .map_err(|error| ExecutionError::Storage(format!("reading {key}: {error}")))?;
        decode_row(key, bytes)
    }

    fn list_rows<T: DeserializeOwned>(
        &mut self,
        kind: &str,
        of: ObjectKind,
    ) -> Result<Vec<T>, ExecutionError> {
        self.reads.record_kind(of);
        self.transaction
            .iterator_cf_opt(self.cf(kind), self.read_options(), IteratorMode::Start)
            .map(|entry| {
                let (_, bytes) = entry
                    .map_err(|error| ExecutionError::Storage(format!("scanning rows: {error}")))?;
                serde_json::from_slice(&bytes)
                    .map_err(|error| ExecutionError::Storage(format!("decoding a row: {error}")))
            })
            .collect()
    }

    fn put_row<T: Serialize>(
        &self,
        kind: &str,
        row: &T,
        key: &ObjectKey,
    ) -> Result<(), ExecutionError> {
        self.transaction
            .put_cf(self.cf(kind), encode(key)?, encode(row)?)
            .map_err(|error| ExecutionError::Storage(format!("staging {key}: {error}")))
    }

    fn delete_row(&self, kind: &str, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.transaction
            .delete_cf(self.cf(kind), encode(key)?)
            .map_err(|error| {
                ExecutionError::Storage(format!("staging the removal of {key}: {error}"))
            })
    }
}

#[async_trait]
impl Session for RocksDbSession<'_> {
    async fn get_flow(&mut self, key: &ObjectKey) -> Result<Option<Flow>, ExecutionError> {
        self.read_row(FLOWS, key)
    }

    async fn list_flows(&mut self) -> Result<Vec<Flow>, ExecutionError> {
        let mut flows: Vec<Flow> = self.list_rows(FLOWS, ObjectKind::Flow)?;
        flows.sort_by_key(|flow| flow.meta.key());
        Ok(flows)
    }

    async fn get_flow_version(
        &mut self,
        key: &ObjectKey,
    ) -> Result<Option<FlowVersion>, ExecutionError> {
        self.read_row(FLOW_VERSIONS, key)
    }

    async fn list_flow_versions(&mut self) -> Result<Vec<FlowVersion>, ExecutionError> {
        let mut versions: Vec<FlowVersion> =
            self.list_rows(FLOW_VERSIONS, ObjectKind::FlowVersion)?;
        versions.sort_by_key(|version| version.meta.key());
        Ok(versions)
    }

    async fn get_execution(
        &mut self,
        key: &ObjectKey,
    ) -> Result<Option<Execution>, ExecutionError> {
        self.read_row(EXECUTIONS, key)
    }

    async fn list_executions(&mut self) -> Result<Vec<Execution>, ExecutionError> {
        let mut executions: Vec<Execution> = self.list_rows(EXECUTIONS, ObjectKind::Execution)?;
        executions.sort_by_key(|execution| execution.meta.key());
        Ok(executions)
    }

    async fn get_fiber(&mut self, key: &ObjectKey) -> Result<Option<Fiber>, ExecutionError> {
        self.read_row(FIBERS, key)
    }

    async fn list_fibers(&mut self) -> Result<Vec<Fiber>, ExecutionError> {
        let mut fibers: Vec<Fiber> = self.list_rows(FIBERS, ObjectKind::Fiber)?;
        fibers.sort_by_key(|fiber| fiber.meta.key());
        Ok(fibers)
    }

    async fn get_activity(&mut self, key: &ObjectKey) -> Result<Option<Activity>, ExecutionError> {
        self.read_row(ACTIVITIES, key)
    }

    async fn list_activities(
        &mut self,
        filter: ActivityFilter,
    ) -> Result<Vec<Activity>, ExecutionError> {
        let mut activities: Vec<Activity> = self
            .list_rows::<Activity>(ACTIVITIES, ObjectKind::Activity)?
            .into_iter()
            .filter(|activity| filter.matches(activity))
            .collect();
        activities.sort_by_key(|activity| activity.meta.key());
        Ok(activities)
    }

    async fn get_job(&mut self, key: &ObjectKey) -> Result<Option<Job>, ExecutionError> {
        self.read_row(JOBS, key)
    }

    async fn list_jobs(&mut self) -> Result<Vec<Job>, ExecutionError> {
        let mut jobs: Vec<Job> = self.list_rows(JOBS, ObjectKind::Job)?;
        jobs.sort_by_key(|job| job.meta.key());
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

    fn stage(&mut self, mutation: Mutation) -> Result<(), ExecutionError> {
        let key = mutation_key(&mutation);
        match &mutation {
            Mutation::PutFlow(row) => self.put_row(FLOWS, row, &key)?,
            Mutation::DeleteFlow(_) => self.delete_row(FLOWS, &key)?,
            Mutation::PutFlowVersion(row) => self.put_row(FLOW_VERSIONS, row, &key)?,
            Mutation::DeleteFlowVersion(_) => self.delete_row(FLOW_VERSIONS, &key)?,
            Mutation::PutExecution(row) => self.put_row(EXECUTIONS, row, &key)?,
            Mutation::DeleteExecution(_) => self.delete_row(EXECUTIONS, &key)?,
            Mutation::PutFiber(row) => self.put_row(FIBERS, row, &key)?,
            Mutation::DeleteFiber(_) => self.delete_row(FIBERS, &key)?,
            Mutation::PutActivity(row) => self.put_row(ACTIVITIES, row, &key)?,
            Mutation::DeleteActivity(_) => self.delete_row(ACTIVITIES, &key)?,
            Mutation::PutJob(row) => self.put_row(JOBS, row, &key)?,
            Mutation::DeleteJob(_) => self.delete_row(JOBS, &key)?,
        }
        self.writes.record(key.clone());
        self.staged.insert(key, mutation);
        Ok(())
    }

    fn snapshot(&self) -> u64 {
        self.snapshot
    }

    fn read_set(&self) -> &ReadSet {
        &self.reads
    }

    fn write_set(&self) -> &WriteSet {
        &self.writes
    }

    fn into_mutations(self: Box<Self>) -> Vec<Mutation> {
        let this = *self;
        this.staged.into_values().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use serde_json::json;

    use spica_asl::{CompiledPassState, CompiledState, CompiledTransition, StatePath};
    use spica_protocol::{
        ActivityKind, ActivitySpec, ActivityState, ActivityStatus, ExecutionKind, ExecutionSpec,
        ExecutionState, ExecutionStatus, FiberKind, JobKind, JobSpec, JobState, JobStatus, NoOwner,
        ObjectKind, ObjectMeta, ObjectName, ObjectRef, ObjectUid,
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
                stop: None,
            },
            status: ExecutionStatus {
                state: ExecutionState::Running,
            },
        }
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
                variables: Default::default(),
                stop: None,
            },
            status: ActivityStatus {
                state: ActivityState::Running,
                wait_until: None,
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
            },
            status: JobStatus {
                state: JobState::Pending,
            },
        }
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
        storage
            .commit(
                vec![
                    Mutation::PutActivity(second.clone()),
                    Mutation::PutActivity(foreign.clone()),
                    Mutation::PutActivity(first.clone()),
                ],
                1,
                0,
            )
            .await
            .expect("the commit succeeds");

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
        let mut session = storage.begin().expect("the session opens");
        session
            .stage(Mutation::PutActivity(staged.clone()))
            .expect("the stage succeeds");
        assert_eq!(
            session
                .list_activities(ActivityFilter::owned_by(owner))
                .await
                .expect("the read succeeds"),
            vec![first, second, staged],
            "a staged row of the owner is visible to the filtered list"
        );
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

        storage
            .commit(
                vec![
                    Mutation::PutExecution(row.clone()),
                    Mutation::PutJob(job(7)),
                ],
                7,
                11,
            )
            .await
            .expect("the commit succeeds");

        assert_eq!(read(&storage, "run-1").await, Some(row));
        assert_eq!(
            storage.list_jobs().await.expect("the read succeeds"),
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

        storage
            .commit(vec![Mutation::DeleteExecution(key("run-1"))], 8, 11)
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
        storage
            .commit(vec![Mutation::PutExecution(execution("run-1", 1))], 7, 11)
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

    /// A session keeps reading the snapshot it opened on: commits that land afterwards are invisible to it,
    /// and a fresh session opened after them sees the new state and cursor.
    #[tokio::test]
    async fn a_session_keeps_its_snapshot_while_later_commits_land() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        storage
            .commit(vec![Mutation::PutExecution(execution("run-1", 1))], 5, 0)
            .await
            .expect("the commit succeeds");

        let mut session = storage.begin().expect("the session opens");
        assert_eq!(session.snapshot(), 5);
        storage
            .commit(vec![Mutation::PutExecution(execution("run-2", 2))], 6, 0)
            .await
            .expect("the commit succeeds");

        assert_eq!(
            session.cursor().await.expect("the read succeeds"),
            5,
            "the session reads the cursor of its snapshot"
        );
        assert_eq!(
            session
                .get_execution(&key("run-2"))
                .await
                .expect("the read succeeds"),
            None,
            "a row committed after the session opened is invisible to it"
        );
        assert_eq!(
            session.list_executions().await.expect("the read succeeds"),
            vec![execution("run-1", 1)],
            "a list reads the same snapshot"
        );

        let mut fresh = storage.begin().expect("the session opens");
        assert_eq!(fresh.snapshot(), 6);
        assert_eq!(
            fresh
                .get_execution(&key("run-2"))
                .await
                .expect("the read succeeds"),
            Some(execution("run-2", 2)),
            "a session opened after the commit sees it"
        );
    }

    /// A session sees its own staged puts and removes through point reads and lists; dropping it writes
    /// nothing to the projection.
    #[tokio::test]
    async fn a_session_reads_its_own_writes_and_leaves_them_uncommitted() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        storage
            .commit(vec![Mutation::PutExecution(execution("run-1", 1))], 1, 0)
            .await
            .expect("the commit succeeds");

        {
            let mut session = storage.begin().expect("the session opens");
            session
                .stage(Mutation::PutExecution(execution("run-3", 3)))
                .expect("the stage succeeds");
            session
                .stage(Mutation::DeleteExecution(key("run-1")))
                .expect("the stage succeeds");

            assert_eq!(
                session
                    .get_execution(&key("run-3"))
                    .await
                    .expect("the read succeeds"),
                Some(execution("run-3", 3)),
                "a staged put is visible to its own session"
            );
            assert_eq!(
                session
                    .get_execution(&key("run-1"))
                    .await
                    .expect("the read succeeds"),
                None,
                "a staged delete hides the committed row"
            );
            assert_eq!(
                session.list_executions().await.expect("the read succeeds"),
                vec![execution("run-3", 3)],
                "a list applies the staged writes on top of the snapshot"
            );
        }

        assert_eq!(read(&storage, "run-1").await, Some(execution("run-1", 1)));
        assert_eq!(read(&storage, "run-3").await, None);
        assert_eq!(
            storage.cursor().await.expect("the read succeeds"),
            1,
            "a dropped session commits nothing"
        );
    }

    /// Reads are recorded in the read set (keys and kind predicates), staged writes in the write set, and
    /// the final mutations keep only the last write per key.
    #[tokio::test]
    async fn a_session_records_reads_writes_and_final_mutations() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        storage
            .commit(vec![Mutation::PutExecution(execution("run-1", 1))], 1, 0)
            .await
            .expect("the commit succeeds");

        let mut session = storage.begin().expect("the session opens");
        let _ = session
            .get_execution(&key("run-1"))
            .await
            .expect("the read succeeds");
        let _ = session.list_jobs().await.expect("the read succeeds");
        session
            .stage(Mutation::PutExecution(execution("run-2", 2)))
            .expect("the stage succeeds");
        session
            .stage(Mutation::PutExecution(execution("run-2", 3)))
            .expect("the stage succeeds");

        assert!(session.read_set().keys().contains(&key("run-1")));
        assert!(session.read_set().kinds().contains(&ObjectKind::Job));
        assert_eq!(
            session.write_set().keys().len(),
            1,
            "two writes to one key record one write"
        );
        assert!(session.write_set().keys().contains(&key("run-2")));

        let mutations = session.into_mutations();
        assert_eq!(mutations.len(), 1, "the last write per key wins");
        assert!(matches!(
            &mutations[0],
            Mutation::PutExecution(row)
                if row.meta.uid == ObjectUid::from(3u128) || row == &execution("run-2", 3)
        ));
    }
}
