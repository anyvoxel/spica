//! A durable [`Storage`] on RocksDB: one column family per kind, typed rows encoded as JSON, and the
//! applier's cursor and generated-name high-water stored beside them.

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use rocksdb::{
    ColumnFamily, IteratorMode, OptimisticTransactionDB, Options, ReadOptions,
    SnapshotWithThreadMode, Transaction as RocksTransaction,
};
use serde::Serialize;
use serde::de::DeserializeOwned;

use spica_protocol::{
    Activity, Execution, ExecutionError, Fiber, Flow, FlowVersion, Job, ObjectKey,
};
use spica_storage::{ActivityFilter, FiberFilter, JobFilter, Storage, Transaction};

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

    async fn list_fibers(&self, filter: FiberFilter) -> Result<Vec<Fiber>, ExecutionError> {
        let mut fibers: Vec<Fiber> = self
            .list_rows(FIBERS)?
            .into_iter()
            .filter(|fiber| filter.matches(fiber))
            .collect();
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

    async fn list_jobs(&self, filter: JobFilter) -> Result<Vec<Job>, ExecutionError> {
        let mut jobs: Vec<Job> = self
            .list_rows(JOBS)?
            .into_iter()
            .filter(|job| filter.matches(job))
            .collect();
        jobs.sort_by_key(|job| job.meta.key());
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

    fn read_row<T: DeserializeOwned>(
        &mut self,
        kind: &str,
        key: &ObjectKey,
    ) -> Result<Option<T>, ExecutionError> {
        let options = self.read_options();
        let bytes = self
            .transaction
            .get_cf_opt(self.cf(kind), encode(key)?, &options)
            .map_err(|error| ExecutionError::Storage(format!("reading {key}: {error}")))?;
        decode_row(key, bytes)
    }

    fn list_rows<T: DeserializeOwned>(&mut self, kind: &str) -> Result<Vec<T>, ExecutionError> {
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
        &mut self,
        kind: &str,
        row: &T,
        key: &ObjectKey,
    ) -> Result<(), ExecutionError> {
        self.transaction
            .put_cf(self.cf(kind), encode(key)?, encode(row)?)
            .map_err(|error| ExecutionError::Storage(format!("staging {key}: {error}")))
    }

    fn delete_row(&mut self, kind: &str, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.transaction
            .delete_cf(self.cf(kind), encode(key)?)
            .map_err(|error| {
                ExecutionError::Storage(format!("staging the removal of {key}: {error}"))
            })
    }
}

#[async_trait]
impl Transaction for RocksDbTransaction<'_> {
    async fn get_flow(&mut self, key: &ObjectKey) -> Result<Option<Flow>, ExecutionError> {
        self.read_row(FLOWS, key)
    }

    async fn list_flows(&mut self) -> Result<Vec<Flow>, ExecutionError> {
        let mut flows: Vec<Flow> = self.list_rows(FLOWS)?;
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
        let mut versions: Vec<FlowVersion> = self.list_rows(FLOW_VERSIONS)?;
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
        let mut executions: Vec<Execution> = self.list_rows(EXECUTIONS)?;
        executions.sort_by_key(|execution| execution.meta.key());
        Ok(executions)
    }

    async fn get_fiber(&mut self, key: &ObjectKey) -> Result<Option<Fiber>, ExecutionError> {
        self.read_row(FIBERS, key)
    }

    async fn list_fibers(&mut self, filter: FiberFilter) -> Result<Vec<Fiber>, ExecutionError> {
        let mut fibers: Vec<Fiber> = self
            .list_rows(FIBERS)?
            .into_iter()
            .filter(|fiber| filter.matches(fiber))
            .collect();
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
            .list_rows::<Activity>(ACTIVITIES)?
            .into_iter()
            .filter(|activity| filter.matches(activity))
            .collect();
        activities.sort_by_key(|activity| activity.meta.key());
        Ok(activities)
    }

    async fn get_job(&mut self, key: &ObjectKey) -> Result<Option<Job>, ExecutionError> {
        self.read_row(JOBS, key)
    }

    async fn list_jobs(&mut self, filter: JobFilter) -> Result<Vec<Job>, ExecutionError> {
        let mut jobs: Vec<Job> = self
            .list_rows::<Job>(JOBS)?
            .into_iter()
            .filter(|job| filter.matches(job))
            .collect();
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

    fn snapshot(&self) -> u64 {
        self.snapshot
    }

    fn put_flow(&mut self, flow: Flow) -> Result<(), ExecutionError> {
        let key = flow.meta.key();
        self.put_row(FLOWS, &flow, &key)
    }

    fn delete_flow(&mut self, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.delete_row(FLOWS, key)
    }

    fn put_flow_version(&mut self, version: FlowVersion) -> Result<(), ExecutionError> {
        let key = version.meta.key();
        self.put_row(FLOW_VERSIONS, &version, &key)
    }

    fn delete_flow_version(&mut self, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.delete_row(FLOW_VERSIONS, key)
    }

    fn put_execution(&mut self, execution: Execution) -> Result<(), ExecutionError> {
        let key = execution.meta.key();
        self.put_row(EXECUTIONS, &execution, &key)
    }

    fn delete_execution(&mut self, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.delete_row(EXECUTIONS, key)
    }

    fn put_fiber(&mut self, fiber: Fiber) -> Result<(), ExecutionError> {
        let key = fiber.meta.key();
        self.put_row(FIBERS, &fiber, &key)
    }

    fn delete_fiber(&mut self, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.delete_row(FIBERS, key)
    }

    fn put_activity(&mut self, activity: Activity) -> Result<(), ExecutionError> {
        let key = activity.meta.key();
        self.put_row(ACTIVITIES, &activity, &key)
    }

    fn delete_activity(&mut self, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.delete_row(ACTIVITIES, key)
    }

    fn put_job(&mut self, job: Job) -> Result<(), ExecutionError> {
        let key = job.meta.key();
        self.put_row(JOBS, &job, &key)
    }

    fn delete_job(&mut self, key: &ObjectKey) -> Result<(), ExecutionError> {
        self.delete_row(JOBS, key)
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
            .put_cf(meta, CURSOR_KEY, cursor.to_be_bytes())
            .map_err(|error| ExecutionError::Storage(format!("staging the cursor: {error}")))?;
        transaction
            .put_cf(
                meta,
                LAST_GENERATED_SEQUENCE_KEY,
                last_generated_sequence.to_be_bytes(),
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

    use serde_json::json;

    use spica_asl::{CompiledPassState, CompiledState, CompiledTransition, StatePath};
    use spica_protocol::{
        ActivityKind, ActivitySpec, ActivityState, ActivityStatus, ExecutionKind, ExecutionSpec,
        ExecutionState, ExecutionStatus, FiberKind, FiberOwner, FiberSpec, FiberStatus, JobKind,
        JobSpec, JobState, JobStatus, NoOwner, ObjectKind, ObjectMeta, ObjectName, ObjectRef,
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

    fn run_execution(uid: u64) -> ObjectRef<ExecutionKind> {
        ObjectRef::<ExecutionKind>::new(
            ObjectName::new("run-1").expect("the fixture name is valid"),
            ObjectUid::from(u128::from(uid)),
        )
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
        Fiber {
            meta: ObjectMeta::<FiberKind>::new(
                ObjectName::new(name).expect("the fixture name is valid"),
                ObjectUid::from(u128::from(uid)),
                100,
                owner.clone(),
            ),
            spec: FiberSpec::root(run_execution(1)),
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

    fn job_owned_by(owner: &ObjectRef<ActivityKind>, uid: u64) -> Job {
        let execution = ObjectName::new("run-1").expect("the fixture name is valid");
        let name = ObjectName::generated_sequence(execution.base(), uid);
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
        transaction
            .put_fiber(second.clone())
            .expect("the stage succeeds");
        transaction
            .put_fiber(foreign.clone())
            .expect("the stage succeeds");
        transaction
            .put_fiber(first.clone())
            .expect("the stage succeeds");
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
        transaction
            .put_fiber(staged.clone())
            .expect("the stage succeeds");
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
        transaction
            .put_job(second.clone())
            .expect("the stage succeeds");
        transaction
            .put_job(foreign.clone())
            .expect("the stage succeeds");
        transaction
            .put_job(first.clone())
            .expect("the stage succeeds");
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
        transaction
            .put_job(staged.clone())
            .expect("the stage succeeds");
        assert_eq!(
            transaction
                .list_jobs(JobFilter::owned_by(owner))
                .await
                .expect("the read succeeds"),
            vec![first, second, staged],
            "a staged row of the owner is visible to the filtered list"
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
            .put_activity(second.clone())
            .expect("the stage succeeds");
        transaction
            .put_activity(foreign.clone())
            .expect("the stage succeeds");
        transaction
            .put_activity(first.clone())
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
            .put_activity(staged.clone())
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
        transaction
            .put_job(second.clone())
            .expect("the stage succeeds");
        transaction
            .put_job(foreign.clone())
            .expect("the stage succeeds");
        transaction
            .put_job(first.clone())
            .expect("the stage succeeds");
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
        transaction
            .put_job(staged.clone())
            .expect("the stage succeeds");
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
        let first = activity(&owner, "activity-1", 1);
        let mut foreign = activity(&recreated_fiber, "activity-2", 2);
        foreign.spec.execution = recreated;
        let second = activity(&owner, "activity-3", 3);
        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction
            .put_activity(second.clone())
            .expect("the stage succeeds");
        transaction
            .put_activity(foreign.clone())
            .expect("the stage succeeds");
        transaction
            .put_activity(first.clone())
            .expect("the stage succeeds");
        transaction.commit(1, 0).await.expect("the commit succeeds");

        assert_eq!(
            storage
                .list_activities(ActivityFilter::in_execution(execution.clone()))
                .await
                .expect("the read succeeds"),
            vec![first.clone(), second.clone()]
        );

        let staged = activity(&owner, "activity-4", 4);
        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction
            .put_activity(staged.clone())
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
        transaction
            .put_execution(row.clone())
            .expect("the stage succeeds");
        transaction.put_job(job(7)).expect("the stage succeeds");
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
            .put_execution(execution("run-1", 1))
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
            .put_execution(execution("run-1", 1))
            .expect("the stage succeeds");
        first_writer
            .commit(5, 0)
            .await
            .expect("the commit succeeds");

        let mut transaction = storage.begin_write().expect("the transaction opens");
        assert_eq!(transaction.snapshot(), 5);
        let mut second_writer = storage.begin_write().expect("the transaction opens");
        second_writer
            .put_execution(execution("run-2", 2))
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
            .put_execution(execution("run-1", 1))
            .expect("the stage succeeds");
        setup.commit(1, 0).await.expect("the commit succeeds");

        let mut transaction = storage.begin_write().expect("the transaction opens");
        transaction
            .put_execution(execution("run-3", 3))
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
            .put_execution(execution("run-2", 2))
            .expect("the stage succeeds");
        transaction
            .put_execution(execution("run-2", 3))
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
}
