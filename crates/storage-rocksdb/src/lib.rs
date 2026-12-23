//! A durable [`Storage`] on RocksDB: one column family per kind, typed rows encoded as JSON, and the
//! applier's cursor and generated-name high-water stored beside them.

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use rocksdb::{ColumnFamily, DB, IteratorMode, Options, WriteBatch};
use serde::Serialize;
use serde::de::DeserializeOwned;

use spica_protocol::{
    Activity, Execution, ExecutionError, Fiber, Flow, FlowVersion, Job, ObjectKey,
};
use spica_storage::{Mutation, Storage};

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
        Ok(Self { db: Arc::new(db) })
    }

    /// One column family this projection opened with.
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

    fn put_row<T: Serialize>(
        &self,
        batch: &mut WriteBatch,
        kind: &str,
        row: &T,
        key: &ObjectKey,
    ) -> Result<(), ExecutionError> {
        batch.put_cf(self.cf(kind), self.encode(key)?, self.encode(row)?);
        Ok(())
    }

    fn delete_row(
        &self,
        batch: &mut WriteBatch,
        kind: &str,
        key: &ObjectKey,
    ) -> Result<(), ExecutionError> {
        batch.delete_cf(self.cf(kind), self.encode(key)?);
        Ok(())
    }

    fn read_counter(&self, key: &[u8], what: &str) -> Result<u64, ExecutionError> {
        let Some(bytes) = self
            .db
            .get_cf(self.cf(META), key)
            .map_err(|error| ExecutionError::Storage(format!("reading the {what}: {error}")))?
        else {
            return Ok(0);
        };
        let bytes: [u8; 8] = bytes
            .as_slice()
            .try_into()
            .map_err(|_| ExecutionError::Storage(format!("the {what} is not a number")))?;
        Ok(u64::from_be_bytes(bytes))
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
        self.read_counter(CURSOR_KEY, "cursor")
    }

    async fn last_generated_sequence(&self) -> Result<u64, ExecutionError> {
        self.read_counter(LAST_GENERATED_SEQUENCE_KEY, "last generated sequence")
    }

    async fn commit(
        &self,
        mutations: Vec<Mutation>,
        cursor: u64,
        last_generated_sequence: u64,
    ) -> Result<(), ExecutionError> {
        let mut batch = WriteBatch::default();
        for mutation in mutations {
            match mutation {
                Mutation::PutFlow(flow) => {
                    self.put_row(&mut batch, FLOWS, &flow, &flow.meta.key())?
                }
                Mutation::DeleteFlow(key) => self.delete_row(&mut batch, FLOWS, &key)?,
                Mutation::PutFlowVersion(version) => {
                    self.put_row(&mut batch, FLOW_VERSIONS, &version, &version.meta.key())?
                }
                Mutation::DeleteFlowVersion(key) => {
                    self.delete_row(&mut batch, FLOW_VERSIONS, &key)?
                }
                Mutation::PutExecution(execution) => {
                    self.put_row(&mut batch, EXECUTIONS, &execution, &execution.meta.key())?
                }
                Mutation::DeleteExecution(key) => self.delete_row(&mut batch, EXECUTIONS, &key)?,
                Mutation::PutFiber(fiber) => {
                    self.put_row(&mut batch, FIBERS, &fiber, &fiber.meta.key())?
                }
                Mutation::DeleteFiber(key) => self.delete_row(&mut batch, FIBERS, &key)?,
                Mutation::PutActivity(activity) => {
                    self.put_row(&mut batch, ACTIVITIES, &activity, &activity.meta.key())?
                }
                Mutation::DeleteActivity(key) => self.delete_row(&mut batch, ACTIVITIES, &key)?,
                Mutation::PutJob(job) => self.put_row(&mut batch, JOBS, &job, &job.meta.key())?,
                Mutation::DeleteJob(key) => self.delete_row(&mut batch, JOBS, &key)?,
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

#[cfg(test)]
mod tests {
    use super::*;

    use serde_json::json;

    use spica_protocol::{
        ActivityKind, ExecutionKind, ExecutionSpec, ExecutionState, ExecutionStatus, JobKind,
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
}
