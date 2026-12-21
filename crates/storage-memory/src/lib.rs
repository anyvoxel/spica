//! An in-process [`Storage`]: every row in a shared map, every batch folded under the same locks.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tracing::debug;

use spica_protocol::{
    Activity, Batch, Event, Execution, ExecutionError, Fiber, Flow, FlowVersion, Job, ObjectKey,
    ObjectMeta,
};
use spica_storage::{Storage, Txn};

/// An in-process projection. Rows sit behind shared maps so a transaction can stage writes and fold
/// them in under the same locks when it commits.
///
/// Each map is ordered by address, so its list yields the same sequence on every run without a sort: a
/// restart's synthetic round must raise work in the order the replay left behind, and a kind sorts by its
/// position in [`ObjectKind`](spica_protocol::ObjectKind) — flows, then versions, then executions, then
/// fibers, then activities, then jobs.
#[derive(Default)]
pub struct InMemoryStorage {
    flows: Arc<Mutex<BTreeMap<ObjectKey, Flow>>>,
    flow_versions: Arc<Mutex<BTreeMap<ObjectKey, FlowVersion>>>,
    executions: Arc<Mutex<BTreeMap<ObjectKey, Execution>>>,
    fibers: Arc<Mutex<BTreeMap<ObjectKey, Fiber>>>,
    activities: Arc<Mutex<BTreeMap<ObjectKey, Activity>>>,
    jobs: Arc<Mutex<BTreeMap<ObjectKey, Job>>>,
    cursor: Arc<Mutex<u64>>,
    last_generated_sequence: Arc<Mutex<u64>>,
}

#[async_trait]
impl Storage for InMemoryStorage {
    async fn get_flow(&self, key: &ObjectKey) -> Result<Option<Flow>, ExecutionError> {
        Ok(self
            .flows
            .lock()
            .expect("the projection lock is never poisoned")
            .get(key)
            .cloned())
    }

    async fn list_flows(&self) -> Result<Vec<Flow>, ExecutionError> {
        Ok(self
            .flows
            .lock()
            .expect("the projection lock is never poisoned")
            .values()
            .cloned()
            .collect())
    }

    async fn get_flow_version(
        &self,
        key: &ObjectKey,
    ) -> Result<Option<FlowVersion>, ExecutionError> {
        Ok(self
            .flow_versions
            .lock()
            .expect("the projection lock is never poisoned")
            .get(key)
            .cloned())
    }

    async fn list_flow_versions(&self) -> Result<Vec<FlowVersion>, ExecutionError> {
        Ok(self
            .flow_versions
            .lock()
            .expect("the projection lock is never poisoned")
            .values()
            .cloned()
            .collect())
    }

    async fn get_execution(&self, key: &ObjectKey) -> Result<Option<Execution>, ExecutionError> {
        Ok(self
            .executions
            .lock()
            .expect("the projection lock is never poisoned")
            .get(key)
            .cloned())
    }

    async fn list_executions(&self) -> Result<Vec<Execution>, ExecutionError> {
        Ok(self
            .executions
            .lock()
            .expect("the projection lock is never poisoned")
            .values()
            .cloned()
            .collect())
    }

    async fn get_fiber(&self, key: &ObjectKey) -> Result<Option<Fiber>, ExecutionError> {
        Ok(self
            .fibers
            .lock()
            .expect("the projection lock is never poisoned")
            .get(key)
            .cloned())
    }

    async fn list_fibers(&self) -> Result<Vec<Fiber>, ExecutionError> {
        Ok(self
            .fibers
            .lock()
            .expect("the projection lock is never poisoned")
            .values()
            .cloned()
            .collect())
    }

    async fn get_activity(&self, key: &ObjectKey) -> Result<Option<Activity>, ExecutionError> {
        Ok(self
            .activities
            .lock()
            .expect("the projection lock is never poisoned")
            .get(key)
            .cloned())
    }

    async fn list_activities(&self) -> Result<Vec<Activity>, ExecutionError> {
        Ok(self
            .activities
            .lock()
            .expect("the projection lock is never poisoned")
            .values()
            .cloned()
            .collect())
    }

    async fn get_job(&self, key: &ObjectKey) -> Result<Option<Job>, ExecutionError> {
        Ok(self
            .jobs
            .lock()
            .expect("the projection lock is never poisoned")
            .get(key)
            .cloned())
    }

    async fn list_jobs(&self) -> Result<Vec<Job>, ExecutionError> {
        Ok(self
            .jobs
            .lock()
            .expect("the projection lock is never poisoned")
            .values()
            .cloned()
            .collect())
    }

    async fn cursor(&self) -> Result<u64, ExecutionError> {
        Ok(*self
            .cursor
            .lock()
            .expect("the cursor lock is never poisoned"))
    }

    async fn last_generated_sequence(&self) -> Result<u64, ExecutionError> {
        Ok(*self
            .last_generated_sequence
            .lock()
            .expect("the sequence lock is never poisoned"))
    }

    fn begin(&self) -> Box<dyn Txn> {
        Box::new(InMemoryTxn {
            flows: Arc::clone(&self.flows),
            flow_versions: Arc::clone(&self.flow_versions),
            executions: Arc::clone(&self.executions),
            fibers: Arc::clone(&self.fibers),
            activities: Arc::clone(&self.activities),
            jobs: Arc::clone(&self.jobs),
            cursor: Arc::clone(&self.cursor),
            last_generated_sequence: Arc::clone(&self.last_generated_sequence),
            position: *self
                .cursor
                .lock()
                .expect("the cursor lock is never poisoned"),
            sequence: *self
                .last_generated_sequence
                .lock()
                .expect("the sequence lock is never poisoned"),
            staged_flows: BTreeMap::new(),
            staged_flow_versions: BTreeMap::new(),
            staged_executions: BTreeMap::new(),
            staged_fibers: BTreeMap::new(),
            staged_activities: BTreeMap::new(),
            staged_jobs: BTreeMap::new(),
            events: Vec::new(),
        })
    }
}

/// The row a transaction can see at `key`: what it staged — including a staged removal, which hides the
/// committed row — or else what is committed.
fn current<T: Clone>(
    staged: &BTreeMap<ObjectKey, Option<T>>,
    committed: &Mutex<BTreeMap<ObjectKey, T>>,
    key: &ObjectKey,
) -> Option<T> {
    match staged.get(key) {
        Some(row) => row.clone(),
        None => committed
            .lock()
            .expect("the projection lock is never poisoned")
            .get(key)
            .cloned(),
    }
}

/// Deletion is sticky: a parent marks the Activity it owns through the parent's transaction, so an update
/// computed before that mark must not clear it. The uid guard cannot catch this — both writes name the
/// same incarnation.
fn keep_deletion_timestamp(meta: &mut ObjectMeta, committed: Option<i64>) {
    if committed.is_some() {
        meta.deletion_timestamp = committed;
    }
}

/// A transaction over [`InMemoryStorage`]. A staged row is buffered twice: typed, so the session reads its
/// own writes back, and as the ordered events [`into_batch`](Txn::into_batch) hands to the log — the one
/// point where a concrete row becomes the entry it is recorded as.
struct InMemoryTxn {
    flows: Arc<Mutex<BTreeMap<ObjectKey, Flow>>>,
    flow_versions: Arc<Mutex<BTreeMap<ObjectKey, FlowVersion>>>,
    executions: Arc<Mutex<BTreeMap<ObjectKey, Execution>>>,
    fibers: Arc<Mutex<BTreeMap<ObjectKey, Fiber>>>,
    activities: Arc<Mutex<BTreeMap<ObjectKey, Activity>>>,
    jobs: Arc<Mutex<BTreeMap<ObjectKey, Job>>>,
    cursor: Arc<Mutex<u64>>,
    last_generated_sequence: Arc<Mutex<u64>>,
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
}

#[async_trait]
impl Txn for InMemoryTxn {
    fn create_flow(&mut self, flow: Flow) {
        self.staged_flows
            .insert(flow.meta.key(), Some(flow.clone()));
        self.events.push(Event::created(flow));
    }

    fn update_flow(&mut self, flow: Flow) {
        let key = flow.meta.key();
        let Some(committed) = current(&self.staged_flows, &self.flows, &key) else {
            debug!(key = %key, "dropped an update: the row no longer exists");
            return;
        };
        if committed.meta.uid != flow.meta.uid {
            debug!(key = %key, "dropped an update: the row belongs to another incarnation");
            return;
        }
        let mut flow = flow;
        keep_deletion_timestamp(&mut flow.meta, committed.meta.deletion_timestamp);
        self.staged_flows.insert(key, Some(flow.clone()));
        self.events.push(Event::modified(flow));
    }

    fn delete_flow(&mut self, flow: Flow) {
        let key = flow.meta.key();
        let Some(committed) = current(&self.staged_flows, &self.flows, &key) else {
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
        let Some(committed) = current(&self.staged_flow_versions, &self.flow_versions, &key) else {
            debug!(key = %key, "dropped an update: the row no longer exists");
            return;
        };
        if committed.meta.uid != version.meta.uid {
            debug!(key = %key, "dropped an update: the row belongs to another incarnation");
            return;
        }
        let mut version = version;
        keep_deletion_timestamp(&mut version.meta, committed.meta.deletion_timestamp);
        self.staged_flow_versions.insert(key, Some(version.clone()));
        self.events.push(Event::modified(version));
    }

    fn delete_flow_version(&mut self, version: FlowVersion) {
        let key = version.meta.key();
        let Some(committed) = current(&self.staged_flow_versions, &self.flow_versions, &key) else {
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
        let Some(committed) = current(&self.staged_executions, &self.executions, &key) else {
            debug!(key = %key, "dropped an update: the row no longer exists");
            return;
        };
        if committed.meta.uid != execution.meta.uid {
            debug!(key = %key, "dropped an update: the row belongs to another incarnation");
            return;
        }
        let mut execution = execution;
        keep_deletion_timestamp(&mut execution.meta, committed.meta.deletion_timestamp);
        self.staged_executions.insert(key, Some(execution.clone()));
        self.events.push(Event::modified(execution));
    }

    fn delete_execution(&mut self, execution: Execution) {
        let key = execution.meta.key();
        let Some(committed) = current(&self.staged_executions, &self.executions, &key) else {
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
        let Some(committed) = current(&self.staged_fibers, &self.fibers, &key) else {
            debug!(key = %key, "dropped an update: the row no longer exists");
            return;
        };
        if committed.meta.uid != fiber.meta.uid {
            debug!(key = %key, "dropped an update: the row belongs to another incarnation");
            return;
        }
        let mut fiber = fiber;
        keep_deletion_timestamp(&mut fiber.meta, committed.meta.deletion_timestamp);
        self.staged_fibers.insert(key, Some(fiber.clone()));
        self.events.push(Event::modified(fiber));
    }

    fn delete_fiber(&mut self, fiber: Fiber) {
        let key = fiber.meta.key();
        let Some(committed) = current(&self.staged_fibers, &self.fibers, &key) else {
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
        let Some(committed) = current(&self.staged_activities, &self.activities, &key) else {
            debug!(key = %key, "dropped an update: the row no longer exists");
            return;
        };
        if committed.meta.uid != activity.meta.uid {
            debug!(key = %key, "dropped an update: the row belongs to another incarnation");
            return;
        }
        let mut activity = activity;
        keep_deletion_timestamp(&mut activity.meta, committed.meta.deletion_timestamp);
        self.staged_activities.insert(key, Some(activity.clone()));
        self.events.push(Event::modified(activity));
    }

    fn delete_activity(&mut self, activity: Activity) {
        let key = activity.meta.key();
        let Some(committed) = current(&self.staged_activities, &self.activities, &key) else {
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
        let Some(committed) = current(&self.staged_jobs, &self.jobs, &key) else {
            debug!(key = %key, "dropped an update: the row no longer exists");
            return;
        };
        if committed.meta.uid != job.meta.uid {
            debug!(key = %key, "dropped an update: the row belongs to another incarnation");
            return;
        }
        let mut job = job;
        keep_deletion_timestamp(&mut job.meta, committed.meta.deletion_timestamp);
        self.staged_jobs.insert(key, Some(job.clone()));
        self.events.push(Event::modified(job));
    }

    fn delete_job(&mut self, job: Job) {
        let key = job.meta.key();
        let Some(committed) = current(&self.staged_jobs, &self.jobs, &key) else {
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
        Ok(self
            .flows
            .lock()
            .expect("the projection lock is never poisoned")
            .get(key)
            .cloned())
    }

    async fn get_flow_version(
        &self,
        key: &ObjectKey,
    ) -> Result<Option<FlowVersion>, ExecutionError> {
        if let Some(staged) = self.staged_flow_versions.get(key) {
            return Ok(staged.clone());
        }
        Ok(self
            .flow_versions
            .lock()
            .expect("the projection lock is never poisoned")
            .get(key)
            .cloned())
    }

    async fn get_execution(&self, key: &ObjectKey) -> Result<Option<Execution>, ExecutionError> {
        if let Some(staged) = self.staged_executions.get(key) {
            return Ok(staged.clone());
        }
        Ok(self
            .executions
            .lock()
            .expect("the projection lock is never poisoned")
            .get(key)
            .cloned())
    }

    async fn get_fiber(&self, key: &ObjectKey) -> Result<Option<Fiber>, ExecutionError> {
        if let Some(staged) = self.staged_fibers.get(key) {
            return Ok(staged.clone());
        }
        Ok(self
            .fibers
            .lock()
            .expect("the projection lock is never poisoned")
            .get(key)
            .cloned())
    }

    async fn get_activity(&self, key: &ObjectKey) -> Result<Option<Activity>, ExecutionError> {
        if let Some(staged) = self.staged_activities.get(key) {
            return Ok(staged.clone());
        }
        Ok(self
            .activities
            .lock()
            .expect("the projection lock is never poisoned")
            .get(key)
            .cloned())
    }

    async fn get_job(&self, key: &ObjectKey) -> Result<Option<Job>, ExecutionError> {
        if let Some(staged) = self.staged_jobs.get(key) {
            return Ok(staged.clone());
        }
        Ok(self
            .jobs
            .lock()
            .expect("the projection lock is never poisoned")
            .get(key)
            .cloned())
    }

    async fn list_activities(&self) -> Result<Vec<Activity>, ExecutionError> {
        let mut activities = self
            .activities
            .lock()
            .expect("the projection lock is never poisoned")
            .clone();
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

    async fn list_jobs(&self) -> Result<Vec<Job>, ExecutionError> {
        let mut jobs = self
            .jobs
            .lock()
            .expect("the projection lock is never poisoned")
            .clone();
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

    async fn list_fibers(&self) -> Result<Vec<Fiber>, ExecutionError> {
        let mut fibers = self
            .fibers
            .lock()
            .expect("the projection lock is never poisoned")
            .clone();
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
        let InMemoryTxn {
            flows,
            flow_versions,
            executions,
            fibers,
            activities,
            jobs,
            cursor,
            last_generated_sequence,
            position,
            sequence,
            staged_flows,
            staged_flow_versions,
            staged_executions,
            staged_fibers,
            staged_activities,
            staged_jobs,
            ..
        } = *self;
        // Every map and the position land before any guard is dropped, so no reader finds the rows without
        // the position they came from.
        let mut flows = flows.lock().expect("the projection lock is never poisoned");
        let mut flow_versions = flow_versions
            .lock()
            .expect("the projection lock is never poisoned");
        let mut executions = executions
            .lock()
            .expect("the projection lock is never poisoned");
        let mut fibers = fibers
            .lock()
            .expect("the projection lock is never poisoned");
        let mut activities = activities
            .lock()
            .expect("the projection lock is never poisoned");
        let mut jobs = jobs.lock().expect("the projection lock is never poisoned");
        fold(&mut flows, staged_flows);
        fold(&mut flow_versions, staged_flow_versions);
        fold(&mut executions, staged_executions);
        fold(&mut fibers, staged_fibers);
        fold(&mut activities, staged_activities);
        fold(&mut jobs, staged_jobs);
        *cursor.lock().expect("the cursor lock is never poisoned") = position;
        let mut last_generated_sequence = last_generated_sequence
            .lock()
            .expect("the sequence lock is never poisoned");
        *last_generated_sequence = (*last_generated_sequence).max(sequence);
        Ok(())
    }
}

/// Apply one kind's staged rows: a create or an update inserts, a removal deletes.
fn fold<T>(committed: &mut BTreeMap<ObjectKey, T>, staged: BTreeMap<ObjectKey, Option<T>>) {
    for (key, staged) in staged {
        match staged {
            Some(row) => {
                committed.insert(key, row);
            }
            None => {
                committed.remove(&key);
            }
        }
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

    /// A projection holding the rows a test starts from.
    async fn seeded(rows: Vec<Execution>) -> InMemoryStorage {
        let storage = InMemoryStorage::default();
        let mut txn = storage.begin();
        for row in rows {
            txn.create_execution(row);
        }
        txn.set_cursor(0);
        txn.commit().await.expect("the write succeeds");
        storage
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

    async fn read(storage: &InMemoryStorage, name: &str) -> Option<Execution> {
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
        let storage = InMemoryStorage::default();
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
        let storage = seeded(vec![execution("run-1", 1)]).await;
        let row = execution("run-1", 1);

        let mut txn = storage.begin();
        txn.delete_execution(row.clone());
        assert_eq!(txn.into_batch().events().len(), 1);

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
        let storage = seeded(vec![execution("run-1", 1)]).await;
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
        let storage = seeded(vec![execution("run-1", 1)]).await;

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
        let storage = seeded(vec![execution("run-1", 1)]).await;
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
        let storage = seeded(vec![execution("run-1", 1)]).await;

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
        let storage = seeded(vec![execution("run-1", 1)]).await;
        let run = execution("run-1", 1);
        let init = activity(&run, "Init");
        let mut txn = storage.begin();
        txn.create_activity(init.clone());
        txn.commit().await.expect("the write succeeds");

        let mut txn = storage.begin();
        let listed = txn.list_activities().await.expect("the read succeeds");
        assert_eq!(listed.len(), 1, "the committed row is listed");
        assert_eq!(listed[0], init, "the committed row is listed");
        txn.delete_activity(init);
        assert!(
            txn.list_activities()
                .await
                .expect("the read succeeds")
                .is_empty(),
            "a staged removal hides the committed row"
        );
    }
    #[tokio::test]
    async fn the_generated_sequence_high_water_never_lowers() {
        let storage = InMemoryStorage::default();
        let mut txn = storage.begin();
        txn.set_generated_sequence_if_higher(7);
        txn.commit().await.expect("the write succeeds");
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
