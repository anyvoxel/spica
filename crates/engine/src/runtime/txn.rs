use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;

use tracing::debug;

use spica_protocol::{
    Activity, Batch, ChangeKind, Event, Execution, ExecutionError, Fiber, Flow, FlowVersion, Job,
    Object, ObjectKey, ObjectKindMarker, ObjectMeta,
};
use spica_storage::{Mutation, Storage};

/// One reconcile's staged writes, read back on top of what is committed.
///
/// A write lands according to the row it replaces: creates always stage, while updates and deletes need the
/// row they name, in the same incarnation, in what this session can see. That is what keeps a stale write
/// from resurrecting a deleted row or overwriting the next incarnation of a name.
pub struct Txn {
    storage: Arc<dyn Storage>,
    /// `Some` is a create or an update, `None` a removal: the log needs to know which of the two a staged
    /// key holds before the batch is built.
    staged_flows: BTreeMap<ObjectKey, Option<Flow>>,
    staged_flow_versions: BTreeMap<ObjectKey, Option<FlowVersion>>,
    staged_executions: BTreeMap<ObjectKey, Option<Execution>>,
    staged_fibers: BTreeMap<ObjectKey, Option<Fiber>>,
    staged_activities: BTreeMap<ObjectKey, Option<Activity>>,
    staged_jobs: BTreeMap<ObjectKey, Option<Job>>,
    events: Vec<Event>,
    /// The first failure of a guard's read. A write that could not be guarded must not be staged, and a batch
    /// missing a write it was asked for must not land silently, so the fault fails the whole batch.
    fault: Option<String>,
}

impl Txn {
    pub(crate) fn new(storage: Arc<dyn Storage>) -> Self {
        Self {
            storage,
            staged_flows: BTreeMap::new(),
            staged_flow_versions: BTreeMap::new(),
            staged_executions: BTreeMap::new(),
            staged_fibers: BTreeMap::new(),
            staged_activities: BTreeMap::new(),
            staged_jobs: BTreeMap::new(),
            events: Vec::new(),
            fault: None,
        }
    }

    /// The row this transaction can see at `key`: what it staged — including a staged removal, which hides
    /// the committed row — or else what is committed.
    async fn current<T: Clone>(
        &mut self,
        staged: Option<Option<T>>,
        read: impl Future<Output = Result<Option<T>, ExecutionError>>,
    ) -> Option<T> {
        if let Some(row) = staged {
            return row;
        }
        match read.await {
            Ok(row) => row,
            Err(error) => {
                self.fault.get_or_insert_with(|| error.to_string());
                None
            }
        }
    }

    pub fn create_flow(&mut self, flow: Flow) {
        self.staged_flows
            .insert(flow.meta.key(), Some(flow.clone()));
        self.events.push(Event::created(flow));
    }

    pub async fn update_flow(&mut self, flow: Flow) {
        let key = flow.meta.key();
        let staged = self.staged_flows.get(&key).cloned();
        let storage = Arc::clone(&self.storage);
        let Some(committed) = self.current(staged, storage.get_flow(&key)).await else {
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

    pub async fn delete_flow(&mut self, flow: Flow) {
        let key = flow.meta.key();
        let staged = self.staged_flows.get(&key).cloned();
        let storage = Arc::clone(&self.storage);
        let Some(committed) = self.current(staged, storage.get_flow(&key)).await else {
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

    pub fn create_flow_version(&mut self, version: FlowVersion) {
        self.staged_flow_versions
            .insert(version.meta.key(), Some(version.clone()));
        self.events.push(Event::created(version));
    }

    pub async fn update_flow_version(&mut self, version: FlowVersion) {
        let key = version.meta.key();
        let staged = self.staged_flow_versions.get(&key).cloned();
        let storage = Arc::clone(&self.storage);
        let Some(committed) = self.current(staged, storage.get_flow_version(&key)).await else {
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

    pub async fn delete_flow_version(&mut self, version: FlowVersion) {
        let key = version.meta.key();
        let staged = self.staged_flow_versions.get(&key).cloned();
        let storage = Arc::clone(&self.storage);
        let Some(committed) = self.current(staged, storage.get_flow_version(&key)).await else {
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

    pub fn create_execution(&mut self, execution: Execution) {
        self.staged_executions
            .insert(execution.meta.key(), Some(execution.clone()));
        self.events.push(Event::created(execution));
    }

    pub async fn update_execution(&mut self, execution: Execution) {
        let key = execution.meta.key();
        let staged = self.staged_executions.get(&key).cloned();
        let storage = Arc::clone(&self.storage);
        let Some(committed) = self.current(staged, storage.get_execution(&key)).await else {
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

    pub async fn delete_execution(&mut self, execution: Execution) {
        let key = execution.meta.key();
        let staged = self.staged_executions.get(&key).cloned();
        let storage = Arc::clone(&self.storage);
        let Some(committed) = self.current(staged, storage.get_execution(&key)).await else {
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

    pub fn create_fiber(&mut self, fiber: Fiber) {
        self.staged_fibers
            .insert(fiber.meta.key(), Some(fiber.clone()));
        self.events.push(Event::created(fiber));
    }

    pub async fn update_fiber(&mut self, fiber: Fiber) {
        let key = fiber.meta.key();
        let staged = self.staged_fibers.get(&key).cloned();
        let storage = Arc::clone(&self.storage);
        let Some(committed) = self.current(staged, storage.get_fiber(&key)).await else {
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

    pub async fn delete_fiber(&mut self, fiber: Fiber) {
        let key = fiber.meta.key();
        let staged = self.staged_fibers.get(&key).cloned();
        let storage = Arc::clone(&self.storage);
        let Some(committed) = self.current(staged, storage.get_fiber(&key)).await else {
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

    pub fn create_activity(&mut self, activity: Activity) {
        self.staged_activities
            .insert(activity.meta.key(), Some(activity.clone()));
        self.events.push(Event::created(activity));
    }

    pub async fn update_activity(&mut self, activity: Activity) {
        let key = activity.meta.key();
        let staged = self.staged_activities.get(&key).cloned();
        let storage = Arc::clone(&self.storage);
        let Some(committed) = self.current(staged, storage.get_activity(&key)).await else {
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

    pub async fn delete_activity(&mut self, activity: Activity) {
        let key = activity.meta.key();
        let staged = self.staged_activities.get(&key).cloned();
        let storage = Arc::clone(&self.storage);
        let Some(committed) = self.current(staged, storage.get_activity(&key)).await else {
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

    pub fn create_job(&mut self, job: Job) {
        self.staged_jobs.insert(job.meta.key(), Some(job.clone()));
        self.events.push(Event::created(job));
    }

    pub async fn update_job(&mut self, job: Job) {
        let key = job.meta.key();
        let staged = self.staged_jobs.get(&key).cloned();
        let storage = Arc::clone(&self.storage);
        let Some(committed) = self.current(staged, storage.get_job(&key)).await else {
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

    pub async fn delete_job(&mut self, job: Job) {
        let key = job.meta.key();
        let staged = self.staged_jobs.get(&key).cloned();
        let storage = Arc::clone(&self.storage);
        let Some(committed) = self.current(staged, storage.get_job(&key)).await else {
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

    pub async fn get_flow(&self, key: &ObjectKey) -> Result<Option<Flow>, ExecutionError> {
        // Last staged write wins, so a row this transaction wrote twice reads back as it will be.
        if let Some(staged) = self.staged_flows.get(key) {
            return Ok(staged.clone());
        }
        self.storage.get_flow(key).await
    }

    pub async fn get_flow_version(
        &self,
        key: &ObjectKey,
    ) -> Result<Option<FlowVersion>, ExecutionError> {
        if let Some(staged) = self.staged_flow_versions.get(key) {
            return Ok(staged.clone());
        }
        self.storage.get_flow_version(key).await
    }

    pub async fn get_execution(
        &self,
        key: &ObjectKey,
    ) -> Result<Option<Execution>, ExecutionError> {
        if let Some(staged) = self.staged_executions.get(key) {
            return Ok(staged.clone());
        }
        self.storage.get_execution(key).await
    }

    pub async fn get_fiber(&self, key: &ObjectKey) -> Result<Option<Fiber>, ExecutionError> {
        if let Some(staged) = self.staged_fibers.get(key) {
            return Ok(staged.clone());
        }
        self.storage.get_fiber(key).await
    }

    pub async fn get_activity(&self, key: &ObjectKey) -> Result<Option<Activity>, ExecutionError> {
        if let Some(staged) = self.staged_activities.get(key) {
            return Ok(staged.clone());
        }
        self.storage.get_activity(key).await
    }

    pub async fn get_job(&self, key: &ObjectKey) -> Result<Option<Job>, ExecutionError> {
        if let Some(staged) = self.staged_jobs.get(key) {
            return Ok(staged.clone());
        }
        self.storage.get_job(key).await
    }

    pub async fn list_jobs(&self) -> Result<Vec<Job>, ExecutionError> {
        let mut jobs: BTreeMap<ObjectKey, Job> = self
            .storage
            .list_jobs()
            .await?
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

    pub async fn list_activities(&self) -> Result<Vec<Activity>, ExecutionError> {
        let mut activities: BTreeMap<ObjectKey, Activity> = self
            .storage
            .list_activities()
            .await?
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

    pub async fn list_fibers(&self) -> Result<Vec<Fiber>, ExecutionError> {
        let mut fibers: BTreeMap<ObjectKey, Fiber> = self
            .storage
            .list_fibers()
            .await?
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

    pub(crate) fn into_batch(self) -> Batch {
        Batch::new(self.events)
    }

    /// Stage an event the applier is folding into the projection, through the same landing guards a
    /// reconcile uses: the rules must hold for log entries as well as for the writes that produced them.
    pub(crate) async fn stage_event(&mut self, event: &Event) {
        match (&event.object, event.kind) {
            (Object::Flow(flow), ChangeKind::Created) => self.create_flow(flow.clone()),
            (Object::Flow(flow), ChangeKind::Modified) => self.update_flow(flow.clone()).await,
            (Object::Flow(flow), ChangeKind::Deleted) => self.delete_flow(flow.clone()).await,
            (Object::FlowVersion(version), ChangeKind::Created) => {
                self.create_flow_version(version.clone())
            }
            (Object::FlowVersion(version), ChangeKind::Modified) => {
                self.update_flow_version(version.clone()).await
            }
            (Object::FlowVersion(version), ChangeKind::Deleted) => {
                self.delete_flow_version(version.clone()).await
            }
            (Object::Execution(execution), ChangeKind::Created) => {
                self.create_execution(execution.clone())
            }
            (Object::Execution(execution), ChangeKind::Modified) => {
                self.update_execution(execution.clone()).await
            }
            (Object::Execution(execution), ChangeKind::Deleted) => {
                self.delete_execution(execution.clone()).await
            }
            (Object::Fiber(fiber), ChangeKind::Created) => self.create_fiber(fiber.clone()),
            (Object::Fiber(fiber), ChangeKind::Modified) => self.update_fiber(fiber.clone()).await,
            (Object::Fiber(fiber), ChangeKind::Deleted) => self.delete_fiber(fiber.clone()).await,
            (Object::Activity(activity), ChangeKind::Created) => {
                self.create_activity(activity.clone())
            }
            (Object::Activity(activity), ChangeKind::Modified) => {
                self.update_activity(activity.clone()).await
            }
            (Object::Activity(activity), ChangeKind::Deleted) => {
                self.delete_activity(activity.clone()).await
            }
            (Object::Job(job), ChangeKind::Created) => self.create_job(job.clone()),
            (Object::Job(job), ChangeKind::Modified) => self.update_job(job.clone()).await,
            (Object::Job(job), ChangeKind::Deleted) => self.delete_job(job.clone()).await,
        }
    }

    pub(crate) fn take_fault(&mut self) -> Option<String> {
        self.fault.take()
    }

    pub(crate) fn into_writes(self) -> Vec<Mutation> {
        let mut writes = Vec::new();
        for (key, row) in self.staged_flows {
            writes.push(match row {
                Some(row) => Mutation::PutFlow(row),
                None => Mutation::DeleteFlow(key),
            });
        }
        for (key, row) in self.staged_flow_versions {
            writes.push(match row {
                Some(row) => Mutation::PutFlowVersion(row),
                None => Mutation::DeleteFlowVersion(key),
            });
        }
        for (key, row) in self.staged_executions {
            writes.push(match row {
                Some(row) => Mutation::PutExecution(row),
                None => Mutation::DeleteExecution(key),
            });
        }
        for (key, row) in self.staged_fibers {
            writes.push(match row {
                Some(row) => Mutation::PutFiber(row),
                None => Mutation::DeleteFiber(key),
            });
        }
        for (key, row) in self.staged_activities {
            writes.push(match row {
                Some(row) => Mutation::PutActivity(row),
                None => Mutation::DeleteActivity(key),
            });
        }
        for (key, row) in self.staged_jobs {
            writes.push(match row {
                Some(row) => Mutation::PutJob(row),
                None => Mutation::DeleteJob(key),
            });
        }
        writes
    }
}

/// Deletion is sticky: a parent marks the Activity it owns through the parent's transaction, so an update
/// computed before that mark must not clear it. The uid guard cannot catch this — both writes name the same
/// incarnation.
fn keep_deletion_timestamp<K: ObjectKindMarker>(meta: &mut ObjectMeta<K>, committed: Option<i64>) {
    if committed.is_some() {
        meta.deletion_timestamp = committed;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use spica_protocol::ObjectUid;

    use crate::testing::{TestSeams, apply_events, generated_job, txn};

    /// A session reads its own writes back — a staged create is visible before commit, and a staged removal
    /// hides the committed row — while another incarnation's update and delete stage nothing.
    #[tokio::test]
    async fn a_transaction_reads_its_own_writes_and_guards_by_incarnation() {
        let seams = TestSeams::open();
        let storage = seams.storage();
        let job = generated_job(7);
        apply_events(&storage, &[Event::created(job.clone())]).await;

        let mut session = txn(&storage);
        let mut created = generated_job(8);
        created.meta.uid = ObjectUid::from(77u128);
        session.create_job(created.clone());
        assert!(
            session
                .list_jobs()
                .await
                .expect("the read succeeds")
                .contains(&created),
            "a staged create is visible before the commit"
        );

        let mut other = job.clone();
        other.meta.uid = ObjectUid::from(99u128);
        session.update_job(other.clone()).await;
        session.delete_job(other).await;
        assert_eq!(
            session.events.len(),
            1,
            "a write for another incarnation stages nothing"
        );

        session.delete_job(job.clone()).await;
        assert!(
            !session
                .list_jobs()
                .await
                .expect("the read succeeds")
                .contains(&job),
            "a staged removal hides the committed row"
        );
    }
}
