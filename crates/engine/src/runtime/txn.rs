use std::future::Future;

use tracing::debug;

use spica_logstream::Lsn;
use spica_protocol::{
    Activity, Batch, ChangeKind, Event, Execution, ExecutionError, Fiber, Flow, FlowVersion, Job,
    Object, ObjectKey, ObjectKindMarker, ObjectMeta,
};
use spica_storage::{Mutation, ReadSet, Session, Storage, WriteSet};

/// One reconcile's writes, staged in a snapshot session and read back through it.
///
/// A write lands according to the row it replaces: creates always stage, while updates and deletes need the
/// row they name, in the same incarnation, in what this session can see. That is what keeps a stale write
/// from resurrecting a deleted row or overwriting the next incarnation of a name.
pub struct Txn<'a> {
    session: Box<dyn Session + 'a>,
    events: Vec<Event>,
    /// The first failure of a guard's read or a staged write. A write that could not be guarded must not be
    /// staged, and a batch missing a write it was asked for must not land silently, so the fault fails the
    /// whole batch.
    fault: Option<String>,
}

impl<'a> Txn<'a> {
    pub(crate) fn new(storage: &'a dyn Storage) -> Result<Self, ExecutionError> {
        Ok(Self {
            session: storage.begin()?,
            events: Vec::new(),
            fault: None,
        })
    }

    fn stage_mutation(&mut self, mutation: Mutation) -> bool {
        match self.session.stage(mutation) {
            Ok(()) => true,
            Err(error) => {
                self.fault.get_or_insert_with(|| error.to_string());
                false
            }
        }
    }

    pub fn create_flow(&mut self, flow: Flow) {
        if self.stage_mutation(Mutation::PutFlow(flow.clone())) {
            self.events.push(Event::created(flow));
        }
    }

    pub async fn update_flow(&mut self, flow: Flow) {
        let key = flow.meta.key();
        let Some(current) = read_or_fault(&mut self.fault, self.session.get_flow(&key)).await
        else {
            debug!(key = %key, "dropped an update: the row no longer exists");
            return;
        };
        if current.meta.uid != flow.meta.uid {
            debug!(key = %key, "dropped an update: the row belongs to another incarnation");
            return;
        }
        let mut flow = flow;
        keep_deletion_timestamp(&mut flow.meta, current.meta.deletion_timestamp);
        if self.stage_mutation(Mutation::PutFlow(flow.clone())) {
            self.events.push(Event::modified(flow));
        }
    }

    pub async fn delete_flow(&mut self, flow: Flow) {
        let key = flow.meta.key();
        let Some(current) = read_or_fault(&mut self.fault, self.session.get_flow(&key)).await
        else {
            debug!(key = %key, "dropped a delete: the row no longer exists");
            return;
        };
        if current.meta.uid != flow.meta.uid {
            debug!(key = %key, "dropped a delete: the row belongs to another incarnation");
            return;
        }
        if self.stage_mutation(Mutation::DeleteFlow(key)) {
            self.events.push(Event::deleted(flow));
        }
    }

    pub fn create_flow_version(&mut self, version: FlowVersion) {
        if self.stage_mutation(Mutation::PutFlowVersion(version.clone())) {
            self.events.push(Event::created(version));
        }
    }

    pub async fn update_flow_version(&mut self, version: FlowVersion) {
        let key = version.meta.key();
        let Some(current) =
            read_or_fault(&mut self.fault, self.session.get_flow_version(&key)).await
        else {
            debug!(key = %key, "dropped an update: the row no longer exists");
            return;
        };
        if current.meta.uid != version.meta.uid {
            debug!(key = %key, "dropped an update: the row belongs to another incarnation");
            return;
        }
        let mut version = version;
        keep_deletion_timestamp(&mut version.meta, current.meta.deletion_timestamp);
        if self.stage_mutation(Mutation::PutFlowVersion(version.clone())) {
            self.events.push(Event::modified(version));
        }
    }

    pub async fn delete_flow_version(&mut self, version: FlowVersion) {
        let key = version.meta.key();
        let Some(current) =
            read_or_fault(&mut self.fault, self.session.get_flow_version(&key)).await
        else {
            debug!(key = %key, "dropped a delete: the row no longer exists");
            return;
        };
        if current.meta.uid != version.meta.uid {
            debug!(key = %key, "dropped a delete: the row belongs to another incarnation");
            return;
        }
        if self.stage_mutation(Mutation::DeleteFlowVersion(key)) {
            self.events.push(Event::deleted(version));
        }
    }

    pub fn create_execution(&mut self, execution: Execution) {
        if self.stage_mutation(Mutation::PutExecution(execution.clone())) {
            self.events.push(Event::created(execution));
        }
    }

    pub async fn update_execution(&mut self, execution: Execution) {
        let key = execution.meta.key();
        let Some(current) = read_or_fault(&mut self.fault, self.session.get_execution(&key)).await
        else {
            debug!(key = %key, "dropped an update: the row no longer exists");
            return;
        };
        if current.meta.uid != execution.meta.uid {
            debug!(key = %key, "dropped an update: the row belongs to another incarnation");
            return;
        }
        let mut execution = execution;
        keep_deletion_timestamp(&mut execution.meta, current.meta.deletion_timestamp);
        if self.stage_mutation(Mutation::PutExecution(execution.clone())) {
            self.events.push(Event::modified(execution));
        }
    }

    pub async fn delete_execution(&mut self, execution: Execution) {
        let key = execution.meta.key();
        let Some(current) = read_or_fault(&mut self.fault, self.session.get_execution(&key)).await
        else {
            debug!(key = %key, "dropped a delete: the row no longer exists");
            return;
        };
        if current.meta.uid != execution.meta.uid {
            debug!(key = %key, "dropped a delete: the row belongs to another incarnation");
            return;
        }
        if self.stage_mutation(Mutation::DeleteExecution(key)) {
            self.events.push(Event::deleted(execution));
        }
    }

    pub fn create_fiber(&mut self, fiber: Fiber) {
        if self.stage_mutation(Mutation::PutFiber(fiber.clone())) {
            self.events.push(Event::created(fiber));
        }
    }

    pub async fn update_fiber(&mut self, fiber: Fiber) {
        let key = fiber.meta.key();
        let Some(current) = read_or_fault(&mut self.fault, self.session.get_fiber(&key)).await
        else {
            debug!(key = %key, "dropped an update: the row no longer exists");
            return;
        };
        if current.meta.uid != fiber.meta.uid {
            debug!(key = %key, "dropped an update: the row belongs to another incarnation");
            return;
        }
        let mut fiber = fiber;
        keep_deletion_timestamp(&mut fiber.meta, current.meta.deletion_timestamp);
        if self.stage_mutation(Mutation::PutFiber(fiber.clone())) {
            self.events.push(Event::modified(fiber));
        }
    }

    pub async fn delete_fiber(&mut self, fiber: Fiber) {
        let key = fiber.meta.key();
        let Some(current) = read_or_fault(&mut self.fault, self.session.get_fiber(&key)).await
        else {
            debug!(key = %key, "dropped a delete: the row no longer exists");
            return;
        };
        if current.meta.uid != fiber.meta.uid {
            debug!(key = %key, "dropped a delete: the row belongs to another incarnation");
            return;
        }
        if self.stage_mutation(Mutation::DeleteFiber(key)) {
            self.events.push(Event::deleted(fiber));
        }
    }

    pub fn create_activity(&mut self, activity: Activity) {
        if self.stage_mutation(Mutation::PutActivity(activity.clone())) {
            self.events.push(Event::created(activity));
        }
    }

    pub async fn update_activity(&mut self, activity: Activity) {
        let key = activity.meta.key();
        let Some(current) = read_or_fault(&mut self.fault, self.session.get_activity(&key)).await
        else {
            debug!(key = %key, "dropped an update: the row no longer exists");
            return;
        };
        if current.meta.uid != activity.meta.uid {
            debug!(key = %key, "dropped an update: the row belongs to another incarnation");
            return;
        }
        let mut activity = activity;
        keep_deletion_timestamp(&mut activity.meta, current.meta.deletion_timestamp);
        if self.stage_mutation(Mutation::PutActivity(activity.clone())) {
            self.events.push(Event::modified(activity));
        }
    }

    pub async fn delete_activity(&mut self, activity: Activity) {
        let key = activity.meta.key();
        let Some(current) = read_or_fault(&mut self.fault, self.session.get_activity(&key)).await
        else {
            debug!(key = %key, "dropped a delete: the row no longer exists");
            return;
        };
        if current.meta.uid != activity.meta.uid {
            debug!(key = %key, "dropped a delete: the row belongs to another incarnation");
            return;
        }
        if self.stage_mutation(Mutation::DeleteActivity(key)) {
            self.events.push(Event::deleted(activity));
        }
    }

    pub fn create_job(&mut self, job: Job) {
        if self.stage_mutation(Mutation::PutJob(job.clone())) {
            self.events.push(Event::created(job));
        }
    }

    pub async fn update_job(&mut self, job: Job) {
        let key = job.meta.key();
        let Some(current) = read_or_fault(&mut self.fault, self.session.get_job(&key)).await else {
            debug!(key = %key, "dropped an update: the row no longer exists");
            return;
        };
        if current.meta.uid != job.meta.uid {
            debug!(key = %key, "dropped an update: the row belongs to another incarnation");
            return;
        }
        let mut job = job;
        keep_deletion_timestamp(&mut job.meta, current.meta.deletion_timestamp);
        if self.stage_mutation(Mutation::PutJob(job.clone())) {
            self.events.push(Event::modified(job));
        }
    }

    pub async fn delete_job(&mut self, job: Job) {
        let key = job.meta.key();
        let Some(current) = read_or_fault(&mut self.fault, self.session.get_job(&key)).await else {
            debug!(key = %key, "dropped a delete: the row no longer exists");
            return;
        };
        if current.meta.uid != job.meta.uid {
            debug!(key = %key, "dropped a delete: the row belongs to another incarnation");
            return;
        }
        if self.stage_mutation(Mutation::DeleteJob(key)) {
            self.events.push(Event::deleted(job));
        }
    }

    pub async fn get_flow(&mut self, key: &ObjectKey) -> Result<Option<Flow>, ExecutionError> {
        self.session.get_flow(key).await
    }

    pub async fn get_flow_version(
        &mut self,
        key: &ObjectKey,
    ) -> Result<Option<FlowVersion>, ExecutionError> {
        self.session.get_flow_version(key).await
    }

    pub async fn get_execution(
        &mut self,
        key: &ObjectKey,
    ) -> Result<Option<Execution>, ExecutionError> {
        self.session.get_execution(key).await
    }

    pub async fn get_fiber(&mut self, key: &ObjectKey) -> Result<Option<Fiber>, ExecutionError> {
        self.session.get_fiber(key).await
    }

    pub async fn get_activity(
        &mut self,
        key: &ObjectKey,
    ) -> Result<Option<Activity>, ExecutionError> {
        self.session.get_activity(key).await
    }

    pub async fn get_job(&mut self, key: &ObjectKey) -> Result<Option<Job>, ExecutionError> {
        self.session.get_job(key).await
    }

    pub async fn list_jobs(&mut self) -> Result<Vec<Job>, ExecutionError> {
        self.session.list_jobs().await
    }

    pub async fn list_activities(&mut self) -> Result<Vec<Activity>, ExecutionError> {
        self.session.list_activities().await
    }

    pub async fn list_fibers(&mut self) -> Result<Vec<Fiber>, ExecutionError> {
        self.session.list_fibers().await
    }

    pub fn snapshot(&self) -> Lsn {
        Lsn::new(self.session.snapshot())
    }

    pub fn read_set(&self) -> &ReadSet {
        self.session.read_set()
    }

    pub fn write_set(&self) -> &WriteSet {
        self.session.write_set()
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
        self.session.into_mutations()
    }
}

async fn read_or_fault<T>(
    fault: &mut Option<String>,
    read: impl Future<Output = Result<Option<T>, ExecutionError>>,
) -> Option<T> {
    match read.await {
        Ok(row) => row,
        Err(error) => {
            fault.get_or_insert_with(|| error.to_string());
            None
        }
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
