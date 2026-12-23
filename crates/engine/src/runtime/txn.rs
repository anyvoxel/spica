use spica_logstream::Lsn;
use spica_protocol::{
    Activity, Batch, ChangeKind, Event, Execution, ExecutionError, Fiber, Flow, FlowVersion, Job,
    Object, ObjectKey,
};
use spica_storage::{ActivityFilter, Mutation, ReadSet, Session, Storage, WriteSet};
use std::sync::Arc;

use crate::runtime::committer::{ActiveTransaction, Committer};

/// One reconcile's writes, staged in a snapshot session and read back through it.
///
/// Writes are blind puts and deletes under their keys; whether they may commit against the snapshot they
/// were computed from is decided by the committer when the batch is reserved.
pub struct Txn<'a> {
    session: Box<dyn Session + 'a>,
    events: Vec<Event>,
    /// The first staged write that failed: a batch missing a write it was asked for must not land silently,
    /// so the fault fails the whole batch.
    fault: Option<String>,
    active: Option<ActiveTransaction>,
}

impl<'a> Txn<'a> {
    pub(crate) fn new(storage: &'a dyn Storage) -> Result<Self, ExecutionError> {
        Ok(Self {
            session: storage.begin()?,
            events: Vec::new(),
            fault: None,
            active: None,
        })
    }

    pub(crate) fn new_tracked(
        storage: &'a dyn Storage,
        committer: Arc<Committer>,
    ) -> Result<Self, ExecutionError> {
        let session = storage.begin()?;
        let active = committer.track(Lsn::new(session.snapshot()));
        Ok(Self {
            session,
            events: Vec::new(),
            fault: None,
            active: Some(active),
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
        if self.stage_mutation(Mutation::PutFlow(flow.clone())) {
            self.events.push(Event::modified(flow));
        }
    }

    pub async fn delete_flow(&mut self, flow: Flow) {
        if self.stage_mutation(Mutation::DeleteFlow(flow.meta.key())) {
            self.events.push(Event::deleted(flow));
        }
    }

    pub fn create_flow_version(&mut self, version: FlowVersion) {
        if self.stage_mutation(Mutation::PutFlowVersion(version.clone())) {
            self.events.push(Event::created(version));
        }
    }

    pub async fn update_flow_version(&mut self, version: FlowVersion) {
        if self.stage_mutation(Mutation::PutFlowVersion(version.clone())) {
            self.events.push(Event::modified(version));
        }
    }

    pub async fn delete_flow_version(&mut self, version: FlowVersion) {
        if self.stage_mutation(Mutation::DeleteFlowVersion(version.meta.key())) {
            self.events.push(Event::deleted(version));
        }
    }

    pub fn create_execution(&mut self, execution: Execution) {
        if self.stage_mutation(Mutation::PutExecution(execution.clone())) {
            self.events.push(Event::created(execution));
        }
    }

    pub async fn update_execution(&mut self, execution: Execution) {
        if self.stage_mutation(Mutation::PutExecution(execution.clone())) {
            self.events.push(Event::modified(execution));
        }
    }

    pub async fn delete_execution(&mut self, execution: Execution) {
        if self.stage_mutation(Mutation::DeleteExecution(execution.meta.key())) {
            self.events.push(Event::deleted(execution));
        }
    }

    pub fn create_fiber(&mut self, fiber: Fiber) {
        if self.stage_mutation(Mutation::PutFiber(fiber.clone())) {
            self.events.push(Event::created(fiber));
        }
    }

    pub async fn update_fiber(&mut self, fiber: Fiber) {
        if self.stage_mutation(Mutation::PutFiber(fiber.clone())) {
            self.events.push(Event::modified(fiber));
        }
    }

    pub async fn delete_fiber(&mut self, fiber: Fiber) {
        if self.stage_mutation(Mutation::DeleteFiber(fiber.meta.key())) {
            self.events.push(Event::deleted(fiber));
        }
    }

    pub fn create_activity(&mut self, activity: Activity) {
        if self.stage_mutation(Mutation::PutActivity(activity.clone())) {
            self.events.push(Event::created(activity));
        }
    }

    pub async fn update_activity(&mut self, activity: Activity) {
        if self.stage_mutation(Mutation::PutActivity(activity.clone())) {
            self.events.push(Event::modified(activity));
        }
    }

    pub async fn delete_activity(&mut self, activity: Activity) {
        if self.stage_mutation(Mutation::DeleteActivity(activity.meta.key())) {
            self.events.push(Event::deleted(activity));
        }
    }

    pub fn create_job(&mut self, job: Job) {
        if self.stage_mutation(Mutation::PutJob(job.clone())) {
            self.events.push(Event::created(job));
        }
    }

    pub async fn update_job(&mut self, job: Job) {
        if self.stage_mutation(Mutation::PutJob(job.clone())) {
            self.events.push(Event::modified(job));
        }
    }

    pub async fn delete_job(&mut self, job: Job) {
        if self.stage_mutation(Mutation::DeleteJob(job.meta.key())) {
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

    pub async fn list_activities(
        &mut self,
        filter: ActivityFilter,
    ) -> Result<Vec<Activity>, ExecutionError> {
        self.session.list_activities(filter).await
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

    pub(crate) fn finish(mut self) -> (Batch, Option<ActiveTransaction>) {
        if let Some(active) = &mut self.active {
            active.set_sets(
                self.session.read_set().clone(),
                self.session.write_set().clone(),
            );
        }
        let active = self.active.take();
        (Batch::new(self.events), active)
    }

    #[cfg(test)]
    pub(crate) fn into_batch(self) -> Batch {
        let (batch, active) = self.finish();
        drop(active);
        batch
    }

    /// Stage one event the applier is folding into the projection as a blind put or delete.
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
        let Self {
            session, active, ..
        } = self;
        drop(active);
        session.into_mutations()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use spica_protocol::ObjectUid;

    use crate::testing::{TestSeams, apply_events, generated_job, txn};

    /// A session reads its own writes back and stages blind updates and deletes without an incarnation
    /// guard: conflicts are the committer's business, not the transaction's.
    #[tokio::test]
    async fn a_transaction_reads_its_own_writes_and_stages_blind_writes() {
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
            3,
            "an update and a delete are staged for any incarnation"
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
