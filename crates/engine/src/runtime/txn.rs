use spica_logstream::Lsn;
use spica_protocol::{
    Activity, Batch, ChangeKind, Event, Execution, ExecutionError, Fiber, FiberOwner, Flow,
    FlowVersion, Job, Object, ObjectKey, ObjectKind, RawObjectRef,
};
use spica_storage::{ActivityFilter, FiberFilter, JobFilter, Storage, Transaction};
use std::sync::Arc;

use crate::runtime::committer::{ActiveTransaction, Committer, OwnerLock, ReadSet, WriteSet};
use crate::runtime::deps::Clock;

/// Apply one event to a transaction as a blind put or delete: the single fold both the applier and a
/// reconcile use, so what a reconcile reads back is what replay will project.
pub(crate) fn apply_event<T: Transaction + ?Sized>(
    transaction: &mut T,
    event: &Event,
) -> Result<(), ExecutionError> {
    match (&event.object, event.kind) {
        (Object::Flow(flow), ChangeKind::Deleted) => transaction.delete_flow(&flow.meta.key()),
        (Object::Flow(flow), _) => transaction.put_flow(flow.clone()),
        (Object::FlowVersion(version), ChangeKind::Deleted) => {
            transaction.delete_flow_version(&version.meta.key())
        }
        (Object::FlowVersion(version), _) => transaction.put_flow_version(version.clone()),
        (Object::Execution(execution), ChangeKind::Deleted) => {
            transaction.delete_execution(&execution.meta.key())
        }
        (Object::Execution(execution), _) => transaction.put_execution(execution.clone()),
        (Object::Fiber(fiber), ChangeKind::Deleted) => transaction.delete_fiber(&fiber.meta.key()),
        (Object::Fiber(fiber), _) => transaction.put_fiber(fiber.clone()),
        (Object::Activity(activity), ChangeKind::Deleted) => {
            transaction.delete_activity(&activity.meta.key())
        }
        (Object::Activity(activity), _) => transaction.put_activity(activity.clone()),
        (Object::Job(job), ChangeKind::Deleted) => transaction.delete_job(&job.meta.key()),
        (Object::Job(job), _) => transaction.put_job(job.clone()),
    }
}

/// One reconcile's writes, staged in a snapshot transaction and read back through it.
///
/// Writes are blind puts and deletes under their keys; whether they may commit against the snapshot they
/// were computed from is decided by the committer when the batch is reserved.
pub struct Txn<'a> {
    transaction: Box<dyn Transaction + 'a>,
    reads: ReadSet,
    writes: WriteSet,
    events: Vec<Event>,
    /// The first staged write that failed: a batch missing a write it was asked for must not land silently,
    /// so the fault fails the whole batch.
    fault: Option<String>,
    active: Option<ActiveTransaction>,
    /// The clock a reconcile's events take their timestamp from; folding decoded events needs none.
    clock: Option<Arc<dyn Clock>>,
}

impl<'a> Txn<'a> {
    #[cfg(test)]
    pub(crate) fn new(storage: &'a dyn Storage) -> Result<Self, ExecutionError> {
        Ok(Self {
            transaction: storage.begin_write()?,
            reads: ReadSet::default(),
            writes: WriteSet::default(),
            events: Vec::new(),
            fault: None,
            active: None,
            clock: None,
        })
    }

    pub(crate) fn new_tracked(
        storage: &'a dyn Storage,
        committer: Arc<Committer>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ExecutionError> {
        let transaction = storage.begin_write()?;
        let active = committer.track(Lsn::new(transaction.snapshot()));
        Ok(Self {
            transaction,
            reads: ReadSet::default(),
            writes: WriteSet::default(),
            events: Vec::new(),
            fault: None,
            active: Some(active),
            clock: Some(clock),
        })
    }

    /// The timestamp of the next event: the current time for a reconcile's writes, or the object's own
    /// last time when folding a decoded event back into the projection.
    fn event_timestamp(&self, fallback: i64) -> i64 {
        self.clock.as_ref().map_or(fallback, |clock| clock.now())
    }

    pub fn create_flow(&mut self, mut flow: Flow) -> Flow {
        let timestamp = self.event_timestamp(flow.meta.updated_at);
        if self.clock.is_some() {
            flow.meta.created_at = timestamp;
        }
        flow.meta.updated_at = timestamp;
        let event = Event::created(flow.clone(), timestamp);
        if self.stage_event(&event) {
            self.events.push(event);
        }
        flow
    }

    pub async fn update_flow(&mut self, mut flow: Flow) -> Flow {
        let timestamp = self.event_timestamp(flow.meta.updated_at);
        flow.meta.updated_at = timestamp;
        let event = Event::modified(flow.clone(), timestamp);
        if self.stage_event(&event) {
            self.events.push(event);
        }
        flow
    }

    pub async fn delete_flow(&mut self, mut flow: Flow) -> Flow {
        let timestamp = self.event_timestamp(flow.meta.updated_at);
        flow.meta.updated_at = timestamp;
        let event = Event::deleted(flow.clone(), timestamp);
        if self.stage_event(&event) {
            self.events.push(event);
        }
        flow
    }

    pub fn create_flow_version(&mut self, mut version: FlowVersion) -> FlowVersion {
        let timestamp = self.event_timestamp(version.meta.updated_at);
        if self.clock.is_some() {
            version.meta.created_at = timestamp;
        }
        version.meta.updated_at = timestamp;
        let event = Event::created(version.clone(), timestamp);
        if self.stage_event(&event) {
            self.events.push(event);
        }
        version
    }

    pub async fn update_flow_version(&mut self, mut version: FlowVersion) -> FlowVersion {
        let timestamp = self.event_timestamp(version.meta.updated_at);
        version.meta.updated_at = timestamp;
        let event = Event::modified(version.clone(), timestamp);
        if self.stage_event(&event) {
            self.events.push(event);
        }
        version
    }

    pub async fn delete_flow_version(&mut self, mut version: FlowVersion) -> FlowVersion {
        let timestamp = self.event_timestamp(version.meta.updated_at);
        version.meta.updated_at = timestamp;
        let event = Event::deleted(version.clone(), timestamp);
        if self.stage_event(&event) {
            self.events.push(event);
        }
        version
    }

    pub fn create_execution(&mut self, mut execution: Execution) -> Execution {
        let timestamp = self.event_timestamp(execution.meta.updated_at);
        if self.clock.is_some() {
            execution.meta.created_at = timestamp;
        }
        execution.meta.updated_at = timestamp;
        let event = Event::created(execution.clone(), timestamp);
        if self.stage_event(&event) {
            self.events.push(event);
        }
        execution
    }

    pub async fn update_execution(&mut self, mut execution: Execution) -> Execution {
        let timestamp = self.event_timestamp(execution.meta.updated_at);
        execution.meta.updated_at = timestamp;
        let event = Event::modified(execution.clone(), timestamp);
        if self.stage_event(&event) {
            self.events.push(event);
        }
        execution
    }

    pub async fn delete_execution(&mut self, mut execution: Execution) -> Execution {
        let timestamp = self.event_timestamp(execution.meta.updated_at);
        execution.meta.updated_at = timestamp;
        let event = Event::deleted(execution.clone(), timestamp);
        if self.stage_event(&event) {
            self.events.push(event);
        }
        execution
    }

    pub fn create_fiber(&mut self, mut fiber: Fiber) -> Fiber {
        let timestamp = self.event_timestamp(fiber.meta.updated_at);
        if self.clock.is_some() {
            fiber.meta.created_at = timestamp;
        }
        fiber.meta.updated_at = timestamp;
        let event = Event::created(fiber.clone(), timestamp);
        if self.stage_event(&event) {
            self.events.push(event);
        }
        fiber
    }

    pub async fn update_fiber(&mut self, mut fiber: Fiber) -> Fiber {
        let timestamp = self.event_timestamp(fiber.meta.updated_at);
        fiber.meta.updated_at = timestamp;
        let event = Event::modified(fiber.clone(), timestamp);
        if self.stage_event(&event) {
            self.events.push(event);
        }
        fiber
    }

    pub async fn delete_fiber(&mut self, mut fiber: Fiber) -> Fiber {
        let timestamp = self.event_timestamp(fiber.meta.updated_at);
        fiber.meta.updated_at = timestamp;
        let event = Event::deleted(fiber.clone(), timestamp);
        if self.stage_event(&event) {
            self.events.push(event);
        }
        fiber
    }

    pub fn create_activity(&mut self, mut activity: Activity) -> Activity {
        let timestamp = self.event_timestamp(activity.meta.updated_at);
        if self.clock.is_some() {
            activity.meta.created_at = timestamp;
        }
        activity.meta.updated_at = timestamp;
        let event = Event::created(activity.clone(), timestamp);
        if self.stage_event(&event) {
            self.events.push(event);
        }
        activity
    }

    pub async fn update_activity(&mut self, mut activity: Activity) -> Activity {
        let timestamp = self.event_timestamp(activity.meta.updated_at);
        activity.meta.updated_at = timestamp;
        let event = Event::modified(activity.clone(), timestamp);
        if self.stage_event(&event) {
            self.events.push(event);
        }
        activity
    }

    pub async fn delete_activity(&mut self, mut activity: Activity) -> Activity {
        let timestamp = self.event_timestamp(activity.meta.updated_at);
        activity.meta.updated_at = timestamp;
        let event = Event::deleted(activity.clone(), timestamp);
        if self.stage_event(&event) {
            self.events.push(event);
        }
        activity
    }

    pub fn create_job(&mut self, mut job: Job) -> Job {
        let timestamp = self.event_timestamp(job.meta.updated_at);
        if self.clock.is_some() {
            job.meta.created_at = timestamp;
        }
        job.meta.updated_at = timestamp;
        let event = Event::created(job.clone(), timestamp);
        if self.stage_event(&event) {
            self.events.push(event);
        }
        job
    }

    pub async fn update_job(&mut self, mut job: Job) -> Job {
        let timestamp = self.event_timestamp(job.meta.updated_at);
        job.meta.updated_at = timestamp;
        let event = Event::modified(job.clone(), timestamp);
        if self.stage_event(&event) {
            self.events.push(event);
        }
        job
    }

    pub async fn delete_job(&mut self, mut job: Job) -> Job {
        let timestamp = self.event_timestamp(job.meta.updated_at);
        job.meta.updated_at = timestamp;
        let event = Event::deleted(job.clone(), timestamp);
        if self.stage_event(&event) {
            self.events.push(event);
        }
        job
    }

    pub async fn get_flow(&mut self, key: &ObjectKey) -> Result<Option<Flow>, ExecutionError> {
        self.reads.record_key(key.clone());
        self.transaction.get_flow(key).await
    }

    pub async fn get_flow_version(
        &mut self,
        key: &ObjectKey,
    ) -> Result<Option<FlowVersion>, ExecutionError> {
        self.reads.record_key(key.clone());
        self.transaction.get_flow_version(key).await
    }

    pub async fn get_execution(
        &mut self,
        key: &ObjectKey,
    ) -> Result<Option<Execution>, ExecutionError> {
        self.reads.record_key(key.clone());
        self.transaction.get_execution(key).await
    }

    pub async fn get_fiber(&mut self, key: &ObjectKey) -> Result<Option<Fiber>, ExecutionError> {
        self.reads.record_key(key.clone());
        self.transaction.get_fiber(key).await
    }

    pub async fn get_activity(
        &mut self,
        key: &ObjectKey,
    ) -> Result<Option<Activity>, ExecutionError> {
        self.reads.record_key(key.clone());
        self.transaction.get_activity(key).await
    }

    pub async fn get_job(&mut self, key: &ObjectKey) -> Result<Option<Job>, ExecutionError> {
        self.reads.record_key(key.clone());
        self.transaction.get_job(key).await
    }

    pub async fn list_jobs(&mut self, filter: JobFilter) -> Result<Vec<Job>, ExecutionError> {
        let owner = filter.owner().map(|owner| owner.clone().into_raw());
        record_list_read(&mut self.reads, ObjectKind::Job, owner);
        self.transaction.list_jobs(filter).await
    }

    pub async fn list_activities(
        &mut self,
        filter: ActivityFilter,
    ) -> Result<Vec<Activity>, ExecutionError> {
        let owner = filter.owner().map(|owner| owner.clone().into_raw());
        record_list_read(&mut self.reads, ObjectKind::Activity, owner);
        self.transaction.list_activities(filter).await
    }

    pub async fn list_fibers(&mut self, filter: FiberFilter) -> Result<Vec<Fiber>, ExecutionError> {
        let owner = filter.owner().map(|owner| match owner {
            FiberOwner::Execution(owner) => owner.clone().into_raw(),
            FiberOwner::Activity(owner) => owner.clone().into_raw(),
        });
        record_list_read(&mut self.reads, ObjectKind::Fiber, owner);
        self.transaction.list_fibers(filter).await
    }

    pub(crate) fn finish(self) -> (Batch, Option<ActiveTransaction>) {
        let Self {
            transaction,
            reads,
            writes,
            events,
            mut active,
            ..
        } = self;
        if let Some(active) = &mut active {
            active.set_sets(reads, writes);
        }
        transaction.cancel();
        (Batch::new(events), active)
    }

    #[cfg(test)]
    pub(crate) fn into_batch(self) -> Batch {
        let (batch, active) = self.finish();
        drop(active);
        batch
    }

    pub(crate) fn stage_event(&mut self, event: &Event) -> bool {
        match apply_event(self.transaction.as_mut(), event) {
            Ok(()) => {
                let key = event.object.key();
                if let Some((owner, owner_key)) = owner_lock_of(&event.object) {
                    self.writes.record_owner(owner, owner_key);
                }
                self.writes.record(key);
                true
            }
            Err(error) => {
                self.fault.get_or_insert_with(|| error.to_string());
                false
            }
        }
    }
}

fn record_list_read(reads: &mut ReadSet, kind: ObjectKind, owner: Option<RawObjectRef>) {
    match owner {
        Some(owner) => reads.record_owner(OwnerLock::new(kind, owner)),
        None => reads.record_kind(kind),
    }
}

fn owner_lock_of(object: &Object) -> Option<(OwnerLock, ObjectKey)> {
    let key = object.key();
    match object {
        Object::Fiber(fiber) => {
            let owner = match &fiber.meta.owner {
                FiberOwner::Execution(owner) => owner.clone().into_raw(),
                FiberOwner::Activity(owner) => owner.clone().into_raw(),
            };
            Some((OwnerLock::new(ObjectKind::Fiber, owner), key))
        }
        Object::Activity(activity) => Some((
            OwnerLock::new(ObjectKind::Activity, activity.meta.owner.clone().into_raw()),
            key,
        )),
        Object::Job(job) => Some((
            OwnerLock::new(ObjectKind::Job, job.meta.owner.clone().into_raw()),
            key,
        )),
        Object::Flow(_) | Object::FlowVersion(_) | Object::Execution(_) => None,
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
        apply_events(&storage, &[Event::created(job.clone(), 100)]).await;

        let mut session = txn(&storage);
        let mut created = generated_job(8);
        created.meta.uid = ObjectUid::from(77u128);
        session.create_job(created.clone());
        assert!(
            session
                .list_jobs(JobFilter::all())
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
                .list_jobs(JobFilter::all())
                .await
                .expect("the read succeeds")
                .contains(&job),
            "a staged removal hides the committed row"
        );
    }

    /// An owner-filtered list reads only that owner's scope, while an unfiltered list still reads the whole
    /// kind; every owned write carries the owner tag that scope matches.
    #[tokio::test]
    async fn an_owner_filtered_list_records_only_the_owner_scope_and_owned_writes_are_tagged() {
        let seams = TestSeams::open();
        let storage = seams.storage();
        let mut session = txn(&storage);
        let job = generated_job(7);
        session.create_job(job.clone());

        assert!(
            session
                .list_jobs(JobFilter::owned_by(job.meta.owner.clone()))
                .await
                .expect("the read succeeds")
                .contains(&job)
        );
        assert!(session.reads.kinds().is_empty());
        assert_eq!(session.reads.owners().len(), 1);
        assert!(
            session
                .writes
                .owners()
                .values()
                .any(|key| key == &job.meta.key())
        );

        session
            .list_jobs(JobFilter::all())
            .await
            .expect("the read succeeds");
        assert!(session.reads.kinds().contains(&ObjectKind::Job));
    }

    /// Every staged event takes the time it was staged, so one reconcile's writes carry the moment each
    /// change happened rather than one shared stamp.
    #[tokio::test]
    async fn events_in_one_batch_take_the_time_each_was_staged() {
        let mut seams = TestSeams::open();
        let clock = seams.use_fixed_clock(100);
        let deps = seams.deps();
        let mut ctx = crate::runtime::ReconcileCtx::new(&deps).expect("the session opens");

        let created = ctx.txn().create_job(generated_job(7));
        assert_eq!(created.meta.created_at, 100);
        assert_eq!(created.meta.updated_at, 100);

        clock.set(101);
        let updated = ctx.txn().update_job(created).await;
        assert_eq!(updated.meta.updated_at, 101);

        let batch = ctx.into_batch();
        let events = batch.events();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].timestamp, 100);
        assert_eq!(events[0].object.updated_at(), 100);
        assert_eq!(events[1].timestamp, 101);
        assert_eq!(events[1].object.updated_at(), 101);
    }

    /// A reconcile reads back what its events fold into the session, and the applier folding the same
    /// events reaches the same row.
    #[tokio::test]
    async fn a_staged_event_is_visible_locally_and_replays_to_the_same_row() {
        let mut seams = TestSeams::open();
        let clock = seams.use_fixed_clock(100);
        let deps = seams.deps();
        let storage = seams.storage();
        let mut ctx = crate::runtime::ReconcileCtx::new(&deps).expect("the session opens");

        let mut job = generated_job(7);
        job.spec.resource = "first".to_string();
        let created = ctx.txn().create_job(job);
        assert_eq!(
            ctx.txn()
                .get_job(&created.meta.key())
                .await
                .expect("the read succeeds"),
            Some(created.clone()),
            "the reconcile reads back what it staged"
        );

        clock.set(101);
        let mut updated = created;
        updated.spec.resource = "second".to_string();
        let updated = ctx.txn().update_job(updated).await;
        assert_eq!(
            ctx.txn()
                .get_job(&updated.meta.key())
                .await
                .expect("the read succeeds"),
            Some(updated.clone()),
            "the reconcile reads its own update"
        );

        let batch = ctx.into_batch();
        apply_events(&storage, batch.events()).await;
        assert_eq!(
            storage
                .get_job(&updated.meta.key())
                .await
                .expect("the read succeeds"),
            Some(updated),
            "the applier folds the same events to the same row"
        );
    }
}
