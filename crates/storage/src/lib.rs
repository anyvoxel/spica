//! The projection's contract: typed reads, and transactions that stage typed rows and turn them into the
//! batch the log records.
//!
//! It is an API crate so a backend can be replaced without the engine learning its type. The engine decides
//! what a change is through these calls; an in-memory implementation is only one of them.

use async_trait::async_trait;

use spica_protocol::{
    Activity, Batch, Execution, ExecutionError, Fiber, Flow, FlowVersion, Job, ObjectKey,
};

/// The projection: object rows folded from the log. It is a cache and never the authority (§5.1), so
/// it may be dropped and rebuilt from the log at any time.
#[async_trait]
pub trait Storage: Send + Sync {
    async fn get_flow(&self, key: &ObjectKey) -> Result<Option<Flow>, ExecutionError>;

    /// Every Flow row. The restart scan walks them to synthesize a round of Created events (§5.3).
    async fn list_flows(&self) -> Result<Vec<Flow>, ExecutionError>;

    async fn get_flow_version(
        &self,
        key: &ObjectKey,
    ) -> Result<Option<FlowVersion>, ExecutionError>;

    /// Every FlowVersion row.
    async fn list_flow_versions(&self) -> Result<Vec<FlowVersion>, ExecutionError>;

    async fn get_execution(&self, key: &ObjectKey) -> Result<Option<Execution>, ExecutionError>;

    /// Every Execution row.
    async fn list_executions(&self) -> Result<Vec<Execution>, ExecutionError>;

    async fn get_fiber(&self, key: &ObjectKey) -> Result<Option<Fiber>, ExecutionError>;

    /// Every Fiber row.
    async fn list_fibers(&self) -> Result<Vec<Fiber>, ExecutionError>;

    async fn get_activity(&self, key: &ObjectKey) -> Result<Option<Activity>, ExecutionError>;

    /// Every Activity row.
    async fn list_activities(&self) -> Result<Vec<Activity>, ExecutionError>;

    async fn get_job(&self, key: &ObjectKey) -> Result<Option<Job>, ExecutionError>;

    /// Every Job row.
    async fn list_jobs(&self) -> Result<Vec<Job>, ExecutionError>;

    /// The last log position folded into these rows. Positions count from 1, so 0 means nothing has been
    /// folded yet.
    ///
    /// It belongs to the projection rather than to the reader because it has to move with the rows: a
    /// cursor that ran ahead of what was folded would skip those entries forever.
    async fn cursor(&self) -> Result<u64, ExecutionError>;

    /// The highest generated-name sequence folded into these rows; 0 while none has been.
    ///
    /// It is a projection of the log, like the cursor: a restart seeds its sequence generator from here so
    /// a derived name that was used before it stopped is never minted again. Persisting it is not the
    /// allocator's job — every entry carries the name it created, so folding an entry moves this value.
    async fn last_generated_sequence(&self) -> Result<u64, ExecutionError>;

    /// Open a transaction. What it stages is readable to whoever holds it, and reaches everyone else only
    /// once it commits — which is what makes one batch's effect all-or-nothing.
    fn begin(&self) -> Box<dyn Txn>;
}

/// One batch's staged change, applied atomically by [`commit`](Txn::commit).
///
/// A transaction is also a reconcile's session: what it stages is readable back to whoever holds it, as it
/// is staged, and reaches everyone else only once it commits. The applier holds one for the projection,
/// and a reconcile holds one for the writes it is deciding on — same calls, same answer to "what has this
/// batch changed so far".
///
/// Every method names its kind rather than taking an [`Object`](spica_protocol::Object): a `dyn Txn` cannot
/// carry a generic `create<T>`, and one method per kind is what keeps the staged value typed all the way
/// to the point where the batch is built.
///
/// # Landing rules
///
/// A staged update or delete lands only while the projection still holds a row at that key with the same
/// `uid`; otherwise it is dropped, because it was computed from a row that has since been removed or
/// replaced by a recreated object, and applying it would resurrect or overwrite an incarnation it never
/// saw. A `Modified` therefore never creates a row.
///
/// An update also never clears a `deletion_timestamp` that is already set. The mark may be written through
/// another object's transaction — a parent marking the Activity it owns runs under the parent's key, not
/// the child's — so an update computed before the mark must not erase it.
#[async_trait]
pub trait Txn: Send {
    /// Stage a Flow that did not exist.
    fn create_flow(&mut self, flow: Flow);

    /// Stage a change to a Flow that exists.
    fn update_flow(&mut self, flow: Flow);

    /// Stage the removal of a Flow.
    fn delete_flow(&mut self, flow: Flow);

    /// Stage a FlowVersion that did not exist.
    fn create_flow_version(&mut self, version: FlowVersion);

    /// Stage a change to a FlowVersion row. Versions are immutable, so nothing stages this today; folding
    /// answers every change a log can carry.
    fn update_flow_version(&mut self, version: FlowVersion);

    /// Stage the removal of a FlowVersion.
    fn delete_flow_version(&mut self, version: FlowVersion);

    /// Stage an Execution that did not exist.
    fn create_execution(&mut self, execution: Execution);

    /// Stage a change to an Execution that exists.
    fn update_execution(&mut self, execution: Execution);

    /// Stage the removal of an Execution.
    fn delete_execution(&mut self, execution: Execution);

    /// Stage a Fiber that did not exist.
    fn create_fiber(&mut self, fiber: Fiber);

    /// Stage a change to a Fiber that exists.
    fn update_fiber(&mut self, fiber: Fiber);

    /// Stage the removal of a Fiber.
    fn delete_fiber(&mut self, fiber: Fiber);

    /// Stage an Activity that did not exist.
    fn create_activity(&mut self, activity: Activity);

    /// Stage a change to an Activity that exists.
    fn update_activity(&mut self, activity: Activity);

    /// Stage the removal of an Activity.
    fn delete_activity(&mut self, activity: Activity);

    /// Stage a Job that did not exist.
    fn create_job(&mut self, job: Job);

    /// Stage a change to a Job that exists.
    fn update_job(&mut self, job: Job);

    /// Stage the removal of a Job.
    fn delete_job(&mut self, job: Job);

    /// Read a Flow: what this transaction has staged, or else what is already committed. Seeing its own
    /// writes is what lets a reconcile decide a step, stage it, and keep deciding on top of it.
    async fn get_flow(&self, key: &ObjectKey) -> Result<Option<Flow>, ExecutionError>;

    /// Read a FlowVersion the same way. A create needs the version's uid for the reference it writes, so
    /// the row has to be readable before it is staged anywhere.
    async fn get_flow_version(
        &self,
        key: &ObjectKey,
    ) -> Result<Option<FlowVersion>, ExecutionError>;

    /// Read an Execution: what this transaction has staged, or else what is already committed.
    async fn get_execution(&self, key: &ObjectKey) -> Result<Option<Execution>, ExecutionError>;

    /// Read a Fiber the same way.
    async fn get_fiber(&self, key: &ObjectKey) -> Result<Option<Fiber>, ExecutionError>;

    /// Read an Activity the same way.
    async fn get_activity(&self, key: &ObjectKey) -> Result<Option<Activity>, ExecutionError>;

    /// Read a Job the same way.
    async fn get_job(&self, key: &ObjectKey) -> Result<Option<Job>, ExecutionError>;

    /// Every Activity this transaction can see: what is committed, with its staged writes applied — a staged
    /// removal hides a row, a staged create or update replaces one. Listing by an attribute of the row (its
    /// owner, say) is how a reconcile finds the objects it owns, since objects are addressed by their own
    /// names rather than by their parents'.
    async fn list_activities(&self) -> Result<Vec<Activity>, ExecutionError>;

    /// Every Fiber this transaction can see, with its staged writes applied the same way. A step lists them
    /// to find the item frames it owns, since a child frame is addressed by its own name rather than by its
    /// owner's.
    async fn list_fibers(&self) -> Result<Vec<Fiber>, ExecutionError>;

    /// Every Job this transaction can see, with its staged writes applied like the Activities': the Task
    /// state lists them to find the one job it owns.
    async fn list_jobs(&self) -> Result<Vec<Job>, ExecutionError>;

    /// Leave the projection at `position` when this batch commits: the counterpart of [`Storage::cursor`],
    /// since the cursor has to move with the rows it describes. Committing the rows without it would leave
    /// a projection that could not say how far it had got.
    ///
    /// Only the applier calls this: how far the projection has been caught up is the applier's own
    /// bookkeeping, and a reconcile stages rows without ever deciding where the projection has got to.
    fn set_cursor(&mut self, position: u64);

    /// Raise the highest generated-name sequence this batch folds to `sequence`; never lowers it. Batches
    /// can commit out of the order their sequences were minted in, so the fold takes a maximum rather than
    /// the last value it saw.
    ///
    /// Only the applier calls this: a reconcile mints sequences, but it is the entry that makes them
    /// durable.
    fn set_generated_sequence_if_higher(&mut self, sequence: u64);

    /// The events staged so far, in the order they were staged.
    fn into_batch(self: Box<Self>) -> Batch;

    async fn commit(self: Box<Self>) -> Result<(), ExecutionError>;
}
