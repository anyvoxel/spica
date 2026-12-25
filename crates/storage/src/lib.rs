//! The projection's persistence contract: typed row reads, the applier's cursor and generated-name
//! high-water, and atomic commits of rows with those two counters.
//!
//! It is an API crate so a backend can be replaced without the engine learning its type. It knows rows and
//! atomic writes; what a change means to the log, and which writes a batch produces, is the engine's job.

use async_trait::async_trait;

use spica_protocol::{
    Activity, Execution, ExecutionError, Fiber, FiberKind, Flow, FlowVersion, Job, ObjectKey,
    ObjectRef,
};

/// What an Activity listing keeps. Every criterion that is set must match; no criteria means every row.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ActivityFilter {
    owner: Option<ObjectRef<FiberKind>>,
}

impl ActivityFilter {
    /// Keep every Activity row.
    pub fn all() -> Self {
        Self::default()
    }

    /// Keep only Activities owned by one Fiber incarnation.
    pub fn owned_by(owner: ObjectRef<FiberKind>) -> Self {
        Self { owner: Some(owner) }
    }

    /// Whether `activity` satisfies every criterion this filter sets.
    pub fn matches(&self, activity: &Activity) -> bool {
        self.owner
            .as_ref()
            .is_none_or(|owner| &activity.meta.owner == owner)
    }
}

/// One transaction's view of the projection: reads come from the snapshot taken when it opened, writes are
/// staged inside the transaction and read back through it, and nothing is durable until it commits.
#[async_trait]
pub trait Transaction: Send {
    async fn get_flow(&mut self, key: &ObjectKey) -> Result<Option<Flow>, ExecutionError>;

    async fn list_flows(&mut self) -> Result<Vec<Flow>, ExecutionError>;

    async fn get_flow_version(
        &mut self,
        key: &ObjectKey,
    ) -> Result<Option<FlowVersion>, ExecutionError>;

    async fn list_flow_versions(&mut self) -> Result<Vec<FlowVersion>, ExecutionError>;

    async fn get_execution(&mut self, key: &ObjectKey)
    -> Result<Option<Execution>, ExecutionError>;

    async fn list_executions(&mut self) -> Result<Vec<Execution>, ExecutionError>;

    async fn get_fiber(&mut self, key: &ObjectKey) -> Result<Option<Fiber>, ExecutionError>;

    async fn list_fibers(&mut self) -> Result<Vec<Fiber>, ExecutionError>;

    async fn get_activity(&mut self, key: &ObjectKey) -> Result<Option<Activity>, ExecutionError>;

    async fn list_activities(
        &mut self,
        filter: ActivityFilter,
    ) -> Result<Vec<Activity>, ExecutionError>;

    async fn get_job(&mut self, key: &ObjectKey) -> Result<Option<Job>, ExecutionError>;

    async fn list_jobs(&mut self) -> Result<Vec<Job>, ExecutionError>;

    async fn cursor(&mut self) -> Result<u64, ExecutionError>;

    async fn last_generated_sequence(&mut self) -> Result<u64, ExecutionError>;

    /// The projection cursor observed when the transaction opened: the log LSN its snapshot reflects.
    fn snapshot(&self) -> u64;

    fn put_flow(&mut self, flow: Flow) -> Result<(), ExecutionError>;

    fn delete_flow(&mut self, key: &ObjectKey) -> Result<(), ExecutionError>;

    fn put_flow_version(&mut self, version: FlowVersion) -> Result<(), ExecutionError>;

    fn delete_flow_version(&mut self, key: &ObjectKey) -> Result<(), ExecutionError>;

    fn put_execution(&mut self, execution: Execution) -> Result<(), ExecutionError>;

    fn delete_execution(&mut self, key: &ObjectKey) -> Result<(), ExecutionError>;

    fn put_fiber(&mut self, fiber: Fiber) -> Result<(), ExecutionError>;

    fn delete_fiber(&mut self, key: &ObjectKey) -> Result<(), ExecutionError>;

    fn put_activity(&mut self, activity: Activity) -> Result<(), ExecutionError>;

    fn delete_activity(&mut self, key: &ObjectKey) -> Result<(), ExecutionError>;

    fn put_job(&mut self, job: Job) -> Result<(), ExecutionError>;

    fn delete_job(&mut self, key: &ObjectKey) -> Result<(), ExecutionError>;

    /// Commit every staged write together with the cursor and generated-name high-water in one atomic
    /// write: either all of it lands or none of it does.
    async fn commit(
        self: Box<Self>,
        cursor: u64,
        last_generated_sequence: u64,
    ) -> Result<(), ExecutionError>;

    /// Discard every staged write; the transaction cannot be committed afterwards.
    fn cancel(self: Box<Self>);
}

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

    /// Every Activity row that satisfies `filter`, in address order.
    async fn list_activities(
        &self,
        filter: ActivityFilter,
    ) -> Result<Vec<Activity>, ExecutionError>;

    async fn get_job(&self, key: &ObjectKey) -> Result<Option<Job>, ExecutionError>;

    /// Every Job row.
    async fn list_jobs(&self) -> Result<Vec<Job>, ExecutionError>;

    /// The last log LSN whose whole batch is applied, or 0 when nothing has been applied yet.
    async fn cursor(&self) -> Result<u64, ExecutionError>;

    /// The highest generated-name sequence folded, or 0 when no generated name has been folded.
    async fn last_generated_sequence(&self) -> Result<u64, ExecutionError>;

    /// Open a write transaction over the projection. The transaction borrows this storage only for its
    /// lifetime; cancelling or dropping it rolls its writes back.
    fn begin_write(&self) -> Result<Box<dyn Transaction + '_>, ExecutionError>;
}
