//! The projection's persistence contract: typed row reads, the applier's cursor and generated-name
//! high-water, and atomic commits of rows with those two counters.
//!
//! It is an API crate so a backend can be replaced without the engine learning its type. It knows rows and
//! atomic writes; what a change means to the log, and which writes a batch produces, is the engine's job.

use async_trait::async_trait;

use spica_protocol::{
    Activity, ActivityKind, Execution, ExecutionError, ExecutionKind, Fiber, FiberKind, FiberOwner,
    Flow, FlowVersion, Job, JobState, ObjectKey, ObjectRef,
};

/// What a Fiber listing keeps. Every criterion that is set must match; no criteria means every row.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FiberFilter {
    owner: Option<FiberOwner>,
}

impl FiberFilter {
    /// Keep every Fiber row.
    pub fn all() -> Self {
        Self::default()
    }

    /// Keep only Fibers owned by one Execution or Activity incarnation.
    pub fn owned_by(owner: FiberOwner) -> Self {
        Self { owner: Some(owner) }
    }

    pub fn owner(&self) -> Option<&FiberOwner> {
        self.owner.as_ref()
    }

    /// Whether `fiber` satisfies every criterion this filter sets.
    pub fn matches(&self, fiber: &Fiber) -> bool {
        self.owner
            .as_ref()
            .is_none_or(|owner| &fiber.meta.owner == owner)
    }
}

/// What an Activity listing keeps. Every criterion that is set must match; no criteria means every row.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ActivityFilter {
    owner: Option<ObjectRef<FiberKind>>,
    execution: Option<ObjectRef<ExecutionKind>>,
}

impl ActivityFilter {
    /// Keep every Activity row.
    pub fn all() -> Self {
        Self::default()
    }

    /// Keep only Activities owned by one Fiber incarnation.
    pub fn owned_by(owner: ObjectRef<FiberKind>) -> Self {
        Self {
            owner: Some(owner),
            ..Self::default()
        }
    }

    /// Keep only Activities that belong to one Execution incarnation.
    pub fn in_execution(execution: ObjectRef<ExecutionKind>) -> Self {
        Self {
            execution: Some(execution),
            ..Self::default()
        }
    }

    pub fn owner(&self) -> Option<&ObjectRef<FiberKind>> {
        self.owner.as_ref()
    }

    pub fn execution(&self) -> Option<&ObjectRef<ExecutionKind>> {
        self.execution.as_ref()
    }

    /// Whether `activity` satisfies every criterion this filter sets.
    pub fn matches(&self, activity: &Activity) -> bool {
        self.owner
            .as_ref()
            .is_none_or(|owner| &activity.meta.owner == owner)
            && self
                .execution
                .as_ref()
                .is_none_or(|execution| &activity.spec.execution == execution)
    }
}

/// What a Job listing keeps. Every criterion that is set must match; no criteria means every row.
/// `limit` bounds how many matching rows the storage needs to produce, in address order.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JobFilter {
    owner: Option<ObjectRef<ActivityKind>>,
    execution: Option<ObjectRef<ExecutionKind>>,
    resource: Option<String>,
    pending: bool,
    limit: Option<usize>,
}

impl JobFilter {
    /// Keep every Job row.
    pub fn all() -> Self {
        Self::default()
    }

    /// Keep only Jobs owned by one Activity incarnation.
    pub fn owned_by(owner: ObjectRef<ActivityKind>) -> Self {
        Self {
            owner: Some(owner),
            ..Self::default()
        }
    }

    /// Keep only Jobs that belong to one Execution incarnation.
    pub fn in_execution(execution: ObjectRef<ExecutionKind>) -> Self {
        Self {
            execution: Some(execution),
            ..Self::default()
        }
    }

    /// Keep only Pending Jobs a worker polling `resource` may claim.
    pub fn pending_for(resource: String) -> Self {
        Self {
            resource: Some(resource),
            pending: true,
            ..Self::default()
        }
    }

    /// Stop once `limit` matching rows have been returned.
    pub fn with_limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    pub fn owner(&self) -> Option<&ObjectRef<ActivityKind>> {
        self.owner.as_ref()
    }

    pub fn execution(&self) -> Option<&ObjectRef<ExecutionKind>> {
        self.execution.as_ref()
    }

    pub fn resource(&self) -> Option<&str> {
        self.resource.as_deref()
    }

    pub fn limit(&self) -> Option<usize> {
        self.limit
    }

    /// Whether `job` satisfies every criterion this filter sets.
    pub fn matches(&self, job: &Job) -> bool {
        self.owner
            .as_ref()
            .is_none_or(|owner| &job.meta.owner == owner)
            && self
                .execution
                .as_ref()
                .is_none_or(|execution| &job.spec.execution == execution)
            && self
                .resource
                .as_deref()
                .is_none_or(|resource| job.spec.resource == resource)
            && (!self.pending || matches!(job.status.state, JobState::Pending))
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

    async fn list_fibers(&mut self, filter: FiberFilter) -> Result<Vec<Fiber>, ExecutionError>;

    async fn get_activity(&mut self, key: &ObjectKey) -> Result<Option<Activity>, ExecutionError>;

    async fn list_activities(
        &mut self,
        filter: ActivityFilter,
    ) -> Result<Vec<Activity>, ExecutionError>;

    async fn get_job(&mut self, key: &ObjectKey) -> Result<Option<Job>, ExecutionError>;

    async fn list_jobs(&mut self, filter: JobFilter) -> Result<Vec<Job>, ExecutionError>;

    async fn cursor(&mut self) -> Result<u64, ExecutionError>;

    async fn last_generated_sequence(&mut self) -> Result<u64, ExecutionError>;

    /// The projection cursor observed when the transaction opened: the log LSN its snapshot reflects.
    fn snapshot(&self) -> u64;

    fn put_flow(&mut self, flow: &Flow) -> Result<(), ExecutionError>;

    fn delete_flow(&mut self, key: &ObjectKey) -> Result<(), ExecutionError>;

    fn put_flow_version(&mut self, version: &FlowVersion) -> Result<(), ExecutionError>;

    fn delete_flow_version(&mut self, key: &ObjectKey) -> Result<(), ExecutionError>;

    fn put_execution(&mut self, execution: &Execution) -> Result<(), ExecutionError>;

    fn delete_execution(&mut self, key: &ObjectKey) -> Result<(), ExecutionError>;

    fn put_fiber(&mut self, fiber: &Fiber) -> Result<(), ExecutionError>;

    fn delete_fiber(&mut self, key: &ObjectKey) -> Result<(), ExecutionError>;

    fn put_activity(&mut self, activity: &Activity) -> Result<(), ExecutionError>;

    fn delete_activity(&mut self, key: &ObjectKey) -> Result<(), ExecutionError>;

    fn put_job(&mut self, job: &Job) -> Result<(), ExecutionError>;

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

    /// Every Fiber row that satisfies `filter`, in address order.
    async fn list_fibers(&self, filter: FiberFilter) -> Result<Vec<Fiber>, ExecutionError>;

    async fn get_activity(&self, key: &ObjectKey) -> Result<Option<Activity>, ExecutionError>;

    /// Every Activity row that satisfies `filter`, in address order.
    async fn list_activities(
        &self,
        filter: ActivityFilter,
    ) -> Result<Vec<Activity>, ExecutionError>;

    async fn get_job(&self, key: &ObjectKey) -> Result<Option<Job>, ExecutionError>;

    /// Every Job row that satisfies `filter`, in address order.
    async fn list_jobs(&self, filter: JobFilter) -> Result<Vec<Job>, ExecutionError>;

    /// The last log LSN whose whole batch is applied, or 0 when nothing has been applied yet.
    async fn cursor(&self) -> Result<u64, ExecutionError>;

    /// The highest generated-name sequence folded, or 0 when no generated name has been folded.
    async fn last_generated_sequence(&self) -> Result<u64, ExecutionError>;

    /// Open a write transaction over the projection. The transaction borrows this storage only for its
    /// lifetime; cancelling or dropping it rolls its writes back.
    fn begin_write(&self) -> Result<Box<dyn Transaction + '_>, ExecutionError>;
}
