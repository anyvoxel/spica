//! The projection's persistence contract: typed row reads, the applier's cursor and generated-name
//! high-water, and atomic commits of rows with those two counters.
//!
//! It is an API crate so a backend can be replaced without the engine learning its type. It knows rows and
//! atomic writes; what a change means to the log, and which mutations a batch produces, is the engine's job.

use std::collections::BTreeSet;

use async_trait::async_trait;

use spica_protocol::{
    Activity, Execution, ExecutionError, Fiber, FiberKind, Flow, FlowVersion, Job, ObjectKey,
    ObjectKind, ObjectRef,
};

/// One object-row mutation committed through [`Storage::commit`].
#[derive(Debug)]
pub enum Mutation {
    PutFlow(Flow),
    DeleteFlow(ObjectKey),
    PutFlowVersion(FlowVersion),
    DeleteFlowVersion(ObjectKey),
    PutExecution(Execution),
    DeleteExecution(ObjectKey),
    PutFiber(Fiber),
    DeleteFiber(ObjectKey),
    PutActivity(Activity),
    DeleteActivity(ObjectKey),
    PutJob(Job),
    DeleteJob(ObjectKey),
}

/// What a session read from the projection: point reads name keys, list reads name a kind-level
/// predicate, and both are kept so a later commit can be checked against what the session observed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReadSet {
    keys: BTreeSet<ObjectKey>,
    kinds: BTreeSet<ObjectKind>,
}

impl ReadSet {
    pub fn record_key(&mut self, key: ObjectKey) {
        self.keys.insert(key);
    }

    pub fn record_kind(&mut self, kind: ObjectKind) {
        self.kinds.insert(kind);
    }

    pub fn keys(&self) -> &BTreeSet<ObjectKey> {
        &self.keys
    }

    pub fn kinds(&self) -> &BTreeSet<ObjectKind> {
        &self.kinds
    }
}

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

/// The keys a session staged a write for, last write per key winning.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WriteSet {
    keys: BTreeSet<ObjectKey>,
}

impl WriteSet {
    pub fn record(&mut self, key: ObjectKey) {
        self.keys.insert(key);
    }

    pub fn keys(&self) -> &BTreeSet<ObjectKey> {
        &self.keys
    }
}

/// One reconcile's view of the projection: reads all come from the snapshot taken when it opened, writes
/// are staged inside the session and read back through it, and nothing is durable until the applier commits
/// the batch folded from the log.
#[async_trait]
pub trait Session: Send {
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

    /// Stage one row mutation for this session's reads to see; it is never committed by the session.
    fn stage(&mut self, mutation: Mutation) -> Result<(), ExecutionError>;

    /// The projection cursor observed when the session opened: the log LSN its snapshot reflects.
    fn snapshot(&self) -> u64;

    fn read_set(&self) -> &ReadSet;

    fn write_set(&self) -> &WriteSet;

    /// The final staged mutations, one per key, in key order.
    fn into_mutations(self: Box<Self>) -> Vec<Mutation>;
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

    /// Open a snapshot session over the projection. The session borrows this storage only for its
    /// lifetime and rolls back on drop.
    fn begin(&self) -> Result<Box<dyn Session + '_>, ExecutionError>;

    /// Commit every row mutation together with the cursor and generated-name high-water in one atomic
    /// write: either all of it lands or none of it does.
    async fn commit(
        &self,
        mutations: Vec<Mutation>,
        cursor: u64,
        last_generated_sequence: u64,
    ) -> Result<(), ExecutionError>;
}
