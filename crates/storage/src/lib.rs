//! The projection's persistence contract: typed row reads, the applier's cursor and generated-name
//! high-water, and atomic commits of rows with those two counters.
//!
//! It is an API crate so a backend can be replaced without the engine learning its type. It knows rows and
//! atomic writes; what a change means to the log, and which mutations a batch produces, is the engine's job.

use async_trait::async_trait;

use spica_protocol::{
    Activity, Execution, ExecutionError, Fiber, Flow, FlowVersion, Job, ObjectKey,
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

    /// The last log LSN whose whole batch is applied, or 0 when nothing has been applied yet.
    async fn cursor(&self) -> Result<u64, ExecutionError>;

    /// The highest generated-name sequence folded, or 0 when no generated name has been folded.
    async fn last_generated_sequence(&self) -> Result<u64, ExecutionError>;

    /// Commit every row mutation together with the cursor and generated-name high-water in one atomic
    /// write: either all of it lands or none of it does.
    async fn commit(
        &self,
        mutations: Vec<Mutation>,
        cursor: u64,
        last_generated_sequence: u64,
    ) -> Result<(), ExecutionError>;
}
