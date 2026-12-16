use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use crate::error::ExecutionError;
use crate::execution::Execution;
use crate::flow::Flow;
use crate::flow_version::FlowVersion;
use crate::object::ObjectKey;
use crate::types::{Batch, Event};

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

    /// The last log position folded into these rows. Positions count from 1, so 0 means nothing has been
    /// folded yet.
    ///
    /// It belongs to the projection rather than to the reader because it has to move with the rows: a
    /// cursor that ran ahead of what was folded would skip those entries forever.
    async fn cursor(&self) -> Result<u64, ExecutionError>;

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
/// The methods name their kind rather than taking an [`Object`](crate::object::Object): a `dyn Txn` cannot
/// carry a generic `create<T>`, and one method per kind is what keeps the staged value typed all the way
/// to the point where the batch is built.
#[async_trait]
pub trait Txn: Send {
    /// Stage a Flow that did not exist.
    fn create_flow(&mut self, flow: Flow);

    /// Stage a change to a Flow that exists.
    fn update_flow(&mut self, flow: Flow);

    /// Stage a FlowVersion that did not exist.
    fn create_flow_version(&mut self, version: FlowVersion);

    /// Stage a change to a FlowVersion row. Versions are immutable, so nothing stages this today; folding
    /// answers every change a log can carry, and a Modified version would still land as an upsert.
    fn update_flow_version(&mut self, version: FlowVersion);

    /// Stage an Execution that did not exist.
    fn create_execution(&mut self, execution: Execution);

    /// Stage a change to an Execution that exists.
    fn update_execution(&mut self, execution: Execution);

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

    /// Record that the entry at `position` was folded. Committing the rows without this would leave a
    /// projection that could not say how far it had got.
    fn advance(&mut self, position: u64);

    /// The events staged so far, in the order they were staged.
    fn into_batch(self: Box<Self>) -> Batch;

    async fn commit(self: Box<Self>) -> Result<(), ExecutionError>;
}

/// An in-process projection. Rows sit behind shared maps so a transaction can stage writes and fold
/// them in under the same locks when it commits.
///
/// Each map is ordered by address, so its list yields the same sequence on every run without a sort: a
/// restart's synthetic round must raise work in the order the replay left behind, and a kind sorts by its
/// position in [`ObjectKind`](crate::object::ObjectKind) — flows, then versions, then executions.
#[derive(Default)]
pub struct InMemoryStorage {
    flows: Arc<Mutex<BTreeMap<ObjectKey, Flow>>>,
    flow_versions: Arc<Mutex<BTreeMap<ObjectKey, FlowVersion>>>,
    executions: Arc<Mutex<BTreeMap<ObjectKey, Execution>>>,
    cursor: Arc<Mutex<u64>>,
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

    async fn cursor(&self) -> Result<u64, ExecutionError> {
        Ok(*self
            .cursor
            .lock()
            .expect("the cursor lock is never poisoned"))
    }

    fn begin(&self) -> Box<dyn Txn> {
        Box::new(InMemoryTxn {
            flows: Arc::clone(&self.flows),
            flow_versions: Arc::clone(&self.flow_versions),
            executions: Arc::clone(&self.executions),
            cursor: Arc::clone(&self.cursor),
            position: *self
                .cursor
                .lock()
                .expect("the cursor lock is never poisoned"),
            staged_flows: BTreeMap::new(),
            staged_flow_versions: BTreeMap::new(),
            staged_executions: BTreeMap::new(),
            events: Vec::new(),
        })
    }
}

/// A transaction over [`InMemoryStorage`]. A staged row is buffered twice: typed, so the session reads its
/// own writes back, and as the ordered events [`into_batch`](Txn::into_batch) hands to the log — the one
/// point where a concrete row becomes the entry it is recorded as.
struct InMemoryTxn {
    flows: Arc<Mutex<BTreeMap<ObjectKey, Flow>>>,
    flow_versions: Arc<Mutex<BTreeMap<ObjectKey, FlowVersion>>>,
    executions: Arc<Mutex<BTreeMap<ObjectKey, Execution>>>,
    cursor: Arc<Mutex<u64>>,
    position: u64,
    staged_flows: BTreeMap<ObjectKey, Flow>,
    staged_flow_versions: BTreeMap<ObjectKey, FlowVersion>,
    staged_executions: BTreeMap<ObjectKey, Execution>,
    events: Vec<Event>,
}

#[async_trait]
impl Txn for InMemoryTxn {
    fn create_flow(&mut self, flow: Flow) {
        self.staged_flows.insert(flow.meta.key(), flow.clone());
        self.events.push(Event::created(flow));
    }

    fn update_flow(&mut self, flow: Flow) {
        self.staged_flows.insert(flow.meta.key(), flow.clone());
        self.events.push(Event::modified(flow));
    }

    fn create_flow_version(&mut self, version: FlowVersion) {
        self.staged_flow_versions
            .insert(version.meta.key(), version.clone());
        self.events.push(Event::created(version));
    }

    fn update_flow_version(&mut self, version: FlowVersion) {
        self.staged_flow_versions
            .insert(version.meta.key(), version.clone());
        self.events.push(Event::modified(version));
    }

    fn create_execution(&mut self, execution: Execution) {
        self.staged_executions
            .insert(execution.meta.key(), execution.clone());
        self.events.push(Event::created(execution));
    }

    fn update_execution(&mut self, execution: Execution) {
        self.staged_executions
            .insert(execution.meta.key(), execution.clone());
        self.events.push(Event::modified(execution));
    }

    async fn get_flow(&self, key: &ObjectKey) -> Result<Option<Flow>, ExecutionError> {
        // Last staged write wins, so a row this transaction wrote twice reads back as it will be.
        if let Some(flow) = self.staged_flows.get(key) {
            return Ok(Some(flow.clone()));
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
        if let Some(version) = self.staged_flow_versions.get(key) {
            return Ok(Some(version.clone()));
        }
        Ok(self
            .flow_versions
            .lock()
            .expect("the projection lock is never poisoned")
            .get(key)
            .cloned())
    }

    async fn get_execution(&self, key: &ObjectKey) -> Result<Option<Execution>, ExecutionError> {
        if let Some(execution) = self.staged_executions.get(key) {
            return Ok(Some(execution.clone()));
        }
        Ok(self
            .executions
            .lock()
            .expect("the projection lock is never poisoned")
            .get(key)
            .cloned())
    }

    fn advance(&mut self, position: u64) {
        self.position = position;
    }

    fn into_batch(self: Box<Self>) -> Batch {
        Batch::new(self.events)
    }

    async fn commit(self: Box<Self>) -> Result<(), ExecutionError> {
        let InMemoryTxn {
            flows,
            flow_versions,
            executions,
            cursor,
            position,
            staged_flows,
            staged_flow_versions,
            staged_executions,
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
        flows.extend(staged_flows);
        flow_versions.extend(staged_flow_versions);
        executions.extend(staged_executions);
        *cursor.lock().expect("the cursor lock is never poisoned") = position;
        Ok(())
    }
}
