//! Fixtures shared by the runtime's unit tests: a Flow at a known address, a task that does nothing, and a
//! dispatcher that answers every change with one — what the chain's seams need to see traffic without any
//! object's dispatcher existing yet.

use async_trait::async_trait;

use spica_protocol::{
    Event, Flow, FlowSpec, FlowStatus, ObjectKey, ObjectKind, ObjectMeta, ObjectName, ObjectUid,
};

use crate::error::ExecutionError;
use crate::request::Request;
use crate::runtime::dispatch::TaskDispatcher;
use crate::runtime::{Enqueuer, ReconcileCtx, Task};

/// The address of the Flow named `name`, in the default scope.
pub(crate) fn flow_key(name: &str) -> ObjectKey {
    ObjectKey::new(
        ObjectKind::Flow,
        ObjectName::new(name).expect("a fixture name is a valid label"),
    )
}

/// A Flow named `name` whose last recorded change was at `now`: a row a fixture can commit as-is, since an
/// entry holds the post-change object rather than a delta.
pub(crate) fn flow(name: &str, now: i64) -> Flow {
    Flow {
        meta: ObjectMeta::new(flow_key(name), ObjectUid::new(format!("uid-{name}")), now),
        spec: FlowSpec {},
        status: FlowStatus { latest_version: 1 },
    }
}

/// A task that stages nothing, for tests about scheduling rather than reconciling.
pub(crate) struct NoopTask {
    key: ObjectKey,
}

impl NoopTask {
    pub(crate) fn new(key: ObjectKey) -> Self {
        Self { key }
    }
}

#[async_trait]
impl Task for NoopTask {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, _ctx: &mut ReconcileCtx) -> Result<(), ExecutionError> {
        Ok(())
    }
}

/// A dispatcher that answers every change with a task for the changed object, and every request with
/// nothing. It is the smallest dispatcher that still reaches the queue, so a test can watch an arrival turn
/// into work without an object's own dispatcher existing yet.
pub(crate) struct RaisesTasks;

impl TaskDispatcher for RaisesTasks {
    fn changed(&self, event: &Event, queue: &Enqueuer) {
        queue.enqueue(Box::new(NoopTask::new(event.object.key())));
    }

    fn requested(&self, _request: &Request, _queue: &Enqueuer) -> bool {
        false
    }
}
