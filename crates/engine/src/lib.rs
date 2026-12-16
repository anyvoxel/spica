//! An event-sourced engine kernel, shaped after §5.3's processing chain.
//!
//! One chain serves every entry point. An [`Event`] is appended to the [`LogStream`]; the runtime's apply
//! loop commits it into the projection and hands it to the informer, which asks each registered
//! [`Reconciler`] whether it cares. A reconciler that does queues a [`Task`] through the [`Enqueuer`] it is
//! given; the scheduler binds a task into a job and hands it to an executor only while nothing else targets
//! the same object; the job stages what the task writes through [`ReconcileCtx`] and appends it to the log —
//! which is what the apply loop commits next. Requests take the same queue, and a restart replays the log
//! before synthesizing a Created event per object. A request is answered only after the entry it caused is
//! on the log, so "accepted" means durable rather than intended; the answer, like any action that must wait
//! for the write, travels as a side effect the job runs once the batch is settled.
//!
//! Nothing schedules itself: progress is self-sustaining because every append comes back around the
//! chain. Reconcile is level-triggered — a task reads the object's current state and computes the next
//! step from it, so a stale or duplicated task finds nothing left to do.
//!
//! v5 maintains Flows and their versions: a caller asks for a Flow with its first definition, and the
//! engine writes the Flow and its first [`FlowVersion`] in one batch; a publish appends a version and moves
//! the Flow's pointer in the same batch, so a Flow always names a version that exists. An [`Execution`]
//! pins the version it runs, and reaches its Flow through that version's owner. The seams are still
//! in-memory; the timer and durable [`LogStream`]/[`Storage`] implementations are absent.

mod deps;
mod engine;
mod error;
mod execution;
mod flow;
mod flow_version;
mod logstream;
mod object;
mod reconcile;
mod request;
mod runtime;
mod storage;
#[cfg(test)]
mod testing;
mod types;

pub use self::deps::{Clock, Deps, IdGenerator, SystemClock, UuidIdGenerator};
pub use self::engine::{Engine, EngineBuilder};
pub use self::error::ExecutionError;
pub use self::execution::{Execution, ExecutionReconciler};
pub use self::flow::{Flow, FlowReconciler};
pub use self::flow_version::FlowVersion;
pub use self::logstream::{InMemoryLogStream, LogStream};
pub use self::object::{
    Object, ObjectKey, ObjectKind, ObjectMeta, ObjectName, ObjectRef, ObjectUid,
};
pub use self::reconcile::Reconciler;
pub use self::request::Request;
pub use self::runtime::{Enqueuer, ReconcileCtx, Reply, Task};
pub use self::storage::{InMemoryStorage, Storage, Txn};
pub use self::types::{Batch, ChangeKind, Event};
