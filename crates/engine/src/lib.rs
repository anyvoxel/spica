//! An event-sourced engine kernel, shaped after §5.3's processing chain.
//!
//! One chain serves every entry point. An [`Event`] is appended to the [`LogStream`]; the chain's
//! applier then reads it back off the stream and hands it to the informer, which asks each registered
//! [`Reconciler`] whether it cares. A reconciler that does binds a [`Task`] to itself, and the informer
//! puts that task in the queue; the scheduler runs a task only while nothing else targets the same
//! object; the task stages what it writes, and the applier appends and commits it. Requests take the
//! same queue, and a restart folds the log before synthesizing a Created event per object.
//!
//! Nothing schedules itself: progress is self-sustaining because every commit comes back around the
//! chain. Reconcile is level-triggered — a task reads the object's current state and computes the next
//! step from it, so a stale or duplicated task finds nothing left to do.
//!
//! v1 carries one object — the [`Counter`] sample — the two reconcilers that maintain it, and in-memory
//! seams. The wider object vocabulary, the timer, and durable [`LogStream`]/[`Storage`] implementations
//! are absent.

mod counter;
mod create_request;
mod deps;
mod engine;
mod error;
mod logstream;
mod reconcile;
mod runtime;
mod storage;
mod types;

pub use self::counter::{AdvanceCounter, Counter, CounterReconciler};
pub use self::create_request::{CreateCounter, CreateRequestReconciler};
pub use self::deps::Deps;
pub use self::engine::{Engine, EngineBuilder};
pub use self::error::ExecutionError;
pub use self::logstream::{InMemoryLogStream, LogStream};
pub use self::reconcile::Reconciler;
pub use self::runtime::{StagedEvents, Task};
pub use self::storage::{InMemoryStorage, Storage, Txn};
pub use self::types::{Batch, ChangeKind, Event};
