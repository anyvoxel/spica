//! An event-sourced engine kernel, shaped after §5.3's processing chain.
//!
//! One chain serves every entry point. An [`Event`] is appended to the [`LogStream`]; the runtime's apply
//! loop commits it into the projection and hands it to the informer, which asks each registered
//! [`Reconciler`] whether it cares. A reconciler that does queues a [`Task`] through the [`Enqueuer`] it is
//! given; the scheduler binds a task into a job and hands it to an executor only while nothing else targets
//! the same object; the job stages what the task writes through [`ReconcileCtx`] and appends it to the log —
//! which is what the apply loop commits next. Requests take the same queue, and a restart replays the log
//! before synthesizing a Created event per object.
//!
//! Nothing schedules itself: progress is self-sustaining because every append comes back around the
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
mod request;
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
pub use self::request::Request;
pub use self::runtime::{Enqueuer, ReconcileCtx, Task};
pub use self::storage::{InMemoryStorage, Storage, Txn};
pub use self::types::{Batch, ChangeKind, Event};
