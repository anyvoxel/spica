//! An event-sourced engine kernel, shaped after §5.3's processing chain.
//!
//! One chain serves every entry point. An [`Event`] is appended to the [`LogStream`]; the runtime's apply
//! loop commits it into the projection and hands it to the informer, which asks each registered
//! [`TaskDispatcher`] whether it cares. A dispatcher that does queues a [`Task`] through the [`Enqueuer`] it
//! is given; the scheduler binds a task into a runnable task and hands it to an executor only while nothing
//! else targets the same object; the runnable task stages what the task writes through [`ReconcileCtx`] and
//! appends it to the log — which is what the apply loop commits next. Requests take the same queue, and a
//! restart replays the log before synthesizing a Created event per object. A request is answered only after
//! the entry it caused is on the log, so "accepted" means durable rather than intended; the answer, like any
//! action that must wait for the write, travels as a side effect the runnable task runs once the batch is
//! settled.
//!
//! Nothing schedules itself: progress is self-sustaining because every append comes back around the
//! chain. Reconcile is level-triggered — a task reads the object's current state and computes the next
//! step from it, so a stale or duplicated task finds nothing left to do.
//!
//! v5 maintains Flows, their versions, and the Executions, Fibers and Activities of a run: an Execution
//! pins the version it runs and owns a Fiber, the frame that walks the definition — it activates the
//! Activity of each state from `StartAt`, merges the variables that Activity assigned into its scope, and
//! follows the transition to the next state's Activity, completing once a state ends the run. The Activity
//! runs one state and records its output, the variables it assigned, and the state that follows. The run
//! itself never reads the definition: it copies the outcome its frame reached. The Pass, Wait,
//! Choice, Map, Parallel, Task, Succeed and Fail states run so far. A Wait state is suspended until the
//! runtime timer returns a wake-up request at its deadline. A Job is one Task state's unit of work: the
//! state creates it, a worker claims it under a lease, and the state reads its outcome. A restart replays
//! the log from the projection's cursor before synthesizing a Created
//! event per object. Both seams are injected rather than built in: a caller supplies a [`LogStream`] and a
//! [`Storage`], and the in-memory and RocksDB implementations live in their own crates.

mod behaviors;
mod engine;
mod error;
mod request;
mod runtime;
#[cfg(test)]
mod testing;

pub use self::behaviors::ActivityTaskDispatcher;
pub use self::behaviors::ExecutionTaskDispatcher;
pub use self::behaviors::FiberTaskDispatcher;
pub use self::behaviors::FlowTaskDispatcher;
pub use self::behaviors::JobTaskDispatcher;
pub use self::engine::{Engine, EngineBuilder};
pub use self::error::ExecutionError;
pub use self::request::Request;
pub use self::runtime::{
    AtomicNameSequenceGenerator, Clock, Deps, Enqueuer, NameSequenceGenerator, ReconcileCtx, Reply,
    SystemClock, Task, TaskDispatcher, UidGenerator, UlidGenerator,
};
pub use spica_logstream::LogStream;
pub use spica_logstream_memory::InMemoryLogStream;
pub use spica_protocol::{
    Activity, ActivityState, ActivityStatus, Batch, ChangeKind, Completion, Continuation, Ending,
    Event, Execution, ExecutionState, ExecutionStatus, Fiber, FiberSpec, FiberState, FiberStatus,
    Flow, FlowSpec, FlowStatus, FlowVersion, Job, JobClaim, JobSpec, JobState, JobStatus, Object,
    ObjectKey, ObjectKind, ObjectMeta, ObjectName, ObjectRef, ObjectUid, StopCause, Termination,
    TerminationCode,
};
pub use spica_storage::{Storage, Txn};
pub use spica_storage_memory::InMemoryStorage;
