//! The values the engine's layers exchange: the objects, the rows they are recorded as, the events that
//! record a change to a row, and the one error the chain reports.
//!
//! These definitions live here rather than in the engine because storage, the log stream and the engine all
//! name the same rows: each of them may only depend on what it stores or moves, so this is the lowest crate
//! they share. Nothing here decides what a change means — behaviour over these rows stays in the engine.

pub mod activity;
mod bilrost_encoding;
pub mod error;
pub mod execution;
pub mod fiber;
pub mod flow;
pub mod flow_version;
pub mod job;
pub mod log_record;
pub mod object;
pub mod stop;
pub mod types;

pub use self::activity::{
    Activity, ActivityKind, ActivityRuntime, ActivitySpec, ActivityState, ActivityStatus,
    Continuation, Ending, MapActivityPlan, MapActivityProgress, MapActivityRuntime,
    ParallelActivityProgress, ParallelActivityRuntime, TaskActivityRuntime, WaitActivityRuntime,
};
pub use self::error::ExecutionError;
pub use self::execution::{
    Completion, Execution, ExecutionKind, ExecutionSpec, ExecutionState, ExecutionStatus,
};
pub use self::fiber::{Fiber, FiberKind, FiberOwner, FiberSpec, FiberState, FiberStatus};
pub use self::flow::{Flow, FlowKind, FlowSpec, FlowStatus};
pub use self::flow_version::{FlowVersion, FlowVersionKind, FlowVersionSpec};
pub use self::job::{Job, JobClaim, JobKind, JobSpec, JobState, JobStatus};
pub use self::log_record::{
    BATCH_COUNT_HEADER, BATCH_ID_HEADER, BATCH_INDEX_HEADER, BatchHeader, LogRecordError,
    decode_event, encode_batch,
};
pub use self::object::{
    GeneratedName, GeneratedSuffix, KindMismatch, MissingOwner, NoOwner, Object, ObjectKey,
    ObjectKind, ObjectKindMarker, ObjectMeta, ObjectName, ObjectRef, ObjectUid, OwnerKindMarker,
    PlainName, RawObjectRef,
};
pub use self::stop::{StopCause, Termination, TerminationCode};
pub use self::types::{Batch, ChangeKind, Event};
