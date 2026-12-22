//! The values the engine's layers exchange: the objects, the rows they are recorded as, the events that
//! record a change to a row, and the one error the chain reports.
//!
//! These definitions live here rather than in the engine because storage, the log stream and the engine all
//! name the same rows: each of them may only depend on what it stores or moves, so this is the lowest crate
//! they share. Nothing here decides what a change means — behaviour over these rows stays in the engine.

pub mod activity;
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
    Activity, ActivitySpec, ActivityState, ActivityStatus, Continuation, Ending,
};
pub use self::error::ExecutionError;
pub use self::execution::{Completion, Execution, ExecutionSpec, ExecutionState, ExecutionStatus};
pub use self::fiber::{Fiber, FiberSpec, FiberState, FiberStatus};
pub use self::flow::{Flow, FlowSpec, FlowStatus};
pub use self::flow_version::{FlowVersion, FlowVersionSpec};
pub use self::job::{Job, JobClaim, JobSpec, JobState, JobStatus};
pub use self::log_record::{
    BATCH_COUNT_HEADER, BATCH_ID_HEADER, BATCH_INDEX_HEADER, BatchHeader, LogRecordError,
    decode_event, encode_batch,
};
pub use self::object::{
    GeneratedName, GeneratedSuffix, Object, ObjectKey, ObjectKind, ObjectMeta, ObjectName,
    ObjectRef, ObjectUid, PlainName,
};
pub use self::stop::{StopCause, Termination, TerminationCode};
pub use self::types::{Batch, ChangeKind, Event};
