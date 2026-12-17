//! The values the engine's layers exchange: the objects, the rows they are recorded as, the events that
//! record a change to a row, and the one error the chain reports.
//!
//! These definitions live here rather than in the engine because storage, the log stream and the engine all
//! name the same rows: each of them may only depend on what it stores or moves, so this is the lowest crate
//! they share. Nothing here decides what a change means — behaviour over these rows stays in the engine.

pub mod activity;
pub mod error;
pub mod execution;
pub mod flow;
pub mod flow_version;
pub mod object;
pub mod types;

pub use self::activity::{Activity, ActivityStatus};
pub use self::error::ExecutionError;
pub use self::execution::{Execution, ExecutionStatus};
pub use self::flow::Flow;
pub use self::flow_version::FlowVersion;
pub use self::object::{
    Object, ObjectKey, ObjectKind, ObjectMeta, ObjectName, ObjectRef, ObjectUid,
};
pub use self::types::{Batch, ChangeKind, Event};
