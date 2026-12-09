//! The chain's moving parts, in the order §5.3 lays them out: a change reaches the informer, which turns
//! it into a task through a reconciler and puts it in the queue; the scheduler hands a task to a worker
//! while its object is free; the worker stages the reconcile and the applier commits it, after which the
//! entry comes back off the log and the informer sees it again.

pub(crate) mod applier;
pub(crate) mod controller;
pub(crate) mod informer;
pub(crate) mod queue;
pub(crate) mod scheduler;
pub(crate) mod task;
pub(crate) mod worker;

pub use self::applier::StagedEvents;
pub use self::task::Task;
