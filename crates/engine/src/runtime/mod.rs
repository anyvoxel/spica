//! The chain's moving parts, in the order §5.3 lays them out: an event is appended to the log; the applier
//! commits it into the projection and, that done, hands it to the informer; the informer asks each
//! dispatcher whether it cares, and a dispatcher that does puts its task in the queue the scheduler holds;
//! the scheduler binds a task whose object is free into a runnable task and hands it to an executor, which
//! carries it out knowing nothing about it; what it appends is what the applier commits next. A request takes
//! the same hop from the informer on, without an entry of its own.

pub(crate) mod applier;
pub(crate) mod committer;
pub(crate) mod controller;
pub(crate) mod ctx;
pub(crate) mod deps;
pub(crate) mod dispatch;
pub(crate) mod enqueuer;
pub(crate) mod informer;
pub(crate) mod reply;
pub(crate) mod runnable_task;
pub(crate) mod scheduler;
pub(crate) mod side_effect;
pub(crate) mod task;
pub(crate) mod txn;
pub(crate) mod worker;

pub use self::ctx::ReconcileCtx;
pub use self::deps::{
    AtomicNameSequenceGenerator, Clock, Deps, NameSequenceGenerator, SystemClock, UidGenerator,
    UlidGenerator,
};
pub use self::dispatch::TaskDispatcher;
pub use self::enqueuer::Enqueuer;
pub use self::reply::Reply;
pub(crate) use self::side_effect::SideEffects;
pub use self::task::Task;
pub use self::txn::Txn;
