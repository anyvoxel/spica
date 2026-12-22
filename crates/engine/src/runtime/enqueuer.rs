use std::sync::Arc;

use spica_logstream::LogStream;

use crate::runtime::Task;
use crate::runtime::scheduler::Scheduler;

/// The handle a [`TaskDispatcher`](crate::TaskDispatcher) is given for the work an arrival calls for: it can
/// put a task in the queue, and do nothing else with it.
///
/// Narrower than the scheduler on purpose. A dispatcher that could hand its task to an executor, release it
/// or reach the log or the projection would have a say in how its task runs, and that is the runtime's
/// decision, not the dispatcher's — which decides only *that* a look is due.
#[derive(Clone)]
pub struct Enqueuer {
    /// The scheduler's log type is erased here rather than carried as a parameter: `Enqueuer` sits in the
    /// public `TaskDispatcher` signature, and genericizing it would make every dispatcher implementor name
    /// the engine's log type.
    enqueue: Arc<dyn Fn(Box<dyn Task>) + Send + Sync>,
}

impl Enqueuer {
    pub(crate) fn new<L: LogStream + ?Sized + 'static>(scheduler: Arc<Scheduler<L>>) -> Self {
        Self {
            enqueue: Arc::new(move |task| scheduler.push(task)),
        }
    }

    pub fn enqueue(&self, task: Box<dyn Task>) {
        (self.enqueue)(task);
    }
}
