use std::sync::Arc;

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
    scheduler: Arc<Scheduler>,
}

impl Enqueuer {
    pub(crate) fn new(scheduler: Arc<Scheduler>) -> Self {
        Self { scheduler }
    }

    pub fn enqueue(&self, task: Box<dyn Task>) {
        self.scheduler.push(task);
    }
}
