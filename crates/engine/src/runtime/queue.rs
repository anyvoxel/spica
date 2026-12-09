use std::collections::VecDeque;

use crate::runtime::Task;

/// Tasks waiting to run, in arrival order. Arrival order is what makes progress reproducible: the same
/// log and the same requests always produce the same sequence.
#[derive(Default)]
pub(crate) struct Queue {
    pending: VecDeque<Box<dyn Task>>,
}

impl Queue {
    pub(crate) fn push(&mut self, task: Box<dyn Task>) {
        self.pending.push_back(task);
    }

    /// Take the oldest task the caller can run now. `runnable` reports whether a task's object is free;
    /// a refused task keeps its place, so nothing overtakes it past a conflict still being resolved.
    pub(crate) fn pull(&mut self, runnable: impl Fn(&dyn Task) -> bool) -> Option<Box<dyn Task>> {
        let index = self
            .pending
            .iter()
            .position(|task| runnable(task.as_ref()))?;
        self.pending.remove(index)
    }
}
