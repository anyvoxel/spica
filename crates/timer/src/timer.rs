use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::{Notify, watch};
use tracing::debug;

use crate::Clock;

/// How long the loop sleeps before checking the clock again while a deadline is pending. The clock is in
/// whole seconds, so a longer sleep would let a due time pass unnoticed for most of a second.
const POLL_INTERVAL: Duration = Duration::from_millis(100);

type Callback = Box<dyn FnOnce() + Send + 'static>;

/// Runs callbacks once their deadlines arrive, using an in-memory priority queue and a caller-supplied
/// clock.
///
/// Entries are deliberately not durable: a caller that must resume after a crash keeps the deadline on its
/// durable state and schedules the callback again on recovery.
pub struct Timer {
    clock: Arc<dyn Clock>,
    entries: Mutex<BinaryHeap<Reverse<Entry>>>,
    next_sequence: AtomicU64,
    wake: Notify,
}

struct Entry {
    until: i64,
    sequence: u64,
    callback: Callback,
}

impl PartialEq for Entry {
    fn eq(&self, other: &Self) -> bool {
        self.until == other.until && self.sequence == other.sequence
    }
}

impl Eq for Entry {}

impl Ord for Entry {
    fn cmp(&self, other: &Self) -> Ordering {
        self.until
            .cmp(&other.until)
            .then_with(|| self.sequence.cmp(&other.sequence))
    }
}

impl PartialOrd for Entry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Timer {
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            clock,
            entries: Mutex::new(BinaryHeap::new()),
            next_sequence: AtomicU64::new(0),
            wake: Notify::new(),
        }
    }

    /// Run `callback` once the clock reaches `until`. Registration is O(log n) and wakes the loop so a
    /// newly earlier deadline is not missed.
    pub fn schedule_at(&self, until: i64, callback: impl FnOnce() + Send + 'static) {
        let sequence = self.next_sequence.fetch_add(1, AtomicOrdering::Relaxed);
        self.entries().push(Reverse(Entry {
            until,
            sequence,
            callback: Box::new(callback),
        }));
        debug!(until, "scheduled a timer callback");
        self.wake.notify_one();
    }

    /// Run due callbacks until the runtime stops.
    pub async fn run(self: Arc<Self>, mut stopping: watch::Receiver<bool>) {
        loop {
            if *stopping.borrow() {
                break;
            }
            let Some(until) = self.next_until() else {
                tokio::select! {
                    _ = stopping.changed() => break,
                    _ = self.wake.notified() => {}
                }
                continue;
            };
            let now = self.clock.now();
            if until <= now {
                for entry in self.take_due(now) {
                    debug!(until = entry.until, "a timer callback is due");
                    (entry.callback)();
                }
                continue;
            }
            let wait = Duration::from_secs((until - now) as u64).min(POLL_INTERVAL);
            tokio::select! {
                _ = stopping.changed() => break,
                _ = self.wake.notified() => {}
                _ = tokio::time::sleep(wait) => {}
            }
        }
    }

    fn next_until(&self) -> Option<i64> {
        self.entries().peek().map(|Reverse(entry)| entry.until)
    }

    fn take_due(&self, now: i64) -> Vec<Entry> {
        let mut entries = self.entries();
        let mut due = Vec::new();
        while let Some(Reverse(entry)) = entries.peek() {
            if entry.until > now {
                break;
            }
            let Some(Reverse(entry)) = entries.pop() else {
                break;
            };
            due.push(entry);
        }
        due
    }

    fn entries(&self) -> MutexGuard<'_, BinaryHeap<Reverse<Entry>>> {
        self.entries
            .lock()
            .expect("the timer lock is never poisoned")
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering};
    use std::time::Duration;

    use tokio::sync::{mpsc, watch};

    use super::*;

    struct FixedClock(AtomicI64);

    impl Clock for FixedClock {
        fn now(&self) -> i64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    #[tokio::test]
    async fn a_callback_runs_once_its_deadline_arrives() {
        let clock = Arc::new(FixedClock(AtomicI64::new(100)));
        let timer = Arc::new(Timer::new(clock.clone()));
        let (sender, mut receiver) = mpsc::unbounded_channel();
        let (stop, stopping) = watch::channel(false);
        let running = tokio::spawn(Arc::clone(&timer).run(stopping));

        timer.schedule_at(101, move || {
            let _ = sender.send("fired");
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            receiver.try_recv().is_err(),
            "a callback before its deadline runs nothing"
        );

        clock.0.store(101, Ordering::SeqCst);
        timer.schedule_at(200, || {});
        let fired = tokio::time::timeout(Duration::from_secs(1), receiver.recv())
            .await
            .expect("the timer wakes in time")
            .expect("the callback sends its value");
        assert_eq!(fired, "fired");

        let _ = stop.send(true);
        running.await.expect("the timer loop stops cleanly");
    }
}
