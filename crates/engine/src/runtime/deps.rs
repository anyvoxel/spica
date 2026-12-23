use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::mpsc;

use spica_protocol::ObjectUid;
use spica_storage::Storage;
use spica_timer::Timer;
use ulid::Ulid;

pub use spica_timer::Clock;

use crate::request::Request;
use crate::runtime::committer::Committer;

// TODO：Deps 这个名字太奇怪了，需要调整
/// The ambient inputs a reconcile needs, so a dispatcher's signature does not grow one parameter per
/// dependency as the engine gains them. Cheap to copy: it is a bag of handles.
#[derive(Clone)]
pub struct Deps {
    pub(crate) storage: Arc<dyn Storage>,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) uids: Arc<dyn UidGenerator>,
    pub(crate) sequences: Arc<dyn NameSequenceGenerator>,
    pub(crate) timer: Arc<Timer>,
    pub(crate) request_sender: Option<mpsc::UnboundedSender<Request>>,
    pub(crate) committer: Arc<Committer>,
}

impl Deps {
    pub(crate) fn new(storage: Arc<dyn Storage>) -> Self {
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        Self {
            storage,
            clock: Arc::clone(&clock),
            uids: Arc::new(UlidGenerator),
            sequences: Arc::new(AtomicNameSequenceGenerator::default()),
            timer: Arc::new(Timer::new(clock)),
            request_sender: None,
            committer: Arc::new(Committer::new()),
        }
    }

    /// Wire the request intake a timer callback uses to re-enter the engine.
    pub(crate) fn with_request_sender(
        mut self,
        request_sender: mpsc::UnboundedSender<Request>,
    ) -> Self {
        self.request_sender = Some(request_sender);
        self
    }
}

/// Wall time since the Unix epoch.
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_secs() as i64)
    }
}

/// Mints the uid that makes one incarnation of an object distinct from the next (§5.2).
///
/// A uid is unique within one execution graph, not globally: two graphs may hold the same value without
/// colliding, and a ULID needs no persisted counter to survive a restart. Behind a seam so a test can
/// make uid generation deterministic while production mints a fresh value.
pub trait UidGenerator: Send + Sync {
    fn next_uid(&self) -> ObjectUid;
}

/// A process-wide ULID source: one random identifier per allocation.
pub struct UlidGenerator;

impl UidGenerator for UlidGenerator {
    fn next_uid(&self) -> ObjectUid {
        ObjectUid::new(Ulid::new())
    }
}

/// Mints the sequence that suffixes derived Activity, Fiber, and Job names.
///
/// A name suffix must not be reused after a restart, so the generator is raised to the projection's
/// high-water before any worker runs. The log remains the source of truth; this only tracks the current
/// allocation window.
pub trait NameSequenceGenerator: Send + Sync {
    fn next_sequence(&self) -> u64;

    fn set_if_higher(&self, sequence: u64);
}

/// A process-wide monotonic counter: consecutive generated-name suffixes, one per allocation.
#[derive(Default)]
pub struct AtomicNameSequenceGenerator {
    next: AtomicU64,
}

impl NameSequenceGenerator for AtomicNameSequenceGenerator {
    fn next_sequence(&self) -> u64 {
        self.next.fetch_add(1, Ordering::Relaxed) + 1
    }

    fn set_if_higher(&self, sequence: u64) {
        self.next.fetch_max(sequence, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_name_sequences_advance_and_never_lower() {
        let generator = AtomicNameSequenceGenerator::default();

        assert_eq!(generator.next_sequence(), 1);
        generator.set_if_higher(7);
        assert_eq!(generator.next_sequence(), 8);
        generator.set_if_higher(3);
        assert_eq!(generator.next_sequence(), 9);
    }
}
