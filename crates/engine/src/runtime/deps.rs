use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::mpsc;

use spica_protocol::ObjectUid;
use spica_storage::Storage;
use spica_timer::Timer;

pub use spica_timer::Clock;

use crate::request::Request;

/// The ambient inputs a reconcile needs, so a dispatcher's signature does not grow one parameter per
/// dependency as the engine gains them. Cheap to copy: it is a bag of handles.
#[derive(Clone)]
pub struct Deps {
    pub(crate) storage: Arc<dyn Storage>,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) ids: Arc<dyn IdGenerator>,
    pub(crate) timer: Arc<Timer>,
    pub(crate) request_sender: Option<mpsc::UnboundedSender<Request>>,
}

impl Deps {
    pub(crate) fn new(storage: Arc<dyn Storage>) -> Self {
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        Self {
            storage,
            clock: Arc::clone(&clock),
            ids: Arc::new(SequenceIdGenerator::default()),
            timer: Arc::new(Timer::new(clock)),
            request_sender: None,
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
/// A uid is unique within one execution graph, not globally: the address it appears in is always
/// `{execution}.{uid}`, so two graphs may hold the same number. That keeps partition routing a pure function
/// of the execution name — every object of one execution lands on the same partition, and no key carries a
/// partition bit. Merging partitions pauses allocation and takes the highest high-water of the sources;
/// importing a snapshot replays [`set_if_higher`](IdGenerator::set_if_higher) over its keys before serving.
///
/// Behind a seam because it is the one input a reconcile cannot derive: the same reconcile run twice must
/// be free to mint the same uid in a test and a different one in production.
pub trait IdGenerator: Send + Sync {
    fn next_uid(&self) -> ObjectUid;

    /// Never allocate at or below `uid` again. A restart calls this with the projection's high-water before
    /// any worker runs, so a uid an earlier incarnation of the engine used is not handed out twice.
    fn set_if_higher(&self, uid: ObjectUid);
}

/// A process-wide monotonic counter: consecutive uids, one per allocation.
///
/// Consecutive rather than random because the uid is also the suffix of a derived Activity or frame name,
/// and a name made of unrelated digits and letters is unreadable when it shows up in a log or a test. The
/// counter is not the source of truth: the log is, and [`set_if_higher`](IdGenerator::set_if_higher) is
/// how a restart catches up with it.
#[derive(Default)]
pub struct SequenceIdGenerator {
    next: AtomicU64,
}

impl IdGenerator for SequenceIdGenerator {
    fn next_uid(&self) -> ObjectUid {
        ObjectUid::new(self.next.fetch_add(1, Ordering::Relaxed) + 1)
    }

    fn set_if_higher(&self, uid: ObjectUid) {
        self.next.fetch_max(uid.as_u64(), Ordering::Relaxed);
    }
}
