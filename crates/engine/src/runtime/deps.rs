use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::mpsc;
use uuid::Uuid;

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
            ids: Arc::new(UuidIdGenerator),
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
/// Behind a seam because it is the one input a reconcile cannot derive: the same reconcile run twice must
/// be free to mint the same uid in a test and a different one in production.
pub trait IdGenerator: Send + Sync {
    fn next_uid(&self) -> ObjectUid;
}

/// Random v4 uuids: two engines can mint at once without coordinating, and a uid says nothing about where
/// or when the object was born.
pub struct UuidIdGenerator;

impl IdGenerator for UuidIdGenerator {
    fn next_uid(&self) -> ObjectUid {
        ObjectUid::new(Uuid::new_v4().to_string())
    }
}
