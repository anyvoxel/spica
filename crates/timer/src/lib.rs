//! A generic, in-memory timer: callbacks run once their deadline arrives, on a [`Clock`] the caller
//! supplies.
//!
//! The timer does not persist its schedule. A caller that must survive a restart keeps the deadline on the
//! durable row that produced it and re-registers the callback when the object is reconciled again.

mod clock;
mod timer;

pub use self::clock::Clock;
pub use self::timer::Timer;
