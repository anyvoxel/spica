/// What an external caller asks the engine for.
///
/// §5.3 item 2 keeps requests off the log — a request is an intent, and what becomes durable is the change
/// it produces — but not out of the chain: it enters at the informer, exactly where a change does, so the
/// reconcilers decide what answers it rather than a caller naming the work itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request {
    /// Ask for a counter named `name` that counts up to `max`.
    CreateCounter { name: String, max: u64 },
}
