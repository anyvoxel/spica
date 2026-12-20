/// What "now" is, behind a seam so timer deadlines are decided the same way in a test as in production.
pub trait Clock: Send + Sync {
    /// Unix seconds.
    fn now(&self) -> i64;
}
