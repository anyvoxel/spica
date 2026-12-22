//! The log's contract: append records at consecutive LSNs, then read them by LSN.
//!
//! The crate owns only log types. Engine and protocol types stay above it, so a backend can move behind
//! a process boundary without carrying domain definitions with it.

use std::fmt;

use async_trait::async_trait;
use bytes::Bytes;
use thiserror::Error;

/// A position in the log. Zero names nothing, and positions count from one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Lsn(u64);

impl Lsn {
    pub const INVALID: Self = Self(0);
    pub const OLDEST: Self = Self(1);

    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn as_u64(self) -> u64 {
        self.0
    }

    pub const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }

    pub const fn prev(self) -> Self {
        Self(self.0.saturating_sub(1))
    }
}

impl From<u64> for Lsn {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

impl From<Lsn> for u64 {
    fn from(value: Lsn) -> Self {
        value.0
    }
}

impl fmt::Display for Lsn {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// The inclusive range one atomic append occupied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LsnRange {
    first: Lsn,
    last: Lsn,
}

impl LsnRange {
    pub const fn new(first: Lsn, last: Lsn) -> Self {
        Self { first, last }
    }

    pub const fn first(self) -> Lsn {
        self.first
    }

    pub const fn last(self) -> Lsn {
        self.last
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordHeader {
    pub key: String,
    pub value: Bytes,
}

/// One opaque entry in the log. Metadata belongs in headers so domain types stay outside this crate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub created_at: i64,
    pub headers: Vec<RecordHeader>,
    pub payload: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogEntry {
    pub lsn: Lsn,
    pub record: Record,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TailState {
    /// The first LSN not yet written.
    Open(Lsn),
    // TODO: support sealed logs when segments can be closed independently of the stream.
}

/// Where a read stream stops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadEnd {
    Inclusive(Lsn),
    Tail,
}

#[derive(Debug, Error)]
pub enum LogError {
    #[error("the log is unavailable: {0}")]
    Unavailable(String),
    #[error("the log request is invalid: {0}")]
    InvalidRequest(String),
    #[error("the log is corrupt: {0}")]
    Corrupt(String),
}

/// The append-only, ordered log stream: the single source of truth.
#[async_trait]
pub trait LogStream: Send + Sync {
    /// Atomically append `records` at consecutive LSNs. An empty batch is rejected.
    async fn append_batch(&self, records: Vec<Record>) -> Result<LsnRange, LogError>;

    async fn find_tail(&self) -> Result<TailState, LogError>;

    /// Read from `from` through `end`. A [`ReadEnd::Tail`] stream waits for later appends.
    async fn read_stream(
        &self,
        from: Lsn,
        end: ReadEnd,
    ) -> Result<Box<dyn LogReadStream>, LogError>;
}

#[async_trait]
pub trait LogReadStream: Send {
    /// The next entry, or `None` once a bounded stream has passed its end.
    async fn next(&mut self) -> Result<Option<LogEntry>, LogError>;
}
