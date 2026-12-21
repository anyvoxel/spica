//! A durable [`LogStream`] on RocksDB: every entry is one key, and an append returns only after its entry
//! is on disk.

use std::path::Path;
use std::sync::Mutex;

use async_trait::async_trait;
use rocksdb::{ColumnFamily, DB, IteratorMode, Options, WriteOptions};
use tracing::info;

use spica_logstream::LogStream;
use spica_protocol::{Batch, ExecutionError};

/// Entries, keyed by the position in big-endian so that byte order is position order and the last entry is
/// a seek away.
const ENTRIES: &str = "entries";
/// The stream's own bookkeeping, kept apart from the entries so a scan never meets a non-entry key.
const META: &str = "meta";
const FORMAT_VERSION_KEY: &[u8] = b"format_version";
/// Bumped whenever an existing directory would be misread by the code that opens it. Format 4 stores the
/// compiled state machine on FlowVersion and compiled state paths, definitions, and scope entry paths on
/// Activity and Fiber rows.
const FORMAT_VERSION: u64 = 4;

/// A stream kept in one RocksDB directory. Opening it again resumes numbering where the last append left
/// off; nothing outside the database is trusted to remember that.
pub struct RocksDbLogStream {
    db: DB,
    /// The position the last append landed at. It is guarded by the same lock that holds the write, so two
    /// appends can never be assigned the same position.
    last: Mutex<u64>,
}

impl RocksDbLogStream {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ExecutionError> {
        let path = path.as_ref();
        let mut options = Options::default();
        options.create_if_missing(true);
        options.create_missing_column_families(true);
        let db = DB::open_cf(&options, path, [ENTRIES, META]).map_err(|error| {
            ExecutionError::Log(format!("opening the log at {}: {error}", path.display()))
        })?;
        // The database is wrapped before it is checked, so the format marker and the last position are
        // answered by the stream the caller gets — a failed check drops it and the directory it holds open.
        let stream = Self {
            db,
            last: Mutex::new(0),
        };
        stream.check_format(path)?;
        let last = stream.last_position()?;
        *stream
            .last
            .lock()
            .expect("the append lock is never poisoned") = last;
        info!(last, path = %path.display(), "opened the log");
        Ok(stream)
    }

    /// One column family this stream opened with; every one it names exists after [`open`](Self::open).
    fn cf(&self, name: &str) -> &ColumnFamily {
        self.db
            .cf_handle(name)
            .expect("the log opens every column family it names")
    }

    /// Refuse a directory written in a format this build does not read, and stamp a new one before its first
    /// entry so an older build refuses the data instead of misreading it.
    fn check_format(&self, path: &Path) -> Result<(), ExecutionError> {
        let meta = self.cf(META);
        let refuse = |detail: String| {
            ExecutionError::Log(format!(
                "the log at {} was not written in format {FORMAT_VERSION}: {detail}",
                path.display()
            ))
        };
        let Some(stored) = self
            .db
            .get_cf(meta, FORMAT_VERSION_KEY)
            .map_err(|error| refuse(format!("reading the format marker: {error}")))?
        else {
            self.db
                .put_cf(meta, FORMAT_VERSION_KEY, FORMAT_VERSION.to_be_bytes())
                .map_err(|error| refuse(format!("writing the format marker: {error}")))?;
            return Ok(());
        };
        let stored = u64::from_be_bytes(
            stored
                .as_slice()
                .try_into()
                .map_err(|_| refuse("the format marker is not a version number".to_string()))?,
        );
        if stored != FORMAT_VERSION {
            return Err(refuse(format!("it holds format {stored}")));
        }
        Ok(())
    }

    /// The position of the highest entry, or 0 for a stream that has not been appended to.
    fn last_position(&self) -> Result<u64, ExecutionError> {
        let unavailable =
            |error: rocksdb::Error| ExecutionError::Log(format!("seeking the last entry: {error}"));
        let Some(entry) = self
            .db
            .iterator_cf(self.cf(ENTRIES), IteratorMode::End)
            .next()
        else {
            return Ok(0);
        };
        let (key, _) = entry.map_err(unavailable)?;
        Ok(u64::from_be_bytes(key.as_ref().try_into().map_err(
            |_| ExecutionError::Log("the last entry's key is not a position".to_string()),
        )?))
    }
}

#[async_trait]
impl LogStream for RocksDbLogStream {
    async fn append(&self, batch: &Batch) -> Result<u64, ExecutionError> {
        let bytes = serde_json::to_vec(batch)
            .map_err(|error| ExecutionError::Log(format!("encoding an entry: {error}")))?;
        // Holding the lock until the write returns is what pairs the position with the entry written under
        // it; the sync flag is what lets the returned position be treated as a durability promise.
        let mut last = self.last.lock().expect("the append lock is never poisoned");
        let position = *last + 1;
        let mut write = WriteOptions::default();
        write.set_sync(true);
        self.db
            .put_cf_opt(self.cf(ENTRIES), position.to_be_bytes(), bytes, &write)
            .map_err(|error| ExecutionError::Log(format!("appending entry {position}: {error}")))?;
        *last = position;
        Ok(position)
    }

    async fn stream_read(&self, position: u64) -> Result<Option<(u64, Batch)>, ExecutionError> {
        // Positions count from 1, so 0 names nothing.
        if position == 0 {
            return Ok(None);
        }
        let Some(bytes) = self
            .db
            .get_cf(self.cf(ENTRIES), position.to_be_bytes())
            .map_err(|error| ExecutionError::Log(format!("reading entry {position}: {error}")))?
        else {
            return Ok(None);
        };
        let batch = serde_json::from_slice(&bytes)
            .map_err(|error| ExecutionError::Log(format!("decoding entry {position}: {error}")))?;
        Ok(Some((position, batch)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use spica_protocol::{
        ChangeKind, Event, Execution, ExecutionSpec, ExecutionState, ExecutionStatus, ObjectKey,
        ObjectKind, ObjectMeta, ObjectName, ObjectRef, ObjectUid,
    };

    fn batch(name: &str) -> Batch {
        Batch::new(vec![Event {
            kind: ChangeKind::Created,
            object: Execution {
                meta: ObjectMeta::new(
                    ObjectKey::new(
                        ObjectKind::Execution,
                        ObjectName::new(name).expect("the fixture name is valid"),
                    ),
                    ObjectUid::new(name.bytes().map(u64::from).sum()),
                    100,
                ),
                spec: ExecutionSpec {
                    flow_version: ObjectRef {
                        kind: ObjectKind::FlowVersion,
                        name: ObjectName::new("f").expect("the fixture name is valid"),
                        uid: ObjectUid::new(1),
                    },
                    input: serde_json::json!({}),
                    stop: None,
                },
                status: ExecutionStatus {
                    state: ExecutionState::Running,
                },
            }
            .into(),
        }])
    }

    /// Reopening must continue the numbering, not restart it: a restart that reused positions would
    /// overwrite history.
    #[tokio::test]
    async fn reopening_continues_where_the_last_append_left_off() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let stream = RocksDbLogStream::open(dir.path()).expect("the log opens");
        assert_eq!(
            stream
                .append(&batch("run-1"))
                .await
                .expect("the append succeeds"),
            1
        );
        assert_eq!(
            stream
                .append(&batch("run-2"))
                .await
                .expect("the append succeeds"),
            2
        );
        drop(stream);

        let stream = RocksDbLogStream::open(dir.path()).expect("the log reopens");
        assert_eq!(
            stream
                .append(&batch("run-3"))
                .await
                .expect("the append succeeds"),
            3
        );
        let (position, read) = stream
            .stream_read(1)
            .await
            .expect("the read succeeds")
            .expect("the first entry is there");
        assert_eq!(position, 1);
        assert_eq!(read, batch("run-1"));
        assert!(
            stream
                .stream_read(0)
                .await
                .expect("the read succeeds")
                .is_none()
        );
        assert!(
            stream
                .stream_read(4)
                .await
                .expect("the read succeeds")
                .is_none()
        );
    }

    /// A position has to name exactly one entry, so concurrent writers must never be handed the same one.
    #[tokio::test]
    async fn concurrent_appends_get_distinct_positions() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let stream = RocksDbLogStream::open(dir.path()).expect("the log opens");

        let positions = std::thread::scope(|scope| {
            let threads: Vec<_> = (0..8)
                .map(|i| {
                    let stream = &stream;
                    scope.spawn(move || {
                        let runtime = tokio::runtime::Builder::new_current_thread()
                            .build()
                            .expect("a runtime can be built");
                        runtime
                            .block_on(stream.append(&batch(&format!("run-{i}"))))
                            .expect("the append succeeds")
                    })
                })
                .collect();
            threads
                .into_iter()
                .map(|thread| thread.join().expect("the writer does not panic"))
                .collect::<Vec<u64>>()
        });
        let mut positions = positions;
        positions.sort_unstable();
        assert_eq!(positions, (1..=8).collect::<Vec<_>>());
    }

    /// A directory written in another format must be refused rather than misread.
    #[tokio::test]
    async fn a_directory_from_another_format_is_refused() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let stream = RocksDbLogStream::open(dir.path()).expect("the log opens");
        drop(stream);

        let mut options = Options::default();
        options.create_if_missing(true);
        options.create_missing_column_families(true);
        let db = DB::open_cf(&options, dir.path(), [ENTRIES, META]).expect("the database opens");
        let meta = db.cf_handle(META).expect("the meta column family exists");
        db.put_cf(meta, FORMAT_VERSION_KEY, 99_u64.to_be_bytes())
            .expect("the marker is written");
        drop(db);

        let Err(error) = RocksDbLogStream::open(dir.path()) else {
            panic!("the format is refused");
        };
        assert!(
            matches!(error, ExecutionError::Log(_)),
            "the refusal is an unavailable log"
        );
    }
}
