//! A durable [`LogStream`] on RocksDB: records are keyed by LSN, and one batch lands in one write.

use std::path::Path;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use rocksdb::{ColumnFamily, DB, IteratorMode, Options, WriteBatch, WriteOptions};
use tokio::sync::watch;
use tracing::info;

use spica_logstream::{
    LogEntry, LogError, LogReadStream, LogStream, Lsn, LsnRange, ReadEnd, Record, RecordHeader,
    TailState,
};

const ENTRIES: &str = "entries";

pub struct RocksDbLogStream {
    db: Arc<DB>,
    /// The highest committed LSN. Holding this lock across allocation and the write keeps concurrent
    /// batches from interleaving their ranges.
    last: Mutex<Lsn>,
    /// The first LSN not yet written. Readers watch it instead of polling.
    tail: watch::Sender<Lsn>,
}

impl RocksDbLogStream {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, LogError> {
        let path = path.as_ref();
        let mut options = Options::default();
        options.create_if_missing(true);
        options.create_missing_column_families(true);
        let db = DB::open_cf(&options, path, [ENTRIES]).map_err(|error| {
            LogError::Unavailable(format!("opening {}: {error}", path.display()))
        })?;
        let last = last_lsn(&db)?;
        let (tail, _) = watch::channel(last.next());
        info!(last = last.as_u64(), path = %path.display(), "opened the log");
        Ok(Self {
            db: Arc::new(db),
            last: Mutex::new(last),
            tail,
        })
    }
}

// TODO：不要是自由函数，修改为 RocksDbLogStream 的方法？
fn cf(db: &DB) -> &ColumnFamily {
    db.cf_handle(ENTRIES)
        .expect("the log opens every column family it names")
}

// TODO：不要是自由函数，修改为 RocksDbLogStream 的方法？
fn last_lsn(db: &DB) -> Result<Lsn, LogError> {
    let Some(entry) = db.iterator_cf(cf(db), IteratorMode::End).next() else {
        return Ok(Lsn::INVALID);
    };
    let (key, _) =
        entry.map_err(|error| LogError::Unavailable(format!("seeking the tail: {error}")))?;
    let value = u64::from_be_bytes(
        key.as_ref()
            .try_into()
            .map_err(|_| LogError::Corrupt("an entry key is not an LSN".to_string()))?,
    );
    Ok(Lsn::new(value))
}

#[derive(Clone, PartialEq, prost::Message)]
struct StoredHeader {
    #[prost(string, tag = "1")]
    key: String,
    #[prost(bytes = "vec", tag = "2")]
    value: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct StoredRecord {
    #[prost(int64, tag = "1")]
    created_at: i64,
    #[prost(message, repeated, tag = "2")]
    headers: Vec<StoredHeader>,
    #[prost(bytes = "vec", tag = "3")]
    payload: Vec<u8>,
}

impl From<Record> for StoredRecord {
    fn from(record: Record) -> Self {
        Self {
            created_at: record.created_at,
            headers: record
                .headers
                .into_iter()
                .map(|header| StoredHeader {
                    key: header.key,
                    value: header.value.to_vec(),
                })
                .collect(),
            payload: record.payload.to_vec(),
        }
    }
}

impl From<StoredRecord> for Record {
    fn from(record: StoredRecord) -> Self {
        Self {
            created_at: record.created_at,
            headers: record
                .headers
                .into_iter()
                .map(|header| RecordHeader {
                    key: header.key,
                    value: Bytes::from(header.value),
                })
                .collect(),
            payload: Bytes::from(record.payload),
        }
    }
}

#[async_trait]
impl LogStream for RocksDbLogStream {
    async fn append_batch(&self, records: Vec<Record>) -> Result<LsnRange, LogError> {
        if records.is_empty() {
            return Err(LogError::InvalidRequest(
                "an empty batch cannot be appended".to_string(),
            ));
        }
        let encoded = records
            .into_iter()
            .map(|record| prost::Message::encode_to_vec(&StoredRecord::from(record)))
            .collect::<Vec<_>>();

        let mut last = self.last.lock().expect("the append lock is never poisoned");
        let first = last.as_u64().checked_add(1).ok_or_else(|| {
            LogError::InvalidRequest("the log has reached its last LSN".to_string())
        })?;
        let count = u64::try_from(encoded.len())
            .map_err(|_| LogError::InvalidRequest("the batch is too large".to_string()))?;
        let final_value = first.checked_add(count - 1).ok_or_else(|| {
            LogError::InvalidRequest("the batch exceeds the LSN space".to_string())
        })?;

        let mut batch = WriteBatch::default();
        for (offset, bytes) in (first..=final_value).zip(encoded) {
            batch.put_cf(cf(&self.db), offset.to_be_bytes(), bytes);
        }
        let mut write_options = WriteOptions::default();
        write_options.set_sync(true);
        self.db.write_opt(batch, &write_options).map_err(|error| {
            LogError::Unavailable(format!("appending LSNs {first}..={final_value}: {error}"))
        })?;

        let end = Lsn::new(final_value);
        *last = end;
        self.tail.send_replace(end.next());
        Ok(LsnRange::new(Lsn::new(first), end))
    }

    async fn find_tail(&self) -> Result<TailState, LogError> {
        Ok(TailState::Open(*self.tail.borrow()))
    }

    async fn read_stream(
        &self,
        from: Lsn,
        end: ReadEnd,
    ) -> Result<Box<dyn LogReadStream>, LogError> {
        if from == Lsn::INVALID {
            return Err(LogError::InvalidRequest(
                "a read cannot start at LSN 0".to_string(),
            ));
        }
        Ok(Box::new(RocksDbLogReadStream {
            db: Arc::clone(&self.db),
            next: from,
            end,
            tail: self.tail.subscribe(),
        }))
    }
}

struct RocksDbLogReadStream {
    db: Arc<DB>,
    next: Lsn,
    end: ReadEnd,
    tail: watch::Receiver<Lsn>,
}

#[async_trait]
impl LogReadStream for RocksDbLogReadStream {
    async fn next(&mut self) -> Result<Option<LogEntry>, LogError> {
        loop {
            if let ReadEnd::Inclusive(end) = self.end
                && self.next > end
            {
                return Ok(None);
            }

            // Snapshot the tail before reading the entry. A batch commits before the tail advances, so a
            // tail past `next` guarantees the entry is visible; reading first and checking the tail after
            // could miss a batch committed in between and report a false corruption.
            let written = self.next < *self.tail.borrow();
            if !written {
                match self.end {
                    ReadEnd::Inclusive(_) => return Ok(None),
                    ReadEnd::Tail => {
                        if self.tail.changed().await.is_err() {
                            return Err(LogError::Unavailable(
                                "the log closed while a reader was following its tail".to_string(),
                            ));
                        }
                        continue;
                    }
                }
            }
            let bytes = self
                .db
                .get_cf(cf(&self.db), self.next.as_u64().to_be_bytes())
                .map_err(|error| {
                    LogError::Unavailable(format!("reading LSN {}: {error}", self.next))
                })?
                .ok_or_else(|| {
                    LogError::Corrupt(format!(
                        "LSN {} is below the tail but has no entry",
                        self.next
                    ))
                })?;
            let stored =
                <StoredRecord as prost::Message>::decode(bytes.as_slice()).map_err(|error| {
                    LogError::Corrupt(format!("decoding LSN {}: {error}", self.next))
                })?;
            let entry = LogEntry {
                lsn: self.next,
                record: stored.into(),
            };
            self.next = self.next.next();
            return Ok(Some(entry));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(payload: &str) -> Record {
        Record {
            created_at: 42,
            headers: vec![RecordHeader {
                key: "spica.test".to_string(),
                value: Bytes::from_static(b"value"),
            }],
            payload: Bytes::copy_from_slice(payload.as_bytes()),
        }
    }

    async fn read_bounded(stream: &RocksDbLogStream, from: Lsn, to: Lsn) -> Vec<LogEntry> {
        let mut reader = stream
            .read_stream(from, ReadEnd::Inclusive(to))
            .await
            .expect("the read opens");
        let mut entries = Vec::new();
        while let Some(entry) = reader.next().await.expect("the read succeeds") {
            entries.push(entry);
        }
        entries
    }

    #[tokio::test]
    async fn reopening_continues_where_the_last_append_left_off() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let stream = RocksDbLogStream::open(dir.path()).expect("the log opens");
        assert_eq!(
            stream.find_tail().await.expect("the tail reads"),
            TailState::Open(Lsn::OLDEST)
        );
        let first = stream
            .append_batch(vec![record("a"), record("b")])
            .await
            .expect("the append succeeds");
        assert_eq!(first, LsnRange::new(Lsn::new(1), Lsn::new(2)));
        let second = stream
            .append_batch(vec![record("c")])
            .await
            .expect("the append succeeds");
        assert_eq!(second, LsnRange::new(Lsn::new(3), Lsn::new(3)));
        drop(stream);

        let stream = RocksDbLogStream::open(dir.path()).expect("the log reopens");
        assert_eq!(
            stream.find_tail().await.expect("the tail reads"),
            TailState::Open(Lsn::new(4))
        );
        assert_eq!(
            stream
                .append_batch(vec![record("d")])
                .await
                .expect("the append succeeds"),
            LsnRange::new(Lsn::new(4), Lsn::new(4))
        );
        let entries = read_bounded(&stream, Lsn::OLDEST, Lsn::new(4)).await;
        assert_eq!(entries.len(), 4);
        assert_eq!(entries[0].lsn, Lsn::new(1));
        assert_eq!(entries[0].record, record("a"));
        assert_eq!(entries[3].record, record("d"));
    }

    #[tokio::test]
    async fn bounded_reads_stop_at_the_requested_end() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let stream = RocksDbLogStream::open(dir.path()).expect("the log opens");
        stream
            .append_batch(vec![record("a"), record("b"), record("c")])
            .await
            .expect("the append succeeds");

        let entries = read_bounded(&stream, Lsn::new(2), Lsn::new(2)).await;
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].lsn, Lsn::new(2));
        assert!(
            read_bounded(&stream, Lsn::new(4), Lsn::new(5))
                .await
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_tailing_reader_waits_for_a_subsequent_append() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let stream = Arc::new(RocksDbLogStream::open(dir.path()).expect("the log opens"));
        let mut reader = stream
            .read_stream(Lsn::OLDEST, ReadEnd::Tail)
            .await
            .expect("the read opens");

        let writer = Arc::clone(&stream);
        let appended = tokio::spawn(async move {
            tokio::task::yield_now().await;
            writer
                .append_batch(vec![record("a"), record("b")])
                .await
                .expect("the append succeeds");
            writer
                .append_batch(vec![record("c")])
                .await
                .expect("the append succeeds");
        });
        for expected in 1..=3 {
            let entry = tokio::time::timeout(std::time::Duration::from_secs(1), reader.next())
                .await
                .expect("the reader wakes")
                .expect("the read succeeds")
                .expect("an entry is available");
            assert_eq!(entry.lsn, Lsn::new(expected));
        }
        appended.await.expect("the writer finishes");
    }

    #[tokio::test]
    async fn an_empty_batch_is_rejected() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let stream = RocksDbLogStream::open(dir.path()).expect("the log opens");
        assert!(matches!(
            stream.append_batch(Vec::new()).await,
            Err(LogError::InvalidRequest(_))
        ));
        assert_eq!(
            stream.find_tail().await.expect("the tail reads"),
            TailState::Open(Lsn::OLDEST)
        );
    }

    #[tokio::test]
    async fn concurrent_appends_get_contiguous_non_overlapping_ranges() {
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let stream = Arc::new(RocksDbLogStream::open(dir.path()).expect("the log opens"));

        let ranges = std::thread::scope(|scope| {
            let threads: Vec<_> = (0..8)
                .map(|i| {
                    let stream = Arc::clone(&stream);
                    scope.spawn(move || {
                        let runtime = tokio::runtime::Builder::new_current_thread()
                            .build()
                            .expect("a runtime can be built");
                        runtime
                            .block_on(stream.append_batch(vec![
                                record(&format!("{i}-a")),
                                record(&format!("{i}-b")),
                            ]))
                            .expect("the append succeeds")
                    })
                })
                .collect();
            threads
                .into_iter()
                .map(|thread| thread.join().expect("the writer does not panic"))
                .collect::<Vec<_>>()
        });
        let mut ranges = ranges;
        ranges.sort_by_key(|range| range.first());
        for (index, range) in ranges.iter().enumerate() {
            let first = Lsn::new(1 + index as u64 * 2);
            assert_eq!(range.first(), first);
            assert_eq!(range.last(), first.next());
        }
        assert_eq!(
            stream.find_tail().await.expect("the tail reads"),
            TailState::Open(Lsn::new(17))
        );
    }
}
