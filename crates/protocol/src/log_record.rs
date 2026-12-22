use bytes::Bytes;
use thiserror::Error;
use ulid::Ulid;

use spica_logstream::{Record, RecordHeader};

use crate::types::{Batch, Event};

pub const BATCH_ID_HEADER: &str = "spica.batch.id";
pub const BATCH_INDEX_HEADER: &str = "spica.batch.index";
pub const BATCH_COUNT_HEADER: &str = "spica.batch.count";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct BatchHeader {
    id: [u8; 16],
    index: u32,
    count: u32,
}

impl BatchHeader {
    pub const fn id(self) -> [u8; 16] {
        self.id
    }

    pub const fn index(self) -> u32 {
        self.index
    }

    pub const fn count(self) -> u32 {
        self.count
    }
}

#[derive(Debug, Error)]
pub enum LogRecordError {
    #[error("encoding an event for the log: {0}")]
    PayloadEncode(serde_json::Error),
    #[error("decoding an event from the log: {0}")]
    PayloadDecode(serde_json::Error),
    #[error("the log record is missing the {0} header")]
    MissingHeader(&'static str),
    #[error("the log record repeats the {0} header")]
    DuplicateHeader(&'static str),
    #[error("the {0} header has an invalid value")]
    InvalidHeader(&'static str),
}

impl BatchHeader {
    pub fn decode(record: &Record) -> Result<Self, LogRecordError> {
        let id: [u8; 16] = header(record, BATCH_ID_HEADER)?
            .try_into()
            .map_err(|_| LogRecordError::InvalidHeader(BATCH_ID_HEADER))?;
        let index = decode_u32(header(record, BATCH_INDEX_HEADER)?, BATCH_INDEX_HEADER)?;
        let count = decode_u32(header(record, BATCH_COUNT_HEADER)?, BATCH_COUNT_HEADER)?;
        if count == 0 || index >= count {
            return Err(LogRecordError::InvalidHeader(BATCH_COUNT_HEADER));
        }
        Ok(Self { id, index, count })
    }
}

pub fn encode_batch(batch: &Batch, created_at: i64) -> Result<Vec<Record>, LogRecordError> {
    let id = Ulid::new().to_bytes();
    let count = u32::try_from(batch.events().len())
        .map_err(|_| LogRecordError::InvalidHeader(BATCH_COUNT_HEADER))?;
    if count == 0 {
        return Err(LogRecordError::InvalidHeader(BATCH_COUNT_HEADER));
    }
    batch
        .events()
        .iter()
        .enumerate()
        .map(|(index, event)| {
            let index = u32::try_from(index)
                .map_err(|_| LogRecordError::InvalidHeader(BATCH_INDEX_HEADER))?;
            let payload = serde_json::to_vec(event)
                .map_err(LogRecordError::PayloadEncode)?
                .into();
            Ok(Record {
                created_at,
                headers: vec![
                    header_entry(BATCH_ID_HEADER, id.to_vec()),
                    header_entry(BATCH_INDEX_HEADER, index.to_be_bytes().to_vec()),
                    header_entry(BATCH_COUNT_HEADER, count.to_be_bytes().to_vec()),
                ],
                payload,
            })
        })
        .collect()
}

pub fn decode_event(record: &Record) -> Result<Event, LogRecordError> {
    serde_json::from_slice(&record.payload).map_err(LogRecordError::PayloadDecode)
}

fn header<'a>(record: &'a Record, key: &'static str) -> Result<&'a [u8], LogRecordError> {
    let mut found = None;
    for header in &record.headers {
        if header.key == key {
            if found.is_some() {
                return Err(LogRecordError::DuplicateHeader(key));
            }
            found = Some(header.value.as_ref());
        }
    }
    found.ok_or(LogRecordError::MissingHeader(key))
}

fn decode_u32(value: &[u8], key: &'static str) -> Result<u32, LogRecordError> {
    value
        .try_into()
        .map(u32::from_be_bytes)
        .map_err(|_| LogRecordError::InvalidHeader(key))
}

fn header_entry(key: &str, value: Vec<u8>) -> RecordHeader {
    RecordHeader {
        key: key.to_string(),
        value: Bytes::from(value),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::flow::{Flow, FlowKind, FlowSpec, FlowStatus};
    use crate::object::{NoOwner, Object, ObjectMeta, ObjectName, ObjectUid};
    use crate::types::ChangeKind;

    fn batch() -> Batch {
        let flow = Flow {
            meta: ObjectMeta::<FlowKind>::new(
                ObjectName::new("orders").expect("the fixture name is valid"),
                ObjectUid::from(1u128),
                100,
                NoOwner::new(),
            ),
            spec: FlowSpec {},
            status: FlowStatus { latest_version: 1 },
        };
        Batch::new(vec![
            Event::created(flow.clone()),
            Event {
                kind: ChangeKind::Modified,
                object: Object::Flow(flow),
            },
        ])
    }

    #[test]
    fn a_batch_round_trips_through_records_with_one_timestamp() {
        let original = batch();
        let records = encode_batch(&original, 42).expect("the batch encodes");

        assert_eq!(records.len(), original.events().len());
        assert!(records.iter().all(|record| record.created_at == 42));
        for (index, record) in records.iter().enumerate() {
            let header = BatchHeader::decode(record).expect("the header decodes");
            assert_eq!(header.id(), BatchHeader::decode(&records[0]).unwrap().id());
            assert_eq!(header.index(), index as u32);
            assert_eq!(header.count(), records.len() as u32);
            assert_eq!(
                decode_event(record).expect("the event decodes"),
                original.events()[index]
            );
        }
    }

    #[test]
    fn missing_or_invalid_batch_headers_are_rejected() {
        let mut records = encode_batch(&batch(), 42).expect("the batch encodes");
        records[0]
            .headers
            .retain(|header| header.key != BATCH_COUNT_HEADER);
        assert!(matches!(
            BatchHeader::decode(&records[0]),
            Err(LogRecordError::MissingHeader(BATCH_COUNT_HEADER))
        ));

        let mut records = encode_batch(&batch(), 42).expect("the batch encodes");
        records[0]
            .headers
            .iter_mut()
            .find(|header| header.key == BATCH_INDEX_HEADER)
            .expect("the index header exists")
            .value = Bytes::from_static(&[0, 0]);
        assert!(matches!(
            BatchHeader::decode(&records[0]),
            Err(LogRecordError::InvalidHeader(BATCH_INDEX_HEADER))
        ));
    }
}
