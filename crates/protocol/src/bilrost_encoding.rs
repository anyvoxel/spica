use bilrost::DecodeErrorKind;
use bilrost::encoding::{EmptyState, ForOverwrite, Proxiable};
use serde_json::Value;

use crate::object::{ObjectKind, ObjectKindMarker, ObjectName, ObjectRef, ObjectUid, RawObjectRef};
use crate::stop::TerminationCode;

pub struct JsonValueEncoding;
pub struct JsonValueTag;

impl Proxiable<JsonValueTag> for Value {
    type Proxy = Vec<u8>;

    fn encode_proxy(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a JSON value encodes")
    }

    fn decode_proxy(&mut self, proxy: Vec<u8>) -> Result<(), DecodeErrorKind> {
        *self = serde_json::from_slice(&proxy).map_err(|_| DecodeErrorKind::InvalidValue)?;
        Ok(())
    }
}

impl ForOverwrite<JsonValueEncoding, Value> for () {
    fn for_overwrite() -> Value {
        Value::Null
    }
}

impl EmptyState<JsonValueEncoding, Value> for () {
    fn empty() -> Value {
        Value::Null
    }

    fn is_empty(value: &Value) -> bool {
        value.is_null()
    }

    fn clear(value: &mut Value) {
        *value = Value::Null;
    }
}

bilrost::encoding_implemented_via_value_encoding!(JsonValueEncoding);
bilrost::delegate_proxied_encoding!(
    use encoding (bilrost::encoding::PlainBytes)
    to encode proxied type (Value) using proxy tag (JsonValueTag)
    with encoding (JsonValueEncoding)
    including schema
);

impl Proxiable for ObjectName {
    type Proxy = String;

    fn encode_proxy(&self) -> String {
        self.to_string()
    }

    fn decode_proxy(&mut self, proxy: String) -> Result<(), DecodeErrorKind> {
        *self = proxy.parse().map_err(|_| DecodeErrorKind::InvalidValue)?;
        Ok(())
    }
}

impl ForOverwrite<(), ObjectName> for () {
    fn for_overwrite() -> ObjectName {
        ObjectName::default()
    }
}

impl EmptyState<(), ObjectName> for () {
    fn empty() -> ObjectName {
        ObjectName::default()
    }

    fn is_empty(value: &ObjectName) -> bool {
        *value == ObjectName::default()
    }

    fn clear(value: &mut ObjectName) {
        *value = ObjectName::default();
    }
}

bilrost::delegate_proxied_encoding!(
    use encoding (bilrost::encoding::General)
    to encode proxied type (ObjectName)
    with general encodings
    including schema
);

impl Proxiable for ObjectUid {
    type Proxy = Vec<u8>;

    fn encode_proxy(&self) -> Vec<u8> {
        self.as_ulid().to_bytes().to_vec()
    }

    fn decode_proxy(&mut self, proxy: Vec<u8>) -> Result<(), DecodeErrorKind> {
        let bytes: [u8; 16] = proxy
            .try_into()
            .map_err(|_| DecodeErrorKind::InvalidValue)?;
        *self = ObjectUid::new(ulid::Ulid::from_bytes(bytes));
        Ok(())
    }
}

impl ForOverwrite<(), ObjectUid> for () {
    fn for_overwrite() -> ObjectUid {
        ObjectUid::default()
    }
}

impl EmptyState<(), ObjectUid> for () {
    fn empty() -> ObjectUid {
        ObjectUid::default()
    }

    fn is_empty(value: &ObjectUid) -> bool {
        *value == ObjectUid::default()
    }

    fn clear(value: &mut ObjectUid) {
        *value = ObjectUid::default();
    }
}

bilrost::delegate_proxied_encoding!(
    use encoding (bilrost::encoding::PlainBytes)
    to encode proxied type (ObjectUid)
    with general encodings
    including schema
);

fn kind_to_code(kind: ObjectKind) -> u32 {
    match kind {
        ObjectKind::Flow => 0,
        ObjectKind::FlowVersion => 1,
        ObjectKind::Execution => 2,
        ObjectKind::Fiber => 3,
        ObjectKind::Activity => 4,
        ObjectKind::Job => 5,
    }
}

fn kind_from_code(code: u32) -> Result<ObjectKind, DecodeErrorKind> {
    match code {
        0 => Ok(ObjectKind::Flow),
        1 => Ok(ObjectKind::FlowVersion),
        2 => Ok(ObjectKind::Execution),
        3 => Ok(ObjectKind::Fiber),
        4 => Ok(ObjectKind::Activity),
        5 => Ok(ObjectKind::Job),
        _ => Err(DecodeErrorKind::InvalidValue),
    }
}

impl Proxiable for ObjectKind {
    type Proxy = u32;

    fn encode_proxy(&self) -> u32 {
        kind_to_code(*self)
    }

    fn decode_proxy(&mut self, proxy: u32) -> Result<(), DecodeErrorKind> {
        *self = kind_from_code(proxy)?;
        Ok(())
    }
}

impl ForOverwrite<(), ObjectKind> for () {
    fn for_overwrite() -> ObjectKind {
        ObjectKind::Flow
    }
}

impl EmptyState<(), ObjectKind> for () {
    fn empty() -> ObjectKind {
        ObjectKind::Flow
    }

    fn is_empty(value: &ObjectKind) -> bool {
        *value == ObjectKind::Flow
    }

    fn clear(value: &mut ObjectKind) {
        *value = ObjectKind::Flow;
    }
}

bilrost::delegate_proxied_encoding!(
    use encoding (bilrost::encoding::Varint)
    to encode proxied type (ObjectKind)
    with general encodings
    including schema
);

fn termination_code_to_code(code: TerminationCode) -> u32 {
    match code {
        TerminationCode::Timeout => 0,
        TerminationCode::Inconsistent => 1,
        TerminationCode::Cleanup => 2,
    }
}

fn termination_code_from_code(code: u32) -> Result<TerminationCode, DecodeErrorKind> {
    match code {
        0 => Ok(TerminationCode::Timeout),
        1 => Ok(TerminationCode::Inconsistent),
        2 => Ok(TerminationCode::Cleanup),
        _ => Err(DecodeErrorKind::InvalidValue),
    }
}

impl Proxiable for TerminationCode {
    type Proxy = u32;

    fn encode_proxy(&self) -> u32 {
        termination_code_to_code(*self)
    }

    fn decode_proxy(&mut self, proxy: u32) -> Result<(), DecodeErrorKind> {
        *self = termination_code_from_code(proxy)?;
        Ok(())
    }
}

impl ForOverwrite<(), TerminationCode> for () {
    fn for_overwrite() -> TerminationCode {
        TerminationCode::Timeout
    }
}

impl EmptyState<(), TerminationCode> for () {
    fn empty() -> TerminationCode {
        TerminationCode::Timeout
    }

    fn is_empty(value: &TerminationCode) -> bool {
        *value == TerminationCode::Timeout
    }

    fn clear(value: &mut TerminationCode) {
        *value = TerminationCode::Timeout;
    }
}

bilrost::delegate_proxied_encoding!(
    use encoding (bilrost::encoding::Varint)
    to encode proxied type (TerminationCode)
    with general encodings
    including schema
);

impl<K: ObjectKindMarker> Proxiable for ObjectRef<K> {
    type Proxy = RawObjectRef;

    fn encode_proxy(&self) -> RawObjectRef {
        self.clone().into_raw()
    }

    fn decode_proxy(&mut self, proxy: RawObjectRef) -> Result<(), DecodeErrorKind> {
        *self = ObjectRef::try_from(proxy).map_err(|_| DecodeErrorKind::InvalidValue)?;
        Ok(())
    }
}

impl<K: ObjectKindMarker> ForOverwrite<(), ObjectRef<K>> for () {
    fn for_overwrite() -> ObjectRef<K> {
        ObjectRef::default()
    }
}

impl<K: ObjectKindMarker> EmptyState<(), ObjectRef<K>> for () {
    fn empty() -> ObjectRef<K> {
        ObjectRef::default()
    }

    fn is_empty(value: &ObjectRef<K>) -> bool {
        *value == ObjectRef::default()
    }

    fn clear(value: &mut ObjectRef<K>) {
        *value = ObjectRef::default();
    }
}

bilrost::delegate_proxied_encoding!(
    use encoding (bilrost::encoding::MessageEncoding)
    to encode proxied type (ObjectRef<K>)
    with general encodings
    including schema
    with generics (K: ObjectKindMarker)
);
