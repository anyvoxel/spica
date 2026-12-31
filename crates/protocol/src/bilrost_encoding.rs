use std::collections::BTreeMap;

use bilrost::DecodeErrorKind;
use bilrost::encoding::{EmptyState, ForOverwrite, Proxiable};
use serde_json::{Map, Value};
use spica_asl::{
    CompiledPassState, CompiledState, CompiledStateMachine, CompiledTransition, StatePath,
};

use crate::activity::{Continuation, Ending};
use crate::execution::Completion;
use crate::fiber::FiberOwner;
use crate::object::{ObjectKind, ObjectKindMarker, ObjectName, ObjectRef, ObjectUid, RawObjectRef};
use crate::stop::TerminationCode;

pub struct JsonValueEncoding;
pub struct JsonValueTag;
pub struct JsonMapEncoding;
pub struct JsonMapTag;
pub struct JsonValueListEncoding;
pub struct JsonValueListTag;
pub struct StatePathEncoding;
pub struct StatePathTag;
pub struct CompiledStateMachineEncoding;
pub struct CompiledStateMachineTag;
pub struct CompiledStateEncoding;
pub struct CompiledStateTag;
pub struct CompletionEncoding;
pub struct CompletionTag;
pub struct ContinuationEncoding;
pub struct ContinuationTag;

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
bilrost::implement_core_empty_state_rules!(JsonValueEncoding);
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

impl Proxiable for FiberOwner {
    type Proxy = RawObjectRef;

    fn encode_proxy(&self) -> RawObjectRef {
        match self {
            FiberOwner::Execution(owner) => owner.as_raw().clone(),
            FiberOwner::Activity(owner) => owner.as_raw().clone(),
        }
    }

    fn decode_proxy(&mut self, proxy: RawObjectRef) -> Result<(), DecodeErrorKind> {
        *self = match proxy.kind {
            ObjectKind::Execution => FiberOwner::Execution(
                ObjectRef::try_from(proxy).map_err(|_| DecodeErrorKind::InvalidValue)?,
            ),
            ObjectKind::Activity => FiberOwner::Activity(
                ObjectRef::try_from(proxy).map_err(|_| DecodeErrorKind::InvalidValue)?,
            ),
            _ => return Err(DecodeErrorKind::InvalidValue),
        };
        Ok(())
    }
}

impl ForOverwrite<(), FiberOwner> for () {
    fn for_overwrite() -> FiberOwner {
        FiberOwner::Execution(ObjectRef::default())
    }
}

impl EmptyState<(), FiberOwner> for () {
    fn empty() -> FiberOwner {
        FiberOwner::Execution(ObjectRef::default())
    }

    fn is_empty(value: &FiberOwner) -> bool {
        *value == FiberOwner::Execution(ObjectRef::default())
    }

    fn clear(value: &mut FiberOwner) {
        *value = FiberOwner::Execution(ObjectRef::default());
    }
}

bilrost::delegate_proxied_encoding!(
    use encoding (bilrost::encoding::MessageEncoding)
    to encode proxied type (FiberOwner)
    with general encodings
);

impl Proxiable<JsonMapTag> for Map<String, Value> {
    type Proxy = Vec<u8>;

    fn encode_proxy(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a JSON map encodes")
    }

    fn decode_proxy(&mut self, proxy: Vec<u8>) -> Result<(), DecodeErrorKind> {
        *self = serde_json::from_slice(&proxy).map_err(|_| DecodeErrorKind::InvalidValue)?;
        Ok(())
    }
}

impl ForOverwrite<JsonMapEncoding, Map<String, Value>> for () {
    fn for_overwrite() -> Map<String, Value> {
        Map::new()
    }
}

impl EmptyState<JsonMapEncoding, Map<String, Value>> for () {
    fn empty() -> Map<String, Value> {
        Map::new()
    }

    fn is_empty(value: &Map<String, Value>) -> bool {
        value.is_empty()
    }

    fn clear(value: &mut Map<String, Value>) {
        value.clear();
    }
}

bilrost::encoding_implemented_via_value_encoding!(JsonMapEncoding);
bilrost::implement_core_empty_state_rules!(JsonMapEncoding);
bilrost::delegate_proxied_encoding!(
    use encoding (bilrost::encoding::PlainBytes)
    to encode proxied type (Map<String, Value>) using proxy tag (JsonMapTag)
    with encoding (JsonMapEncoding)
    including schema
);

impl Proxiable<JsonValueListTag> for Vec<Value> {
    type Proxy = Vec<u8>;

    fn encode_proxy(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a JSON value list encodes")
    }

    fn decode_proxy(&mut self, proxy: Vec<u8>) -> Result<(), DecodeErrorKind> {
        *self = serde_json::from_slice(&proxy).map_err(|_| DecodeErrorKind::InvalidValue)?;
        Ok(())
    }
}

impl ForOverwrite<JsonValueListEncoding, Vec<Value>> for () {
    fn for_overwrite() -> Vec<Value> {
        Vec::new()
    }
}

impl EmptyState<JsonValueListEncoding, Vec<Value>> for () {
    fn empty() -> Vec<Value> {
        Vec::new()
    }

    fn is_empty(value: &Vec<Value>) -> bool {
        value.is_empty()
    }

    fn clear(value: &mut Vec<Value>) {
        value.clear();
    }
}

bilrost::encoding_implemented_via_value_encoding!(JsonValueListEncoding);
bilrost::implement_core_empty_state_rules!(JsonValueListEncoding);
bilrost::delegate_proxied_encoding!(
    use encoding (bilrost::encoding::PlainBytes)
    to encode proxied type (Vec<Value>) using proxy tag (JsonValueListTag)
    with encoding (JsonValueListEncoding)
    including schema
);

impl Proxiable<StatePathTag> for StatePath {
    type Proxy = Vec<u8>;

    fn encode_proxy(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a state path encodes")
    }

    fn decode_proxy(&mut self, proxy: Vec<u8>) -> Result<(), DecodeErrorKind> {
        *self = serde_json::from_slice(&proxy).map_err(|_| DecodeErrorKind::InvalidValue)?;
        Ok(())
    }
}

impl ForOverwrite<StatePathEncoding, StatePath> for () {
    fn for_overwrite() -> StatePath {
        StatePath::root()
    }
}

impl EmptyState<StatePathEncoding, StatePath> for () {
    fn empty() -> StatePath {
        StatePath::root()
    }

    fn is_empty(_value: &StatePath) -> bool {
        false
    }

    fn clear(value: &mut StatePath) {
        *value = StatePath::root();
    }
}

bilrost::encoding_implemented_via_value_encoding!(StatePathEncoding);
bilrost::implement_core_empty_state_rules!(StatePathEncoding);
bilrost::delegate_proxied_encoding!(
    use encoding (bilrost::encoding::PlainBytes)
    to encode proxied type (StatePath) using proxy tag (StatePathTag)
    with encoding (StatePathEncoding)
    including schema
);

impl Proxiable<CompiledStateMachineTag> for CompiledStateMachine {
    type Proxy = Vec<u8>;

    fn encode_proxy(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a compiled state machine encodes")
    }

    fn decode_proxy(&mut self, proxy: Vec<u8>) -> Result<(), DecodeErrorKind> {
        *self = serde_json::from_slice(&proxy).map_err(|_| DecodeErrorKind::InvalidValue)?;
        Ok(())
    }
}

impl ForOverwrite<CompiledStateMachineEncoding, CompiledStateMachine> for () {
    fn for_overwrite() -> CompiledStateMachine {
        CompiledStateMachine {
            start_at: StatePath::root(),
            timeout_seconds: None,
            states: BTreeMap::new(),
        }
    }
}

impl EmptyState<CompiledStateMachineEncoding, CompiledStateMachine> for () {
    fn empty() -> CompiledStateMachine {
        CompiledStateMachine {
            start_at: StatePath::root(),
            timeout_seconds: None,
            states: BTreeMap::new(),
        }
    }

    fn is_empty(value: &CompiledStateMachine) -> bool {
        value.states.is_empty()
    }

    fn clear(value: &mut CompiledStateMachine) {
        *value = CompiledStateMachine {
            start_at: StatePath::root(),
            timeout_seconds: None,
            states: BTreeMap::new(),
        };
    }
}

bilrost::encoding_implemented_via_value_encoding!(CompiledStateMachineEncoding);
bilrost::implement_core_empty_state_rules!(CompiledStateMachineEncoding);
bilrost::delegate_proxied_encoding!(
    use encoding (bilrost::encoding::PlainBytes)
    to encode proxied type (CompiledStateMachine) using proxy tag (CompiledStateMachineTag)
    with encoding (CompiledStateMachineEncoding)
    including schema
);

impl Proxiable<CompiledStateTag> for Box<CompiledState> {
    type Proxy = Vec<u8>;

    fn encode_proxy(&self) -> Vec<u8> {
        serde_json::to_vec(self.as_ref()).expect("a compiled state encodes")
    }

    fn decode_proxy(&mut self, proxy: Vec<u8>) -> Result<(), DecodeErrorKind> {
        let state: CompiledState =
            serde_json::from_slice(&proxy).map_err(|_| DecodeErrorKind::InvalidValue)?;
        **self = state;
        Ok(())
    }
}

fn overwrite_compiled_state() -> Box<CompiledState> {
    Box::new(CompiledState::Pass(CompiledPassState {
        output: None,
        assign: None,
        transition: CompiledTransition::End,
    }))
}

impl ForOverwrite<CompiledStateEncoding, Box<CompiledState>> for () {
    fn for_overwrite() -> Box<CompiledState> {
        overwrite_compiled_state()
    }
}

impl EmptyState<CompiledStateEncoding, Box<CompiledState>> for () {
    fn empty() -> Box<CompiledState> {
        overwrite_compiled_state()
    }

    fn is_empty(_value: &Box<CompiledState>) -> bool {
        false
    }

    fn clear(value: &mut Box<CompiledState>) {
        *value = overwrite_compiled_state();
    }
}

bilrost::encoding_implemented_via_value_encoding!(CompiledStateEncoding);
bilrost::implement_core_empty_state_rules!(CompiledStateEncoding);
bilrost::delegate_proxied_encoding!(
    use encoding (bilrost::encoding::PlainBytes)
    to encode proxied type (Box<CompiledState>) using proxy tag (CompiledStateTag)
    with encoding (CompiledStateEncoding)
    including schema
);

#[derive(Default, bilrost::Message)]
pub struct CompletionProxy {
    #[bilrost(oneof(1, 2))]
    value: Option<Completion>,
}

impl Proxiable<CompletionTag> for Completion {
    type Proxy = CompletionProxy;

    fn encode_proxy(&self) -> CompletionProxy {
        CompletionProxy {
            value: Some(self.clone()),
        }
    }

    fn decode_proxy(&mut self, proxy: CompletionProxy) -> Result<(), DecodeErrorKind> {
        *self = proxy.value.ok_or(DecodeErrorKind::InvalidValue)?;
        Ok(())
    }
}

impl ForOverwrite<CompletionEncoding, Completion> for () {
    fn for_overwrite() -> Completion {
        Completion::Succeeded {
            output: Value::Null,
        }
    }
}

impl EmptyState<CompletionEncoding, Completion> for () {
    fn empty() -> Completion {
        Completion::Succeeded {
            output: Value::Null,
        }
    }

    fn is_empty(_value: &Completion) -> bool {
        false
    }

    fn clear(value: &mut Completion) {
        *value = Completion::Succeeded {
            output: Value::Null,
        };
    }
}

bilrost::encoding_implemented_via_value_encoding!(CompletionEncoding);
bilrost::implement_core_empty_state_rules!(CompletionEncoding);
bilrost::delegate_proxied_encoding!(
    use encoding (bilrost::encoding::MessageEncoding)
    to encode proxied type (Completion) using proxy tag (CompletionTag)
    with encoding (CompletionEncoding)
);

#[derive(Default, bilrost::Message)]
pub struct ContinuationProxy {
    #[bilrost(oneof(1, 2))]
    value: Option<Continuation>,
}

impl Proxiable<ContinuationTag> for Continuation {
    type Proxy = ContinuationProxy;

    fn encode_proxy(&self) -> ContinuationProxy {
        ContinuationProxy {
            value: Some(self.clone()),
        }
    }

    fn decode_proxy(&mut self, proxy: ContinuationProxy) -> Result<(), DecodeErrorKind> {
        *self = proxy.value.ok_or(DecodeErrorKind::InvalidValue)?;
        Ok(())
    }
}

impl ForOverwrite<ContinuationEncoding, Continuation> for () {
    fn for_overwrite() -> Continuation {
        Continuation::End(Ending::Succeed)
    }
}

impl EmptyState<ContinuationEncoding, Continuation> for () {
    fn empty() -> Continuation {
        Continuation::End(Ending::Succeed)
    }

    fn is_empty(_value: &Continuation) -> bool {
        false
    }

    fn clear(value: &mut Continuation) {
        *value = Continuation::End(Ending::Succeed);
    }
}

bilrost::encoding_implemented_via_value_encoding!(ContinuationEncoding);
bilrost::implement_core_empty_state_rules!(ContinuationEncoding);
bilrost::delegate_proxied_encoding!(
    use encoding (bilrost::encoding::MessageEncoding)
    to encode proxied type (Continuation) using proxy tag (ContinuationTag)
    with encoding (ContinuationEncoding)
);
