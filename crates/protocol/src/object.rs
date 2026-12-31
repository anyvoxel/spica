use std::fmt;
use std::marker::PhantomData;

use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize};

use crate::activity::Activity;
use crate::error::ExecutionError;
use crate::execution::Execution;
use crate::fiber::Fiber;
use crate::flow::Flow;
use crate::flow_version::FlowVersion;
use crate::job::Job;

/// The scope every Standalone object lives in. Tenant and namespace belong to an object's identity
/// from the start, but Standalone pins them: choosing a scope is an Ultra concern (§5.2).
pub(crate) const DEFAULT_TENANT: &str = "default";
pub(crate) const DEFAULT_NAMESPACE: &str = "default";

/// What kind of object a key names.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub enum ObjectKind {
    #[default]
    Flow,
    FlowVersion,
    Execution,
    Fiber,
    Activity,
    /// Appended last so the sort order of the kinds that existed before it does not move.
    Job,
}

impl ObjectKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Flow => "Flow",
            Self::FlowVersion => "FlowVersion",
            Self::Execution => "Execution",
            Self::Fiber => "Fiber",
            Self::Activity => "Activity",
            Self::Job => "Job",
        }
    }
}

impl fmt::Display for ObjectKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The compile-time map from an object type to its [`ObjectKind`] and to what may own it.
///
/// [`ObjectMeta`] is parameterised by it, so a meta cannot be built for one kind and read back as
/// another: the kind comes from the type rather than a stored, mutable field. `OwnedBy` fixes which
/// kinds may stand in the owner slot, so a wrong owner is a compile error rather than a runtime check.
pub trait ObjectKindMarker {
    const KIND: ObjectKind;

    /// What stands in this object's owner slot: a typed reference to the single owning kind, an
    /// entity's own sum type, or [`NoOwner`] for a root object.
    type OwnedBy: OwnerKindMarker;
}

/// What may stand in an owner slot, and how it crosses the wire.
///
/// A slot's optionality lives here: the wire's absent `owner` is admitted only by a slot that has no
/// owner ([`NoOwner`]). An owned slot refuses it instead of trusting every later reader to check.
pub trait OwnerKindMarker: Clone + fmt::Debug + PartialEq + Eq + Sized {
    /// Fold the wire's optional `owner` into the slot.
    fn from_wire(kind: ObjectKind, owner: Option<Self>) -> Result<Self, MissingOwner> {
        owner.ok_or(MissingOwner {
            kind,
            slot: std::any::type_name::<Self>(),
        })
    }
}

/// A flat reference whose kind is not the one the slot it was read into admits.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KindMismatch {
    seen: ObjectKind,
    expected: ObjectKind,
    slot: &'static str,
}

impl fmt::Display for KindMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "reference kind mismatch: the payload carries kind {:?}, but this field admits only {:?} ({})",
            self.seen, self.expected, self.slot,
        )
    }
}

impl std::error::Error for KindMismatch {}

/// A payload that carries no `owner`, read into a slot that only ever holds one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MissingOwner {
    kind: ObjectKind,
    slot: &'static str,
}

impl fmt::Display for MissingOwner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "owner is missing: a {:?} is always owned (its slot is {}), but the payload carries no `owner`",
            self.kind, self.slot,
        )
    }
}

impl std::error::Error for MissingOwner {}

/// The owner slot of a root object: no owner at all.
///
/// The absence is the slot's type rather than an empty `Option`, so reading a root's owner is
/// impossible by construction instead of unwrapping to learn there is none.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, bilrost::Message)]
pub struct NoOwner(#[bilrost(ignore)] ());

impl NoOwner {
    pub fn new() -> Self {
        Self(())
    }
}

impl OwnerKindMarker for NoOwner {
    fn from_wire(_kind: ObjectKind, owner: Option<Self>) -> Result<Self, MissingOwner> {
        debug_assert!(
            owner.is_none(),
            "an owner cannot be read into an empty slot"
        );
        Ok(Self::new())
    }
}

impl Serialize for NoOwner {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_unit()
    }
}

impl<'de> Deserialize<'de> for NoOwner {
    fn deserialize<D: serde::Deserializer<'de>>(_deserializer: D) -> Result<Self, D::Error> {
        Err(serde::de::Error::custom(
            "a root object cannot be owned: the payload carries an `owner`",
        ))
    }
}

/// A name a caller chooses for an object, kept valid by construction: a DNS-1123 label.
///
/// Banning dots reserves `.` for engine-derived names and keeps every name unambiguous without
/// checking how it was produced.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PlainName(String);

impl PlainName {
    /// Parse a caller-chosen name, refusing anything that is not a DNS-1123 label.
    pub fn new(name: impl Into<String>) -> Result<Self, ExecutionError> {
        let name = name.into();
        if !Self::is_dns_1123_label(&name) {
            return Err(ExecutionError::InvalidRequest(format!(
                "invalid object name {name:?}: expected 1-63 lowercase letters, digits or '-', \
                 starting and ending with a letter or digit"
            )));
        }
        Ok(Self(name))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The DNS-1123 label rule. Every accepted character is ASCII, so the byte length is the length.
    fn is_dns_1123_label(name: &str) -> bool {
        (1..=63).contains(&name.len())
            && name
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
            && name
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
            && name
                .as_bytes()
                .last()
                .is_some_and(u8::is_ascii_alphanumeric)
    }
}

impl fmt::Display for PlainName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The suffix form of an engine-derived name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum GeneratedSuffix {
    /// `{base}.{n}`, used for objects allocated a generated-name sequence.
    Sequence(u64),
    /// `{base}.v{n}`, used for versions of a Flow.
    Version(u64),
}

impl GeneratedSuffix {
    pub fn value(self) -> u64 {
        match self {
            Self::Sequence(value) | Self::Version(value) => value,
        }
    }
}

/// A name the engine derives from a plain base and a numeric suffix.
///
/// The base can only be a [`PlainName`], so a generated name cannot be nested. Only the structured
/// parts are kept; the canonical form is rebuilt when it is read.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct GeneratedName {
    base: PlainName,
    suffix: GeneratedSuffix,
}

impl GeneratedName {
    fn sequence(base: PlainName, suffix: u64) -> Self {
        Self {
            base,
            suffix: GeneratedSuffix::Sequence(suffix),
        }
    }

    fn version(base: PlainName, version: u64) -> Self {
        Self {
            base,
            suffix: GeneratedSuffix::Version(version),
        }
    }

    pub fn base(&self) -> &PlainName {
        &self.base
    }

    pub fn suffix(&self) -> GeneratedSuffix {
        self.suffix
    }

    pub fn as_str(&self) -> String {
        self.to_string()
    }
}

impl fmt::Display for GeneratedName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.suffix {
            GeneratedSuffix::Sequence(value) => write!(f, "{}.{}", self.base, value),
            GeneratedSuffix::Version(value) => write!(f, "{}.v{}", self.base, value),
        }
    }
}

/// A name of any object: either chosen by a caller or derived by the engine.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ObjectName {
    Plain(PlainName),
    Generated(GeneratedName),
}

impl Default for ObjectName {
    fn default() -> Self {
        Self::Plain(PlainName("0".to_string()))
    }
}

impl ObjectName {
    /// Parse a caller-chosen plain name, refusing anything that is not a DNS-1123 label.
    pub fn new(name: impl Into<String>) -> Result<Self, ExecutionError> {
        PlainName::new(name).map(Self::Plain)
    }

    /// A derived name whose suffix is a generated-name sequence: `{base}.{suffix}`.
    pub fn generated_sequence(base: &PlainName, suffix: u64) -> Self {
        Self::Generated(GeneratedName::sequence(base.clone(), suffix))
    }

    /// A derived name for a FlowVersion: `{base}.v{version}`.
    pub fn generated_version(base: &PlainName, version: u64) -> Self {
        Self::Generated(GeneratedName::version(base.clone(), version))
    }

    pub fn as_str(&self) -> String {
        match self {
            Self::Plain(name) => name.as_str().to_string(),
            Self::Generated(name) => name.to_string(),
        }
    }

    pub fn is_generated(&self) -> bool {
        matches!(self, Self::Generated(_))
    }

    /// The plain name this name is or was derived from.
    pub fn base(&self) -> &PlainName {
        match self {
            Self::Plain(name) => name,
            Self::Generated(name) => name.base(),
        }
    }

    pub fn as_plain(&self) -> Option<&PlainName> {
        match self {
            Self::Plain(name) => Some(name),
            Self::Generated(_) => None,
        }
    }

    pub fn as_generated(&self) -> Option<&GeneratedName> {
        match self {
            Self::Generated(name) => Some(name),
            Self::Plain(_) => None,
        }
    }

    pub fn suffix(&self) -> Option<GeneratedSuffix> {
        self.as_generated().map(GeneratedName::suffix)
    }
}

impl std::str::FromStr for ObjectName {
    type Err = ExecutionError;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        if let Ok(plain) = PlainName::new(name) {
            return Ok(Self::Plain(plain));
        }
        let Some((base, suffix)) = name.split_once('.') else {
            return PlainName::new(name).map(Self::Plain);
        };
        let base = PlainName::new(base)?;
        if suffix.contains('.') {
            return Err(ExecutionError::InvalidRequest(format!(
                "invalid object name {name:?}: at most one dot separates a generated suffix"
            )));
        }
        if let Some(version) = suffix.strip_prefix('v') {
            let version = parse_canonical_u64(version, name)?;
            return Ok(Self::Generated(GeneratedName::version(base, version)));
        }
        let suffix = parse_canonical_u64(suffix, name)?;
        Ok(Self::Generated(GeneratedName::sequence(base, suffix)))
    }
}

fn parse_canonical_u64(value: &str, whole: &str) -> Result<u64, ExecutionError> {
    let canonical = !value.is_empty()
        && value.bytes().all(|byte| byte.is_ascii_digit())
        && (value == "0" || !value.starts_with('0'));
    if !canonical {
        return Err(ExecutionError::InvalidRequest(format!(
            "invalid object name {whole:?}: a generated suffix must be a canonical decimal number"
        )));
    }
    value.parse::<u64>().map_err(|_| {
        ExecutionError::InvalidRequest(format!(
            "invalid object name {whole:?}: a generated suffix is out of range"
        ))
    })
}

impl fmt::Display for ObjectName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Plain(name) => fmt::Display::fmt(name, f),
            Self::Generated(name) => fmt::Display::fmt(name, f),
        }
    }
}

impl PartialOrd for ObjectName {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ObjectName {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match (self, other) {
            (Self::Plain(left), Self::Plain(right)) => left.as_str().cmp(right.as_str()),
            (Self::Plain(left), Self::Generated(right)) => {
                cmp_plain_generated(left.as_str(), right)
            }
            (Self::Generated(left), Self::Plain(right)) => {
                cmp_plain_generated(right.as_str(), left).reverse()
            }
            (Self::Generated(left), Self::Generated(right)) => cmp_generated_generated(left, right),
        }
    }
}

/// Compare a plain name with a generated one as their canonical strings, without allocating either.
fn cmp_plain_generated(plain: &str, generated: &GeneratedName) -> std::cmp::Ordering {
    let plain = plain.as_bytes();
    let base = generated.base().as_str().as_bytes();
    let common = plain.len().min(base.len());
    match plain[..common].cmp(&base[..common]) {
        std::cmp::Ordering::Equal if plain.len() <= base.len() => std::cmp::Ordering::Less,
        std::cmp::Ordering::Equal => plain[base.len()].cmp(&b'.'),
        ordering => ordering,
    }
}

fn cmp_generated_generated(left: &GeneratedName, right: &GeneratedName) -> std::cmp::Ordering {
    let left_base = left.base().as_str().as_bytes();
    let right_base = right.base().as_str().as_bytes();
    let common = left_base.len().min(right_base.len());
    let base_ordering = match left_base[..common].cmp(&right_base[..common]) {
        std::cmp::Ordering::Equal if left_base.len() == right_base.len() => {
            std::cmp::Ordering::Equal
        }
        std::cmp::Ordering::Equal if left_base.len() < right_base.len() => {
            b'.'.cmp(&right_base[left_base.len()])
        }
        std::cmp::Ordering::Equal => left_base[right_base.len()].cmp(&b'.'),
        ordering => ordering,
    };
    if base_ordering != std::cmp::Ordering::Equal {
        return base_ordering;
    }
    match (left.suffix(), right.suffix()) {
        (GeneratedSuffix::Sequence(left), GeneratedSuffix::Sequence(right)) => {
            cmp_decimal(left, right)
        }
        (GeneratedSuffix::Version(left), GeneratedSuffix::Version(right)) => {
            cmp_decimal(left, right)
        }
        (GeneratedSuffix::Sequence(_), GeneratedSuffix::Version(_)) => std::cmp::Ordering::Less,
        (GeneratedSuffix::Version(_), GeneratedSuffix::Sequence(_)) => std::cmp::Ordering::Greater,
    }
}

fn cmp_decimal(left: u64, right: u64) -> std::cmp::Ordering {
    if left == right {
        return std::cmp::Ordering::Equal;
    }
    let left = decimal_digits(left);
    let right = decimal_digits(right);
    left.0[left.1..].cmp(&right.0[right.1..])
}

fn decimal_digits(mut value: u64) -> ([u8; 20], usize) {
    let mut digits = [0; 20];
    let mut index = digits.len();
    loop {
        index -= 1;
        digits[index] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    (digits, index)
}

impl Serialize for ObjectName {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::Plain(name) => serializer.serialize_str(name.as_str()),
            Self::Generated(name) => serializer.collect_str(name),
        }
    }
}

impl<'de> Deserialize<'de> for ObjectName {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let name = String::deserialize(deserializer)?;
        name.parse().map_err(serde::de::Error::custom)
    }
}

/// An engine-minted identifier for one incarnation of an object.
///
/// A ULID makes an incarnation unique without a persisted counter, so deleting and recreating the same
/// name yields a different uid. Only uniqueness is relied on — never the timestamp or ordering.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ObjectUid(ulid::Ulid);

impl Default for ObjectUid {
    fn default() -> Self {
        Self::from(0u128)
    }
}

impl ObjectUid {
    pub fn new(uid: ulid::Ulid) -> Self {
        Self(uid)
    }

    pub fn as_ulid(self) -> ulid::Ulid {
        self.0
    }
}

impl From<ulid::Ulid> for ObjectUid {
    fn from(uid: ulid::Ulid) -> Self {
        Self(uid)
    }
}

impl From<ObjectUid> for ulid::Ulid {
    fn from(uid: ObjectUid) -> Self {
        uid.0
    }
}

impl From<u128> for ObjectUid {
    fn from(uid: u128) -> Self {
        Self(ulid::Ulid::from(uid))
    }
}

impl fmt::Display for ObjectUid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::str::FromStr for ObjectUid {
    type Err = ulid::DecodeError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value.parse::<ulid::Ulid>().map(Self)
    }
}

/// An object's address: the four fields that make it unique in the engine.
///
/// The field order is also the sort order, and that is load-bearing: a scan over the projection must
/// produce the same sequence on every run, or a restart's synthetic round would re-raise work in a
/// different order than the replay that preceded it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ObjectKey {
    pub tenant: String,
    pub namespace: String,
    pub kind: ObjectKind,
    pub name: ObjectName,
}

impl ObjectKey {
    /// A key in the default scope, where every Standalone object lives.
    pub fn new(kind: ObjectKind, name: ObjectName) -> Self {
        Self {
            tenant: DEFAULT_TENANT.to_string(),
            namespace: DEFAULT_NAMESPACE.to_string(),
            kind,
            name,
        }
    }
}

impl From<&RawObjectRef> for ObjectKey {
    fn from(reference: &RawObjectRef) -> Self {
        Self::new(reference.kind, reference.name.clone())
    }
}

impl<K: ObjectKindMarker> From<&ObjectRef<K>> for ObjectKey {
    fn from(reference: &ObjectRef<K>) -> Self {
        Self::new(K::KIND, reference.name().clone())
    }
}

impl fmt::Display for ObjectKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}/{}/{}/{}",
            self.tenant, self.namespace, self.kind, self.name
        )
    }
}

/// A reference whose kind is a value, not a type parameter.
///
/// The wire and boundary between typed and erased references speak this form; fields whose kind is
/// fixed by their meaning use [`ObjectRef`] instead, so reading a runtime kind is not possible there.
#[derive(
    Clone,
    Debug,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    bilrost::Message,
)]
pub struct RawObjectRef {
    #[bilrost(1)]
    pub kind: ObjectKind,
    #[bilrost(2)]
    pub name: ObjectName,
    #[bilrost(3)]
    pub uid: ObjectUid,
}

impl RawObjectRef {
    pub fn new(kind: ObjectKind, name: ObjectName, uid: ObjectUid) -> Self {
        Self { kind, name, uid }
    }

    /// Re-establish a reference's type after the caller has already dispatched on its kind.
    pub fn typed<K: ObjectKindMarker>(self) -> ObjectRef<K> {
        ObjectRef::try_from(self)
            .expect("the caller matched the kind before re-typing the reference")
    }
}

impl fmt::Display for RawObjectRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}/{}", self.kind, self.name, self.uid)
    }
}

/// A typed reference to an object of kind `K::KIND`: which one it is, and which incarnation it must
/// still be.
///
/// Resolution is by `uid`; `name` locates it and `K` fixes its kind, so a field that names a single
/// kind cannot be repointed at another kind without a compile error. The wire still carries `kind`,
/// validated against `K` when decoded.
pub struct ObjectRef<K: ObjectKindMarker> {
    raw: RawObjectRef,
    _kind: PhantomData<fn() -> K>,
}

impl<K: ObjectKindMarker> Clone for ObjectRef<K> {
    fn clone(&self) -> Self {
        Self {
            raw: self.raw.clone(),
            _kind: PhantomData,
        }
    }
}

impl<K: ObjectKindMarker> fmt::Debug for ObjectRef<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple(std::any::type_name::<K>())
            .field(&self.raw)
            .finish()
    }
}

impl<K: ObjectKindMarker> PartialEq for ObjectRef<K> {
    fn eq(&self, other: &Self) -> bool {
        self.raw == other.raw
    }
}

impl<K: ObjectKindMarker> Eq for ObjectRef<K> {}

impl<K: ObjectKindMarker> std::hash::Hash for ObjectRef<K> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.raw.hash(state);
    }
}

impl<K: ObjectKindMarker> fmt::Display for ObjectRef<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.raw, f)
    }
}

impl<K: ObjectKindMarker> Default for ObjectRef<K> {
    fn default() -> Self {
        Self::new(ObjectName::default(), ObjectUid::default())
    }
}

impl<K: ObjectKindMarker> ObjectRef<K> {
    /// Build a reference to an object of kind `K::KIND`; the kind cannot be passed wrong.
    pub fn new(name: ObjectName, uid: ObjectUid) -> Self {
        Self {
            raw: RawObjectRef::new(K::KIND, name, uid),
            _kind: PhantomData,
        }
    }

    pub fn name(&self) -> &ObjectName {
        &self.raw.name
    }

    pub fn uid(&self) -> ObjectUid {
        self.raw.uid
    }

    /// Borrow the erased form without breaking the typed reference's kind guarantee.
    pub fn as_raw(&self) -> &RawObjectRef {
        &self.raw
    }

    /// Erase to the flat form at a deliberate seam (wire, flat storage keys).
    pub fn into_raw(self) -> RawObjectRef {
        self.raw
    }
}

impl<K: ObjectKindMarker> TryFrom<RawObjectRef> for ObjectRef<K> {
    type Error = KindMismatch;

    fn try_from(raw: RawObjectRef) -> Result<Self, Self::Error> {
        if raw.kind != K::KIND {
            return Err(KindMismatch {
                seen: raw.kind,
                expected: K::KIND,
                slot: std::any::type_name::<K>(),
            });
        }
        Ok(Self {
            raw,
            _kind: PhantomData,
        })
    }
}

impl<K: ObjectKindMarker> Serialize for ObjectRef<K> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut state = serializer.serialize_struct("ObjectRef", 3)?;
        state.serialize_field("kind", &K::KIND)?;
        state.serialize_field("name", &self.raw.name)?;
        state.serialize_field("uid", &self.raw.uid)?;
        state.end()
    }
}

impl<'de, K: ObjectKindMarker> Deserialize<'de> for ObjectRef<K> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let seen = RawObjectRef::deserialize(deserializer)?;
        ObjectRef::try_from(seen).map_err(serde::de::Error::custom)
    }
}

impl<K: ObjectKindMarker> OwnerKindMarker for ObjectRef<K> {}

/// The wire anchor of an [`ObjectMeta`]'s kind: writes `K::KIND` and rejects a payload whose kind
/// disagrees with the reading type.
struct KindTag<K: ObjectKindMarker>(PhantomData<fn() -> K>);

impl<K: ObjectKindMarker> Clone for KindTag<K> {
    fn clone(&self) -> Self {
        Self(PhantomData)
    }
}

impl<K: ObjectKindMarker> fmt::Debug for KindTag<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("KindTag").field(&K::KIND).finish()
    }
}

impl<K: ObjectKindMarker> PartialEq for KindTag<K> {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl<K: ObjectKindMarker> Eq for KindTag<K> {}

impl<K: ObjectKindMarker> Serialize for KindTag<K> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        K::KIND.serialize(serializer)
    }
}

impl<'de, K: ObjectKindMarker> Deserialize<'de> for KindTag<K> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let seen = ObjectKind::deserialize(deserializer)?;
        if seen != K::KIND {
            return Err(serde::de::Error::custom(format!(
                "object meta kind mismatch: the payload carries kind {seen:?}, but this meta is typed as {} and expects {:?}",
                std::any::type_name::<K>(),
                K::KIND,
            )));
        }
        Ok(Self(PhantomData))
    }
}

/// The metadata every object carries: where it lives, which incarnation it is, and its lifecycle.
///
/// The address fields sit here directly, as §5.2 spells the meta out; an [`ObjectKey`] is derived on
/// demand by [`key`](Self::key), so the two can never disagree about which object they describe.
/// `K` fixes the object's kind and the type of its owner slot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
#[serde(try_from = "MetaRepr<K>")]
#[serde(bound(
    serialize = "K::OwnedBy: Serialize",
    deserialize = "K::OwnedBy: Deserialize<'de>"
))]
pub struct ObjectMeta<K: ObjectKindMarker> {
    /// The tenant the object belongs to. Standalone pins every object to `"default"` (§5.2).
    #[bilrost(1)]
    pub tenant: String,
    /// The namespace within the tenant. Standalone pins every object to `"default"` (§5.2).
    #[bilrost(2)]
    pub namespace: String,
    /// The kind, emitted as `K::KIND` and validated against `K` on read.
    #[bilrost(ignore = "KindTag(std::marker::PhantomData)")]
    kind: KindTag<K>,
    /// The object's name, unique within the tenant, namespace and kind.
    #[bilrost(3)]
    pub name: ObjectName,
    /// The engine-minted id of this incarnation: deleting and recreating the same name yields a new
    /// uid, so a stale reference cannot resolve to the replacement.
    #[bilrost(4)]
    pub uid: ObjectUid,
    /// Unix seconds the object was created at; unlike [`updated_at`](Self::updated_at) it never moves.
    #[bilrost(5)]
    pub created_at: i64,
    /// Unix seconds of the last recorded update.
    #[bilrost(6)]
    pub updated_at: i64,
    /// Opaque revision assigned by the applier from the log entry's LSN; an observer compares it against
    /// the view's cursor to tell whether its view is behind. Writers never set it.
    #[bilrost(7)]
    pub resource_version: String,
    /// Unix seconds at which deletion was *requested*, not when it completed; `None` means the object
    /// is not being deleted.
    #[bilrost(8)]
    pub deletion_timestamp: Option<i64>,
    /// The object this one belongs to. Its uid is pinned, so a recreated owner is never mistaken for
    /// the one this object was attached to; a root object's slot is [`NoOwner`].
    #[bilrost(9)]
    pub owner: K::OwnedBy,
}

impl<K: ObjectKindMarker> Default for ObjectMeta<K>
where
    K::OwnedBy: Default,
{
    fn default() -> Self {
        Self {
            tenant: String::new(),
            namespace: String::new(),
            kind: KindTag(PhantomData),
            name: ObjectName::default(),
            uid: ObjectUid::default(),
            created_at: 0,
            updated_at: 0,
            resource_version: String::new(),
            deletion_timestamp: None,
            owner: K::OwnedBy::default(),
        }
    }
}

#[derive(Deserialize)]
#[serde(bound(deserialize = "K::OwnedBy: Deserialize<'de>"))]
struct MetaRepr<K: ObjectKindMarker> {
    tenant: String,
    namespace: String,
    kind: KindTag<K>,
    name: ObjectName,
    uid: ObjectUid,
    created_at: i64,
    updated_at: i64,
    #[serde(default)]
    resource_version: String,
    deletion_timestamp: Option<i64>,
    #[serde(default)]
    owner: Option<K::OwnedBy>,
}

impl<K: ObjectKindMarker> TryFrom<MetaRepr<K>> for ObjectMeta<K> {
    type Error = MissingOwner;

    fn try_from(repr: MetaRepr<K>) -> Result<Self, Self::Error> {
        Ok(Self {
            tenant: repr.tenant,
            namespace: repr.namespace,
            kind: repr.kind,
            name: repr.name,
            uid: repr.uid,
            created_at: repr.created_at,
            updated_at: repr.updated_at,
            resource_version: repr.resource_version,
            deletion_timestamp: repr.deletion_timestamp,
            owner: K::OwnedBy::from_wire(K::KIND, repr.owner)?,
        })
    }
}

impl<K: ObjectKindMarker> ObjectMeta<K> {
    /// A fresh object of kind `K`: without a resource version yet, not being deleted, owned by `owner` —
    /// the slot's own type, so a wrong-kind owner does not compile and an owned slot cannot be left empty.
    ///
    /// ```compile_fail
    /// use spica_protocol::{ActivityKind, JobKind, ObjectMeta, ObjectName, ObjectRef, ObjectUid};
    ///
    /// let name = ObjectName::new("work").expect("the name is valid");
    /// let job = ObjectRef::<JobKind>::new(name.clone(), ObjectUid::from(1u128));
    /// let activity = ObjectMeta::<ActivityKind>::new(name, ObjectUid::from(2u128), 100, job);
    /// ```
    pub fn new(name: ObjectName, uid: ObjectUid, now: i64, owner: K::OwnedBy) -> Self {
        let key = ObjectKey::new(K::KIND, name);
        Self {
            tenant: key.tenant,
            namespace: key.namespace,
            kind: KindTag(PhantomData),
            name: key.name,
            uid,
            created_at: now,
            updated_at: now,
            resource_version: String::new(),
            deletion_timestamp: None,
            owner,
        }
    }

    /// The kind this meta is typed as.
    pub fn kind(&self) -> ObjectKind {
        K::KIND
    }

    /// The address these fields describe, rebuilt on demand.
    pub fn key(&self) -> ObjectKey {
        ObjectKey {
            tenant: self.tenant.clone(),
            namespace: self.namespace.clone(),
            kind: K::KIND,
            name: self.name.clone(),
        }
    }

    /// The address fields in [`ObjectKey`] sort order, borrowed so ordering needs no allocation.
    pub fn key_parts(&self) -> (&str, &str, ObjectKind, &ObjectName) {
        (&self.tenant, &self.namespace, K::KIND, &self.name)
    }

    /// The typed reference to this object, for an owner slot or any other field naming its kind.
    pub fn reference(&self) -> ObjectRef<K> {
        ObjectRef::new(self.name.clone(), self.uid)
    }
}

/// One of the standalone objects the engine maintains.
///
/// An entry and a projection row hold the whole object rather than a delta, so folding is an upsert and
/// replay never has to rebuild a field from an earlier event.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Object {
    Flow(Flow),
    FlowVersion(FlowVersion),
    Execution(Execution),
    Fiber(Fiber),
    Activity(Activity),
    Job(Job),
}

impl From<Flow> for Object {
    fn from(flow: Flow) -> Self {
        Self::Flow(flow)
    }
}

impl From<FlowVersion> for Object {
    fn from(version: FlowVersion) -> Self {
        Self::FlowVersion(version)
    }
}

impl From<Execution> for Object {
    fn from(execution: Execution) -> Self {
        Self::Execution(execution)
    }
}

impl From<Fiber> for Object {
    fn from(fiber: Fiber) -> Self {
        Self::Fiber(fiber)
    }
}

impl From<Activity> for Object {
    fn from(activity: Activity) -> Self {
        Self::Activity(activity)
    }
}

impl From<Job> for Object {
    fn from(job: Job) -> Self {
        Self::Job(job)
    }
}

impl Object {
    /// The address this object lives at.
    pub fn key(&self) -> ObjectKey {
        match self {
            Self::Flow(flow) => flow.meta.key(),
            Self::FlowVersion(version) => version.meta.key(),
            Self::Execution(execution) => execution.meta.key(),
            Self::Fiber(fiber) => fiber.meta.key(),
            Self::Activity(activity) => activity.meta.key(),
            Self::Job(job) => job.meta.key(),
        }
    }

    /// The object's name. Every variant carries one in its meta.
    pub fn name(&self) -> &ObjectName {
        match self {
            Self::Flow(flow) => &flow.meta.name,
            Self::FlowVersion(version) => &version.meta.name,
            Self::Execution(execution) => &execution.meta.name,
            Self::Fiber(fiber) => &fiber.meta.name,
            Self::Activity(activity) => &activity.meta.name,
            Self::Job(job) => &job.meta.name,
        }
    }

    /// Unix seconds of the last change recorded for this object.
    pub fn updated_at(&self) -> i64 {
        match self {
            Self::Flow(flow) => flow.meta.updated_at,
            Self::FlowVersion(version) => version.meta.updated_at,
            Self::Execution(execution) => execution.meta.updated_at,
            Self::Fiber(fiber) => fiber.meta.updated_at,
            Self::Activity(activity) => activity.meta.updated_at,
            Self::Job(job) => job.meta.updated_at,
        }
    }

    /// Stamp the object's last change time, normally from the event that records it.
    pub fn set_updated_at(&mut self, updated_at: i64) {
        match self {
            Self::Flow(flow) => flow.meta.updated_at = updated_at,
            Self::FlowVersion(version) => version.meta.updated_at = updated_at,
            Self::Execution(execution) => execution.meta.updated_at = updated_at,
            Self::Fiber(fiber) => fiber.meta.updated_at = updated_at,
            Self::Activity(activity) => activity.meta.updated_at = updated_at,
            Self::Job(job) => job.meta.updated_at = updated_at,
        }
    }

    /// Replace the opaque revision with the one the applier derived from the log entry.
    pub fn set_resource_version(&mut self, resource_version: String) {
        match self {
            Self::Flow(flow) => flow.meta.resource_version = resource_version,
            Self::FlowVersion(version) => version.meta.resource_version = resource_version,
            Self::Execution(execution) => execution.meta.resource_version = resource_version,
            Self::Fiber(fiber) => fiber.meta.resource_version = resource_version,
            Self::Activity(activity) => activity.meta.resource_version = resource_version,
            Self::Job(job) => job.meta.resource_version = resource_version,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use serde_json::{Value, json};

    use crate::activity::ActivityKind;
    use crate::flow::FlowKind;
    use crate::flow_version::FlowVersionKind;

    /// A label at the length limit: 63 bytes.
    const LONGEST: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    fn flow_meta(now: i64) -> ObjectMeta<FlowKind> {
        ObjectMeta::new(
            ObjectName::new("flow-a").expect("the name is valid"),
            ObjectUid::from(1u128),
            now,
            NoOwner::new(),
        )
    }

    #[test]
    fn dns_1123_labels_are_accepted() {
        for name in [
            "a",
            "z",
            "0",
            "9",
            "a-b",
            "a1b2",
            "1-2",
            "a--b",
            "abc-def-123",
            LONGEST,
        ] {
            let parsed = ObjectName::new(name).expect("the name is a valid label");
            assert_eq!(parsed.as_str(), name);
            assert_eq!(parsed.to_string(), name);
        }
    }

    #[test]
    fn anything_else_is_rejected() {
        let too_long = "a".repeat(64);
        for name in [
            "",
            "A",
            "aB",
            "-a",
            "a-",
            "-",
            "--",
            "a.b",
            "a_b",
            "a b",
            "a/b",
            "é",
            "a\n",
            too_long.as_str(),
        ] {
            let error = ObjectName::new(name).expect_err(name);
            assert!(
                matches!(error, ExecutionError::InvalidRequest(_)),
                "{name:?} must be refused as an invalid request"
            );
        }
    }

    #[test]
    fn a_key_carries_the_default_scope_and_prints_it() {
        let key = ObjectKey::new(
            ObjectKind::Flow,
            ObjectName::new("flow-a").expect("the name is valid"),
        );

        assert_eq!(key.tenant, DEFAULT_TENANT);
        assert_eq!(key.namespace, DEFAULT_NAMESPACE);
        assert_eq!(key.kind, ObjectKind::Flow);
        assert_eq!(key.name.as_str(), "flow-a");
        assert_eq!(key.to_string(), "default/default/Flow/flow-a");
    }

    #[test]
    fn keys_sort_by_scope_kind_and_name() {
        let name = |name: &str| ObjectName::new(name).expect("the name is valid");
        let mut other_tenant = ObjectKey::new(ObjectKind::Flow, name("a"));
        other_tenant.tenant = "b".to_string();
        let mut keys = [
            ObjectKey::new(ObjectKind::FlowVersion, name("b-1")),
            ObjectKey::new(ObjectKind::Flow, name("b")),
            other_tenant,
            ObjectKey::new(ObjectKind::Flow, name("a")),
        ];

        keys.sort();

        let printed: Vec<String> = keys.iter().map(ToString::to_string).collect();
        assert_eq!(
            printed,
            [
                "b/default/Flow/a",
                "default/default/Flow/a",
                "default/default/Flow/b",
                "default/default/FlowVersion/b-1",
            ]
        );
    }

    #[test]
    fn a_fresh_meta_starts_without_a_resource_version() {
        let meta = flow_meta(100);

        assert_eq!(meta.tenant, DEFAULT_TENANT);
        assert_eq!(meta.namespace, DEFAULT_NAMESPACE);
        assert_eq!(meta.kind(), ObjectKind::Flow);
        assert_eq!(meta.name.as_str(), "flow-a");
        assert_eq!(meta.uid, ObjectUid::from(1u128));
        assert_eq!(meta.created_at, 100);
        assert_eq!(meta.updated_at, 100);
        assert!(meta.resource_version.is_empty());
        assert_eq!(meta.deletion_timestamp, None);
        assert_eq!(meta.owner, NoOwner::new());
    }

    #[test]
    fn a_meta_ignores_a_legacy_generation_field() {
        let mut encoded = serde_json::to_value(flow_meta(100)).expect("the meta encodes");
        encoded
            .as_object_mut()
            .expect("the meta is an object")
            .remove("resource_version");
        encoded["generation"] = json!(7);

        let decoded =
            serde_json::from_value::<ObjectMeta<FlowKind>>(encoded).expect("the old meta decodes");

        assert!(decoded.resource_version.is_empty());
    }

    #[test]
    fn a_meta_derives_the_address_it_was_built_from() {
        let key = ObjectKey::new(
            ObjectKind::Flow,
            ObjectName::new("flow-a").expect("the name is valid"),
        );
        let meta = ObjectMeta::<FlowKind>::new(
            ObjectName::new("flow-a").expect("the name is valid"),
            ObjectUid::from(1u128),
            100,
            NoOwner::new(),
        );

        assert_eq!(meta.key(), key);
        assert_eq!(meta.key().to_string(), "default/default/Flow/flow-a");
    }

    #[test]
    fn a_meta_carries_a_typed_owner() {
        let owner = ObjectRef::<FlowKind>::new(
            ObjectName::new("order").expect("the name is valid"),
            ObjectUid::from(9u128),
        );
        let meta = ObjectMeta::<FlowVersionKind>::new(
            ObjectName::generated_version(&PlainName::new("order").expect("the base is valid"), 1),
            ObjectUid::from(10u128),
            100,
            owner.clone(),
        );

        assert_eq!(meta.owner, owner);
        assert_eq!(
            owner.to_string(),
            format!("Flow/order/{}", ObjectUid::from(9u128))
        );
    }

    /// The wire shape stays flat: a root writes `"owner": null` and an owned object writes the full
    /// reference, and reading it back validates both the meta kind and the owner kind.
    #[test]
    fn meta_json_round_trips_and_validates_kind_and_owner() {
        let flow = flow_meta(100);
        let encoded = serde_json::to_value(&flow).expect("the meta encodes");
        assert_eq!(encoded["kind"], json!("Flow"));
        assert_eq!(encoded["owner"], Value::Null);
        assert_eq!(
            serde_json::from_value::<ObjectMeta<FlowKind>>(encoded).expect("the meta decodes"),
            flow
        );

        let owner = ObjectRef::<FlowKind>::new(
            ObjectName::new("order").expect("the name is valid"),
            ObjectUid::from(9u128),
        );
        let version = ObjectMeta::<FlowVersionKind>::new(
            ObjectName::generated_version(&PlainName::new("order").expect("the base is valid"), 1),
            ObjectUid::from(10u128),
            100,
            owner,
        );
        let encoded = serde_json::to_value(&version).expect("the version encodes");
        assert_eq!(encoded["kind"], json!("FlowVersion"));
        assert_eq!(encoded["owner"]["kind"], json!("Flow"));
        assert_eq!(
            serde_json::from_value::<ObjectMeta<FlowVersionKind>>(encoded).expect("it decodes"),
            version
        );
    }

    #[test]
    fn meta_decode_rejects_a_missing_owner_on_an_owned_kind() {
        let mut encoded = serde_json::to_value(ObjectMeta::<FlowVersionKind>::new(
            ObjectName::generated_version(&PlainName::new("order").expect("the base is valid"), 1),
            ObjectUid::from(10u128),
            100,
            ObjectRef::new(
                ObjectName::new("order").expect("the name is valid"),
                ObjectUid::from(9u128),
            ),
        ))
        .expect("the meta encodes");
        encoded["owner"] = Value::Null;

        let error = serde_json::from_value::<ObjectMeta<FlowVersionKind>>(encoded)
            .expect_err("an owned kind cannot read without an owner");
        assert!(
            error.to_string().contains("owner is missing"),
            "the refusal says the owner is missing: {error}"
        );
    }

    #[test]
    fn meta_decode_rejects_a_wrong_kind_owner() {
        let owner = RawObjectRef::new(
            ObjectKind::Job,
            ObjectName::new("order").expect("the name is valid"),
            ObjectUid::from(9u128),
        );
        let mut encoded = serde_json::to_value(ObjectMeta::<FlowVersionKind>::new(
            ObjectName::generated_version(&PlainName::new("order").expect("the base is valid"), 1),
            ObjectUid::from(10u128),
            100,
            ObjectRef::new(
                ObjectName::new("order").expect("the name is valid"),
                ObjectUid::from(9u128),
            ),
        ))
        .expect("the meta encodes");
        encoded["owner"] = serde_json::to_value(owner).expect("the owner encodes");

        let error = serde_json::from_value::<ObjectMeta<FlowVersionKind>>(encoded)
            .expect_err("a wrong-kind owner cannot be read");
        assert!(
            error.to_string().contains("kind mismatch"),
            "the refusal says the kind mismatched: {error}"
        );
    }

    #[test]
    fn meta_decode_rejects_a_payload_of_another_kind() {
        let mut encoded = serde_json::to_value(flow_meta(100)).expect("the meta encodes");
        encoded["kind"] = json!("Execution");

        let error = serde_json::from_value::<ObjectMeta<FlowKind>>(encoded)
            .expect_err("a meta cannot be read under the wrong kind");
        assert!(
            error.to_string().contains("object meta kind mismatch"),
            "the refusal says the kind mismatched: {error}"
        );
    }

    #[test]
    fn generated_names_expose_the_base_and_suffix_structurally() {
        let sequence: ObjectName = "run-1.7".parse().expect("the name is a generated sequence");
        assert!(sequence.is_generated());
        assert_eq!(sequence.as_str(), "run-1.7");
        assert_eq!(sequence.base().as_str(), "run-1");
        assert_eq!(sequence.suffix(), Some(GeneratedSuffix::Sequence(7)));
        assert!(sequence.as_plain().is_none());
        assert_eq!(
            sequence
                .as_generated()
                .expect("the name is generated")
                .as_str(),
            "run-1.7"
        );

        let version: ObjectName = "orders.v12"
            .parse()
            .expect("the name is a generated version");
        assert!(version.is_generated());
        assert_eq!(version.base().as_str(), "orders");
        assert_eq!(version.suffix(), Some(GeneratedSuffix::Version(12)));
        assert_eq!(GeneratedSuffix::Version(12).value(), 12);

        let plain: ObjectName = "orders".parse().expect("the name is plain");
        assert!(!plain.is_generated());
        assert_eq!(plain.base().as_str(), "orders");
        assert_eq!(plain.suffix(), None);
    }

    #[test]
    fn generated_names_round_trip_as_their_canonical_string() {
        let max_sequence = format!("orders.{}", u64::MAX);
        for canonical in [
            "orders",
            "orders.0",
            "orders.7",
            "orders.v12",
            &max_sequence,
        ] {
            let name: ObjectName = canonical.parse().expect("the fixture name parses");
            let encoded = serde_json::to_string(&name).expect("the name encodes");
            assert_eq!(encoded, format!("\"{canonical}\""));
            let decoded: ObjectName = serde_json::from_str(&encoded).expect("the name decodes");
            assert_eq!(decoded, name);
        }
    }

    #[test]
    fn non_canonical_generated_names_are_rejected() {
        for name in [
            "orders.01",
            "orders.v01",
            "orders.",
            "orders..1",
            ".1",
            "orders.v",
            "orders.v1.2",
            "orders.x1",
            "orders.+1",
            "orders.-1",
            "orders. 1",
            "orders.999999999999999999999999999999999999999999",
        ] {
            assert!(
                name.parse::<ObjectName>().is_err(),
                "{name:?} must not parse as an object name"
            );
            assert!(
                serde_json::from_str::<ObjectName>(&format!("\"{name}\"")).is_err(),
                "{name:?} must not decode as an object name"
            );
        }
    }

    #[test]
    fn generated_name_constructors_derive_the_two_suffix_forms() {
        let base = PlainName::new("orders").expect("the base name is valid");

        let sequence = ObjectName::generated_sequence(&base, 7);
        assert_eq!(sequence.as_str(), "orders.7");
        assert_eq!(sequence.suffix(), Some(GeneratedSuffix::Sequence(7)));
        let activity = ObjectKey::new(ObjectKind::Activity, sequence);
        assert_eq!(activity.to_string(), "default/default/Activity/orders.7");

        let version_name = ObjectName::generated_version(&base, 12);
        assert_eq!(version_name.as_str(), "orders.v12");
        assert_eq!(version_name.suffix(), Some(GeneratedSuffix::Version(12)));
        let version = ObjectKey::new(ObjectKind::FlowVersion, version_name);
        assert_eq!(version.kind, ObjectKind::FlowVersion);
        assert_eq!(
            version.to_string(),
            "default/default/FlowVersion/orders.v12"
        );

        let reference =
            ObjectRef::<ActivityKind>::new(activity.name.clone(), ObjectUid::from(7u128));
        assert_eq!(ObjectKey::from(&reference), activity);
    }

    #[test]
    fn a_uid_round_trips_as_a_ulid_string() {
        let ulid = ulid::Ulid::from(0x0123_4567_89ab_cdef_0123_4567_89ab_cdefu128);
        let uid = ObjectUid::new(ulid);
        let canonical = ulid.to_string();

        assert_eq!(uid.as_ulid(), ulid);
        assert_eq!(uid.to_string(), canonical);
        assert_eq!(canonical.parse::<ObjectUid>(), Ok(uid));
        let encoded = serde_json::to_string(&uid).expect("the uid encodes");
        assert_eq!(encoded, format!("\"{canonical}\""));
        let decoded: ObjectUid = serde_json::from_str(&encoded).expect("the uid decodes");
        assert_eq!(decoded, uid);
    }

    #[test]
    fn object_names_order_by_their_canonical_string() {
        let mut names: Vec<ObjectName> =
            ["orders.v2", "orders.10", "orders.2", "orders.v10", "orders"]
                .into_iter()
                .map(|name| name.parse().expect("the fixture name parses"))
                .collect();

        names.sort();

        let ordered: Vec<String> = names.iter().map(ObjectName::as_str).collect();
        assert_eq!(
            ordered,
            ["orders", "orders.10", "orders.2", "orders.v10", "orders.v2"]
        );
    }

    #[test]
    fn object_name_ordering_matches_canonical_strings_pairwise() {
        let long = "a".repeat(63);
        let bases = [
            "a", "a-b", "a0", "aa", "ab", "orders", "orders-a", "orders0", "ordersa", "z", &long,
        ];
        let mut names = Vec::new();
        for base in bases {
            let plain = PlainName::new(base).expect("the base is valid");
            names.push(ObjectName::Plain(plain.clone()));
            for suffix in [0, 1, 2, 9, 10, 99, 100, u64::MAX] {
                names.push(ObjectName::generated_sequence(&plain, suffix));
                names.push(ObjectName::generated_version(&plain, suffix));
            }
        }
        for left in &names {
            for right in &names {
                assert_eq!(
                    left.cmp(right),
                    left.as_str().cmp(&right.as_str()),
                    "{left} vs {right}"
                );
            }
        }
    }
}
