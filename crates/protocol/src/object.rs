use std::fmt;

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
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ObjectKind {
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
        self.as_str().cmp(&other.as_str())
    }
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

impl From<&ObjectRef> for ObjectKey {
    fn from(reference: &ObjectRef) -> Self {
        Self::new(reference.kind, reference.name.clone())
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

/// A reference to another object: which one it is, and which incarnation it must still be.
///
/// Resolution is by `uid`; `kind` and `name` keep the reference typed and readable, so a reference
/// that was repointed at a recreated object is caught instead of followed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectRef {
    pub kind: ObjectKind,
    pub name: ObjectName,
    pub uid: ObjectUid,
}

impl fmt::Display for ObjectRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}/{}", self.kind, self.name, self.uid)
    }
}

/// The metadata every object carries: where it lives, which incarnation it is, and its lifecycle.
///
/// The address fields sit here directly, as §5.2 spells the meta out; an [`ObjectKey`] is derived on
/// demand by [`key`](Self::key), so the two can never disagree about which object they describe.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectMeta {
    /// The tenant the object belongs to. Standalone pins every object to `"default"` (§5.2).
    pub tenant: String,
    /// The namespace within the tenant. Standalone pins every object to `"default"` (§5.2).
    pub namespace: String,
    /// Which family the object belongs to; a name is unique only within its kind and scope.
    pub kind: ObjectKind,
    /// The object's name, unique within the tenant, namespace and kind.
    pub name: ObjectName,
    /// The engine-minted id of this incarnation: deleting and recreating the same name yields a new
    /// uid, so a stale reference cannot resolve to the replacement.
    pub uid: ObjectUid,
    /// Unix seconds the object was created at; unlike [`updated_at`](Self::updated_at) it never moves.
    pub created_at: i64,
    /// Unix seconds of the last recorded update, moved together with [`generation`](Self::generation).
    pub updated_at: i64,
    /// How many updates have been recorded, so an observer can tell its view is behind.
    pub generation: u64,
    /// Unix seconds at which deletion was *requested*, not when it completed; `None` means the object
    /// is not being deleted.
    pub deletion_timestamp: Option<i64>,
    /// The object this one belongs to. Its uid is pinned, so a recreated owner is never mistaken for
    /// the one this object was attached to.
    pub owner: Option<ObjectRef>,
}

impl ObjectMeta {
    /// A fresh object: generation one, no owner, not being deleted.
    pub fn new(key: ObjectKey, uid: ObjectUid, now: i64) -> Self {
        Self {
            tenant: key.tenant,
            namespace: key.namespace,
            kind: key.kind,
            name: key.name,
            uid,
            created_at: now,
            updated_at: now,
            generation: 1,
            deletion_timestamp: None,
            owner: None,
        }
    }

    /// The address these fields describe, rebuilt on demand.
    pub fn key(&self) -> ObjectKey {
        ObjectKey {
            tenant: self.tenant.clone(),
            namespace: self.namespace.clone(),
            kind: self.kind,
            name: self.name.clone(),
        }
    }

    /// Attach the owner this object belongs to.
    pub fn with_owner(mut self, owner: ObjectRef) -> Self {
        self.owner = Some(owner);
        self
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
    /// The metadata of whichever kind it is. Every variant carries one.
    pub fn meta(&self) -> &ObjectMeta {
        match self {
            Self::Flow(flow) => &flow.meta,
            Self::FlowVersion(version) => &version.meta,
            Self::Execution(execution) => &execution.meta,
            Self::Fiber(fiber) => &fiber.meta,
            Self::Activity(activity) => &activity.meta,
            Self::Job(job) => &job.meta,
        }
    }

    /// The address this object lives at.
    pub fn key(&self) -> ObjectKey {
        self.meta().key()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A label at the length limit: 63 bytes.
    const LONGEST: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    fn flow_meta(now: i64) -> ObjectMeta {
        ObjectMeta::new(
            ObjectKey::new(
                ObjectKind::Flow,
                ObjectName::new("flow-a").expect("the name is valid"),
            ),
            ObjectUid::from(1u128),
            now,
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
    fn a_fresh_meta_starts_at_its_first_generation() {
        let meta = flow_meta(100);

        assert_eq!(meta.tenant, DEFAULT_TENANT);
        assert_eq!(meta.namespace, DEFAULT_NAMESPACE);
        assert_eq!(meta.kind, ObjectKind::Flow);
        assert_eq!(meta.name.as_str(), "flow-a");
        assert_eq!(meta.uid, ObjectUid::from(1u128));
        assert_eq!(meta.created_at, 100);
        assert_eq!(meta.updated_at, 100);
        assert_eq!(meta.generation, 1);
        assert_eq!(meta.deletion_timestamp, None);
        assert_eq!(meta.owner, None);
    }

    #[test]
    fn a_meta_derives_the_address_it_was_built_from() {
        let key = ObjectKey::new(
            ObjectKind::Flow,
            ObjectName::new("flow-a").expect("the name is valid"),
        );
        let meta = ObjectMeta::new(key.clone(), ObjectUid::from(1u128), 100);

        assert_eq!(meta.key(), key);
        assert_eq!(meta.key().to_string(), "default/default/Flow/flow-a");
    }

    #[test]
    fn a_meta_can_name_its_owner() {
        let owner = ObjectRef {
            kind: ObjectKind::Flow,
            name: ObjectName::new("order").expect("the name is valid"),
            uid: ObjectUid::from(9u128),
        };

        let meta = flow_meta(100).with_owner(owner.clone());

        assert_eq!(meta.owner, Some(owner.clone()));
        assert_eq!(
            owner.to_string(),
            format!("Flow/order/{}", ObjectUid::from(9u128))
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

        let reference = ObjectRef {
            kind: ObjectKind::Activity,
            name: activity.name.clone(),
            uid: ObjectUid::from(7u128),
        };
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
}
