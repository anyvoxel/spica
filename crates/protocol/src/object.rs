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
/// Banning dots is what lets a derived name — a FlowVersion's `{flow}.v{n}` — be split without
/// ambiguity, so the rule lives in the type instead of in every function that accepts a name.
///
/// Deserialization is transparent and skips the label check: persisted rows were either validated at
/// the request that created them or derived by the engine, and a caller's name still enters through
/// [`new`](Self::new).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ObjectName(String);

impl ObjectName {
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

    /// A name the engine derives itself. It is not caller-chosen, so the label rule does not apply; the
    /// derivation is what keeps it unambiguous — a Flow name cannot contain a dot, so a name like
    /// `{flow}.v{n}` splits exactly one way.
    pub(crate) fn derived(name: impl Into<String>) -> Self {
        Self(name.into())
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

impl fmt::Display for ObjectName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// An engine-minted identifier for one incarnation of an object.
///
/// A monotonically increasing counter, not a random value: it is also the suffix of the names the engine
/// derives for Activities and child frames, and a restart must be able to tell that the counter has
/// already been used. Only uniqueness is relied on — never the numeric order — and only within one
/// engine's projection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ObjectUid(u64);

impl ObjectUid {
    pub fn new(uid: u64) -> Self {
        Self(uid)
    }

    pub fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for ObjectUid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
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
    /// The caller-chosen name, unique within the tenant, namespace and kind.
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
            ObjectUid::new(1),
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
        assert_eq!(meta.uid.as_u64(), 1);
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
        let meta = ObjectMeta::new(key.clone(), ObjectUid::new(1), 100);

        assert_eq!(meta.key(), key);
        assert_eq!(meta.key().to_string(), "default/default/Flow/flow-a");
    }

    #[test]
    fn a_meta_can_name_its_owner() {
        let owner = ObjectRef {
            kind: ObjectKind::Flow,
            name: ObjectName::new("order").expect("the name is valid"),
            uid: ObjectUid::new(9),
        };

        let meta = flow_meta(100).with_owner(owner.clone());

        assert_eq!(meta.owner, Some(owner.clone()));
        assert_eq!(owner.to_string(), "Flow/order/9");
    }
}
