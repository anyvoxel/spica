use serde::{Deserialize, Serialize};
use spica_asl::{CompiledStateMachine, StateMachine};

use crate::error::ExecutionError;
use crate::flow::FlowKind;
use crate::object::{ObjectKind, ObjectKindMarker, ObjectMeta, ObjectRef};

/// The [`ObjectKindMarker`] tying a [`FlowVersion`]'s meta to [`ObjectKind::FlowVersion`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FlowVersionKind;

impl ObjectKindMarker for FlowVersionKind {
    const KIND: ObjectKind = ObjectKind::FlowVersion;
    type OwnedBy = ObjectRef<FlowKind>;
}

/// One immutable version of a Flow's definition (§5.2.2).
///
/// A version never changes once written — a new definition is a new version — so the row is the whole
/// history: what the flow ran, and what it ran before, both read back from the same projection. It has no
/// status: nothing about a version is observed over time, so everything a caller supplied is its spec.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct FlowVersion {
    #[bilrost(1)]
    pub meta: ObjectMeta<FlowVersionKind>,
    #[bilrost(2)]
    pub spec: FlowVersionSpec,
}

/// The definition a caller published, as the version records it, together with the compiled state machine
/// produced when the version was published.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct FlowVersionSpec {
    #[bilrost(1)]
    pub version: u64,
    #[bilrost(2)]
    pub definition: String,
    #[bilrost(3)]
    pub checksum: u64,
    #[bilrost(
        tag(4),
        encoding(crate::bilrost_encoding::CompiledStateMachineEncoding)
    )]
    pub compiled: CompiledStateMachine,
}

impl FlowVersion {
    /// A version of a Flow. The checksum is derived here rather than passed in: it names the definition,
    /// so computing it at the point the definition enters keeps the two from ever disagreeing.
    pub fn new(
        meta: ObjectMeta<FlowVersionKind>,
        version: u64,
        definition: impl Into<String>,
    ) -> Result<Self, ExecutionError> {
        let definition = definition.into();
        let checksum = fnv1a_64(&definition);
        let machine = serde_json::from_str::<StateMachine>(&definition).map_err(|error| {
            ExecutionError::InvalidRequest(format!(
                "the definition is not a valid state machine: {error}"
            ))
        })?;
        let compiled = machine.compile().map_err(|error| {
            ExecutionError::InvalidRequest(format!(
                "the definition is not a valid state machine at {}: {error}",
                error.path()
            ))
        })?;
        Ok(Self {
            meta,
            spec: FlowVersionSpec {
                version,
                definition,
                checksum,
                compiled,
            },
        })
    }
}

/// FNV-1a 64 over the definition's bytes: a stable fingerprint the engine can compare without parsing the
/// definition, since the JSON semantics are the scheduler's business rather than the engine's.
///
/// Public so a reader can verify a row's checksum without reimplementing the algorithm.
pub fn fnv1a_64(definition: &str) -> u64 {
    const OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;

    definition.bytes().fold(OFFSET_BASIS, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(PRIME)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::object::{ObjectKey, ObjectKind, ObjectName, ObjectUid, PlainName};

    const PASS: &str = r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","End":true}}}"#;

    fn version_of(flow: &str, version: u64) -> FlowVersion {
        let name = PlainName::new(flow).expect("the name is valid");
        let flow_ref = ObjectRef::new(
            ObjectName::new(flow).expect("the fixture name is valid"),
            ObjectUid::from(1u128),
        );
        let meta = ObjectMeta::new(
            ObjectName::generated_version(&name, version),
            ObjectUid::from(u128::from(version)),
            100,
            flow_ref,
        );
        FlowVersion::new(meta, version, PASS).expect("the fixture definition compiles")
    }

    /// The published FNV-1a 64 vectors: a hash that drifted from the algorithm would still look stable
    /// against itself, so the test pins it to values computed elsewhere.
    #[test]
    fn fnv1a_matches_the_published_vectors() {
        assert_eq!(fnv1a_64(""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv1a_64("a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(fnv1a_64("{}"), 0x08f4_4b07_b590_1a25);
    }

    #[test]
    fn a_version_is_named_after_its_flow_and_number() {
        let flow = PlainName::new("orders").expect("the name is valid");

        assert_eq!(
            ObjectKey::new(
                ObjectKind::FlowVersion,
                ObjectName::generated_version(&flow, 1)
            )
            .name
            .as_str(),
            "orders.v1"
        );
        assert_eq!(
            ObjectKey::new(
                ObjectKind::FlowVersion,
                ObjectName::generated_version(&flow, 12)
            )
            .name
            .as_str(),
            "orders.v12"
        );
        assert_eq!(
            ObjectKey::new(
                ObjectKind::FlowVersion,
                ObjectName::generated_version(&flow, 12)
            )
            .to_string(),
            "default/default/FlowVersion/orders.v12"
        );
    }

    #[test]
    fn a_version_fingerprints_its_own_definition() {
        let version = version_of("orders", 1);

        assert_eq!(version.spec.definition, PASS);
        assert_eq!(version.spec.checksum, fnv1a_64(PASS));
        assert_eq!(version.meta.kind(), ObjectKind::FlowVersion);
    }

    fn version_meta(flow: &str, version: u64) -> ObjectMeta<FlowVersionKind> {
        let name = PlainName::new(flow).expect("the name is valid");
        ObjectMeta::new(
            ObjectName::generated_version(&name, version),
            ObjectUid::from(1u128),
            100,
            ObjectRef::new(
                ObjectName::new(flow).expect("the fixture name is valid"),
                ObjectUid::from(1u128),
            ),
        )
    }

    /// A definition that cannot be parsed is refused before a version exists.
    #[test]
    fn a_version_rejects_a_definition_that_does_not_parse() {
        let meta = version_meta("orders", 1);

        let error = FlowVersion::new(meta, 1, "{}")
            .expect_err("a definition without a state machine is refused");

        assert!(
            matches!(error, ExecutionError::InvalidRequest(_)),
            "a bad definition is an invalid request: {error:?}"
        );
        assert!(
            error.to_string().contains("not a valid state machine"),
            "the refusal says what failed: {error}"
        );
    }

    /// A definition that parses but fails compilation is refused with the compiler's reason and path.
    #[test]
    fn a_version_rejects_a_definition_that_does_not_compile() {
        let meta = version_meta("orders", 1);

        let error = FlowVersion::new(
            meta,
            1,
            r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","Next":"Ghost"}}}"#,
        )
        .expect_err("a definition with an undefined target is refused");

        assert!(matches!(error, ExecutionError::InvalidRequest(_)));
        assert!(
            error.to_string().contains("Ghost") && error.to_string().contains("/States/Init"),
            "the refusal carries the compiler's reason and path: {error}"
        );
    }
}
