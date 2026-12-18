use serde::{Deserialize, Serialize};

use crate::object::{ObjectKey, ObjectKind, ObjectMeta, ObjectName};

/// One immutable version of a Flow's definition (§5.2.2).
///
/// A version never changes once written — a new definition is a new version — so the row is the whole
/// history: what the flow ran, and what it ran before, both read back from the same projection. It has no
/// status: nothing about a version is observed over time, so everything a caller supplied is its spec.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlowVersion {
    pub meta: ObjectMeta,
    pub spec: FlowVersionSpec,
}

/// The definition a caller published, as the version records it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlowVersionSpec {
    pub version: u64,
    pub definition: String,
    pub checksum: u64,
}

impl FlowVersion {
    /// A version of a Flow. The checksum is derived here rather than passed in: it names the definition,
    /// so computing it at the point the definition enters keeps the two from ever disagreeing.
    pub fn new(meta: ObjectMeta, version: u64, definition: impl Into<String>) -> Self {
        let definition = definition.into();
        let checksum = fnv1a_64(&definition);
        Self {
            meta,
            spec: FlowVersionSpec {
                version,
                definition,
                checksum,
            },
        }
    }

    /// The name a version of `flow` lives under: `{flow}.v{version}`. The dot is what separates the two
    /// halves, and it is unambiguous only because a Flow name is a DNS-1123 label.
    pub fn name(flow: &ObjectName, version: u64) -> ObjectName {
        ObjectName::derived(format!("{flow}.v{version}"))
    }

    /// The address of a version of `flow`.
    pub fn key(flow: &ObjectName, version: u64) -> ObjectKey {
        ObjectKey::new(ObjectKind::FlowVersion, Self::name(flow, version))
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

    use crate::object::ObjectUid;

    fn version_of(flow: &str, version: u64) -> FlowVersion {
        let name = ObjectName::new(flow).expect("the name is valid");
        let meta = ObjectMeta::new(
            FlowVersion::key(&name, version),
            ObjectUid::new(format!("uid-{flow}-{version}")),
            100,
        );
        FlowVersion::new(meta, version, "{}")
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
        let flow = ObjectName::new("orders").expect("the name is valid");

        assert_eq!(FlowVersion::name(&flow, 1).as_str(), "orders.v1");
        assert_eq!(FlowVersion::name(&flow, 12).as_str(), "orders.v12");
        assert_eq!(
            FlowVersion::key(&flow, 12).to_string(),
            "default/default/FlowVersion/orders.v12"
        );
    }

    #[test]
    fn a_version_fingerprints_its_own_definition() {
        let version = version_of("orders", 1);

        assert_eq!(version.spec.definition, "{}");
        assert_eq!(version.spec.checksum, 0x08f4_4b07_b590_1a25);
        assert_eq!(version.meta.kind, ObjectKind::FlowVersion);
    }
}
