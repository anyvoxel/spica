use serde::{Deserialize, Serialize};

use crate::object::ObjectMeta;

/// A Flow: the definition layer's named entity (§5.2), which points at the version it currently runs.
///
/// The pointer is part of the flow rather than of its versions so that "which definition is live" is one
/// read, and a publish moves it in the same batch that appends the version — a flow therefore never names
/// a version that does not exist.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Flow {
    pub meta: ObjectMeta,
    pub latest_version: u64,
}
