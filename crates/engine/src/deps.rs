use std::sync::Arc;

use crate::storage::Storage;

/// The ambient inputs a reconcile needs, so a reconciler's signature does not grow one parameter per
/// dependency as the engine gains them. Cheap to copy: it is a bag of handles.
// TODO(deps): the clock and the id generator land here with the states that need them.
#[derive(Clone)]
pub struct Deps {
    pub(crate) storage: Arc<dyn Storage>,
}

impl Deps {
    pub(crate) fn new(storage: Arc<dyn Storage>) -> Self {
        Self { storage }
    }
}
