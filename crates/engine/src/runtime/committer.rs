use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::watch;
use tracing::debug;

use spica_logstream::Lsn;
use spica_protocol::{ObjectKey, ObjectKind, RawObjectRef};

/// The owner scope one owner-filtered listing observed, keyed by the listed kind and the owner's exact
/// incarnation so a recreated owner does not collide with the objects it replaced.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct OwnerLock {
    kind: ObjectKind,
    owner: RawObjectRef,
}

impl OwnerLock {
    pub(crate) fn new(kind: ObjectKind, owner: RawObjectRef) -> Self {
        Self { kind, owner }
    }
}

/// The rows, kinds, and owner scopes one reconcile observed: a commit to any of them invalidates its result.
#[derive(Clone, Debug, Default)]
pub(crate) struct ReadSet {
    keys: BTreeSet<ObjectKey>,
    kinds: BTreeSet<ObjectKind>,
    owners: BTreeSet<OwnerLock>,
}

impl ReadSet {
    pub(crate) fn record_key(&mut self, key: ObjectKey) {
        self.keys.insert(key);
    }

    pub(crate) fn record_kind(&mut self, kind: ObjectKind) {
        self.kinds.insert(kind);
    }

    pub(crate) fn record_owner(&mut self, owner: OwnerLock) {
        self.owners.insert(owner);
    }

    pub(crate) fn keys(&self) -> &BTreeSet<ObjectKey> {
        &self.keys
    }

    pub(crate) fn kinds(&self) -> &BTreeSet<ObjectKind> {
        &self.kinds
    }

    pub(crate) fn owners(&self) -> &BTreeSet<OwnerLock> {
        &self.owners
    }
}

/// The rows one reconcile wrote; matching a committed or pending write is a conflict. Each owned row also
/// carries its owner tag so an owner-scoped reader can recognize a write it never read by key.
#[derive(Clone, Debug, Default)]
pub(crate) struct WriteSet {
    keys: BTreeSet<ObjectKey>,
    owners: BTreeMap<OwnerLock, ObjectKey>,
}

impl WriteSet {
    pub(crate) fn record(&mut self, key: ObjectKey) {
        self.keys.insert(key);
    }

    pub(crate) fn record_owner(&mut self, owner: OwnerLock, key: ObjectKey) {
        self.owners.entry(owner).or_insert(key);
    }

    pub(crate) fn keys(&self) -> &BTreeSet<ObjectKey> {
        &self.keys
    }

    pub(crate) fn owners(&self) -> &BTreeMap<OwnerLock, ObjectKey> {
        &self.owners
    }
}

/// A commit rejected before it reached the log.
#[derive(Clone, Debug)]
pub(crate) struct Conflict {
    pub(crate) key: ObjectKey,
    pub(crate) retry_after: Lsn,
}

#[derive(Clone, Debug)]
enum SignalState {
    Active,
    Committed { lsn: Lsn },
    RolledBack,
}

struct TxnSignal {
    state: watch::Sender<SignalState>,
}

impl TxnSignal {
    fn new() -> Arc<Self> {
        let (state, _) = watch::channel(SignalState::Active);
        Arc::new(Self { state })
    }

    fn committed(&self, lsn: Lsn) {
        self.state.send_replace(SignalState::Committed { lsn });
    }

    fn rollback(&self) {
        self.state.send_replace(SignalState::RolledBack);
    }

    async fn wait_resolution(&self) -> Option<Lsn> {
        let mut state = self.state.subscribe();
        loop {
            match state.borrow_and_update().clone() {
                SignalState::Committed { lsn } => return Some(lsn),
                SignalState::RolledBack => return None,
                SignalState::Active => {}
            }
            if state.changed().await.is_err() {
                return None;
            }
        }
    }
}

struct PendingTxn {
    reads: Arc<ReadSet>,
    writes: Arc<WriteSet>,
    signal: Arc<TxnSignal>,
}

#[derive(Default)]
struct Frontier {
    keys: HashMap<ObjectKey, Lsn>,
    kinds: HashMap<ObjectKind, (Lsn, ObjectKey)>,
    owners: HashMap<OwnerLock, (Lsn, ObjectKey)>,
}

impl Frontier {
    fn record(&mut self, lsn: Lsn, writes: &WriteSet) {
        for key in writes.keys() {
            self.keys.insert(key.clone(), lsn);
            self.kinds
                .entry(key.kind)
                .and_modify(|entry| {
                    if lsn > entry.0 {
                        *entry = (lsn, key.clone());
                    }
                })
                .or_insert_with(|| (lsn, key.clone()));
        }
        for (owner, key) in writes.owners() {
            self.owners
                .entry(owner.clone())
                .and_modify(|entry| {
                    if lsn > entry.0 {
                        *entry = (lsn, key.clone());
                    }
                })
                .or_insert_with(|| (lsn, key.clone()));
        }
    }

    fn forget(&mut self, lsn: Lsn, writes: &WriteSet) {
        for key in writes.keys() {
            if self.keys.get(key) == Some(&lsn) {
                self.keys.remove(key);
            }
            if matches!(self.kinds.get(&key.kind), Some((recorded, _)) if *recorded == lsn) {
                self.kinds.remove(&key.kind);
            }
        }
        for owner in writes.owners().keys() {
            if matches!(self.owners.get(owner), Some((recorded, _)) if *recorded == lsn) {
                self.owners.remove(owner);
            }
        }
    }

    fn conflict(
        &self,
        snapshot: Lsn,
        reads: &ReadSet,
        writes: &WriteSet,
    ) -> Option<(ObjectKey, Lsn)> {
        let mut conflict: Option<(ObjectKey, Lsn)> = None;
        let mut consider = |lsn: Lsn, key: &ObjectKey| {
            if lsn <= snapshot {
                return;
            }
            if conflict.as_ref().is_none_or(|(_, current)| lsn > *current) {
                conflict = Some((key.clone(), lsn));
            }
        };
        for key in writes.keys() {
            if let Some(&lsn) = self.keys.get(key) {
                consider(lsn, key);
            }
        }
        for key in reads.keys() {
            if let Some(&lsn) = self.keys.get(key) {
                consider(lsn, key);
            }
        }
        for kind in reads.kinds() {
            if let Some((lsn, key)) = self.kinds.get(kind) {
                consider(*lsn, key);
            }
        }
        for owner in reads.owners() {
            if let Some((lsn, key)) = self.owners.get(owner) {
                consider(*lsn, key);
            }
        }
        conflict
    }
}

#[derive(Default)]
struct State {
    pending: BTreeMap<u64, PendingTxn>,
    history: BTreeMap<Lsn, Arc<WriteSet>>,
    frontier: Frontier,
}

impl State {
    fn prune_history(&mut self, floor: Lsn) {
        while let Some((&lsn, _)) = self.history.first_key_value() {
            if lsn > floor {
                break;
            }
            let (lsn, writes) = self
                .history
                .pop_first()
                .expect("the first history entry exists");
            self.frontier.forget(lsn, &writes);
        }
    }
}

#[derive(Default)]
struct SnapshotRetention {
    snapshots: Mutex<BTreeMap<Lsn, usize>>,
}

impl SnapshotRetention {
    fn lock(&self) -> MutexGuard<'_, BTreeMap<Lsn, usize>> {
        self.snapshots
            .lock()
            .expect("the snapshot retention lock is never poisoned")
    }

    fn pin(self: &Arc<Self>, snapshot: Lsn) -> SnapshotPin {
        *self.lock().entry(snapshot).or_insert(0) += 1;
        SnapshotPin {
            retention: Arc::clone(self),
            snapshot,
        }
    }

    fn floor(&self, applied: Lsn) -> Lsn {
        self.lock()
            .first_key_value()
            .map(|(snapshot, _)| *snapshot)
            .unwrap_or(applied)
    }
}

struct SnapshotPin {
    retention: Arc<SnapshotRetention>,
    snapshot: Lsn,
}

impl Drop for SnapshotPin {
    fn drop(&mut self) {
        let mut snapshots = self.retention.lock();
        let Some(count) = snapshots.get_mut(&self.snapshot) else {
            return;
        };
        if *count == 1 {
            snapshots.remove(&self.snapshot);
        } else {
            *count -= 1;
        }
    }
}

enum ReserveOutcome {
    Ready(Reservation),
    Conflict(Conflict),
    Wait {
        key: ObjectKey,
        signal: Arc<TxnSignal>,
    },
}

/// Validates and records commits against the projection's snapshot view.
///
/// Validation follows the exact log-prefix order, not merely serializability or SSI: any committed
/// or pending write overlapping the read/write scopes after the transaction's snapshot conflicts,
/// even when an alternate serial order would avoid a cycle. Log order is the serialization order;
/// admitting a transaction after a concurrent write it never observed could leak state, such as
/// deleting an owner after a child insert missed by an empty-list check. Pending reservations
/// preserve this hold across append, and the first conflicting session owns the log order.
///
/// Committed history is kept until no active snapshot can observe it, and no commit waits while
/// holding the state lock.
pub(crate) struct Committer {
    retention: Arc<SnapshotRetention>,
    state: Mutex<State>,
    applied: watch::Sender<Lsn>,
    applied_through: AtomicU64,
    next_id: AtomicU64,
}

impl Committer {
    pub(crate) fn new() -> Self {
        let (applied, _) = watch::channel(Lsn::INVALID);
        Self {
            retention: Arc::new(SnapshotRetention::default()),
            state: Mutex::new(State::default()),
            applied,
            applied_through: AtomicU64::new(Lsn::INVALID.as_u64()),
            next_id: AtomicU64::new(0),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .expect("the committer lock is never poisoned")
    }

    pub(crate) fn track(self: &Arc<Self>, snapshot: Lsn) -> ActiveTransaction {
        ActiveTransaction {
            snapshot,
            _pin: self.retention.pin(snapshot),
            reads: None,
            writes: None,
        }
    }

    /// Validate a reconcile's final read and write sets. The first conflicting commit that reserves owns
    /// the log order; a later one waits for it to settle before retrying.
    pub(crate) async fn reserve(
        self: Arc<Self>,
        active: ActiveTransaction,
    ) -> Result<Reservation, Conflict> {
        let ActiveTransaction {
            snapshot,
            _pin,
            reads,
            writes,
        } = active;
        let reads = reads.unwrap_or_else(|| Arc::new(ReadSet::default()));
        let writes = writes.unwrap_or_else(|| Arc::new(WriteSet::default()));
        let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        let signal = TxnSignal::new();
        loop {
            match self.reserve_now(id, snapshot, &reads, &writes, &signal) {
                ReserveOutcome::Ready(reservation) => return Ok(reservation),
                ReserveOutcome::Conflict(conflict) => return Err(conflict),
                ReserveOutcome::Wait {
                    key,
                    signal: other_signal,
                } => {
                    let retry_after = other_signal.wait_resolution().await.unwrap_or(Lsn::INVALID);
                    if retry_after == Lsn::INVALID || retry_after > snapshot {
                        return Err(Conflict { key, retry_after });
                    }
                    // The pending commit is already visible in this transaction's snapshot, so the
                    // reconcile read rows that include it; validate the same sets again.
                    debug!(
                        txn = id,
                        %key,
                        %retry_after,
                        "pending commit already lies within the snapshot; reserving again"
                    );
                }
            }
        }
    }

    fn reserve_now(
        self: &Arc<Self>,
        id: u64,
        snapshot: Lsn,
        reads: &Arc<ReadSet>,
        writes: &Arc<WriteSet>,
        signal: &Arc<TxnSignal>,
    ) -> ReserveOutcome {
        let mut state = self.lock();
        if let Some((key, lsn)) = state.frontier.conflict(snapshot, reads, writes) {
            debug!(txn = id, key = %key, retry_after = %lsn, "commit conflicts with committed history");
            return ReserveOutcome::Conflict(Conflict {
                key,
                retry_after: lsn,
            });
        }

        let wait = state.pending.values().find_map(|entry| {
            pending_conflict(entry, reads, writes).map(|key| (key, Arc::clone(&entry.signal)))
        });
        if let Some((key, other_signal)) = wait {
            debug!(txn = id, %key, "commit waits for an earlier pending session");
            return ReserveOutcome::Wait {
                key,
                signal: other_signal,
            };
        }

        state.pending.insert(
            id,
            PendingTxn {
                reads: Arc::clone(reads),
                writes: Arc::clone(writes),
                signal: Arc::clone(signal),
            },
        );
        ReserveOutcome::Ready(Reservation {
            committer: Arc::clone(self),
            id,
            signal: Arc::clone(signal),
            armed: true,
        })
    }

    fn finish_commit(&self, id: u64, signal: &Arc<TxnSignal>, lsn: Lsn) {
        let mut state = self.lock();
        let Some(entry) = state.pending.remove(&id) else {
            drop(state);
            debug!(txn = id, %lsn, "a reservation was no longer tracked at commit");
            signal.rollback();
            return;
        };
        state.frontier.record(lsn, &entry.writes);
        state.history.insert(lsn, Arc::clone(&entry.writes));
        let keys = entry.writes.keys().len();
        let floor = self
            .retention
            .floor(Lsn::new(self.applied_through.load(Ordering::Acquire)));
        state.prune_history(floor);
        drop(state);
        entry.signal.committed(lsn);
        debug!(txn = id, %lsn, keys, "committed transaction history");
    }

    fn abort_pending(&self, id: u64) {
        let entry = self.lock().pending.remove(&id);
        if let Some(entry) = entry {
            entry.signal.rollback();
        }
    }

    /// The applier applied every batch through `last_lsn`; sessions waiting for visibility can now retry.
    pub(crate) fn applied(&self, last_lsn: Lsn) {
        let target = last_lsn.as_u64();
        if target <= self.applied_through.load(Ordering::Acquire) {
            return;
        }
        self.applied.send_modify(|applied| {
            if last_lsn > *applied {
                *applied = last_lsn;
            }
        });
        self.applied_through.fetch_max(target, Ordering::Release);
    }

    pub(crate) async fn wait_for_applied(&self, lsn: Lsn) {
        if lsn == Lsn::INVALID {
            return;
        }
        let mut applied = self.applied.subscribe();
        loop {
            if *applied.borrow_and_update() >= lsn {
                return;
            }
            if applied.changed().await.is_err() {
                return;
            }
        }
    }
}

fn owner_conflict(reads: &ReadSet, writes: &WriteSet) -> Option<ObjectKey> {
    writes
        .owners()
        .iter()
        .find_map(|(owner, key)| reads.owners().contains(owner).then(|| key.clone()))
}

fn pending_conflict(entry: &PendingTxn, reads: &ReadSet, writes: &WriteSet) -> Option<ObjectKey> {
    writes
        .keys()
        .iter()
        .find(|key| entry.writes.keys().contains(*key))
        .cloned()
        .or_else(|| {
            entry
                .writes
                .keys()
                .iter()
                .find(|key| reads.keys().contains(*key) || reads.kinds().contains(&key.kind))
                .cloned()
        })
        .or_else(|| owner_conflict(reads, entry.writes.as_ref()))
        .or_else(|| {
            writes
                .keys()
                .iter()
                .find(|key| {
                    entry.reads.keys().contains(*key) || entry.reads.kinds().contains(&key.kind)
                })
                .cloned()
                .or_else(|| owner_conflict(entry.reads.as_ref(), writes))
        })
}

pub(crate) struct ActiveTransaction {
    snapshot: Lsn,
    _pin: SnapshotPin,
    reads: Option<Arc<ReadSet>>,
    writes: Option<Arc<WriteSet>>,
}

impl ActiveTransaction {
    pub(crate) fn set_sets(
        &mut self,
        reads: impl Into<Arc<ReadSet>>,
        writes: impl Into<Arc<WriteSet>>,
    ) {
        self.reads = Some(reads.into());
        self.writes = Some(writes.into());
    }
}

pub(crate) struct Reservation {
    committer: Arc<Committer>,
    id: u64,
    signal: Arc<TxnSignal>,
    armed: bool,
}

impl Reservation {
    pub(crate) fn commit(mut self, lsn: Lsn) {
        self.armed = false;
        self.committer.finish_commit(self.id, &self.signal, lsn);
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.armed {
            self.committer.abort_pending(self.id);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use spica_protocol::{ObjectKind, ObjectName, ObjectUid};

    use super::*;

    fn key(kind: ObjectKind, name: &str) -> ObjectKey {
        ObjectKey::new(
            kind,
            ObjectName::new(name).expect("a fixture name is a label"),
        )
    }

    fn owner(kind: ObjectKind, name: &str, uid: u128) -> RawObjectRef {
        RawObjectRef::new(
            kind,
            ObjectName::new(name).expect("a fixture owner name is a label"),
            ObjectUid::from(uid),
        )
    }

    fn writes(keys: &[ObjectKey]) -> WriteSet {
        let mut set = WriteSet::default();
        for key in keys {
            set.record(key.clone());
        }
        set
    }

    fn writes_owned(key: &ObjectKey, owner: OwnerLock) -> WriteSet {
        let mut set = WriteSet::default();
        set.record(key.clone());
        set.record_owner(owner, key.clone());
        set
    }

    fn reads_keys(keys: &[ObjectKey]) -> ReadSet {
        let mut set = ReadSet::default();
        for key in keys {
            set.record_key(key.clone());
        }
        set
    }

    fn reads_kinds(kinds: &[ObjectKind]) -> ReadSet {
        let mut set = ReadSet::default();
        for kind in kinds {
            set.record_kind(*kind);
        }
        set
    }

    fn reads_owners(owners: &[OwnerLock]) -> ReadSet {
        let mut set = ReadSet::default();
        for owner in owners {
            set.record_owner(owner.clone());
        }
        set
    }

    fn track_with(
        committer: &Arc<Committer>,
        snapshot: Lsn,
        reads: ReadSet,
        writes: WriteSet,
    ) -> ActiveTransaction {
        let mut active = committer.track(snapshot);
        active.set_sets(reads, writes);
        active
    }

    async fn commit(committer: &Arc<Committer>, writes: WriteSet, lsn: Lsn) {
        let active = track_with(committer, Lsn::new(0), ReadSet::default(), writes);
        committer
            .clone()
            .reserve(active)
            .await
            .expect("the commit reserves")
            .commit(lsn);
    }

    #[tokio::test]
    async fn committed_writes_conflict_with_stale_writes_point_reads_and_kind_reads() {
        let committer = Arc::new(Committer::new());
        let flow = key(ObjectKind::Flow, "orders");
        commit(&committer, writes(std::slice::from_ref(&flow)), Lsn::new(3)).await;

        let stale_write = track_with(
            &committer,
            Lsn::new(2),
            ReadSet::default(),
            writes(std::slice::from_ref(&flow)),
        );
        let conflict = committer
            .clone()
            .reserve(stale_write)
            .await
            .err()
            .expect("a stale write conflicts");
        assert_eq!(conflict.key, flow);
        assert_eq!(conflict.retry_after, Lsn::new(3));

        let stale_read = track_with(
            &committer,
            Lsn::new(2),
            reads_keys(std::slice::from_ref(&flow)),
            writes(&[key(ObjectKind::Fiber, "other")]),
        );
        let conflict = committer
            .clone()
            .reserve(stale_read)
            .await
            .err()
            .expect("a stale read conflicts");
        assert_eq!(conflict.key, flow);
        assert_eq!(conflict.retry_after, Lsn::new(3));

        let job = key(ObjectKind::Job, "run-1-1");
        commit(&committer, writes(std::slice::from_ref(&job)), Lsn::new(4)).await;
        let stale_kind = track_with(
            &committer,
            Lsn::new(2),
            reads_kinds(&[ObjectKind::Job]),
            writes(&[key(ObjectKind::Fiber, "other")]),
        );
        let conflict = committer
            .clone()
            .reserve(stale_kind)
            .await
            .err()
            .expect("a stale kind read conflicts");
        assert_eq!(conflict.key, job, "the latest conflicting commit wins");
        assert_eq!(conflict.retry_after, Lsn::new(4));
    }

    #[tokio::test]
    async fn a_stale_commit_reports_the_latest_conflict_across_key_and_owner_scopes() {
        let committer = Arc::new(Committer::new());
        let flow = key(ObjectKind::Flow, "orders");
        let job = key(ObjectKind::Job, "run-1-1");
        let owner_lock = OwnerLock::new(ObjectKind::Job, owner(ObjectKind::Activity, "act-a", 11));
        commit(&committer, writes(std::slice::from_ref(&flow)), Lsn::new(3)).await;
        commit(
            &committer,
            writes_owned(&job, owner_lock.clone()),
            Lsn::new(5),
        )
        .await;

        let stale = track_with(
            &committer,
            Lsn::new(2),
            reads_owners(&[owner_lock]),
            writes(std::slice::from_ref(&flow)),
        );
        let conflict = committer
            .clone()
            .reserve(stale)
            .await
            .err()
            .expect("both scopes conflict");
        assert_eq!(conflict.key, job);
        assert_eq!(conflict.retry_after, Lsn::new(5));
    }

    #[tokio::test]
    async fn an_owner_scoped_read_conflicts_only_with_writes_under_that_owner() {
        let committer = Arc::new(Committer::new());
        let job_a = key(ObjectKind::Job, "run-1-1");
        let job_b = key(ObjectKind::Job, "run-2-1");
        let owner_a = OwnerLock::new(ObjectKind::Job, owner(ObjectKind::Activity, "act-a", 11));
        let owner_b = OwnerLock::new(ObjectKind::Job, owner(ObjectKind::Activity, "act-b", 22));
        commit(&committer, writes_owned(&job_b, owner_b), Lsn::new(3)).await;

        let unrelated = track_with(
            &committer,
            Lsn::new(2),
            reads_owners(std::slice::from_ref(&owner_a)),
            writes(&[key(ObjectKind::Flow, "orders")]),
        );
        committer
            .clone()
            .reserve(unrelated)
            .await
            .expect("another owner's write does not conflict")
            .commit(Lsn::new(4));

        commit(
            &committer,
            writes_owned(&job_a, owner_a.clone()),
            Lsn::new(5),
        )
        .await;
        let stale = track_with(
            &committer,
            Lsn::new(4),
            reads_owners(&[owner_a]),
            writes(&[key(ObjectKind::Flow, "other")]),
        );
        let conflict = committer
            .clone()
            .reserve(stale)
            .await
            .err()
            .expect("a write under the read owner conflicts");
        assert_eq!(conflict.key, job_a);
        assert_eq!(conflict.retry_after, Lsn::new(5));
    }

    #[tokio::test]
    async fn a_pending_owner_reader_blocks_only_writes_under_that_owner() {
        let committer = Arc::new(Committer::new());
        let job_a = key(ObjectKind::Job, "run-1-1");
        let job_b = key(ObjectKind::Job, "run-2-1");
        let owner_a = OwnerLock::new(ObjectKind::Job, owner(ObjectKind::Activity, "act-a", 11));
        let owner_b = OwnerLock::new(ObjectKind::Job, owner(ObjectKind::Activity, "act-b", 22));
        let reader = track_with(
            &committer,
            Lsn::new(1),
            reads_owners(std::slice::from_ref(&owner_a)),
            writes(&[key(ObjectKind::Flow, "orders")]),
        );
        let reader = committer
            .clone()
            .reserve(reader)
            .await
            .expect("the owner reader reserves");

        let elsewhere = track_with(
            &committer,
            Lsn::new(2),
            ReadSet::default(),
            writes_owned(&job_b, owner_b),
        );
        let elsewhere = committer
            .clone()
            .reserve(elsewhere)
            .await
            .expect("another owner's write reserves while the reader is pending");
        drop(elsewhere);

        let writer = track_with(
            &committer,
            Lsn::new(2),
            ReadSet::default(),
            writes_owned(&job_a, owner_a),
        );
        let waiting = tokio::spawn({
            let committer = Arc::clone(&committer);
            async move { committer.reserve(writer).await }
        });
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert!(
            !waiting.is_finished(),
            "the same-owner writer waits for the pending reader"
        );
        reader.commit(Lsn::new(11));
        match waiting.await.expect("the waiter finishes") {
            Err(conflict) => {
                assert_eq!(conflict.key, job_a);
                assert_eq!(conflict.retry_after, Lsn::new(11));
            }
            Ok(_) => panic!("the same-owner writer must wait for the pending reader"),
        }
    }

    #[tokio::test]
    async fn a_pending_owner_writer_blocks_a_later_owner_scoped_reader() {
        let committer = Arc::new(Committer::new());
        let job = key(ObjectKind::Job, "run-1-1");
        let owner_lock = OwnerLock::new(ObjectKind::Job, owner(ObjectKind::Activity, "act-a", 11));
        let writer = track_with(
            &committer,
            Lsn::new(1),
            ReadSet::default(),
            writes_owned(&job, owner_lock.clone()),
        );
        let writer = committer
            .clone()
            .reserve(writer)
            .await
            .expect("the owner writer reserves");
        let reader = track_with(
            &committer,
            Lsn::new(2),
            reads_owners(&[owner_lock]),
            writes(&[key(ObjectKind::Flow, "orders")]),
        );
        let waiting = tokio::spawn({
            let committer = Arc::clone(&committer);
            async move { committer.reserve(reader).await }
        });
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert!(
            !waiting.is_finished(),
            "the owner reader waits for the pending same-owner writer"
        );
        writer.commit(Lsn::new(11));
        match waiting.await.expect("the waiter finishes") {
            Err(conflict) => {
                assert_eq!(conflict.key, job);
                assert_eq!(conflict.retry_after, Lsn::new(11));
            }
            Ok(_) => panic!("the owner reader must wait for the pending writer"),
        }
    }

    #[tokio::test]
    async fn a_later_conflicting_writer_waits_for_the_pending_commit_and_retries_after_its_lsn() {
        let committer = Arc::new(Committer::new());
        let flow = key(ObjectKind::Flow, "orders");
        let first = track_with(
            &committer,
            Lsn::new(1),
            ReadSet::default(),
            writes(std::slice::from_ref(&flow)),
        );
        let first = committer
            .clone()
            .reserve(first)
            .await
            .expect("the first write reserves");
        let later = track_with(
            &committer,
            Lsn::new(2),
            ReadSet::default(),
            writes(std::slice::from_ref(&flow)),
        );
        let waiting = tokio::spawn({
            let committer = Arc::clone(&committer);
            async move { committer.reserve(later).await }
        });
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert!(
            !waiting.is_finished(),
            "the later write waits instead of cancelling the pending one"
        );
        first.commit(Lsn::new(7));
        match waiting.await.expect("the waiter finishes") {
            Err(conflict) => {
                assert_eq!(conflict.key, flow);
                assert_eq!(conflict.retry_after, Lsn::new(7));
            }
            Ok(_) => panic!("the later write must wait for the pending commit"),
        }
    }

    #[tokio::test]
    async fn a_pending_commit_within_the_waiters_snapshot_does_not_conflict() {
        let committer = Arc::new(Committer::new());
        let flow = key(ObjectKind::Flow, "orders");
        let first = track_with(
            &committer,
            Lsn::new(1),
            ReadSet::default(),
            writes(std::slice::from_ref(&flow)),
        );
        let first = committer
            .clone()
            .reserve(first)
            .await
            .expect("the first write reserves");
        let later = track_with(
            &committer,
            Lsn::new(7),
            ReadSet::default(),
            writes(std::slice::from_ref(&flow)),
        );
        let waiting = tokio::spawn({
            let committer = Arc::clone(&committer);
            async move { committer.reserve(later).await }
        });
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert!(
            !waiting.is_finished(),
            "the later write waits for the pending commit"
        );
        first.commit(Lsn::new(7));
        let reservation = waiting
            .await
            .expect("the waiter finishes")
            .expect("a pending commit already visible in the snapshot does not conflict");
        reservation.commit(Lsn::new(8));
    }

    #[tokio::test]
    async fn a_waiter_is_released_when_the_pending_reservation_is_aborted() {
        let committer = Arc::new(Committer::new());
        let flow = key(ObjectKind::Flow, "orders");
        let first = track_with(
            &committer,
            Lsn::new(1),
            ReadSet::default(),
            writes(std::slice::from_ref(&flow)),
        );
        let first = committer
            .clone()
            .reserve(first)
            .await
            .expect("the first write reserves");
        let later = track_with(
            &committer,
            Lsn::new(2),
            ReadSet::default(),
            writes(std::slice::from_ref(&flow)),
        );
        let waiting = tokio::spawn({
            let committer = Arc::clone(&committer);
            async move { committer.reserve(later).await }
        });
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        drop(first);
        match waiting.await.expect("the waiter finishes") {
            Err(conflict) => {
                assert_eq!(conflict.key, flow);
                assert_eq!(conflict.retry_after, Lsn::INVALID);
            }
            Ok(_) => panic!("the aborted reservation must not let the later write through"),
        }
    }

    #[tokio::test]
    async fn a_pending_reader_blocks_a_later_writer_of_what_it_read() {
        let committer = Arc::new(Committer::new());
        let job = key(ObjectKind::Job, "run-1-1");
        let write = key(ObjectKind::Flow, "orders");
        let reader = track_with(
            &committer,
            Lsn::new(1),
            reads_kinds(&[ObjectKind::Job]),
            writes(&[write]),
        );
        let reader = committer
            .clone()
            .reserve(reader)
            .await
            .expect("the reader's write reserves");
        let writer = track_with(
            &committer,
            Lsn::new(2),
            ReadSet::default(),
            writes(std::slice::from_ref(&job)),
        );
        let waiting = tokio::spawn({
            let committer = Arc::clone(&committer);
            async move { committer.reserve(writer).await }
        });
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert!(
            !waiting.is_finished(),
            "the writer waits for the pending reader"
        );
        reader.commit(Lsn::new(11));
        match waiting.await.expect("the waiter finishes") {
            Err(conflict) => {
                assert_eq!(conflict.key, job);
                assert_eq!(conflict.retry_after, Lsn::new(11));
            }
            Ok(_) => panic!("the later writer must wait for the pending reader"),
        }
    }

    #[tokio::test]
    async fn history_is_pruned_only_below_the_oldest_active_snapshot_or_applied_cursor() {
        let committer = Arc::new(Committer::new());
        let active = committer.track(Lsn::new(1));
        commit(
            &committer,
            writes(&[key(ObjectKind::Flow, "orders")]),
            Lsn::new(4),
        )
        .await;
        committer.applied(Lsn::new(4));
        commit(
            &committer,
            writes(&[key(ObjectKind::Flow, "billing")]),
            Lsn::new(5),
        )
        .await;
        assert!(
            committer.lock().history.contains_key(&Lsn::new(4)),
            "an active snapshot still needs history above it"
        );

        drop(active);
        commit(
            &committer,
            writes(&[key(ObjectKind::Flow, "shipping")]),
            Lsn::new(6),
        )
        .await;
        {
            let state = committer.lock();
            assert!(
                !state.history.contains_key(&Lsn::new(4)),
                "history at or below the applied cursor is pruned once no snapshot pins it"
            );
            assert!(
                state.history.contains_key(&Lsn::new(5))
                    && state.history.contains_key(&Lsn::new(6)),
                "commits newer than the applied cursor are retained"
            );
            assert!(
                !state
                    .frontier
                    .keys
                    .contains_key(&key(ObjectKind::Flow, "orders")),
                "pruned writes leave the frontier"
            );
        }

        committer.applied(Lsn::new(5));
        commit(
            &committer,
            writes(&[key(ObjectKind::Flow, "inventory")]),
            Lsn::new(7),
        )
        .await;
        let state = committer.lock();
        assert!(!state.history.contains_key(&Lsn::new(5)));
        assert!(state.history.contains_key(&Lsn::new(6)));
        assert!(state.history.contains_key(&Lsn::new(7)));
    }

    #[tokio::test]
    async fn a_waiter_wakes_only_once_the_projection_reaches_its_target() {
        let committer = Arc::new(Committer::new());
        let mut waiter = tokio::spawn({
            let committer = Arc::clone(&committer);
            async move { committer.wait_for_applied(Lsn::new(5)).await }
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut waiter)
                .await
                .is_err(),
            "nothing below the target resolves the wait"
        );
        committer.applied(Lsn::new(4));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut waiter)
                .await
                .is_err()
        );
        committer.applied(Lsn::new(5));
        tokio::time::timeout(Duration::from_millis(100), waiter)
            .await
            .expect("the waiter resolves")
            .expect("the waiter task finishes");
        committer.wait_for_applied(Lsn::INVALID).await;
    }
}
