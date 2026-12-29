//! Replicate complete SQLite actors under a separate keyspace.
//! Callers must fence the source before activating a restored destination.
use super::*;
use atto_object_store::{Condition, Error as ObjectError, Object, Version};
use atto_storage_sqlite::snapshot::Snapshot;
struct Ledger<'a, T>(&'a mut T);
impl<T: ObjectStore> ObjectStore for Ledger<'_, T> {
    fn get(&self, key: &str) -> Result<Option<Object>, ObjectError> {
        self.0.get(&format!("ledger/v1/{key}"))
    }
    fn put(
        &mut self,
        key: &str,
        bytes: Vec<u8>,
        condition: Condition,
    ) -> Result<Version, ObjectError> {
        self.0.put(&format!("ledger/v1/{key}"), bytes, condition)
    }
}
/// Stop between blocking provider calls. A submitted manifest may still commit.
pub fn replicate(
    local: &mut Store,
    remote: &mut impl ObjectStore,
    actor: &str,
    epoch: i64,
    cancelled: impl Fn() -> bool,
) -> Result<Outcome, Error> {
    if cancelled() {
        return Err(Error::Cancelled);
    }
    let s = local.snapshot(actor, epoch)?;
    let mut ledger = Ledger(remote);
    let generation = match restore(&ledger, actor)? {
        None => 1,
        Some((head, bytes)) => {
            if head.schema_version != 1
                || head.epoch > epoch as u64
                || head.journal_position > s.position
            {
                return Err(Error::Regression);
            }
            if head.journal_position == s.position {
                if bytes != s.bytes {
                    return Err(Error::Divergence);
                }
                if head.epoch == epoch as u64 {
                    return Ok(Outcome::Unchanged);
                }
            }
            head.generation.checked_add(1).ok_or(Error::Exhausted)?
        }
    };
    if cancelled() {
        return Err(Error::Cancelled);
    }
    let staged = prepare(
        &mut ledger,
        actor,
        epoch as u64,
        generation,
        s.position,
        1,
        s.bytes,
    )?;
    if cancelled() {
        return Err(Error::Cancelled);
    }
    if local.snapshot(actor, epoch)?.position != s.position {
        return Err(Error::Divergence);
    }
    publish(&mut ledger, staged)?;
    Ok(Outcome::Published {
        generation,
        revision: s.position,
    })
}
/// Require the externally selected generation, epoch and position before import.
pub fn recover(
    local: &mut Store,
    remote: &mut impl ObjectStore,
    actor: &str,
    expected: (u64, u64, u64),
    new_epoch: i64,
) -> Result<(), Error> {
    let (m, bytes) = restore(&Ledger(remote), actor)?.ok_or(Error::Missing)?;
    if m.schema_version != 1 || (m.generation, m.epoch, m.journal_position) != expected {
        return Err(Error::Regression);
    }
    let epoch = i64::try_from(m.epoch).map_err(|_| Error::Regression)?;
    local.restore_snapshot(
        actor,
        new_epoch,
        &Snapshot {
            epoch,
            position: m.journal_position,
            bytes,
        },
    )?;
    Ok(())
}
pub fn run(
    local: &mut Store,
    remote: &mut impl ObjectStore,
    actor: &str,
    epoch: i64,
    interval: Duration,
    stop: &Receiver<()>,
) -> Result<(), Error> {
    if interval.is_zero() {
        return Err(Error::InvalidInterval);
    }
    loop {
        match replicate(local, remote, actor, epoch, || {
            !matches!(stop.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty))
        }) {
            Err(Error::Cancelled) => return Ok(()),
            result => {
                result?;
            }
        }
        match stop.recv_timeout(interval) {
            Err(RecvTimeoutError::Timeout) => {}
            _ => return Ok(()),
        }
    }
}
/// Trusted coordinator only. Drain admissions and external dispatch before calling.
/// A successful retirement is permanent, including on subsequent network failure.
/// Retry from the same database with the original guard and destination. The
/// authority payload is reserved for the selected ledger manifest in this profile.
pub mod handoff {
    use super::*;
    use atto_fencing::authority::{self, Guard, Phase, Record};
    #[derive(Debug)]
    pub enum Failure {
        Authority(authority::Error),
        Replication(Error),
        Conflict,
    }
    impl From<authority::Error> for Failure {
        fn from(e: authority::Error) -> Self {
            Self::Authority(e)
        }
    }
    impl From<Error> for Failure {
        fn from(e: Error) -> Self {
            Self::Replication(e)
        }
    }
    fn pointer(destination: &str, head: &atto_checkpoint::publication::Manifest) -> Vec<u8> {
        let mut p = b"ATH1".to_vec();
        p.extend_from_slice(&head.generation.to_be_bytes());
        p.extend_from_slice(&head.epoch.to_be_bytes());
        p.extend_from_slice(&head.journal_position.to_be_bytes());
        p.extend_from_slice(&head.digest);
        p.extend_from_slice(destination.as_bytes());
        p
    }
    pub fn transfer(
        source: &mut Store,
        remote: &mut impl ObjectStore,
        actor: &str,
        guard: &Guard,
        destination: &str,
    ) -> Result<Record, Failure> {
        transfer_with(
            source,
            remote,
            actor,
            guard,
            destination,
            |store, staged| Ok(authority::transfer(store, actor, staged, destination)?),
        )
    }
    /// Use only with exclusive control over all authority mutation paths.
    /// The callback collects votes for the exact staged record. Lack of a
    /// majority leaves the source retired and the handoff resumable.
    #[cfg(feature = "quorum")]
    pub fn transfer_quorum(
        source: &mut Store,
        remote: &mut impl ObjectStore,
        actor: &str,
        guard: &Guard,
        destination: &str,
        membership: &atto_consensus::Membership,
        collect: impl FnOnce(&authority::quorum::Proposal) -> Result<Vec<atto_consensus::Vote>, Failure>,
    ) -> Result<Record, Failure> {
        transfer_with(
            source,
            remote,
            actor,
            guard,
            destination,
            |store, staged| {
                let proposal = authority::quorum::propose(store, actor, staged, destination)?;
                let votes = collect(&proposal)?;
                Ok(authority::quorum::transfer(
                    store,
                    actor,
                    staged,
                    destination,
                    membership,
                    &votes,
                )?)
            },
        )
    }
    fn transfer_with<S: ObjectStore>(
        source: &mut Store,
        remote: &mut S,
        actor: &str,
        guard: &Guard,
        destination: &str,
        commit: impl FnOnce(&mut S, &Guard) -> Result<Record, Failure>,
    ) -> Result<Record, Failure> {
        if destination.is_empty()
            || destination.len() > 128
            || destination == guard.owner
            || guard.epoch >= i64::MAX as u64
            || guard.revision == u64::MAX
        {
            return Err(Failure::Conflict);
        }
        let mut current = authority::read(remote, actor)?;
        if current.phase != Phase::Active {
            return Err(Failure::Conflict);
        }
        let staged = current.owner == guard.owner
            && current.epoch == guard.epoch
            && current.revision == guard.revision + 1;
        let done = current.owner == destination
            && current.epoch == guard.epoch + 1
            && current.revision == guard.revision + 1;
        if current.guard() != *guard && !staged && !done {
            return Err(Failure::Conflict);
        }
        let epoch = guard.epoch as i64;
        let cut = if staged || done {
            source.snapshot(actor, epoch)
        } else {
            source.retire_for_handoff(actor, epoch, destination)
        }
        .map_err(Error::Local)?;
        if !staged && !done {
            replicate(source, remote, actor, epoch, || false)?;
        }
        let (head, bytes) = restore(&Ledger(remote), actor)
            .map_err(Error::Checkpoint)?
            .ok_or(Error::Missing)?;
        if head.schema_version != 1
            || head.epoch != guard.epoch
            || head.journal_position != cut.position
            || bytes != cut.bytes
        {
            return Err(Failure::Conflict);
        }
        let payload = pointer(destination, &head);
        if staged || done {
            if current.payload != payload {
                return Err(Failure::Conflict);
            }
            if source
                .retire_for_handoff(actor, epoch, destination)
                .map_err(Error::Local)?
                != cut
            {
                return Err(Failure::Conflict);
            }
            if done {
                return Ok(current);
            }
        } else {
            current = authority::commit(remote, actor, guard, payload)?;
        }
        commit(remote, &current.guard())
    }
    /// Restore into a vacant database owned exclusively by the authorized target.
    /// Keep it offline until ownership is rechecked. On ambiguity leave it offline.
    pub fn install(
        target: &mut Store,
        remote: &mut impl ObjectStore,
        actor: &str,
        expected: &Guard,
    ) -> Result<(), Failure> {
        let current = authority::read(remote, actor)?;
        if current.guard() != *expected || current.phase != Phase::Active {
            return Err(Failure::Conflict);
        }
        let (head, bytes) = restore(&Ledger(remote), actor)
            .map_err(Error::Checkpoint)?
            .ok_or(Error::Missing)?;
        if head.schema_version != 1
            || head.epoch.checked_add(1) != Some(expected.epoch)
            || current.payload != pointer(&expected.owner, &head)
        {
            return Err(Failure::Conflict);
        }
        let next = i64::try_from(expected.epoch).map_err(|_| Failure::Conflict)?;
        let s = Snapshot {
            epoch: next - 1,
            position: head.journal_position,
            bytes,
        };
        match target.restore_snapshot(actor, next, &s) {
            Ok(()) => {}
            Err(LocalError::RevisionMismatch) => {
                let existing = target.snapshot(actor, next).map_err(Error::Local)?;
                if existing.position != s.position || existing.bytes != s.bytes {
                    return Err(Failure::Conflict);
                }
            }
            Err(e) => return Err(Error::Local(e).into()),
        }
        if authority::read(remote, actor)? != current {
            return Err(Failure::Conflict);
        }
        Ok(())
    }
    #[cfg(test)]
    mod tests {
        use super::*;
        use atto_storage_sqlite::{cas::SqliteCas, messaging::Receipt};
        struct Fault {
            store: SqliteCas,
            remaining: usize,
        }
        impl ObjectStore for Fault {
            fn get(&self, key: &str) -> Result<Option<Object>, ObjectError> {
                self.store.get(key)
            }
            fn put(
                &mut self,
                key: &str,
                bytes: Vec<u8>,
                condition: Condition,
            ) -> Result<Version, ObjectError> {
                let v = self.store.put(key, bytes, condition)?;
                if key.starts_with("authority/") && self.remaining > 0 {
                    self.remaining -= 1;
                    if self.remaining == 0 {
                        return Err(ObjectError::Backend("lost response".into()));
                    }
                }
                Ok(v)
            }
        }
        #[cfg(feature = "quorum")]
        #[test]
        fn minority_cannot_cut_over_then_majority_can_resume() {
            use atto_consensus::Membership;
            use ed25519_dalek::SigningKey;
            let keys = [11u8, 22, 33].map(|n| SigningKey::from_bytes(&[n; 32]));
            let config =
                Membership::new([1; 32], keys.each_ref().map(|k| k.verifying_key())).unwrap();
            let d = tempfile::tempdir().unwrap();
            let mut source = Store::open(d.path().join("source")).unwrap();
            let mut destination = Store::open(d.path().join("destination")).unwrap();
            let mut control = SqliteCas::open(d.path().join("control")).unwrap();
            let guard = authority::create(&mut control, "x", "a", vec![])
                .unwrap()
                .guard();
            source.acquire("x").unwrap();
            source
                .apply_message("x", 1, 0, "m", b"input", b"state", b"pending")
                .unwrap();
            let attempt = |n: usize, source: &mut Store, control: &mut SqliteCas| {
                transfer_quorum(source, control, "x", &guard, "b", &config, |proposal| {
                    let votes = keys[..n]
                        .iter()
                        .enumerate()
                        .map(|(i, k)| {
                            let mut journal =
                                SqliteCas::open(d.path().join(format!("vote-{i}"))).unwrap();
                            config
                                .vote(&mut journal, k, 1, &proposal.parent, &proposal.transition)
                                .unwrap()
                        })
                        .collect();
                    Ok(votes)
                })
            };
            assert!(attempt(1, &mut source, &mut control).is_err());
            assert_eq!(authority::read(&control, "x").unwrap().owner, "a");
            assert!(matches!(source.acquire("x"), Err(LocalError::Retired)));
            let b = attempt(2, &mut source, &mut control).unwrap();
            install(&mut destination, &mut control, "x", &b.guard()).unwrap();
            assert_eq!(
                destination.pending_messages("x", 2, 1).unwrap()[0].payload,
                b"pending"
            );
        }
        #[test]
        fn unrelated_revision_does_not_retire_a_live_source() {
            let d = tempfile::tempdir().unwrap();
            let mut a = Store::open(d.path().join("a")).unwrap();
            a.acquire("x").unwrap();
            let mut control = SqliteCas::open(d.path().join("authority")).unwrap();
            let guard = authority::create(&mut control, "x", "a", vec![])
                .unwrap()
                .guard();
            authority::commit(&mut control, "x", &guard, b"unrelated".to_vec()).unwrap();
            assert!(transfer(&mut a, &mut control, "x", &guard, "b").is_err());
            a.commit("x", 1, 0, b"still active").unwrap();
        }
        #[test]
        fn recover_after_losing_either_authority_response() {
            for fault in [1, 2] {
                let d = tempfile::tempdir().unwrap();
                let from = d.path().join("source");
                let to = d.path().join("target");
                let db = d.path().join("control");
                let mut a = Store::open(&from).unwrap();
                let mut control = SqliteCas::open(&db).unwrap();
                let old = authority::create(&mut control, "x", "a", vec![])
                    .unwrap()
                    .guard();
                a.acquire("x").unwrap();
                a.apply_message("x", 1, 0, "m", b"in", b"state", b"pending")
                    .unwrap();
                let mut bad = Fault {
                    store: control,
                    remaining: fault,
                };
                assert!(transfer(&mut a, &mut bad, "x", &old, "b").is_err());
                drop(a);
                drop(bad);
                let mut a = Store::open(&from).unwrap();
                let mut control = SqliteCas::open(&db).unwrap();
                assert!(a.acquire("x").is_err());
                assert!(transfer(&mut a, &mut control, "x", &old, "c").is_err());
                let owner = transfer(&mut a, &mut control, "x", &old, "b").unwrap();
                let mut b = Store::open(&to).unwrap();
                assert!(install(&mut b, &mut control, "x", &old).is_err());
                install(&mut b, &mut control, "x", &owner.guard()).unwrap();
                drop(b);
                let mut b = Store::open(&to).unwrap();
                install(&mut b, &mut control, "x", &owner.guard()).unwrap();
                assert_eq!(
                    b.apply_message("x", 2, 0, "m", b"in", b"wrong", b"wrong")
                        .unwrap(),
                    Receipt::Duplicate(1)
                );
                assert_eq!(
                    b.pending_messages("x", 2, 1).unwrap()[0].payload,
                    b"pending"
                );
                assert_eq!(b.load("x").unwrap().unwrap().payload, b"state");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use atto_object_store::MemoryStore;
    use atto_storage_sqlite::messaging::Receipt;
    #[test]
    fn acknowledgement_only_change_and_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let mut a = Store::open(dir.path().join("a")).unwrap();
        let mut b = Store::open(dir.path().join("b")).unwrap();
        let mut remote = MemoryStore::default();
        a.acquire("x").unwrap();
        for i in 0..2 {
            a.apply_message("x", 1, i, &i.to_string(), b"in", b"state", b"send")
                .unwrap();
        }
        let checks = std::cell::Cell::new(0);
        assert!(matches!(
            replicate(&mut a, &mut remote, "x", 1, || {
                checks.set(checks.get() + 1);
                checks.get() == 3
            }),
            Err(Error::Cancelled)
        ));
        assert!(restore(&Ledger(&mut remote), "x").unwrap().is_none());
        assert_eq!(
            replicate(&mut a, &mut remote, "x", 1, || false).unwrap(),
            Outcome::Published {
                generation: 1,
                revision: 2
            }
        );
        a.acknowledge_message("x", 1, "0").unwrap();
        assert_eq!(
            replicate(&mut a, &mut remote, "x", 1, || false).unwrap(),
            Outcome::Published {
                generation: 2,
                revision: 3
            }
        );
        assert!(recover(&mut b, &mut remote, "x", (1, 1, 2), 2).is_err());
        drop(a);
        recover(&mut b, &mut remote, "x", (2, 1, 3), 2).unwrap();
        assert_eq!(
            b.apply_message("x", 2, 0, "0", b"in", b"bad", b"bad")
                .unwrap(),
            Receipt::Duplicate(1)
        );
        let pending = b.pending_messages("x", 2, 10).unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].message, "1");
        assert_eq!(b.load("x").unwrap().unwrap().payload, b"state");
        assert_eq!(
            replicate(&mut b, &mut remote, "x", 2, || false).unwrap(),
            Outcome::Published {
                generation: 3,
                revision: 3
            }
        );
    }
}
