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
