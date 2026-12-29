//! Snapshot replication from a local SQLite authority; not WAL replication.
use atto_checkpoint::publication::{prepare, publish, restore, Error as CheckpointError};
use atto_object_store::ObjectStore;
use atto_storage_sqlite::{Error as LocalError, Store};
use std::{
    sync::mpsc::{Receiver, RecvTimeoutError},
    time::Duration,
};

#[derive(Debug)]
pub enum Error {
    Local(LocalError),
    Checkpoint(CheckpointError),
    Missing,
    Regression,
    Divergence,
    Exhausted,
    InvalidInterval,
    Cancelled,
}
impl From<LocalError> for Error {
    fn from(e: LocalError) -> Self {
        Self::Local(e)
    }
}
impl From<CheckpointError> for Error {
    fn from(e: CheckpointError) -> Self {
        Self::Checkpoint(e)
    }
}
#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    Published { generation: u64, revision: u64 },
    Unchanged,
}

pub fn replicate_once(
    local: &Store,
    remote: &mut impl ObjectStore,
    actor: &str,
    schema: u32,
) -> Result<Outcome, Error> {
    let state = local.load(actor)?.ok_or(Error::Missing)?;
    let epoch = u64::try_from(state.epoch).map_err(|_| Error::Regression)?;
    let revision = u64::try_from(state.revision).map_err(|_| Error::Regression)?;
    let generation = match restore(remote, actor)? {
        None => 1,
        Some((head, payload)) => {
            if head.epoch > epoch || head.journal_position > revision {
                return Err(Error::Regression);
            }
            if head.journal_position == revision
                && (payload != state.payload || head.schema_version != schema)
            {
                return Err(Error::Divergence);
            }
            if head.epoch == epoch && head.journal_position == revision {
                return Ok(Outcome::Unchanged);
            }
            head.generation.checked_add(1).ok_or(Error::Exhausted)?
        }
    };
    let staged = prepare(
        remote,
        actor,
        epoch,
        generation,
        revision,
        schema,
        state.payload,
    )?;
    publish(remote, staged)?;
    Ok(Outcome::Published {
        generation,
        revision,
    })
}
/// Run on a dedicated blocking worker. Stop on shutdown, disconnect or publication error.
/// A supervisor may restart after reconciliation; no blind retry of ambiguous writes.
pub fn run(
    local: &Store,
    remote: &mut impl ObjectStore,
    actor: &str,
    schema: u32,
    interval: Duration,
    stop: &Receiver<()>,
) -> Result<(), Error> {
    if interval.is_zero() {
        return Err(Error::InvalidInterval);
    }
    loop {
        match stop.try_recv() {
            Ok(()) | Err(std::sync::mpsc::TryRecvError::Disconnected) => return Ok(()),
            Err(std::sync::mpsc::TryRecvError::Empty) => {}
        }
        replicate_once(local, remote, actor, schema)?;
        match stop.recv_timeout(interval) {
            Ok(()) | Err(RecvTimeoutError::Disconnected) => return Ok(()),
            Err(RecvTimeoutError::Timeout) => {}
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use atto_object_store::MemoryStore;
    #[test]
    fn restart_and_epoch_rollover() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("actor.db");
        let mut local = Store::open(&path).unwrap();
        let mut remote = MemoryStore::default();
        let a = local.acquire("x").unwrap();
        local.commit("x", a.epoch, 0, b"state").unwrap();
        assert_eq!(
            replicate_once(&local, &mut remote, "x", 1).unwrap(),
            Outcome::Published {
                generation: 1,
                revision: 1
            }
        );
        drop(local);
        let mut local = Store::open(&path).unwrap();
        assert_eq!(
            replicate_once(&local, &mut remote, "x", 1).unwrap(),
            Outcome::Unchanged
        );
        local.acquire("x").unwrap();
        assert_eq!(
            replicate_once(&local, &mut remote, "x", 1).unwrap(),
            Outcome::Published {
                generation: 2,
                revision: 1
            }
        );
        assert_eq!(restore(&remote, "x").unwrap().unwrap().1, b"state");
    }
    // A provider may commit a put and lose the response. Never assume rollback.
    struct LostResponse {
        inner: MemoryStore,
        lose_manifest: bool,
    }
    impl ObjectStore for LostResponse {
        fn get(
            &self,
            key: &str,
        ) -> Result<Option<atto_object_store::Object>, atto_object_store::Error> {
            self.inner.get(key)
        }
        fn put(
            &mut self,
            key: &str,
            bytes: Vec<u8>,
            condition: atto_object_store::Condition,
        ) -> Result<atto_object_store::Version, atto_object_store::Error> {
            let version = self.inner.put(key, bytes, condition)?;
            if self.lose_manifest && key.ends_with("/manifest") {
                self.lose_manifest = false;
                return Err(atto_object_store::Error::Backend(
                    "response lost after commit".into(),
                ));
            }
            Ok(version)
        }
    }
    #[test]
    fn lost_manifest_response_reconciles_after_restart_without_new_generation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("actor.db");
        let mut local = Store::open(&path).unwrap();
        let a = local.acquire("x").unwrap();
        local.commit("x", a.epoch, 0, b"state").unwrap();
        let mut remote = LostResponse {
            inner: MemoryStore::default(),
            lose_manifest: true,
        };
        assert!(matches!(
            replicate_once(&local, &mut remote, "x", 1),
            Err(Error::Checkpoint(_))
        ));
        assert_eq!(restore(&remote, "x").unwrap().unwrap().0.generation, 1);
        drop(local);
        let mut local = Store::open(&path).unwrap();
        assert_eq!(
            replicate_once(&local, &mut remote, "x", 1).unwrap(),
            Outcome::Unchanged
        );
        let state = local.load("x").unwrap().unwrap();
        local
            .commit("x", state.epoch, state.revision, b"next")
            .unwrap();
        assert_eq!(
            replicate_once(&local, &mut remote, "x", 1).unwrap(),
            Outcome::Published {
                generation: 2,
                revision: 2
            }
        );
    }
    #[test]
    fn refuses_regression_and_stops_before_work() {
        let dir = tempfile::tempdir().unwrap();
        let mut newer = Store::open(dir.path().join("new.db")).unwrap();
        let a = newer.acquire("x").unwrap();
        newer.commit("x", a.epoch, 0, b"new").unwrap();
        let mut remote = MemoryStore::default();
        replicate_once(&newer, &mut remote, "x", 1).unwrap();
        let mut older = Store::open(dir.path().join("old.db")).unwrap();
        older.acquire("x").unwrap();
        assert!(matches!(
            replicate_once(&older, &mut remote, "x", 1),
            Err(Error::Regression)
        ));
        let (tx, rx) = std::sync::mpsc::channel();
        tx.send(()).unwrap();
        run(&older, &mut remote, "x", 1, Duration::from_secs(1), &rx).unwrap();
    }
}

pub mod chunked;
pub mod ledger;

pub mod worker;
