//! One blocking thread per configured source. Periodic snapshots also
//! capture writes that race with a full wake queue. Never acknowledge a
//! durable write on enqueue. Shutdown waits for in-flight provider calls.
use super::*;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::{sync_channel, SyncSender, TrySendError},
    Arc,
};
use std::thread::{self, JoinHandle};
#[derive(Debug, PartialEq, Eq)]
pub enum Admission {
    Queued,
    Coalesced,
    Stopped,
}
pub struct Worker<T> {
    tx: SyncSender<()>,
    stop: Arc<AtomicBool>,
    join: Option<JoinHandle<Result<T, Error>>>,
}
impl<T> Worker<T> {
    pub fn notify(&self) -> Admission {
        match self.tx.try_send(()) {
            Ok(()) => Admission::Queued,
            Err(TrySendError::Full(_)) => Admission::Coalesced,
            Err(TrySendError::Disconnected(_)) => Admission::Stopped,
        }
    }
    fn cancel(&self) {
        self.stop.store(true, Ordering::Release);
        let _ = self.notify();
    }
    pub fn shutdown(mut self) -> thread::Result<Result<T, Error>> {
        self.cancel();
        self.join.take().unwrap().join()
    }
}
impl<T> Drop for Worker<T> {
    fn drop(&mut self) {
        self.cancel()
    }
}
pub fn start<T: ObjectStore + Send + 'static>(
    mut local: Store,
    mut remote: T,
    actor: String,
    epoch: i64,
    interval: Duration,
) -> Result<Worker<T>, Error> {
    if interval.is_zero() {
        return Err(Error::InvalidInterval);
    }
    let (tx, rx) = sync_channel(1);
    let stop = Arc::new(AtomicBool::new(false));
    let flag = stop.clone();
    let join = thread::Builder::new()
        .spawn(move || {
            let cancelled = || flag.load(Ordering::Acquire);
            while !cancelled() {
                match ledger::replicate(&mut local, &mut remote, &actor, epoch, cancelled) {
                    Ok(_) => {}
                    Err(Error::Cancelled) => break,
                    Err(e) => return Err(e),
                }
                if cancelled()
                    || matches!(
                        rx.recv_timeout(interval),
                        Err(RecvTimeoutError::Disconnected)
                    )
                {
                    break;
                }
            }
            Ok(remote)
        })
        .map_err(|_| Error::Exhausted)?;
    Ok(Worker {
        tx,
        stop,
        join: Some(join),
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    use atto_object_store::MemoryStore;
    #[test]
    fn bounded_signals() {
        let (tx, rx) = sync_channel(1);
        let w = Worker::<MemoryStore> {
            tx,
            stop: Arc::new(AtomicBool::new(false)),
            join: None,
        };
        assert_eq!(w.notify(), Admission::Queued);
        assert_eq!(w.notify(), Admission::Coalesced);
        drop(rx);
        assert_eq!(w.notify(), Admission::Stopped);
    }
    #[test]
    fn stale_source_stops() {
        let d = tempfile::tempdir().unwrap();
        let mut db = Store::open(d.path().join("db")).unwrap();
        db.acquire("a").unwrap();
        let w = start(
            db,
            MemoryStore::default(),
            "a".into(),
            2,
            Duration::from_secs(60),
        )
        .unwrap();
        for _ in 0..500 {
            if w.notify() == Admission::Stopped {
                break;
            }
            thread::sleep(Duration::from_millis(10))
        }
        assert!(matches!(w.shutdown().unwrap(), Err(Error::Local(_))));
    }
}
