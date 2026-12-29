//! Opt-in storage profile. Use an isolated authority namespace and the same
//! profile on all peers. Never delete chunks while a checkpoint may refer to them.
//! This reduces upload bytes, while reads still validate complete snapshots.
use atto_object_store::{Condition, Error, Object, ObjectStore, Version};
use sha2::{Digest, Sha256};
const BLOCK: usize = 64 * 1024;
const MAX: usize = 16 * 1024 * 1024;
fn bad() -> Error {
    Error::Backend("invalid or incomplete chunked snapshot".into())
}
fn digest(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}
fn part(scope: &str, hash: &[u8]) -> String {
    use std::fmt::Write;
    let mut key = format!("blocks/v1/{scope}/");
    for byte in hash {
        write!(key, "{byte:02x}").expect("string formatting");
    }
    key
}
fn scope(key: &str) -> Result<Option<&str>, Error> {
    let Some(rest) = key.strip_prefix("ledger/v1/actors/") else {
        return Ok(None);
    };
    let (actor, suffix) = rest.split_once('/').ok_or_else(bad)?;
    if actor.is_empty() || actor.len() > 512 || !actor.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(bad());
    }
    Ok(suffix.starts_with("snapshots/").then_some(actor))
}
pub struct Chunked<'a, T> {
    inner: &'a mut T,
    uploaded: u64,
}
impl<'a, T: ObjectStore> Chunked<'a, T> {
    pub fn new(inner: &'a mut T) -> Self {
        Self { inner, uploaded: 0 }
    }
    /// Confirmed block bytes only, excluding manifests and indexes.
    pub fn uploaded_bytes(&self) -> u64 {
        self.uploaded
    }
    fn ensure(&mut self, actor: &str, bytes: &[u8]) -> Result<[u8; 32], Error> {
        let hash = digest(bytes);
        let key = part(actor, &hash);
        if let Some(existing) = self.inner.get(&key)? {
            if existing.bytes != bytes {
                return Err(bad());
            }
            return Ok(hash);
        }
        match self.inner.put(&key, bytes.to_vec(), Condition::Absent) {
            Ok(_) => self.uploaded = self.uploaded.saturating_add(bytes.len() as u64),
            Err(Error::PreconditionFailed) => {
                if self.inner.get(&key)?.ok_or_else(bad)?.bytes != bytes {
                    return Err(bad());
                }
            }
            Err(e) => return Err(e),
        }
        Ok(hash)
    }
}
impl<T: ObjectStore> ObjectStore for Chunked<'_, T> {
    fn get(&self, key: &str) -> Result<Option<Object>, Error> {
        let Some(obj) = self.inner.get(&format!("profile/v1/{key}"))? else {
            return Ok(None);
        };
        let Some(actor) = scope(key)? else {
            return Ok(Some(obj));
        };
        let index = &obj.bytes;
        if index.len() < 8 || &index[..4] != b"ACB1" {
            return Err(bad());
        }
        let len = u32::from_be_bytes(index[4..8].try_into().map_err(|_| bad())?) as usize;
        if len > MAX || index.len() != 8 + 32 * len.div_ceil(BLOCK) {
            return Err(bad());
        }
        let mut bytes = Vec::with_capacity(len);
        for hash in index[8..].as_chunks::<32>().0 {
            let block = self.inner.get(&part(actor, hash))?.ok_or_else(bad)?.bytes;
            if block.len() != BLOCK.min(len - bytes.len()) || digest(&block) != *hash {
                return Err(bad());
            }
            bytes.extend_from_slice(&block);
        }
        Ok(Some(Object {
            version: obj.version,
            bytes,
        }))
    }
    fn put(&mut self, key: &str, bytes: Vec<u8>, condition: Condition) -> Result<Version, Error> {
        let name = format!("profile/v1/{key}");
        let Some(actor) = scope(key)? else {
            return self.inner.put(&name, bytes, condition);
        };
        if bytes.len() > MAX {
            return Err(bad());
        }
        if !matches!(condition, Condition::Absent) {
            return Err(Error::PreconditionFailed);
        }
        let mut index = b"ACB1".to_vec();
        index.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
        for block in bytes.chunks(BLOCK) {
            index.extend_from_slice(&self.ensure(actor, block)?)
        }
        self.inner.put(&name, index, Condition::Absent)
    }
}

/// Read-only block cache for ledger::recover. Manifests and heads always come
/// from the authority. Bind one cache to one trusted provider and tenant.
pub struct RestoreCache<'a, T> {
    inner: &'a T,
    blocks: std::cell::RefCell<std::collections::BTreeMap<String, Object>>,
    fetched: std::cell::Cell<u64>,
}
impl<'a, T> RestoreCache<'a, T> {
    pub fn new(inner: &'a T) -> Self {
        Self {
            inner,
            blocks: Default::default(),
            fetched: Default::default(),
        }
    }
    pub fn fetched_bytes(&self) -> u64 {
        self.fetched.get()
    }
}
impl<T: ObjectStore> ObjectStore for RestoreCache<'_, T> {
    fn get(&self, key: &str) -> Result<Option<Object>, Error> {
        if !key.starts_with("blocks/v1/") {
            return self.inner.get(key);
        }
        if let Some(hit) = self.blocks.borrow().get(key) {
            return Ok(Some(hit.clone()));
        }
        let Some(obj) = self.inner.get(key)? else {
            return Ok(None);
        };
        let actor = key
            .strip_prefix("blocks/v1/")
            .and_then(|s| s.split_once('/'))
            .ok_or_else(bad)?
            .0;
        if obj.bytes.is_empty()
            || obj.bytes.len() > BLOCK
            || part(actor, &digest(&obj.bytes)) != key
        {
            return Err(bad());
        }
        self.fetched
            .set(self.fetched.get().saturating_add(obj.bytes.len() as u64));
        let mut cache = self.blocks.borrow_mut();
        if cache.len() >= MAX / BLOCK {
            cache.pop_first();
        }
        cache.insert(key.to_owned(), obj.clone());
        Ok(Some(obj))
    }
    fn put(&mut self, _: &str, _: Vec<u8>, _: Condition) -> Result<Version, Error> {
        Err(Error::Backend("restore cache is read only".into()))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::ledger;
    use atto_object_store::MemoryStore;
    use atto_storage_sqlite::Store;
    #[test]
    fn one_change_reuses_blocks_and_restores() {
        let dir = tempfile::tempdir().unwrap();
        let mut s = Store::open(dir.path().join("source")).unwrap();
        let mut t = Store::open(dir.path().join("target")).unwrap();
        let mut remote = MemoryStore::default();
        let mut data = vec![0; BLOCK * 5];
        for (i, b) in data.chunks_mut(BLOCK).enumerate() {
            b.fill(i as u8)
        }
        s.acquire("x").unwrap();
        s.commit("x", 1, 0, &data).unwrap();
        let initial = {
            let mut c = Chunked::new(&mut remote);
            ledger::replicate(&mut s, &mut c, "x", 1, || false).unwrap();
            c.uploaded_bytes()
        };
        data[BLOCK * 3 + 40] = 77;
        s.commit("x", 1, 1, &data).unwrap();
        let mut c = Chunked::new(&mut remote);
        ledger::replicate(&mut s, &mut c, "x", 1, || false).unwrap();
        // Actor revision changes the header block. The edit changes one other block.
        assert_eq!(c.uploaded_bytes(), (2 * BLOCK) as u64);
        assert!(initial > c.uploaded_bytes());
        ledger::recover(&mut t, &mut c, "x", (2, 1, 2), 2).unwrap();
        assert_eq!(t.load("x").unwrap().unwrap().payload, data);
    }
    #[test]
    fn warm_restore_only_fetches_changes() {
        let mut r = MemoryStore::default();
        let k = "ledger/v1/actors/78/snapshots/1/data";
        let next = "ledger/v1/actors/78/snapshots/2/data";
        let mut data = vec![1; BLOCK * 2];
        data[BLOCK] = 2;
        let mut writer = Chunked::new(&mut r);
        writer.put(k, data.clone(), Condition::Absent).unwrap();
        data[0] = 3;
        writer.put(next, data.clone(), Condition::Absent).unwrap();
        let mut cache = RestoreCache::new(&r);
        Chunked::new(&mut cache).get(k).unwrap().unwrap();
        let before = cache.fetched_bytes();
        assert_eq!(
            Chunked::new(&mut cache).get(next).unwrap().unwrap().bytes,
            data
        );
        assert_eq!(cache.fetched_bytes() - before, BLOCK as u64);
        assert!(cache.put(k, vec![], Condition::Absent).is_err());
    }
    #[test]
    fn corrupt_reused_block_is_rejected() {
        let mut remote = MemoryStore::default();
        let key = "ledger/v1/actors/78/snapshots/1/data";
        Chunked::new(&mut remote)
            .put(key, vec![7; 128], Condition::Absent)
            .unwrap();
        let path = part("78", &digest(&[7; 128]));
        let old = remote.get(&path).unwrap().unwrap();
        remote
            .put(&path, vec![0; 128], Condition::Match(old.version))
            .unwrap();
        assert!(Chunked::new(&mut remote).get(key).is_err());
    }
}
