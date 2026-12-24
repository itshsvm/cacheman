use anyhow::{bail, Result};
use lru::LruCache;
use std::{num::NonZeroUsize, sync::Arc, time::{SystemTime, UNIX_EPOCH}};
use tokio::sync::Mutex;

#[derive(Clone)]
pub struct ValueEntry { pub value: String, pub expires_at_ms: Option<u64> }

pub struct Store {
    inner: Mutex<LruCache<String, ValueEntry>>,
    max_bytes: usize,
    used_bytes: Mutex<usize>,
}
impl Store {
    pub fn new(max_bytes: usize) -> Self {
        // A generous key-count ceiling; byte accounting is enforced separately.
        let cap = NonZeroUsize::new(1_000_000).unwrap();
        Self { inner: Mutex::new(LruCache::new(cap)), max_bytes, used_bytes: Mutex::new(0) }
    }
    pub fn now_ms() -> u64 {
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
    }
    pub async fn set(&self, key: String, value: String, ttl: Option<u64>) -> Result<()> {
        let size = key.len().saturating_add(value.len());
        if size > self.max_bytes { bail!("value exceeds configured memory limit"); }
        let mut cache = self.inner.lock().await;
        let mut used = self.used_bytes.lock().await;
        if let Some(old) = cache.pop(&key) { *used = used.saturating_sub(old.value.len() + key.len()); }
        while used.saturating_add(size) > self.max_bytes {
            if let Some((old_key, old)) = cache.pop_lru() {
                *used = used.saturating_sub(old_key.len() + old.value.len());
            } else { break; }
        }
        let expires_at_ms = ttl.map(|s| Self::now_ms().saturating_add(s.saturating_mul(1000)));
        cache.put(key.clone(), ValueEntry { value, expires_at_ms });
        *used = used.saturating_add(size);
        Ok(())
    }
    pub async fn get(&self, key: &str) -> Option<String> {
        let mut cache = self.inner.lock().await;
        let expired = cache.peek(key).and_then(|e| e.expires_at_ms).map(|t| t <= Self::now_ms()).unwrap_or(false);
        if expired {
            if let Some(old) = cache.pop(key) {
                let mut used = self.used_bytes.lock().await;
                *used = used.saturating_sub(key.len() + old.value.len());
            }
            return None;
        }
        cache.get(key).map(|e| e.value.clone())
    }
    pub async fn del(&self, key: &str) -> bool {
        let mut cache = self.inner.lock().await;
        if let Some(old) = cache.pop(key) {
            let mut used = self.used_bytes.lock().await;
            *used = used.saturating_sub(key.len() + old.value.len());
            true
        } else { false }
    }
    pub async fn ttl(&self, key: &str) -> Option<i64> {
        let mut cache = self.inner.lock().await;
        let expired = cache.peek(key).and_then(|e| e.expires_at_ms).map(|t| t <= Self::now_ms()).unwrap_or(false);
        if expired {
            if let Some(old) = cache.pop(key) {
                let mut used = self.used_bytes.lock().await;
                *used = used.saturating_sub(key.len() + old.value.len());
            }
            return None;
        }
        cache.peek(key).map(|e| e.expires_at_ms.map(|t| ((t.saturating_sub(Self::now_ms())) / 1000) as i64).unwrap_or(-1))
    }
    pub async fn keys(&self) -> Vec<String> {
        let mut cache = self.inner.lock().await;
        let now = Self::now_ms();
        let keys: Vec<String> = cache.iter().filter(|(_, e)| e.expires_at_ms.map(|t| t > now).unwrap_or(true)).map(|(k,_)| k.clone()).collect();
        keys
    }
    pub async fn cleanup(&self) -> usize {
        let mut cache = self.inner.lock().await;
        let expired: Vec<String> = cache.iter().filter(|(_, e)| e.expires_at_ms.map(|t| t <= Self::now_ms()).unwrap_or(false)).map(|(k,_)| k.clone()).collect();
        let mut removed = 0;
        let mut used = self.used_bytes.lock().await;
        for key in expired {
            if let Some(old) = cache.pop(&key) {
                *used = used.saturating_sub(key.len() + old.value.len());
                removed += 1;
            }
        }
        removed
    }
    pub async fn snapshot(&self) -> Vec<(String, String, Option<u64>)> {
        let cache = self.inner.lock().await;
        cache.iter().map(|(k,v)| (k.clone(), v.value.clone(), v.expires_at_ms)).collect()
    }
    pub async fn len(&self) -> usize { self.inner.lock().await.len() }

    /// Atomically increments an integer string value. Missing keys are treated as zero.
    pub async fn incr_by(&self, key: &str, delta: i64) -> Result<i64> {
        let mut cache = self.inner.lock().await;
        let peeked = cache.peek(key).cloned();
        let (current, expires_at_ms, old_size) = if let Some(entry) = &peeked {
            if entry.expires_at_ms.map(|t| t <= Self::now_ms()).unwrap_or(false) {
                (0, None, key.len() + entry.value.len())
            } else {
                let current = entry.value.parse::<i64>()
                    .map_err(|_| anyhow::anyhow!("value is not an integer or out of range"))?;
                (current, entry.expires_at_ms, key.len() + entry.value.len())
            }
        } else { (0, None, 0) };
        let next = current.checked_add(delta).ok_or_else(|| anyhow::anyhow!("integer overflow"))?;
        cache.pop(key);
        let value = next.to_string();
        let new_size = key.len() + value.len();
        if new_size > self.max_bytes { bail!("value exceeds configured memory limit"); }
        let mut used = self.used_bytes.lock().await;
        *used = used.saturating_sub(old_size);
        while used.saturating_add(new_size) > self.max_bytes {
            if let Some((old_key, old_entry)) = cache.pop_lru() {
                *used = used.saturating_sub(old_key.len() + old_entry.value.len());
            } else { break; }
        }
        cache.put(key.to_owned(), ValueEntry { value, expires_at_ms });
        *used = used.saturating_add(new_size);
        Ok(next)
    }

    pub async fn append(&self, key: &str, suffix: &str) -> Result<usize> {
        let mut cache = self.inner.lock().await;
        let existing = cache.peek(key).cloned();
        let (mut value, expires_at_ms, old_size) = existing
            .map(|e| { let size = key.len() + e.value.len(); (e.value, e.expires_at_ms, size) })
            .unwrap_or_else(|| (String::new(), None, 0));
        if expires_at_ms.map(|t| t <= Self::now_ms()).unwrap_or(false) {
            value.clear();
        }
        value.push_str(suffix);
        let new_size = key.len().saturating_add(value.len());
        if new_size > self.max_bytes { bail!("value exceeds configured memory limit"); }
        cache.pop(key);
        let mut used = self.used_bytes.lock().await;
        *used = used.saturating_sub(old_size);
        while used.saturating_add(new_size) > self.max_bytes {
            if let Some((old_key, old_entry)) = cache.pop_lru() {
                *used = used.saturating_sub(old_key.len() + old_entry.value.len());
            } else { break; }
        }
        let expiry = if expires_at_ms.map(|t| t <= Self::now_ms()).unwrap_or(false) { None } else { expires_at_ms };
        cache.put(key.to_owned(), ValueEntry { value: value.clone(), expires_at_ms: expiry });
        *used = used.saturating_add(new_size);
        Ok(value.len())
    }

    pub async fn expire(&self, key: &str, ttl_seconds: u64) -> bool {
        let mut cache = self.inner.lock().await;
        if let Some(entry) = cache.get_mut(key) {
            entry.expires_at_ms = Some(Self::now_ms().saturating_add(ttl_seconds.saturating_mul(1000)));
            true
        } else { false }
    }

    pub async fn persist(&self, key: &str) -> bool {
        let mut cache = self.inner.lock().await;
        if let Some(entry) = cache.get_mut(key) {
            let had_ttl = entry.expires_at_ms.is_some();
            entry.expires_at_ms = None;
            had_ttl
        } else { false }
    }

    pub async fn used_bytes(&self) -> usize { *self.used_bytes.lock().await }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn integer_operations_are_atomic_and_checked() {
        let store = Store::new(1024 * 1024);
        assert_eq!(store.incr_by("counter", 1).await.unwrap(), 1);
        assert_eq!(store.incr_by("counter", 4).await.unwrap(), 5);
        store.set("bad".into(), "nope".into(), None).await.unwrap();
        assert!(store.incr_by("bad", 1).await.is_err());
        assert_eq!(store.get("bad").await.as_deref(), Some("nope"));
    }

    #[tokio::test]
    async fn append_and_expiration_work() {
        let store = Store::new(1024 * 1024);
        assert_eq!(store.append("k", "a").await.unwrap(), 1);
        assert_eq!(store.append("k", "bc").await.unwrap(), 3);
        assert_eq!(store.get("k").await.as_deref(), Some("abc"));
        assert!(store.expire("k", 0).await);
        assert!(store.get("k").await.is_none());
    }
}
