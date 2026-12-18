//! The cache usage view (views/usage_manager.py) and the per-salt LRU
//! (distributed/eviction_policy/isolated_lru.py).

use crate::key::{Key, Tier};
use crate::model::{Batch, EventType};
use crate::probe;
use ahash::{AHashMap, AHashSet};
use hashlink::LinkedHashMap;
use std::sync::{Arc, Mutex, MutexGuard};

/// (tier, key, owner, backend); owner is "" for a shared pool.
pub type PlacementId = (Tier, Key, Arc<str>, Arc<str>);

#[derive(Default)]
struct UsageInner {
    placement_sizes: AHashMap<PlacementId, i64>,
    key_bytes: AHashMap<(Tier, Key), i64>,
    salt_bytes: AHashMap<(Tier, Arc<str>), i64>,
    instance_bytes: AHashMap<(Tier, Arc<str>, Arc<str>), i64>,
    l1_by_instance: AHashMap<Arc<str>, AHashSet<PlacementId>>,
}

#[derive(Default)]
pub struct CacheUsage {
    inner: Mutex<UsageInner>,
}

impl UsageInner {
    fn adjust(&mut self, pid: &PlacementId, delta: i64) {
        if delta == 0 {
            return;
        }
        let (tier, key, owner, backend) = pid;
        let kid = (*tier, key.clone());
        let t = self.key_bytes.get(&kid).copied().unwrap_or(0) + delta;
        if t > 0 {
            self.key_bytes.insert(kid, t);
        } else {
            self.key_bytes.remove(&kid);
        }
        let sid = (*tier, key.salt.clone());
        let t = self.salt_bytes.get(&sid).copied().unwrap_or(0) + delta;
        if t > 0 {
            self.salt_bytes.insert(sid, t);
        } else {
            self.salt_bytes.remove(&sid);
            if t < 0 {
                eprintln!("WARN {} usage underflow for cache_salt={:?} (delta {delta}); clamping to 0", tier.as_str(), key.salt);
            }
        }
        let nid = (*tier, owner.clone(), backend.clone());
        let t = self.instance_bytes.get(&nid).copied().unwrap_or(0) + delta;
        if t > 0 {
            self.instance_bytes.insert(nid, t);
        } else {
            self.instance_bytes.remove(&nid);
        }
    }

    fn remove(&mut self, pid: &PlacementId) {
        if pid.0 == Tier::L1 {
            let mut empty = false;
            if let Some(owned) = self.l1_by_instance.get_mut(&pid.2) {
                owned.remove(pid);
                empty = owned.is_empty();
            }
            if empty {
                self.l1_by_instance.remove(&pid.2);
            }
        }
        let old = self.placement_sizes.remove(pid).unwrap_or(0);
        self.adjust(pid, -old);
    }
}

impl CacheUsage {
    fn lock(&self, by: &'static str) -> MutexGuard<'_, UsageInner> {
        probe::lock(&self.inner, "cache_usage", by)
    }

    pub fn consume(&self, batch: &Batch) {
        if batch.event_type == EventType::Access || batch.event_type == EventType::Config {
            return;
        }
        let owner: Arc<str> = if batch.shared { Arc::from("") } else { batch.instance_id.clone() };
        let mut g = self.lock("ingest");
        for entry in &batch.entries {
            let pid: PlacementId = (batch.tier, entry.key.clone(), owner.clone(), batch.backend.clone());
            match batch.event_type {
                EventType::Store => {
                    let old = g.placement_sizes.insert(pid.clone(), entry.size_bytes).unwrap_or(0);
                    if batch.tier == Tier::L1 && !owner.is_empty() {
                        g.l1_by_instance.entry(owner.clone()).or_default().insert(pid.clone());
                    }
                    g.adjust(&pid, entry.size_bytes - old);
                }
                EventType::Delete => g.remove(&pid),
                _ => {}
            }
        }
    }

    /// DEVIATION: one hold of the lock (Python removes in parts of 500).
    pub fn fence_instance(&self, instance_id: &Arc<str>) {
        let mut g = self.lock("fence");
        if let Some(set) = g.l1_by_instance.remove(instance_id) {
            for pid in set {
                let old = g.placement_sizes.remove(&pid).unwrap_or(0);
                g.adjust(&pid, -old);
            }
        }
    }

    pub fn salt_bytes(&self, tier: Tier, salt: &str, by: &'static str) -> i64 {
        let g = self.lock(by);
        let k: (Tier, Arc<str>) = (tier, Arc::from(salt));
        g.salt_bytes.get(&k).copied().unwrap_or(0)
    }

    pub fn key_bytes(&self, tier: Tier, key: &Key, by: &'static str) -> i64 {
        let g = self.lock(by);
        g.key_bytes.get(&(tier, key.clone())).copied().unwrap_or(0)
    }

    pub fn bytes_by_tier(&self, by: &'static str) -> (i64, i64) {
        let g = self.lock(by);
        let mut l1 = 0;
        let mut l2 = 0;
        for ((t, _), b) in g.salt_bytes.iter() {
            if *t == Tier::L1 {
                l1 += b
            } else {
                l2 += b
            }
        }
        (l1, l2)
    }

    /// CacheUsageManager.capture: every placement, in one hold of the lock.
    pub fn capture(&self) -> Vec<(Tier, Key, Arc<str>, Arc<str>, i64)> {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.placement_sizes
            .iter()
            .map(|((t, k, o, b), s)| (*t, k.clone(), o.clone(), b.clone(), *s))
            .collect()
    }
}

// -- the LRU ------------------------------------------------------------------

#[derive(Default)]
pub struct IsolatedLru {
    inner: Mutex<AHashMap<Arc<str>, LinkedHashMap<Key, ()>>>,
}

impl IsolatedLru {
    fn lock(&self, by: &'static str) -> MutexGuard<'_, AHashMap<Arc<str>, LinkedHashMap<Key, ()>>> {
        probe::lock(&self.inner, "lru_order", by)
    }

    pub fn on_created(&self, key: &Key) {
        let mut g = self.lock("ingest");
        let order = g.entry(key.salt.clone()).or_default();
        if order.to_back(key).is_none() {
            order.insert(key.clone(), ());
        }
    }

    pub fn on_touched(&self, key: &Key) {
        let mut g = self.lock("ingest");
        if let Some(order) = g.get_mut(&key.salt) {
            order.to_back(key);
        }
    }

    pub fn on_removed(&self, key: &Key) {
        let mut g = self.lock("ingest");
        let mut empty = false;
        if let Some(order) = g.get_mut(&key.salt) {
            order.remove(key);
            empty = order.is_empty();
        }
        if empty {
            g.remove(&key.salt);
        }
    }

    pub fn tracked_salts(&self) -> Vec<Arc<str>> {
        self.lock("eviction").keys().cloned().collect()
    }

    pub fn eviction_candidates(&self, ratio: f64, salt: &Arc<str>, eligible: impl Fn(&Key) -> bool) -> Vec<Key> {
        let g = self.lock("eviction");
        let Some(order) = g.get(salt) else { return Vec::new() };
        if order.is_empty() {
            return Vec::new();
        }
        let ratio = ratio.clamp(0.0, 1.0);
        let mut target = (order.len() as f64 * ratio) as usize;
        if ratio > 0.0 && target == 0 {
            target = 1;
        }
        let mut out = Vec::with_capacity(target);
        if target == 0 {
            return out;
        }
        for (k, _) in order.iter() {
            if !eligible(k) {
                continue;
            }
            out.push(k.clone());
            if out.len() >= target {
                break;
            }
        }
        out
    }

    pub fn len(&self) -> usize {
        self.lock("metrics").values().map(|o| o.len()).sum()
    }

    /// IsolatedLRUEvictionPolicy.capture: every bucket in order, one hold.
    pub fn capture(&self) -> Vec<(Arc<str>, Vec<Key>)> {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.iter().map(|(s, o)| (s.clone(), o.keys().cloned().collect())).collect()
    }
}
