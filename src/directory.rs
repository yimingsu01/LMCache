//! The key directory: views/key_directory.py without the blend index (off by
//! default in Python too: config.enable_blend_lookup is False).

use crate::key::{world_size_from_kv_rank, Key, Tier};
use crate::model::{Batch, Entry, EventType, UNKNOWN_TOKEN_OFFSET};
use crate::probe;
use ahash::{AHashMap, AHashSet, RandomState};
use indexmap::IndexMap;
use serde::Serialize;
use std::sync::{Arc, Mutex, MutexGuard};

#[derive(Clone, Debug, Serialize)]
pub struct Placement {
    pub instance_id: Arc<str>,
    pub incarnation: i64,
    pub tier: Tier,
    pub backend: Arc<str>,
    pub size_bytes: i64,
    pub shared: bool,
}

#[derive(Default)]
struct KeyRecord {
    placements: Vec<Placement>,
    last_access: f64,
    access_count: u64,
}

struct TokenBinding {
    token_ids: Option<Arc<[u32]>>,
    token_offset: i64,
    keys: AHashSet<Key>,
    missing: AHashSet<Key>,
}

#[derive(Default, Clone, Copy)]
pub struct TierStats {
    pub count: i64,
    pub size_bytes: i64,
}

#[derive(Default, Clone, Copy)]
pub struct LookupStats {
    pub lookups: u64,
    pub chunks_requested: u64,
    pub chunks_found: u64,
}

#[derive(Default)]
struct Inner {
    version: u64,
    fencing: AHashSet<Arc<str>>,
    dir: IndexMap<Key, KeyRecord, RandomState>,
    l1: TierStats,
    l2: TierStats,
    l1_keys_by_instance: AHashMap<Arc<str>, AHashSet<Key>>,
    bindings: AHashMap<[u8; 32], TokenBinding>,
    lookups: [LookupStats; 2],
}

pub struct KeyDirectory {
    inner: Mutex<Inner>,
    part_size: usize,
}

pub struct DirCapture {
    pub keys: Vec<(Key, f64, u64, Vec<Placement>)>,
    pub bindings: Vec<([u8; 32], i64, Vec<u8>)>,
    pub l1_keys_by_instance: Vec<(Arc<str>, Vec<u32>)>,
}

pub struct DirStats {
    pub num_keys: usize,
    pub l1: TierStats,
    pub l2: TierStats,
    pub lookups: [LookupStats; 2],
    pub instances: usize,
}

struct Changed;

impl Inner {
    fn adjust(&mut self, tier: Tier, count: i64, size: i64) {
        let s = if tier == Tier::L1 { &mut self.l1 } else { &mut self.l2 };
        s.count += count;
        s.size_bytes += size;
    }

    fn add_token_binding(&mut self, key: &Key) {
        match self.bindings.get_mut(&key.chunk_hash) {
            None => {
                let mut keys = AHashSet::new();
                keys.insert(key.clone());
                self.bindings.insert(
                    key.chunk_hash,
                    TokenBinding { token_ids: None, token_offset: UNKNOWN_TOKEN_OFFSET, keys, missing: AHashSet::new() },
                );
            }
            Some(b) => {
                b.keys.insert(key.clone());
                b.missing.remove(key);
            }
        }
    }

    fn remove_token_binding(&mut self, key: &Key) {
        let empty = match self.bindings.get_mut(&key.chunk_hash) {
            None => return,
            Some(b) => {
                b.keys.remove(key);
                if b.keys.is_empty() {
                    true
                } else {
                    b.missing.insert(key.clone());
                    false
                }
            }
        };
        if empty {
            self.bindings.remove(&key.chunk_hash);
        }
    }

    fn apply_entry(&mut self, l1_keys: &mut AHashSet<Key>, batch: &Batch, entry: &Entry) {
        let key = &entry.key;
        match batch.event_type {
            EventType::Store => {
                let fresh = !self.dir.contains_key(key);
                if fresh {
                    self.dir.insert(key.clone(), KeyRecord::default());
                    self.add_token_binding(key);
                }
                let placement = Placement {
                    instance_id: batch.instance_id.clone(),
                    incarnation: batch.incarnation,
                    tier: batch.tier,
                    backend: batch.backend.clone(),
                    size_bytes: entry.size_bytes,
                    shared: batch.shared,
                };
                let rec = self.dir.get_mut(key).unwrap();
                let (dc, ds) = match find_placement(&rec.placements, batch) {
                    None => {
                        let s = placement.size_bytes;
                        rec.placements.push(placement);
                        (1, s)
                    }
                    Some(i) => {
                        let old = rec.placements[i].size_bytes;
                        let s = placement.size_bytes;
                        rec.placements[i] = placement;
                        (0, s - old)
                    }
                };
                rec.last_access = rec.last_access.max(batch.ts);
                self.adjust(batch.tier, dc, ds);
                if let Some(tokens) = &entry.token_ids {
                    // _create_token_binding (blend index off: no claims)
                    if let Some(b) = self.bindings.get_mut(&key.chunk_hash) {
                        b.token_ids = Some(tokens.clone());
                        b.token_offset = entry.token_offset;
                    }
                }
                if batch.tier == Tier::L1 {
                    l1_keys.insert(key.clone());
                }
            }
            EventType::Delete => {
                let Some(rec) = self.dir.get_mut(key) else { return };
                let mut removed: Option<Placement> = None;
                if let Some(i) = find_placement(&rec.placements, batch) {
                    removed = Some(rec.placements.remove(i));
                }
                let now_empty = rec.placements.is_empty();
                let still_l1 = rec
                    .placements
                    .iter()
                    .any(|p| p.tier == Tier::L1 && p.instance_id == batch.instance_id);
                if let Some(p) = removed {
                    self.adjust(p.tier, -1, -p.size_bytes);
                }
                if now_empty {
                    self.dir.swap_remove(key);
                    self.remove_token_binding(key);
                }
                if batch.tier == Tier::L1 && !still_l1 {
                    l1_keys.remove(key);
                }
            }
            EventType::Access => {
                if let Some(rec) = self.dir.get_mut(key) {
                    rec.last_access = rec.last_access.max(batch.ts);
                    rec.access_count += 1;
                }
            }
            EventType::Config => {}
        }
    }
}

fn find_placement(placements: &[Placement], batch: &Batch) -> Option<usize> {
    placements.iter().position(|p| {
        p.shared == batch.shared
            && (batch.shared || p.instance_id == batch.instance_id)
            && p.tier == batch.tier
            && p.backend == batch.backend
    })
}

impl KeyDirectory {
    pub fn new(part_size: usize) -> Self {
        KeyDirectory { inner: Mutex::new(Inner::default()), part_size: part_size.max(1) }
    }

    fn lock(&self, by: &'static str) -> MutexGuard<'_, Inner> {
        probe::lock(&self.inner, "key_directory", by)
    }

    pub fn consume(&self, batch: &Batch) {
        let mut g = self.lock("ingest");
        let inner = &mut *g;
        inner.version += 1;
        let mut l1_keys = inner.l1_keys_by_instance.remove(&batch.instance_id).unwrap_or_default();
        for entry in &batch.entries {
            inner.apply_entry(&mut l1_keys, batch, entry);
        }
        inner.l1_keys_by_instance.insert(batch.instance_id.clone(), l1_keys);
    }

    pub fn lookup(&self, keys: &[Key], by: &'static str) -> Vec<Vec<Placement>> {
        let g = self.lock(by);
        keys.iter()
            .map(|k| match g.dir.get(k) {
                None => Vec::new(),
                Some(rec) => {
                    let mut v: Vec<Placement> = rec
                        .placements
                        .iter()
                        .filter(|p| g.fencing.is_empty() || !(p.tier == Tier::L1 && g.fencing.contains(&p.instance_id)))
                        .cloned()
                        .collect();
                    v.sort_by(|a, b| (&a.instance_id, a.tier, &a.backend).cmp(&(&b.instance_id, b.tier, &b.backend)));
                    v
                }
            })
            .collect()
    }

    pub fn record_lookup(&self, prefix: bool, requested: usize, found: usize, by: &'static str) {
        let mut g = self.lock(by);
        let s = &mut g.lookups[if prefix { 0 } else { 1 }];
        s.lookups += 1;
        s.chunks_requested += requested as u64;
        s.chunks_found += found as u64;
    }

    /// Each key, then the stored keys that differ from it only in object group.
    pub fn keys_across_object_groups(&self, keys: Vec<Key>, by: &'static str) -> Vec<Key> {
        let g = self.lock(by);
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            let mut each = vec![key.clone()];
            if let Some(b) = g.bindings.get(&key.chunk_hash) {
                for stored in &b.keys {
                    if stored.group != key.group
                        && stored.model == key.model
                        && stored.kv_rank == key.kv_rank
                        && stored.salt == key.salt
                        && stored.tags == key.tags
                    {
                        each.push(stored.clone());
                    }
                }
            }
            each.sort_by_key(|k| k.group);
            out.extend(each);
        }
        out
    }

    pub fn token_ids(&self, hashes: &[[u8; 32]], by: &'static str) -> Vec<Option<Arc<[u32]>>> {
        let g = self.lock(by);
        hashes
            .iter()
            .map(|h| g.bindings.get(h).and_then(|b| b.token_ids.clone()))
            .collect()
    }

    pub fn access_counts(&self, keys: &[Key], by: &'static str) -> Vec<u64> {
        let g = self.lock(by);
        keys.iter().map(|k| g.dir.get(k).map(|r| r.access_count).unwrap_or(0)).collect()
    }

    pub fn list_keys(
        &self,
        tier: Tier,
        instance_id: &str,
        backend: &str,
        offset: usize,
        limit: usize,
    ) -> (usize, Vec<(Key, Vec<Placement>)>) {
        let g = self.lock("list_keys");
        let mut total = 0usize;
        let mut page = Vec::new();
        for (key, rec) in g.dir.iter() {
            let ps: Vec<Placement> = rec
                .placements
                .iter()
                .filter(|p| {
                    (tier == Tier::All || p.tier == tier)
                        && (instance_id.is_empty() || &*p.instance_id == instance_id)
                        && (backend.is_empty() || &*p.backend == backend)
                        && !(!g.fencing.is_empty() && p.tier == Tier::L1 && g.fencing.contains(&p.instance_id))
                })
                .cloned()
                .collect();
            if ps.is_empty() {
                continue;
            }
            if total >= offset && page.len() < limit {
                page.push((key.clone(), ps));
            }
            total += 1;
        }
        (total, page)
    }

    pub fn stats(&self, by: &'static str) -> DirStats {
        let g = self.lock(by);
        DirStats {
            num_keys: g.dir.len(),
            l1: g.l1,
            l2: g.l2,
            lookups: g.lookups,
            instances: g.l1_keys_by_instance.len(),
        }
    }

    /// Drop every L1 placement of `instance_id`. DEVIATION: one hold of the
    /// lock (Python removes them in parts of 1000 placements). Not expected
    /// to run in the scale test: it runs only when an engine times out or
    /// restarts.
    pub fn fence_instance(&self, instance_id: &Arc<str>) {
        let mut g = self.lock("fence");
        let inner = &mut *g;
        inner.version += 1;
        let Some(keys) = inner.l1_keys_by_instance.remove(instance_id) else { return };
        let mut removed = 0;
        for key in keys {
            let Some(rec) = inner.dir.get_mut(&key) else { continue };
            let before = rec.placements.len();
            let mut freed = Vec::new();
            rec.placements.retain(|p| {
                let drop = p.tier == Tier::L1 && p.instance_id == *instance_id;
                if drop {
                    freed.push(p.size_bytes);
                }
                !drop
            });
            removed += before - rec.placements.len();
            let empty = rec.placements.is_empty();
            for s in freed {
                inner.adjust(Tier::L1, -1, -s);
            }
            if empty {
                inner.dir.swap_remove(&key);
                inner.remove_token_binding(&key);
            }
        }
        eprintln!("WARN fenced instance {instance_id}: dropped {removed} L1 placement(s) in one lock hold");
    }

    // -- capture -------------------------------------------------------------

    fn locked_at(&self, version: u64) -> Result<MutexGuard<'_, Inner>, Changed> {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if g.version != version {
            return Err(Changed);
        }
        Ok(g)
    }

    /// KeyDirectory.capture: the copy in parts of `part_size` keys, the lock
    /// released between parts; two attempts.
    pub fn capture(&self) -> Result<DirCapture, String> {
        for _ in 0..2 {
            match self.copy_in_parts() {
                Ok(c) => return Ok(c),
                Err(Changed) => eprintln!("WARN the key directory was written while a capture copied it"),
            }
        }
        Err("the key directory changed during each of 2 copies".into())
    }

    fn copy_in_parts(&self) -> Result<DirCapture, Changed> {
        let part = self.part_size;
        let (version, keys) = {
            let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if !g.fencing.is_empty() {
                return Err(Changed);
            }
            (g.version, g.dir.keys().cloned().collect::<Vec<Key>>())
        };
        let mut captured: Vec<(Key, f64, u64, Vec<Placement>)> = Vec::with_capacity(keys.len());
        for chunk in keys.chunks(part) {
            let rows: Vec<(f64, u64, Vec<Placement>)> = {
                let g = self.locked_at(version)?;
                chunk
                    .iter()
                    .map(|k| {
                        let r = &g.dir[k];
                        (r.last_access, r.access_count, r.placements.clone())
                    })
                    .collect()
            };
            for (k, (la, ac, ps)) in chunk.iter().zip(rows) {
                captured.push((k.clone(), la, ac, ps));
            }
        }

        let hashes: Vec<[u8; 32]> = {
            let g = self.locked_at(version)?;
            g.bindings.keys().copied().collect()
        };
        let mut bindings = Vec::with_capacity(hashes.len());
        for chunk in hashes.chunks(part) {
            let rows: Vec<(i64, Option<Arc<[u32]>>)> = {
                let g = self.locked_at(version)?;
                chunk
                    .iter()
                    .map(|h| {
                        let b = &g.bindings[h];
                        (b.token_offset, b.token_ids.clone())
                    })
                    .collect()
            };
            // as token_ids.astype("<u4").tobytes(): a new little-endian copy, outside the lock
            for (h, (off, toks)) in chunk.iter().zip(rows) {
                let bytes: Vec<u8> = match toks {
                    None => Vec::new(),
                    Some(t) => {
                        let mut v = Vec::with_capacity(t.len() * 4);
                        for x in t.iter() {
                            v.extend_from_slice(&x.to_le_bytes());
                        }
                        v
                    }
                };
                bindings.push((*h, off, bytes));
            }
        }

        let instance_ids: Vec<Arc<str>> = {
            let g = self.locked_at(version)?;
            g.l1_keys_by_instance.keys().cloned().collect()
        };
        let positions: AHashMap<&Key, u32> = keys.iter().enumerate().map(|(i, k)| (k, i as u32)).collect();
        let mut l1 = Vec::with_capacity(instance_ids.len());
        for iid in instance_ids {
            let l1_keys: Vec<Key> = {
                let g = self.locked_at(version)?;
                g.l1_keys_by_instance.get(&iid).map(|s| s.iter().cloned().collect()).unwrap_or_default()
            };
            let pos: Vec<u32> = l1_keys.iter().filter_map(|k| positions.get(k).copied()).collect();
            l1.push((iid, pos));
        }
        drop(positions);
        Ok(DirCapture { keys: captured, bindings, l1_keys_by_instance: l1 })
    }
}

/// World size of a key, for callers that group a chunk's ranks.
#[allow(dead_code)]
pub fn world_size(key: &Key) -> i64 {
    world_size_from_kv_rank(key.kv_rank)
}
