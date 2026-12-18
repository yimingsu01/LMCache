//! The instance registry (views/instance_registry.py), the quota registry
//! (distributed/quota_manager.py), the pin table (FleetEvictionController) and
//! the metadata document they are saved to on each change
//! (persistence/metadata.py).

use crate::key::{compute_kv_rank, world_size_from_kv_rank, EncodedKeyOut, Key};
use crate::probe;
use indexmap::IndexMap;
use serde::Serialize;
use serde_json::json;
use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Instant;

#[derive(Clone, Serialize)]
pub struct Instance {
    pub instance_id: Arc<str>,
    pub ip: String,
    pub http_port: u16,
    pub registration_time: f64,
    pub metadata: BTreeMap<String, String>,
    pub p2p_advertised_url: String,
    pub mq_port: u16,
    #[serde(skip)]
    pub last_heartbeat: Instant,
}

#[derive(Default)]
pub struct Registry {
    inner: Mutex<IndexMap<Arc<str>, Instance>>,
}

impl Registry {
    /// Returns whether the id was already registered.
    pub fn register(&self, inst: Instance) -> bool {
        let mut g = probe::lock(&self.inner, "registry", "register");
        g.insert(inst.instance_id.clone(), inst).is_some()
    }
    pub fn heartbeat(&self, id: &str) -> bool {
        let mut g = probe::lock(&self.inner, "registry", "heartbeat");
        match g.get_mut(id) {
            Some(i) => {
                i.last_heartbeat = Instant::now();
                true
            }
            None => false,
        }
    }
    pub fn get(&self, id: &str) -> Option<Instance> {
        probe::lock(&self.inner, "registry", "get").get(id).cloned()
    }
    pub fn all(&self) -> Vec<Instance> {
        probe::lock(&self.inner, "registry", "list").values().cloned().collect()
    }
    pub fn len(&self) -> usize {
        probe::lock(&self.inner, "registry", "metrics").len()
    }
    pub fn random(&self) -> Option<Instance> {
        let g = probe::lock(&self.inner, "registry", "random");
        if g.is_empty() {
            return None;
        }
        let i = rand::random::<usize>() % g.len();
        g.get_index(i).map(|x| x.1.clone())
    }
    pub fn remove_stale(&self, timeout_s: f64) -> Vec<Arc<str>> {
        let mut g = probe::lock(&self.inner, "registry", "health");
        let stale: Vec<Arc<str>> = g
            .values()
            .filter(|i| i.last_heartbeat.elapsed().as_secs_f64() > timeout_s)
            .map(|i| i.instance_id.clone())
            .collect();
        for s in &stale {
            g.shift_remove(s);
        }
        stale
    }
}

#[derive(Default)]
pub struct QuotaInner {
    pub limits: IndexMap<String, i64>,
    pub default_limit_bytes: Option<i64>,
}

#[derive(Default)]
pub struct Quotas {
    pub inner: Mutex<QuotaInner>,
}

impl Quotas {
    pub fn set(&self, salt: &str, bytes: i64) {
        probe::lock(&self.inner, "quota", "set").limits.insert(salt.to_string(), bytes);
    }
    pub fn get(&self, salt: &str) -> Option<i64> {
        probe::lock(&self.inner, "quota", "get").limits.get(salt).copied()
    }
    pub fn effective(&self, salt: &str) -> Option<i64> {
        let g = probe::lock(&self.inner, "quota", "eviction");
        g.limits.get(salt).copied().or(g.default_limit_bytes)
    }
    pub fn capture(&self) -> serde_json::Value {
        let g = probe::lock(&self.inner, "quota", "capture");
        json!({"limits": g.limits, "default_limit_bytes": g.default_limit_bytes})
    }
    pub fn restore_limit(&self, salt: &str, before: Option<i64>) {
        let mut g = probe::lock(&self.inner, "quota", "undo");
        match before {
            Some(b) => {
                g.limits.insert(salt.to_string(), b);
            }
            None => {
                g.limits.shift_remove(salt);
            }
        }
    }
}

/// The key the pin table stores for a key's chunk: its rank-0 key in group 0.
pub fn pinned_chunk_key(key: &Key) -> Key {
    let ws = world_size_from_kv_rank(key.kv_rank);
    let rank0 = compute_kv_rank(ws, 0, ws, 0);
    if key.group == 0 && key.kv_rank == rank0 {
        return key.clone();
    }
    let mut k = key.clone();
    k.group = 0;
    k.kv_rank = rank0;
    k
}

#[derive(Default)]
pub struct Pins {
    pub inner: Mutex<IndexMap<Key, u64>>,
}

impl Pins {
    fn chunk_keys(keys: &[Key]) -> Vec<Key> {
        let mut seen = indexmap::IndexSet::new();
        for k in keys {
            seen.insert(pinned_chunk_key(k));
        }
        seen.into_iter().collect()
    }
    pub fn pin(&self, keys: &[Key]) {
        let ck = Self::chunk_keys(keys);
        let mut g = probe::lock(&self.inner, "pins", "pin");
        for k in ck {
            *g.entry(k).or_insert(0) += 1;
        }
    }
    pub fn unpin(&self, keys: &[Key]) {
        let ck = Self::chunk_keys(keys);
        let mut g = probe::lock(&self.inner, "pins", "unpin");
        for k in ck {
            let c = g.get(&k).copied().unwrap_or(0);
            if c <= 1 {
                g.shift_remove(&k);
            } else {
                g.insert(k, c - 1);
            }
        }
    }
    pub fn is_pinned(&self, key: &Key) -> bool {
        let ck = pinned_chunk_key(key);
        probe::lock(&self.inner, "pins", "eviction").contains_key(&ck)
    }
    pub fn snapshot(&self) -> IndexMap<Key, u64> {
        probe::lock(&self.inner, "pins", "capture").clone()
    }
    pub fn restore(&self, s: IndexMap<Key, u64>) {
        *probe::lock(&self.inner, "pins", "undo") = s;
    }
    pub fn capture(&self) -> serde_json::Value {
        let g = probe::lock(&self.inner, "pins", "capture");
        let entries: Vec<serde_json::Value> = g
            .iter()
            .map(|(k, c)| json!({"key": serde_json::to_value(EncodedKeyOut(k)).unwrap(), "count": c}))
            .collect();
        json!({ "entries": entries })
    }
}

/// MetadataPersister.save: the whole document, pretty JSON, written to a
/// temporary file, fsynced and renamed, on the calling thread (Python calls it
/// from the request handler on the event loop).
pub fn save_metadata(path: &Option<PathBuf>, pins: &Pins, quotas: &Quotas) -> Result<(), String> {
    // One writer at a time: in Python only the event loop saves. With several
    // runtime threads two saves could race on the temporary file.
    static WRITER: Mutex<()> = Mutex::new(());
    let _one = probe::lock(&WRITER, "metadata_file", "save");
    let doc = json!({
        "version": 1,
        "saved_at": probe::wall(),
        "components": {"pins": pins.capture(), "quotas": quotas.capture()},
    });
    let payload = serde_json::to_vec_pretty(&doc).map_err(|e| e.to_string())?;
    let Some(path) = path else { return Ok(()) };
    let tmp = path.with_file_name(format!(
        "{}.tmp",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("metadata.json")
    ));
    let r = (|| -> std::io::Result<()> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&payload)?;
        f.flush()?;
        f.sync_all()?;
        drop(f);
        std::fs::rename(&tmp, path)
    })();
    r.map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        format!("could not write {}: {e}", path.display())
    })
}
