//! Object keys, tiers, the JSON wire form of a key, and token hashing.
//!
//! Mirrors lmcache/v1/distributed/api.py (ObjectKey, EncodedObjectKey, Tier),
//! lmcache/v1/common/token_hasher.py (blake3 rolling chunk hashes) and
//! lmcache/v1/multiprocess/cache_control/key_resolver.py (one key per chunk
//! and rank, object group 0).

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;

pub const CHUNK_SIZE: usize = 256;
pub const MAX_TOKEN_IDS: usize = 1 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Tier {
    L1,
    L2,
    All,
}

impl Tier {
    pub fn as_str(self) -> &'static str {
        match self {
            Tier::L1 => "l1",
            Tier::L2 => "l2",
            Tier::All => "all",
        }
    }
    pub fn parse(s: &str) -> Option<Tier> {
        match s {
            "l1" => Some(Tier::L1),
            "l2" => Some(Tier::L2),
            "all" => Some(Tier::All),
            _ => None,
        }
    }
}

/// Matching tags, sorted by name. `None` is the common empty case.
pub type Tags = Option<Arc<Vec<(String, String)>>>;

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Key {
    pub chunk_hash: [u8; 32],
    pub model: Arc<str>,
    pub kv_rank: i64,
    pub group: i64,
    pub salt: Arc<str>,
    pub tags: Tags,
}

/// The JSON form of a key (EncodedObjectKey).
#[derive(Clone, Debug, Deserialize)]
pub struct EncodedKeyIn {
    pub chunk_hash_hex: String,
    pub model_name: String,
    pub kv_rank: i64,
    #[serde(default)]
    pub object_group_id: i64,
    #[serde(default)]
    pub cache_salt: String,
    #[serde(default)]
    pub tags: BTreeMap<String, String>,
}

impl EncodedKeyIn {
    pub fn to_key(&self) -> Result<Key, String> {
        let raw = hex::decode(&self.chunk_hash_hex).map_err(|e| format!("chunk_hash_hex: {e}"))?;
        let chunk_hash: [u8; 32] = raw
            .try_into()
            .map_err(|_| "chunk_hash_hex must name 32 bytes in this build".to_string())?;
        validate_fields(&self.model_name, self.object_group_id, &self.cache_salt)?;
        Ok(Key {
            chunk_hash,
            model: Arc::from(self.model_name.as_str()),
            kv_rank: self.kv_rank,
            group: self.object_group_id,
            salt: Arc::from(self.cache_salt.as_str()),
            tags: tags_from_map(&self.tags),
        })
    }
}

pub fn tags_from_map(m: &BTreeMap<String, String>) -> Tags {
    if m.is_empty() {
        None
    } else {
        Some(Arc::new(m.iter().map(|(k, v)| (k.clone(), v.clone())).collect()))
    }
}

pub fn validate_fields(model: &str, group: i64, salt: &str) -> Result<(), String> {
    if model.contains('@') {
        return Err("model_name must not contain '@'".into());
    }
    if group < 0 {
        return Err("object_group_id must be >= 0".into());
    }
    if salt.chars().any(|c| matches!(c, '@' | '/' | '\\' | '\0')) {
        return Err("cache_salt must not contain '@', '/', '\\' or NUL".into());
    }
    if salt.chars().count() > 128 {
        return Err("cache_salt exceeds max length 128".into());
    }
    Ok(())
}

/// Serializes a key as EncodedObjectKey JSON (field order as pydantic emits it).
pub struct EncodedKeyOut<'a>(pub &'a Key);

impl Serialize for EncodedKeyOut<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let k = self.0;
        let mut st = s.serialize_struct("EncodedObjectKey", 6)?;
        st.serialize_field("chunk_hash_hex", &hex::encode(k.chunk_hash))?;
        st.serialize_field("model_name", &*k.model)?;
        st.serialize_field("kv_rank", &k.kv_rank)?;
        st.serialize_field("object_group_id", &k.group)?;
        st.serialize_field("cache_salt", &*k.salt)?;
        st.serialize_field("tags", &TagsOut(&k.tags))?;
        st.end()
    }
}

struct TagsOut<'a>(&'a Tags);
impl Serialize for TagsOut<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let n = self.0.as_ref().map(|t| t.len()).unwrap_or(0);
        let mut m = s.serialize_map(Some(n))?;
        if let Some(t) = self.0 {
            for (k, v) in t.iter() {
                m.serialize_entry(k, v)?;
            }
        }
        m.end()
    }
}

/// kv_rank as ObjectKey.ComputeKVRank packs it.
pub fn compute_kv_rank(world_size: i64, global_rank: i64, local_world_size: i64, local_rank: i64) -> i64 {
    (world_size << 24) | (global_rank << 16) | (local_world_size << 8) | local_rank
}

pub fn world_size_from_kv_rank(kv_rank: i64) -> i64 {
    (kv_rank >> 24) & 0xFF
}

/// blake3 rolling prefix hashes over complete chunks, as TokenHasher(256, "blake3").
pub struct TokenHasher {
    none_hash: [u8; 32],
    chunk_size: usize,
}

impl TokenHasher {
    pub fn new(chunk_size: usize) -> Self {
        // none_hash = hash_func((0, (0,), None)): prefix int 0 as 8 big-endian bytes,
        // then the packed token 0 (4 bytes).
        let mut h = blake3::Hasher::new();
        h.update(&[0u8; 8]);
        h.update(&[0u8; 4]);
        TokenHasher { none_hash: *h.finalize().as_bytes(), chunk_size }
    }

    pub fn chunk_hashes(&self, tokens: &[u32]) -> Vec<[u8; 32]> {
        let n = tokens.len() - tokens.len() % self.chunk_size;
        let mut out = Vec::with_capacity(n / self.chunk_size);
        let mut prefix = self.none_hash;
        let mut buf = Vec::with_capacity(self.chunk_size * 4);
        for chunk in tokens[..n].chunks(self.chunk_size) {
            buf.clear();
            for t in chunk {
                buf.extend_from_slice(&t.to_be_bytes());
            }
            let mut h = blake3::Hasher::new();
            h.update(&prefix);
            h.update(&buf);
            prefix = *h.finalize().as_bytes();
            out.push(prefix);
        }
        out
    }
}

/// resolve_chunk_object_keys(hash_token_ids(...)): one key per distinct chunk and
/// rank, object group 0. Returns (keys, distinct chunk count).
pub fn resolve_token_keys(
    hasher: &TokenHasher,
    tokens: &[u32],
    model: &str,
    world_size: i64,
    salt: &str,
    tags: &BTreeMap<String, String>,
) -> Result<(Vec<Key>, usize), String> {
    if tokens.len() > MAX_TOKEN_IDS {
        return Err(format!(
            "too many token_ids in a single request (limit={MAX_TOKEN_IDS}, got={})",
            tokens.len()
        ));
    }
    validate_fields(model, 0, salt)?;
    let hashes = hasher.chunk_hashes(tokens);
    let mut seen = ahash::AHashSet::with_capacity(hashes.len());
    let model: Arc<str> = Arc::from(model);
    let salt: Arc<str> = Arc::from(salt);
    let tags = tags_from_map(tags);
    let ranks: Vec<i64> = (0..world_size.max(1))
        .map(|r| compute_kv_rank(world_size, r, world_size.min(8), r % 8))
        .collect();
    let mut keys = Vec::with_capacity(hashes.len() * ranks.len());
    let mut chunks = 0;
    for h in hashes {
        if !seen.insert(h) {
            continue;
        }
        chunks += 1;
        for &kv_rank in &ranks {
            keys.push(Key {
                chunk_hash: h,
                model: model.clone(),
                kv_rank,
                group: 0,
                salt: salt.clone(),
                tags: tags.clone(),
            });
        }
    }
    Ok((keys, chunks))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_match_python() {
        let raw = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/testdata/keys.json")).unwrap();
        let cases: Vec<serde_json::Value> = serde_json::from_str(&raw).unwrap();
        let h = TokenHasher::new(CHUNK_SIZE);
        for c in cases {
            let tokens: Vec<u32> = serde_json::from_value(c["tokens"].clone()).unwrap();
            let (keys, chunks) = resolve_token_keys(
                &h,
                &tokens,
                c["model"].as_str().unwrap(),
                1,
                c["salt"].as_str().unwrap(),
                &BTreeMap::new(),
            )
            .unwrap();
            let want = c["keys"].as_array().unwrap();
            assert_eq!(chunks, want.len());
            for (k, w) in keys.iter().zip(want) {
                let got = serde_json::to_value(EncodedKeyOut(k)).unwrap();
                assert_eq!(&got, w);
            }
        }
    }
}
