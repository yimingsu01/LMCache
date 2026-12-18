//! Cache-event batches as the engines send them (CacheEventsRequest), decoded
//! into the form the consumers apply.

use crate::key::{EncodedKeyIn, Key, Tier};
use serde::Deserialize;
use std::sync::Arc;

pub const UNKNOWN_TOKEN_OFFSET: i64 = -1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventType {
    Store,
    Delete,
    Access,
    Config,
}

pub struct Entry {
    pub key: Key,
    pub size_bytes: i64,
    pub token_ids: Option<Arc<[u32]>>,
    pub token_offset: i64,
}

pub struct Batch {
    pub instance_id: Arc<str>,
    pub incarnation: i64,
    pub seq: i64,
    pub event_type: EventType,
    pub tier: Tier,
    pub backend: Arc<str>,
    pub entries: Vec<Entry>,
    pub shared: bool,
    pub ts: f64,
    pub dropped_events: i64,
}

#[derive(Deserialize)]
pub struct EventsRequestIn {
    #[serde(default)]
    pub batches: Vec<BatchIn>,
}

#[derive(Deserialize)]
pub struct BatchIn {
    pub instance_id: String,
    pub incarnation: i64,
    pub seq: i64,
    pub event_type: String,
    pub tier: String,
    pub backend: String,
    #[serde(default)]
    pub entries: Vec<EntryIn>,
    #[serde(default)]
    pub shared: bool,
    #[serde(default)]
    pub ts: f64,
    #[serde(default)]
    pub dropped_events: i64,
}

#[derive(Deserialize)]
pub struct EntryIn {
    pub key: EncodedKeyIn,
    #[serde(default)]
    pub size_bytes: i64,
    #[serde(default)]
    pub token_ids: Vec<u32>,
    #[serde(default = "unknown_offset")]
    pub token_offset: i64,
}

fn unknown_offset() -> i64 {
    UNKNOWN_TOKEN_OFFSET
}

/// Decode one record or request body: JSON parse and validation, as
/// CacheEventsRequest.model_validate_json does.
pub fn decode_events(raw: &[u8]) -> Result<Vec<Batch>, String> {
    let req: EventsRequestIn = serde_json::from_slice(raw).map_err(|e| e.to_string())?;
    let mut out = Vec::with_capacity(req.batches.len());
    for b in req.batches {
        let event_type = match b.event_type.as_str() {
            "store" => EventType::Store,
            "delete" => EventType::Delete,
            "access" => EventType::Access,
            "config" => EventType::Config,
            other => return Err(format!("unknown event_type {other:?}")),
        };
        let tier = match Tier::parse(&b.tier) {
            Some(t @ (Tier::L1 | Tier::L2)) => t,
            _ => return Err(format!("invalid tier {:?}", b.tier)),
        };
        let mut entries = Vec::with_capacity(b.entries.len());
        for e in b.entries {
            let key = e.key.to_key()?;
            let token_ids = if e.token_ids.is_empty() { None } else { Some(Arc::from(e.token_ids)) };
            entries.push(Entry { key, size_bytes: e.size_bytes, token_ids, token_offset: e.token_offset });
        }
        out.push(Batch {
            instance_id: Arc::from(b.instance_id.as_str()),
            incarnation: b.incarnation,
            seq: b.seq,
            event_type,
            tier,
            backend: Arc::from(b.backend.as_str()),
            entries,
            shared: b.shared,
            ts: b.ts,
            dropped_events: b.dropped_events,
        });
    }
    Ok(out)
}
