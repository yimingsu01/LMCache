//! FleetEvictionController.execute_evictions: each sweep computes the plan on
//! a worker thread (spawn_blocking, as asyncio.to_thread), drops pinned keys
//! on the runtime, then fires DELETE /cache/objects at one random engine in
//! batches of MAX_DELETE_BATCH keys, fire-and-forget.

use crate::app::App;
use crate::control::pinned_chunk_key;
use crate::key::{EncodedKeyOut, Key, Tier};
use std::sync::atomic::Ordering;
use std::sync::Arc;

const MAX_DELETE_BATCH: usize = 10_000;

struct Computed {
    keys: Vec<Key>,
    chunk_keys: Vec<Key>,
    wire: Vec<Vec<u8>>,
}

fn compute(app: &App) -> Computed {
    let mut keys = Vec::new();
    for salt in app.lru.tracked_salts() {
        let current = app.usage.salt_bytes(Tier::L2, &salt, "eviction");
        if current <= 0 {
            continue;
        }
        let Some(limit) = app.quotas.effective(&salt) else { continue };
        if (current as f64) < app.cfg.trigger_watermark * limit as f64 {
            continue;
        }
        let ratio = if limit == 0 { 1.0 } else { app.cfg.eviction_ratio };
        let victims = app.lru.eviction_candidates(ratio, &salt, |k| !app.pins.is_pinned(k));
        if victims.is_empty() {
            continue;
        }
        let evict_bytes: i64 = victims.iter().map(|k| app.usage.key_bytes(Tier::L2, k, "eviction")).sum();
        eprintln!(
            "INFO Eviction plan for cache_salt={salt:?}: {} keys ({evict_bytes} bytes) to free; usage={current}, quota={limit}",
            victims.len()
        );
        keys.extend(victims);
    }
    let chunk_keys = keys.iter().map(pinned_chunk_key).collect();
    let wire = keys.iter().map(|k| serde_json::to_vec(&EncodedKeyOut(k)).unwrap()).collect();
    Computed { keys, chunk_keys, wire }
}

pub async fn sweep(app: Arc<App>) {
    let a = app.clone();
    let computed = match tokio::task::spawn_blocking(move || compute(&a)).await {
        Ok(c) => c,
        Err(e) => {
            eprintln!("WARN eviction plan failed: {e}");
            return;
        }
    };
    app.eviction_sweeps.fetch_add(1, Ordering::Relaxed);
    // no await from here to the last spawn: a pin cannot land in between
    let pinned: Vec<bool> = {
        let g = crate::probe::lock(&app.pins.inner, "pins", "eviction");
        if g.is_empty() {
            vec![false; computed.keys.len()]
        } else {
            computed.chunk_keys.iter().map(|ck| g.contains_key(ck)).collect()
        }
    };
    let (keys, wire): (Vec<Key>, Vec<Vec<u8>>) = computed
        .keys
        .into_iter()
        .zip(computed.wire)
        .zip(pinned)
        .filter(|(_, p)| !p)
        .map(|(kw, _)| kw)
        .unzip();
    if keys.is_empty() {
        return;
    }
    let Some(target) = app.registry.random() else {
        eprintln!("WARN eviction plan computed but no MP servers are registered; skipping dispatch");
        return;
    };
    let url = format!("http://{}:{}/cache/objects", target.ip, target.http_port);
    for part in wire.chunks(MAX_DELETE_BATCH) {
        let mut body = b"{\"keys\":[".to_vec();
        for (i, w) in part.iter().enumerate() {
            if i > 0 {
                body.push(b',');
            }
            body.extend_from_slice(w);
        }
        body.extend_from_slice(b"]}");
        let app2 = app.clone();
        let url = url.clone();
        let n = part.len();
        app.eviction_deletes.fetch_add(1, Ordering::Relaxed);
        tokio::spawn(async move {
            let r = app2
                .http
                .delete(&url)
                .header("Content-Type", "application/json")
                .body(body)
                .send()
                .await
                .and_then(|r| r.error_for_status());
            if let Err(e) = r {
                eprintln!("WARN eviction dispatch to {url} ({n} keys) failed: {e}");
            }
        });
    }
}
