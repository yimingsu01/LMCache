//! The HTTP endpoints the scale test calls, with the Python handlers' shape:
//! the same locks taken in the same order, on the request runtime. Work that
//! Python moves off the event loop (asyncio.to_thread) goes to spawn_blocking.

use crate::app::App;
use crate::control::{save_metadata, Instance};
use crate::directory::Placement;
use crate::key::{resolve_token_keys, EncodedKeyIn, EncodedKeyOut, Key, Tier};
use crate::probe;
use axum::body::Bytes;
use axum::extract::{Path, Query, Request, State};
use axum::http::{header, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::Router;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

type St = State<Arc<App>>;
const GB: f64 = (1u64 << 30) as f64;

fn json_bytes(status: StatusCode, body: Vec<u8>) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

fn json_value(status: StatusCode, v: serde_json::Value) -> Response {
    json_bytes(status, serde_json::to_vec(&v).unwrap())
}

fn detail(status: StatusCode, msg: impl Into<String>) -> Response {
    json_value(status, json!({ "detail": msg.into() }))
}

fn parse<T: for<'de> Deserialize<'de>>(body: &[u8]) -> Result<T, Response> {
    serde_json::from_slice(body).map_err(|e| detail(StatusCode::UNPROCESSABLE_ENTITY, e.to_string()))
}

pub fn router(app: Arc<App>) -> Router {
    let mut r = Router::new()
        .route("/healthz", get(healthz))
        .route("/metrics", get(crate::metrics::metrics))
        .route("/directory/lookup", post(lookup))
        .route("/directory/keys", get(list_keys))
        .route("/instances", post(register).get(list_instances))
        .route("/instances/{id}/heartbeat", put(heartbeat))
        .route("/quota/{salt}", get(quota_get).put(quota_put))
        .route("/cache/pins", post(pin).delete(unpin))
        .route("/cache/prefetches", post(prefetch));
    if app.cfg.event_transport != "kafka" {
        r = r.route("/events", post(events));
    }
    r.layer(middleware::from_fn(timing)).with_state(app)
}

async fn timing(req: Request, next: Next) -> Response {
    let t = Instant::now();
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let r = next.run(req).await;
    probe::slow_request(method.as_str(), &path, t.elapsed());
    r
}

async fn healthz() -> Response {
    json_bytes(StatusCode::OK, br#"{"status":"healthy"}"#.to_vec())
}

// -- /directory -----------------------------------------------------------------

#[derive(Deserialize, Default)]
struct KeysOrTokens {
    #[serde(default)]
    keys: Vec<EncodedKeyIn>,
    #[serde(default)]
    token_ids: Vec<u32>,
    #[serde(default)]
    model_name: String,
    #[serde(default = "one")]
    world_size: i64,
    #[serde(default)]
    cache_salt: String,
    #[serde(default)]
    tags: BTreeMap<String, String>,
    #[serde(default)]
    instance_id: String,
}

fn one() -> i64 {
    1
}

#[derive(Serialize)]
struct LookupResult<'a> {
    key: EncodedKeyOut<'a>,
    placements: &'a [Placement],
    token_ids: &'a [u32],
    access_count: u64,
}

#[derive(Serialize)]
struct LookupResponse<'a> {
    chunks: usize,
    results: Vec<LookupResult<'a>>,
}

/// POST /directory/lookup (directory_api.lookup_placements).
async fn lookup(State(app): St, body: Bytes) -> Response {
    let req: KeysOrTokens = match parse(&body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    if req.world_size < 1 {
        return detail(StatusCode::UNPROCESSABLE_ENTITY, "world_size must be >= 1");
    }
    let by_keys = !req.keys.is_empty();
    let (obj_keys, chunks): (Vec<Key>, usize) = if by_keys {
        let mut v = Vec::with_capacity(req.keys.len());
        for k in &req.keys {
            match k.to_key() {
                Ok(k) => v.push(k),
                Err(e) => return detail(StatusCode::UNPROCESSABLE_ENTITY, e),
            }
        }
        let n = v.len();
        (v, n)
    } else {
        match resolve_token_keys(&app.hasher, &req.token_ids, &req.model_name, req.world_size, &req.cache_salt, &req.tags) {
            Ok((keys, chunks)) => (app.directory.keys_across_object_groups(keys, "lookup"), chunks),
            Err(e) => return detail(StatusCode::BAD_REQUEST, e),
        }
    };
    let placements = app.directory.lookup(&obj_keys, "lookup");
    let found = if by_keys {
        placements.iter().filter(|p| !p.is_empty()).count()
    } else {
        let mut s = ahash::AHashSet::new();
        for (k, p) in obj_keys.iter().zip(&placements) {
            if !p.is_empty() {
                s.insert(k.chunk_hash);
            }
        }
        s.len()
    };
    app.directory.record_lookup(true, chunks, found, "lookup");
    let hashes: Vec<[u8; 32]> = obj_keys.iter().map(|k| k.chunk_hash).collect();
    let tokens = app.directory.token_ids(&hashes, "lookup");
    let access = app.directory.access_counts(&obj_keys, "lookup");
    let results = obj_keys
        .iter()
        .zip(&placements)
        .zip(&tokens)
        .zip(&access)
        .map(|(((k, p), t), a)| LookupResult {
            key: EncodedKeyOut(k),
            placements: p,
            token_ids: t.as_deref().unwrap_or(&[]),
            access_count: *a,
        })
        .collect();
    json_bytes(StatusCode::OK, serde_json::to_vec(&LookupResponse { chunks, results }).unwrap())
}

#[derive(Serialize)]
struct KeyInfo<'a> {
    key: EncodedKeyOut<'a>,
    placements: &'a [Placement],
    num_tokens: usize,
    access_count: u64,
}

/// GET /directory/keys: the scan runs on a worker thread, as in Python.
async fn list_keys(State(app): St, Query(q): Query<HashMap<String, String>>) -> Response {
    let tier = match Tier::parse(q.get("tier").map(|s| s.as_str()).unwrap_or("all")) {
        Some(t) => t,
        None => return detail(StatusCode::UNPROCESSABLE_ENTITY, "invalid tier"),
    };
    let offset: i64 = q.get("offset").and_then(|s| s.parse().ok()).unwrap_or(0);
    let limit: i64 = q.get("limit").and_then(|s| s.parse().ok()).unwrap_or(1000);
    if offset < 0 || !(1..=10000).contains(&limit) {
        return detail(StatusCode::UNPROCESSABLE_ENTITY, "offset must be >= 0 and limit in 1..10000");
    }
    let instance_id = q.get("instance_id").cloned().unwrap_or_default();
    let backend = q.get("backend").cloned().unwrap_or_default();
    let a = app.clone();
    let out = tokio::task::spawn_blocking(move || {
        let (total, page) = a.directory.list_keys(tier, &instance_id, &backend, offset as usize, limit as usize);
        let hashes: Vec<[u8; 32]> = page.iter().map(|(k, _)| k.chunk_hash).collect();
        let tokens = a.directory.token_ids(&hashes, "list_keys");
        let keys: Vec<Key> = page.iter().map(|(k, _)| k.clone()).collect();
        let access = a.directory.access_counts(&keys, "list_keys");
        let infos: Vec<KeyInfo> = page
            .iter()
            .zip(&tokens)
            .zip(&access)
            .map(|(((k, p), t), a)| KeyInfo {
                key: EncodedKeyOut(k),
                placements: p,
                num_tokens: t.as_ref().map(|t| t.len()).unwrap_or(0),
                access_count: *a,
            })
            .collect();
        let mut buf = br#"{"total":"#.to_vec();
        buf.extend_from_slice(total.to_string().as_bytes());
        buf.extend_from_slice(br#","keys":"#);
        serde_json::to_writer(&mut buf, &infos).unwrap();
        buf.push(b'}');
        buf
    })
    .await
    .unwrap();
    json_bytes(StatusCode::OK, out)
}

// -- /instances ----------------------------------------------------------------------

#[derive(Deserialize)]
struct RegisterReq {
    #[serde(default)]
    instance_id: String,
    ip: String,
    http_port: i64,
    #[serde(default)]
    metadata: BTreeMap<String, String>,
    #[serde(default)]
    chunk_size: Option<i64>,
    #[serde(default)]
    p2p_advertised_url: String,
    #[serde(default)]
    mq_port: i64,
}

async fn register(State(app): St, body: Bytes) -> Response {
    let req: RegisterReq = match parse(&body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let ip = req.ip.trim().to_string();
    if ip.is_empty() || ip.contains(['/', '?', '#', '@']) || !(1..=65535).contains(&req.http_port) || !(0..=65535).contains(&req.mq_port) {
        return detail(StatusCode::UNPROCESSABLE_ENTITY, "invalid registration");
    }
    if let Some(cs) = req.chunk_size {
        if cs as usize != crate::key::CHUNK_SIZE {
            return detail(StatusCode::CONFLICT, format!("chunk_size {cs} != coordinator chunk_size {}", crate::key::CHUNK_SIZE));
        }
    }
    let id = req.instance_id.trim();
    let id: Arc<str> = if id.is_empty() { Arc::from(format!("mp-{:032x}", rand::random::<u128>())) } else { Arc::from(id) };
    let re = app.registry.register(Instance {
        instance_id: id.clone(),
        ip,
        http_port: req.http_port as u16,
        registration_time: probe::wall(),
        metadata: req.metadata,
        p2p_advertised_url: req.p2p_advertised_url.trim().to_string(),
        mq_port: req.mq_port as u16,
        last_heartbeat: Instant::now(),
    });
    app.readmit(&id);
    json_value(StatusCode::OK, json!({"instance_id": &*id, "re_registered": re}))
}

async fn heartbeat(State(app): St, Path(id): Path<String>) -> Response {
    if app.registry.heartbeat(&id) {
        json_value(StatusCode::OK, json!({ "instance_id": id }))
    } else {
        json_value(StatusCode::NOT_FOUND, json!({"error": format!("unknown instance {id}; re-register")}))
    }
}

async fn list_instances(State(app): St) -> Response {
    let all = app.registry.all();
    json_bytes(StatusCode::OK, serde_json::to_vec(&json!({ "instances": all })).unwrap())
}

// -- /quota --------------------------------------------------------------------------

fn salt_from_path(s: &str) -> &str {
    if s == "_default" {
        ""
    } else {
        s
    }
}

/// GET /quota/{salt} (eviction_http_api.get_status): takes the usage view's
/// lock on the request runtime, as get_salt_bytes does on the event loop.
async fn quota_get(State(app): St, Path(salt): Path<String>, Query(q): Query<HashMap<String, String>>) -> Response {
    let tier = match q.get("tier").map(|s| s.as_str()).unwrap_or("l2") {
        "l1" => Tier::L1,
        "l2" => Tier::L2,
        t => return detail(StatusCode::BAD_REQUEST, format!("tier {t:?} has no usage accounting; only 'l1', 'l2'")),
    };
    let salt = salt_from_path(&salt);
    let usage = app.usage.salt_bytes(tier, salt, "quota_get");
    let limit = if tier == Tier::L2 { app.quotas.get(salt) } else { None };
    json_value(
        StatusCode::OK,
        json!({
            "cache_salt": salt,
            "quota_limit_gb": limit.unwrap_or(0) as f64 / GB,
            "quota_exists": limit.is_some(),
            "usage_gb": usage as f64 / GB,
        }),
    )
}

#[derive(Deserialize)]
struct SetQuota {
    limit_gb: f64,
    #[serde(default = "l2")]
    tier: String,
}

fn l2() -> String {
    "l2".into()
}

/// PUT /quota/{salt}: set the quota, then save the metadata document
/// synchronously in the handler (Python: _save_or_undo on the event loop).
async fn quota_put(State(app): St, Path(salt): Path<String>, body: Bytes) -> Response {
    let req: SetQuota = match parse(&body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    if req.limit_gb < 0.0 {
        return detail(StatusCode::UNPROCESSABLE_ENTITY, "limit_gb must be >= 0");
    }
    if req.tier != "l2" {
        return detail(StatusCode::BAD_REQUEST, format!("quotas apply to tier 'l2' only, not {:?}", req.tier));
    }
    let salt = salt_from_path(&salt).to_string();
    let before = app.quotas.get(&salt);
    app.quotas.set(&salt, (req.limit_gb * GB) as i64);
    if let Err(e) = save_metadata(&app.cfg.metadata_path, &app.pins, &app.quotas) {
        app.quotas.restore_limit(&salt, before);
        return detail(StatusCode::SERVICE_UNAVAILABLE, format!("change not saved and undone: {e}"));
    }
    json_value(StatusCode::OK, json!({"cache_salt": salt, "limit_gb": req.limit_gb, "status": "ok"}))
}

// -- /cache --------------------------------------------------------------------------

fn resolve(app: &App, req: &KeysOrTokens) -> Result<(Vec<Key>, usize), Response> {
    if !req.keys.is_empty() {
        let mut v = Vec::with_capacity(req.keys.len());
        for k in &req.keys {
            v.push(k.to_key().map_err(|e| detail(StatusCode::UNPROCESSABLE_ENTITY, e))?);
        }
        let n = v.iter().map(|k| k.chunk_hash).collect::<ahash::AHashSet<_>>().len();
        return Ok((v, n));
    }
    resolve_token_keys(&app.hasher, &req.token_ids, &req.model_name, req.world_size, &req.cache_salt, &req.tags)
        .map_err(|e| detail(StatusCode::BAD_REQUEST, e))
}

async fn pin_common(app: Arc<App>, body: Bytes, pin: bool) -> Response {
    let req: KeysOrTokens = match parse(&body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let (keys, chunks) = match resolve(&app, &req) {
        Ok(x) => x,
        Err(e) => return e,
    };
    let before = app.pins.snapshot();
    if pin {
        app.pins.pin(&keys);
    } else {
        app.pins.unpin(&keys);
    }
    if let Err(e) = save_metadata(&app.cfg.metadata_path, &app.pins, &app.quotas) {
        app.pins.restore(before);
        return detail(StatusCode::SERVICE_UNAVAILABLE, format!("change not saved and undone: {e}"));
    }
    json_value(
        StatusCode::OK,
        json!({"requested": chunks, "affected": keys.len(), "status": if pin { "pinned" } else { "unpinned" }}),
    )
}

async fn pin(State(app): St, body: Bytes) -> Response {
    pin_common(app, body, true).await
}

async fn unpin(State(app): St, body: Bytes) -> Response {
    pin_common(app, body, false).await
}

/// POST /cache/prefetches: proxy to the engine, awaiting its reply.
async fn prefetch(State(app): St, body: Bytes) -> Response {
    let req: KeysOrTokens = match parse(&body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let Some(target) = app.registry.get(&req.instance_id) else {
        return detail(StatusCode::NOT_FOUND, format!("no MP server registered with instance_id={:?}", req.instance_id));
    };
    let fwd = if !req.keys.is_empty() {
        let keys: Vec<serde_json::Value> = req
            .keys
            .iter()
            .map(|k| json!({"chunk_hash_hex": k.chunk_hash_hex, "model_name": k.model_name, "kv_rank": k.kv_rank,
                            "object_group_id": k.object_group_id, "cache_salt": k.cache_salt, "tags": k.tags}))
            .collect();
        json!({ "keys": keys })
    } else {
        let mut v = json!({"model_name": req.model_name, "world_size": req.world_size, "token_ids": req.token_ids,
                           "cache_salt": req.cache_salt});
        if !req.tags.is_empty() {
            v["tags"] = json!(req.tags);
        }
        v
    };
    let url = format!("http://{}:{}/cache/prefetches", target.ip, target.http_port);
    let reply = async {
        let r = app.http.post(&url).json(&fwd).send().await?.error_for_status()?;
        r.json::<serde_json::Value>().await
    }
    .await;
    match reply {
        Ok(r) => json_value(
            StatusCode::OK,
            json!({
                "instance_id": req.instance_id,
                "request_id": r.get("request_id").and_then(|x| x.as_str()).unwrap_or(""),
                "chunks": r.get("chunks").and_then(|x| x.as_i64()).unwrap_or(0),
                "status": r.get("status").and_then(|x| x.as_str()).unwrap_or("submitted"),
            }),
        ),
        Err(e) => detail(StatusCode::BAD_GATEWAY, format!("prefetch submit to {:?} failed: {e}", req.instance_id)),
    }
}

/// POST /events: the HTTP transport (local tests only; the scale test uses Kafka).
async fn events(State(app): St, body: Bytes) -> Response {
    let a = app.clone();
    let r = tokio::task::spawn_blocking(move || -> Result<(u64, u64, u64), String> {
        let batches = crate::model::decode_events(&body)?;
        let (mut ap, mut du, mut st) = (0, 0, 0);
        for b in &batches {
            match a.ingest(b) {
                crate::app::Admit::Admitted => ap += 1,
                crate::app::Admit::Duplicate => du += 1,
                crate::app::Admit::Stale => st += 1,
            }
        }
        Ok((ap, du, st))
    })
    .await
    .unwrap();
    match r {
        Ok((ap, du, st)) => {
            app.kafka.applied.fetch_add(0, Ordering::Relaxed);
            json_value(StatusCode::OK, json!({"applied": ap, "duplicates": du, "stale": st}))
        }
        Err(e) => detail(StatusCode::UNPROCESSABLE_ENTITY, e),
    }
}

#[allow(dead_code)]
fn method_name(m: &Method) -> &str {
    m.as_str()
}
