//! persistence/checkpoint.py: quiesce ingest, copy each component (in the
//! Python order), release ingest, encode every section with one msgpack
//! encode, write the file (fsync, rename), free the copies.

use crate::app::App;
use crate::directory::{DirCapture, Placement};
use crate::key::{Key, Tier};
use crate::probe::{self, phase};
use rmp::encode as mp;
use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, Instant};

struct Sections {
    cursors: Vec<(Arc<str>, i64, i64, bool, Option<i64>)>,
    usage: Vec<(Tier, Key, Arc<str>, Arc<str>, i64)>,
    directory: DirCapture,
    lru: Vec<(Arc<str>, Vec<Key>)>,
    offsets: Vec<(String, i32, i64)>,
}

pub fn save(app: &App) {
    let started = Instant::now();
    let mut pause = None;
    let mut copy = None;
    let result = (|| -> Result<u64, (String, bool)> {
        let sections = {
            let _q = app.quiesce.quiesced(Duration::from_secs(5)).map_err(|e| (e, true))?;
            let quiesced_at = Instant::now();
            pause = Some((quiesced_at - started).as_secs_f64());
            let cursors = phase("copy stream_cursors", || {
                let g = app.gate.lock().unwrap_or_else(|e| e.into_inner());
                g.cursors
                    .iter()
                    .map(|(k, c)| (k.clone(), c.incarnation, c.last_seq, c.gap_detected, c.last_dropped_events))
                    .collect::<Vec<_>>()
            });
            let usage = phase("copy cache_usage", || app.usage.capture());
            let directory = phase("copy key_directory", || app.directory.capture()).map_err(|e| (e, false))?;
            phase("copy server_config", || ());
            let lru = phase("copy lru_order", || app.lru.capture());
            let offsets = phase("copy kafka_stream_position", || {
                app.position.lock().unwrap_or_else(|e| e.into_inner()).clone()
            });
            copy = Some(quiesced_at.elapsed().as_secs_f64());
            Sections { cursors, usage, directory, lru, offsets }
        };
        let path = match &app.cfg.checkpoint_path {
            Some(p) => p.clone(),
            None => return Ok(0),
        };
        let tmp = path.with_file_name(format!(
            "{}.tmp",
            path.file_name().and_then(|n| n.to_str()).unwrap_or("checkpoint.bin")
        ));
        let write = || -> std::io::Result<u64> {
            if let Some(dir) = path.parent() {
                std::fs::create_dir_all(dir)?;
            }
            let mut f = std::fs::File::create(&tmp)?;
            let payload = phase("encode", || encode(&sections));
            let mut header = Vec::with_capacity(12);
            header.extend_from_slice(b"LMCKPT\0\0");
            header.extend_from_slice(&1u32.to_le_bytes());
            f.write_all(&header)?;
            phase("write the file", || f.write_all(&payload))?;
            let size = (header.len() + payload.len()) as u64;
            drop(payload);
            f.flush()?;
            f.sync_all()?;
            drop(f);
            std::fs::rename(&tmp, &path)?;
            Ok(size)
        };
        let size = write().map_err(|e| {
            let _ = std::fs::remove_file(&tmp);
            (format!("{e}"), false)
        })?;
        phase("free the copies", move || drop(sections));
        Ok(size)
    })();
    let mut st = app.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(p) = pause {
        st.pause_seconds += p;
    }
    if let Some(c) = copy {
        st.copy_seconds += c;
    }
    match result {
        Ok(size) => {
            st.ok += 1;
            st.last_size = size;
            st.last_write_ts = probe::wall();
            let total = started.elapsed().as_secs_f64();
            st.write_seconds += total - pause.unwrap_or(0.0) - copy.unwrap_or(0.0);
            probe::emit(serde_json::json!({"kind": "checkpoint", "wall": probe::wall(), "result": "ok", "size_bytes": size,
                "pause_ms": (pause.unwrap_or(0.0) * 1000.0).round(), "copy_ms": (copy.unwrap_or(0.0) * 1000.0).round(),
                "total_ms": (total * 1000.0).round()}));
        }
        Err((e, timed_out)) => {
            if timed_out {
                st.quiesce_timeout += 1;
            } else {
                st.error += 1;
            }
            eprintln!("WARN failed to write checkpoint: {e}");
            probe::emit(serde_json::json!({"kind": "checkpoint", "wall": probe::wall(), "result": "error", "error": e}));
        }
    }
}

fn key(buf: &mut Vec<u8>, k: &Key) {
    let n = if k.tags.is_some() { 6 } else { 5 };
    mp::write_array_len(buf, n).unwrap();
    mp::write_bin(buf, &k.chunk_hash).unwrap();
    mp::write_str(buf, &k.model).unwrap();
    mp::write_sint(buf, k.kv_rank).unwrap();
    mp::write_sint(buf, k.group).unwrap();
    mp::write_str(buf, &k.salt).unwrap();
    if let Some(t) = &k.tags {
        // encode_tags: a canonical token; any stable form serves here
        let tok: Vec<String> = t.iter().map(|(a, b)| format!("{a}={b}")).collect();
        mp::write_str(buf, &tok.join("&")).unwrap();
    }
}

fn placement(buf: &mut Vec<u8>, p: &Placement) {
    mp::write_array_len(buf, 6).unwrap();
    mp::write_str(buf, &p.instance_id).unwrap();
    mp::write_sint(buf, p.incarnation).unwrap();
    mp::write_str(buf, p.tier.as_str()).unwrap();
    mp::write_str(buf, &p.backend).unwrap();
    mp::write_sint(buf, p.size_bytes).unwrap();
    mp::write_bool(buf, p.shared).unwrap();
}

/// One msgpack document holding every section, as msgspec.msgpack.encode(sections).
fn encode(s: &Sections) -> Vec<u8> {
    let mut b: Vec<u8> = Vec::new();
    let buf = &mut b;
    mp::write_map_len(buf, 6).unwrap();

    mp::write_str(buf, "stream_cursors").unwrap();
    mp::write_map_len(buf, 1).unwrap();
    mp::write_str(buf, "cursors").unwrap();
    mp::write_map_len(buf, s.cursors.len() as u32).unwrap();
    for (iid, inc, seq, gap, dropped) in &s.cursors {
        mp::write_str(buf, iid).unwrap();
        mp::write_array_len(buf, 4).unwrap();
        mp::write_sint(buf, *inc).unwrap();
        mp::write_sint(buf, *seq).unwrap();
        mp::write_bool(buf, *gap).unwrap();
        match dropped {
            Some(d) => {
                mp::write_sint(buf, *d).unwrap();
            }
            None => mp::write_nil(buf).unwrap(),
        }
    }

    mp::write_str(buf, "cache_usage").unwrap();
    mp::write_map_len(buf, 1).unwrap();
    mp::write_str(buf, "placements").unwrap();
    mp::write_array_len(buf, s.usage.len() as u32).unwrap();
    for (tier, k, owner, backend, size) in &s.usage {
        mp::write_array_len(buf, 5).unwrap();
        mp::write_str(buf, tier.as_str()).unwrap();
        key(buf, k);
        mp::write_str(buf, owner).unwrap();
        mp::write_str(buf, backend).unwrap();
        mp::write_sint(buf, *size).unwrap();
    }

    mp::write_str(buf, "key_directory").unwrap();
    mp::write_map_len(buf, 3).unwrap();
    mp::write_str(buf, "keys").unwrap();
    mp::write_array_len(buf, s.directory.keys.len() as u32).unwrap();
    for (k, last_access, access_count, ps) in &s.directory.keys {
        mp::write_array_len(buf, 4).unwrap();
        key(buf, k);
        mp::write_f64(buf, *last_access).unwrap();
        mp::write_uint(buf, *access_count).unwrap();
        mp::write_array_len(buf, ps.len() as u32).unwrap();
        for p in ps {
            placement(buf, p);
        }
    }
    mp::write_str(buf, "bindings").unwrap();
    mp::write_array_len(buf, s.directory.bindings.len() as u32).unwrap();
    for (h, off, tokens) in &s.directory.bindings {
        mp::write_array_len(buf, 3).unwrap();
        mp::write_bin(buf, h).unwrap();
        mp::write_sint(buf, *off).unwrap();
        mp::write_bin(buf, tokens).unwrap();
    }
    mp::write_str(buf, "l1_keys_by_instance").unwrap();
    mp::write_map_len(buf, s.directory.l1_keys_by_instance.len() as u32).unwrap();
    for (iid, pos) in &s.directory.l1_keys_by_instance {
        mp::write_str(buf, iid).unwrap();
        mp::write_array_len(buf, pos.len() as u32).unwrap();
        for p in pos {
            mp::write_uint(buf, *p as u64).unwrap();
        }
    }

    mp::write_str(buf, "server_config").unwrap();
    mp::write_map_len(buf, 1).unwrap();
    mp::write_str(buf, "declarations").unwrap();
    mp::write_array_len(buf, 0).unwrap();

    mp::write_str(buf, "lru_order").unwrap();
    mp::write_map_len(buf, 1).unwrap();
    mp::write_str(buf, "buckets").unwrap();
    mp::write_map_len(buf, s.lru.len() as u32).unwrap();
    for (salt, keys) in &s.lru {
        mp::write_str(buf, salt).unwrap();
        mp::write_array_len(buf, keys.len() as u32).unwrap();
        for k in keys {
            key(buf, k);
        }
    }

    mp::write_str(buf, "kafka_stream_position").unwrap();
    mp::write_map_len(buf, 1).unwrap();
    mp::write_str(buf, "offsets").unwrap();
    mp::write_array_len(buf, s.offsets.len() as u32).unwrap();
    for (topic, partition, offset) in &s.offsets {
        mp::write_array_len(buf, 3).unwrap();
        mp::write_str(buf, topic).unwrap();
        mp::write_sint(buf, *partition as i64).unwrap();
        mp::write_sint(buf, *offset).unwrap();
    }
    b
}
