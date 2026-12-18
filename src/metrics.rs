//! GET /metrics: the series the scale test reads, with the Python names.

use crate::app::App;
use crate::probe;
use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use std::fmt::Write;
use std::sync::atomic::Ordering;
use std::sync::Arc;

pub async fn metrics(State(app): State<Arc<App>>) -> Response {
    let mut s = String::with_capacity(8192);
    let mut m = |name: &str, kind: &str, labels: &str, v: f64| {
        let _ = writeln!(s, "# TYPE {name} {kind}");
        let _ = writeln!(s, "{name}{labels} {v}");
    };
    m("process_start_time_seconds", "gauge", "", app.start_time);
    m("process_cpu_seconds_total", "counter", "", probe::process_cpu());
    m("process_resident_memory_bytes", "gauge", "", probe::rss_bytes());
    m("lmcache_coordinator_event_loop_blocked_seconds_total", "counter", "", probe::blocked_seconds());
    m("lmcache_coordinator_registry_servers_registered", "gauge", "", app.registry.len() as f64);
    let ds = app.directory.stats("metrics");
    m("lmcache_coordinator_key_directory_keys_tracked", "gauge", "", ds.num_keys as f64);
    m("lmcache_coordinator_key_directory_placements", "gauge", "{tier=\"l1\"}", ds.l1.count as f64);
    m("lmcache_coordinator_key_directory_placements", "gauge", "{tier=\"l2\"}", ds.l2.count as f64);
    m("lmcache_coordinator_key_directory_lookups_total", "counter", "{type=\"prefix\"}", ds.lookups[0].lookups as f64);
    let (l1b, l2b) = app.usage.bytes_by_tier("metrics");
    m("lmcache_coordinator_usage_bytes_stored", "gauge", "{tier=\"l1\"}", l1b as f64);
    m("lmcache_coordinator_usage_bytes_stored", "gauge", "{tier=\"l2\"}", l2b as f64);
    let (applied, dup, stale, missing, delays) = {
        let g = probe::lock(&app.gate, "event_gate", "metrics");
        let delays: Vec<(String, f64)> = g
            .cursors
            .iter()
            .filter_map(|(k, c)| c.delivery_delay.map(|d| (k.to_string(), d)))
            .collect();
        (g.applied, g.duplicate, g.stale, g.missing, delays)
    };
    let mut lines = String::new();
    let _ = writeln!(lines, "# TYPE lmcache_coordinator_ingest_event_batches_received_total counter");
    for (r, v) in [("applied", applied), ("duplicate", dup), ("stale", stale)] {
        let _ = writeln!(lines, "lmcache_coordinator_ingest_event_batches_received_total{{result=\"{r}\"}} {v}");
    }
    let _ = writeln!(lines, "# TYPE lmcache_coordinator_ingest_event_batches_missing_total counter");
    let _ = writeln!(lines, "lmcache_coordinator_ingest_event_batches_missing_total {missing}");
    let _ = writeln!(lines, "# TYPE lmcache_coordinator_ingest_server_event_delivery_delay_seconds gauge");
    for (iid, d) in delays {
        let _ = writeln!(lines, "lmcache_coordinator_ingest_server_event_delivery_delay_seconds{{instance_id=\"{iid}\"}} {d}");
    }
    let k = &app.kafka;
    let _ = writeln!(lines, "# TYPE lmcache_coordinator_kafka_records_read_total counter");
    for (r, v) in [("applied", &k.applied), ("undecodable", &k.undecodable), ("failed", &k.failed)] {
        let _ = writeln!(lines, "lmcache_coordinator_kafka_records_read_total{{result=\"{r}\"}} {}", v.load(Ordering::Relaxed));
    }
    if app.cfg.event_transport == "kafka" {
        let _ = writeln!(lines, "# TYPE lmcache_coordinator_kafka_partitions_assigned gauge");
        let _ = writeln!(lines, "lmcache_coordinator_kafka_partitions_assigned {}", k.partitions.load(Ordering::Relaxed));
        let high = k.high_watermark.load(Ordering::Relaxed);
        let next = k.next_offset.load(Ordering::Relaxed);
        if high > 0 && next > 0 {
            let _ = writeln!(lines, "# TYPE lmcache_coordinator_kafka_unread_records gauge");
            let _ = writeln!(lines, "lmcache_coordinator_kafka_unread_records{{partition=\"0\"}} {}", (high - next).max(0));
        }
    }
    {
        let c = app.checkpoint.lock().unwrap_or_else(|e| e.into_inner());
        let _ = writeln!(lines, "# TYPE lmcache_coordinator_checkpoint_file_writes_total counter");
        for (r, v) in [("ok", c.ok), ("error", c.error), ("quiesce_timeout", c.quiesce_timeout)] {
            let _ = writeln!(lines, "lmcache_coordinator_checkpoint_file_writes_total{{result=\"{r}\"}} {v}");
        }
        // the series names coordload's coord_summary reads
        let _ = writeln!(lines, "# TYPE lmcache_coordinator_checkpoint_file_write_duration_seconds_sum_total counter");
        for (p, v) in [("pause_ingest", c.pause_seconds), ("copy", c.copy_seconds), ("write", c.write_seconds)] {
            let _ = writeln!(lines, "lmcache_coordinator_checkpoint_file_write_duration_seconds_sum_total{{phase=\"{p}\"}} {v}");
        }
        let _ = writeln!(lines, "# TYPE lmcache_coordinator_checkpoint_file_size_bytes gauge");
        let _ = writeln!(lines, "lmcache_coordinator_checkpoint_file_size_bytes {}", c.last_size);
        let _ = writeln!(lines, "# TYPE lmcache_coordinator_checkpoint_file_last_write_timestamp_seconds gauge");
        let _ = writeln!(lines, "lmcache_coordinator_checkpoint_file_last_write_timestamp_seconds {}", c.last_write_ts);
    }
    let _ = writeln!(lines, "# TYPE lmcache_coordinator_eviction_sweeps_run_total counter");
    let _ = writeln!(lines, "lmcache_coordinator_eviction_sweeps_run_total {}", app.eviction_sweeps.load(Ordering::Relaxed));
    let _ = writeln!(lines, "# TYPE lmcache_coordinator_eviction_delete_requests_sent_total counter");
    let _ = writeln!(lines, "lmcache_coordinator_eviction_delete_requests_sent_total {}", app.eviction_deletes.load(Ordering::Relaxed));
    s.push_str(&lines);
    (StatusCode::OK, [(header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")], s).into_response()
}
