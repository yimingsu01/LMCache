//! A minimal Rust coordinator for one experiment: does the language (Python)
//! cause the request stalls of the LMCache MP coordinator?
//!
//! Started as the operator starts the Python one:
//!   /opt/venv/bin/lmcache coordinator --host 0.0.0.0 --port 9300 ...
//!
//! COORD_RUNTIME selects the request runtime:
//!   multi   (default) a multi-thread tokio runtime
//!   current a current-thread runtime: one thread serves every request, as
//!           uvicorn's event loop does; the checkpoint, the Kafka ingest and
//!           the to_thread work run on other OS threads, as in Python.

mod app;
mod checkpoint;
mod control;
mod directory;
mod eviction;
mod http;
mod kafka;
mod key;
mod metrics;
mod model;
mod probe;
mod usage;

use app::{App, Config};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

fn parse_args() -> Config {
    let mut cfg = Config {
        host: "0.0.0.0".into(),
        port: 9300,
        instance_timeout: 30.0,
        health_check_interval: 10.0,
        eviction_check_interval: 0.0,
        eviction_ratio: 0.5,
        trigger_watermark: 1.0,
        metadata_path: None,
        checkpoint_path: None,
        checkpoint_interval: 60.0,
        event_transport: "http".into(),
        kafka_bootstrap: String::new(),
        kafka_topic: String::new(),
        kafka_group: "lmcache-coordinator".into(),
        capture_part_size: 1000,
        runtime: std::env::var("COORD_RUNTIME").unwrap_or_else(|_| "multi".into()),
        worker_threads: std::env::var("COORD_WORKER_THREADS").ok().and_then(|s| s.parse().ok()).unwrap_or(0),
    };
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < args.len() {
        let a = args[i].as_str();
        if a == "coordinator" {
            i += 1;
            continue;
        }
        let (flag, inline) = match a.split_once('=') {
            Some((f, v)) => (f.to_string(), Some(v.to_string())),
            None => (a.to_string(), None),
        };
        let next_is_value = args.get(i + 1).map(|n| !n.starts_with("--")).unwrap_or(false);
        let mut val = || -> String {
            if let Some(v) = inline.clone() {
                v
            } else {
                i += 1;
                args.get(i).cloned().unwrap_or_default()
            }
        };
        match flag.as_str() {
            "--host" => cfg.host = val(),
            "--port" => cfg.port = val().parse().expect("--port"),
            "--instance-timeout" => cfg.instance_timeout = val().parse().expect("--instance-timeout"),
            "--health-check-interval" => cfg.health_check_interval = val().parse().expect("--health-check-interval"),
            "--eviction-check-interval" => cfg.eviction_check_interval = val().parse().expect("--eviction-check-interval"),
            "--eviction-ratio" => cfg.eviction_ratio = val().parse().expect("--eviction-ratio"),
            "--trigger-watermark" => cfg.trigger_watermark = val().parse().expect("--trigger-watermark"),
            "--metadata-path" => cfg.metadata_path = Some(PathBuf::from(val())),
            "--checkpoint-path" => cfg.checkpoint_path = Some(PathBuf::from(val())),
            "--checkpoint-interval" => cfg.checkpoint_interval = val().parse().expect("--checkpoint-interval"),
            "--event-transport" => cfg.event_transport = val(),
            "--kafka-bootstrap-servers" => cfg.kafka_bootstrap = val(),
            "--kafka-topic" => cfg.kafka_topic = val(),
            "--kafka-group-id" => cfg.kafka_group = val(),
            "--capture-part-size" => cfg.capture_part_size = val().parse().expect("--capture-part-size"),
            "--runtime" => cfg.runtime = val(),
            "--worker-threads" => cfg.worker_threads = val().parse().expect("--worker-threads"),
            other if other.starts_with("--") => {
                // a flag of the Python CLI this build does not use (e.g. --extra-config)
                let v = if inline.is_some() || next_is_value {
                    val()
                } else {
                    String::new()
                };
                eprintln!("WARN ignoring flag {other} {v}");
            }
            other => eprintln!("WARN ignoring argument {other}"),
        }
        i += 1;
    }
    if let Ok(v) = std::env::var("COORD_CAPTURE_PART_SIZE") {
        cfg.capture_part_size = v.parse().expect("COORD_CAPTURE_PART_SIZE");
    }
    cfg
}

async fn serve(app: Arc<App>) {
    let cfg = app.cfg.clone();
    tokio::spawn(probe::beat());
    tokio::spawn(probe::loop_monitor());
    if cfg.checkpoint_path.is_some() && cfg.checkpoint_interval > 0.0 {
        let a = app.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs_f64(cfg.checkpoint_interval)).await;
                let b = a.clone();
                let _ = tokio::task::spawn_blocking(move || checkpoint::save(&b)).await;
            }
        });
    }
    if cfg.health_check_interval > 0.0 {
        let a = app.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs_f64(cfg.health_check_interval)).await;
                for id in a.registry.remove_stale(cfg.instance_timeout) {
                    eprintln!("WARN instance {id} timed out; evicted");
                    let b = a.clone();
                    let _ = tokio::task::spawn_blocking(move || b.drop_instance(&id)).await;
                }
            }
        });
    }
    if cfg.eviction_check_interval > 0.0 {
        let a = app.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs_f64(cfg.eviction_check_interval)).await;
                eviction::sweep(a.clone()).await;
            }
        });
    }
    let listener = tokio::net::TcpListener::bind((cfg.host.as_str(), cfg.port)).await.expect("bind");
    eprintln!(
        "INFO MP coordinator (Rust, runtime={}, workers={}) listening on http://{}:{}",
        cfg.runtime,
        tokio::runtime::Handle::current().metrics().num_workers(),
        cfg.host,
        cfg.port
    );
    axum::serve(listener, http::router(app)).await.expect("serve");
}

fn main() {
    let cfg = parse_args();
    eprintln!("INFO config: {cfg:?}");
    eprintln!(
        "INFO available_parallelism={}",
        std::thread::available_parallelism().map(|n| n.get()).unwrap_or(0)
    );
    let app = Arc::new(App::new(cfg.clone()));
    probe::start_watcher();
    if cfg.event_transport == "kafka" {
        kafka::start(app.clone());
    }
    let rt = match cfg.runtime.as_str() {
        "current" => tokio::runtime::Builder::new_current_thread().enable_all().build(),
        _ => {
            let mut b = tokio::runtime::Builder::new_multi_thread();
            if cfg.worker_threads > 0 {
                b.worker_threads(cfg.worker_threads);
            }
            b.enable_all().build()
        }
    }
    .expect("runtime");
    rt.block_on(serve(app));
}
