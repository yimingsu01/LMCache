//! The shared state and the ingest path: QuiesceLock (persistence/quiesce.py),
//! EventGate (ingest/event_gate.py) and the broadcast to the consumers in
//! the Python order: key directory, usage view, then the eviction
//! controller's LRU.

use crate::control::{Pins, Quotas, Registry};
use crate::directory::KeyDirectory;
use crate::key::{Tier, TokenHasher};
use crate::model::{Batch, EventType};
use crate::probe;
use crate::usage::{CacheUsage, IsolatedLru};
use ahash::AHashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, AtomicU64};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub instance_timeout: f64,
    pub health_check_interval: f64,
    pub eviction_check_interval: f64,
    pub eviction_ratio: f64,
    pub trigger_watermark: f64,
    pub metadata_path: Option<PathBuf>,
    pub checkpoint_path: Option<PathBuf>,
    pub checkpoint_interval: f64,
    pub event_transport: String,
    pub kafka_bootstrap: String,
    pub kafka_topic: String,
    pub kafka_group: String,
    pub capture_part_size: usize,
    pub runtime: String,
    pub worker_threads: usize,
}

// -- quiesce ---------------------------------------------------------------------

#[derive(Default)]
pub struct Quiesce {
    state: Mutex<(bool, usize)>,
    cv: Condvar,
}

pub struct Applying<'a>(&'a Quiesce);

impl Drop for Applying<'_> {
    fn drop(&mut self) {
        let mut g = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        g.1 -= 1;
        if g.1 == 0 {
            self.0.cv.notify_all();
        }
    }
}

pub struct Quiesced<'a>(&'a Quiesce);

impl Drop for Quiesced<'_> {
    fn drop(&mut self) {
        let mut g = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        g.0 = false;
        self.0.cv.notify_all();
    }
}

impl Quiesce {
    pub fn applying(&self) -> Applying<'_> {
        let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
        while g.0 {
            g = self.cv.wait(g).unwrap_or_else(|e| e.into_inner());
        }
        g.1 += 1;
        Applying(self)
    }

    pub fn quiesced(&self, timeout: Duration) -> Result<Quiesced<'_>, String> {
        let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
        g.0 = true;
        let (mut g, res) = self
            .cv
            .wait_timeout_while(g, timeout, |s| s.1 > 0)
            .unwrap_or_else(|e| e.into_inner());
        if res.timed_out() && g.1 > 0 {
            g.0 = false;
            self.cv.notify_all();
            return Err(format!("quiesce timed out after {timeout:?} with {} batch(es) in flight", g.1));
        }
        Ok(Quiesced(self))
    }
}

// -- gate --------------------------------------------------------------------------

pub struct Cursor {
    pub incarnation: i64,
    pub last_seq: i64,
    pub gap_detected: bool,
    pub last_dropped_events: Option<i64>,
    pub delivery_delay: Option<f64>,
}

#[derive(Default)]
pub struct GateInner {
    pub cursors: AHashMap<Arc<str>, Cursor>,
    pub departed: AHashMap<Arc<str>, i64>,
    pub applied: u64,
    pub duplicate: u64,
    pub stale: u64,
    pub missing: u64,
}

#[derive(PartialEq)]
pub enum Admit {
    Admitted,
    Duplicate,
    Stale,
}

// -- the app ------------------------------------------------------------------------

#[derive(Default)]
pub struct KafkaStats {
    pub applied: AtomicU64,
    pub undecodable: AtomicU64,
    pub failed: AtomicU64,
    pub partitions: AtomicU64,
    pub high_watermark: AtomicI64,
    pub next_offset: AtomicI64,
}

#[derive(Default)]
pub struct CheckpointStats {
    pub ok: u64,
    pub error: u64,
    pub quiesce_timeout: u64,
    pub last_size: u64,
    pub last_write_ts: f64,
    pub pause_seconds: f64,
    pub copy_seconds: f64,
    pub write_seconds: f64,
}

pub struct App {
    pub cfg: Config,
    pub hasher: TokenHasher,
    pub directory: KeyDirectory,
    pub usage: CacheUsage,
    pub lru: IsolatedLru,
    pub registry: Registry,
    pub quotas: Quotas,
    pub pins: Pins,
    pub quiesce: Quiesce,
    pub gate: Mutex<GateInner>,
    /// (topic, partition) -> last applied offset (StreamPosition)
    pub position: Mutex<Vec<(String, i32, i64)>>,
    pub kafka: KafkaStats,
    pub checkpoint: Mutex<CheckpointStats>,
    pub eviction_sweeps: AtomicU64,
    pub eviction_deletes: AtomicU64,
    pub http: reqwest::Client,
    pub start_time: f64,
}

impl App {
    pub fn new(cfg: Config) -> App {
        App {
            hasher: TokenHasher::new(crate::key::CHUNK_SIZE),
            directory: KeyDirectory::new(cfg.capture_part_size),
            usage: CacheUsage::default(),
            lru: IsolatedLru::default(),
            registry: Registry::default(),
            quotas: Quotas::default(),
            pins: Pins::default(),
            quiesce: Quiesce::default(),
            gate: Mutex::new(GateInner::default()),
            position: Mutex::new(Vec::new()),
            kafka: KafkaStats::default(),
            checkpoint: Mutex::new(CheckpointStats::default()),
            eviction_sweeps: AtomicU64::new(0),
            eviction_deletes: AtomicU64::new(0),
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(30))
                .build()
                .expect("http client"),
            start_time: probe::wall(),
            cfg,
        }
    }

    /// CacheEventBroadcaster.broadcast: every consumer, in registration order.
    fn broadcast(&self, batch: &Batch) {
        self.directory.consume(batch);
        self.usage.consume(batch);
        // FleetEvictionController.consume: the L2 LRU
        if batch.tier == Tier::L2 {
            for e in &batch.entries {
                match batch.event_type {
                    EventType::Store => self.lru.on_created(&e.key),
                    EventType::Access => self.lru.on_touched(&e.key),
                    EventType::Delete => {
                        if self.usage.key_bytes(Tier::L2, &e.key, "ingest") == 0 {
                            self.lru.on_removed(&e.key)
                        }
                    }
                    EventType::Config => {}
                }
            }
        }
    }

    fn fence(&self, instance_id: &Arc<str>) {
        self.directory.fence_instance(instance_id);
        self.usage.fence_instance(instance_id);
    }

    /// EventGate.ingest: quiesce, gate lock, admit, broadcast.
    pub fn ingest(&self, batch: &Batch) -> Admit {
        let _applying = self.quiesce.applying();
        let mut g = probe::lock(&self.gate, "event_gate", "ingest");
        let r = self.admit(&mut g, batch);
        match r {
            Admit::Admitted => g.applied += 1,
            Admit::Duplicate => g.duplicate += 1,
            Admit::Stale => g.stale += 1,
        }
        r
    }

    fn admit(&self, g: &mut GateInner, batch: &Batch) -> Admit {
        if let Some(&dep) = g.departed.get(&batch.instance_id) {
            if batch.incarnation > dep {
                g.departed.remove(&batch.instance_id);
            } else if batch.tier == Tier::L1 {
                return Admit::Stale;
            }
        }
        let mut tracked = false;
        let mut fresh = true;
        if let Some(c) = g.cursors.get(&batch.instance_id) {
            tracked = true;
            if batch.incarnation < c.incarnation {
                return Admit::Stale;
            }
            if batch.incarnation > c.incarnation {
                // DEVIATION: Python releases the gate lock during the fence.
                eprintln!("WARN instance {} restarted (incarnation {} -> {}): fencing", batch.instance_id, c.incarnation, batch.incarnation);
                self.fence(&batch.instance_id);
            } else if batch.seq <= c.last_seq {
                return Admit::Duplicate;
            } else {
                fresh = false;
            }
        }
        if fresh {
            g.cursors.insert(
                batch.instance_id.clone(),
                Cursor {
                    incarnation: batch.incarnation,
                    last_seq: 0,
                    gap_detected: false,
                    last_dropped_events: if tracked || batch.seq == 1 { Some(0) } else { None },
                    delivery_delay: None,
                },
            );
        }
        let mut missing = 0;
        {
            let c = g.cursors.get_mut(&batch.instance_id).unwrap();
            let skipped = batch.seq - c.last_seq - 1;
            if skipped > 0 {
                if !c.gap_detected {
                    c.gap_detected = true;
                    eprintln!("WARN event loss for instance {}: seq jumped {} -> {}", batch.instance_id, c.last_seq, batch.seq);
                }
                if tracked {
                    missing = skipped as u64;
                }
            }
            if let Some(last) = c.last_dropped_events {
                if batch.dropped_events - last > 0 {
                    c.gap_detected = true;
                }
            }
            c.last_dropped_events = Some(batch.dropped_events);
            c.last_seq = batch.seq;
            if batch.ts > 0.0 {
                c.delivery_delay = Some(probe::wall() - batch.ts);
            }
        }
        g.missing += missing;
        self.broadcast(batch);
        Admit::Admitted
    }

    pub fn readmit(&self, instance_id: &str) {
        probe::lock(&self.gate, "event_gate", "register").departed.remove(instance_id);
    }

    /// EventGate.drop_instance, for an instance whose heartbeats lapsed.
    pub fn drop_instance(&self, instance_id: &Arc<str>) {
        let _applying = self.quiesce.applying();
        let mut g = probe::lock(&self.gate, "event_gate", "drop");
        if let Some(c) = g.cursors.remove(instance_id) {
            g.departed.insert(instance_id.clone(), c.incarnation);
        }
        self.fence(instance_id);
    }

    pub fn record_position(&self, topic: &str, partition: i32, offset: i64) {
        let mut g = probe::lock(&self.position, "stream_position", "ingest");
        if let Some(e) = g.iter_mut().find(|e| e.0 == topic && e.1 == partition) {
            e.2 = offset;
        } else {
            g.push((topic.to_string(), partition, offset));
        }
    }
}
