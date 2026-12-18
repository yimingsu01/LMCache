//! Stall probe: the Rust counterpart of lmcache/v1/mp_coordinator/stall_probe.py.
//!
//! - A runtime task sleeps 5 ms and records each wake-up that is at least
//!   100 ms late (a "stall": no worker of the runtime ran this ready task).
//! - `phase()` marks the steps of a checkpoint with wall time and the CPU
//!   time of its thread.
//! - `lock()` times every wait for an instrumented lock; a wait of 100 ms
//!   or more is printed, and each stall lists the waits that overlap it.
//! - The event-loop monitor adds up how late a 0.5 s sleep wakes up, as
//!   EventLoopMonitor does (lmcache_coordinator_event_loop_blocked_seconds).
//!
//! Every record is one line on stderr: `STALLPROBE {json}`.

use serde_json::json;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const TICK: Duration = Duration::from_millis(5);
const REPORT: Duration = Duration::from_millis(100);
const WAIT_LOG: Duration = Duration::from_millis(100);

struct Probe {
    phases: Mutex<VecDeque<(String, Instant, Instant)>>,
    open: Mutex<HashMap<u64, (String, Instant)>>,
    waits_open: Mutex<HashMap<u64, (&'static str, &'static str, Instant)>>,
    waits_done: Mutex<VecDeque<(&'static str, &'static str, Instant, Instant)>>,
    late: Mutex<VecDeque<(Instant, Instant, f64)>>,
    next_id: AtomicU64,
    stalls: AtomicU64,
    stall_us: AtomicU64,
    blocked_us: AtomicU64,
}

fn probe() -> &'static Probe {
    static P: OnceLock<Probe> = OnceLock::new();
    P.get_or_init(|| Probe {
        phases: Mutex::new(VecDeque::with_capacity(4096)),
        open: Mutex::new(HashMap::new()),
        waits_open: Mutex::new(HashMap::new()),
        waits_done: Mutex::new(VecDeque::with_capacity(4096)),
        late: Mutex::new(VecDeque::new()),
        next_id: AtomicU64::new(1),
        stalls: AtomicU64::new(0),
        stall_us: AtomicU64::new(0),
        blocked_us: AtomicU64::new(0),
    })
}

fn plain<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

pub fn wall() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or(0.0)
}

pub fn emit(v: serde_json::Value) {
    eprintln!("STALLPROBE {v}");
}

fn clock(id: libc::clockid_t) -> f64 {
    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    unsafe { libc::clock_gettime(id, &mut ts) };
    ts.tv_sec as f64 + ts.tv_nsec as f64 * 1e-9
}

pub fn thread_cpu() -> f64 {
    clock(libc::CLOCK_THREAD_CPUTIME_ID)
}

pub fn process_cpu() -> f64 {
    clock(libc::CLOCK_PROCESS_CPUTIME_ID)
}

pub fn rss_bytes() -> f64 {
    let s = std::fs::read_to_string("/proc/self/statm").unwrap_or_default();
    let pages: f64 = s.split_whitespace().nth(1).and_then(|x| x.parse().ok()).unwrap_or(0.0);
    pages * 4096.0
}

/// Run `f` as a named step; print its wall and thread CPU time.
pub fn phase<R>(name: &str, f: impl FnOnce() -> R) -> R {
    let p = probe();
    let id = p.next_id.fetch_add(1, Ordering::Relaxed);
    let start = Instant::now();
    let cpu0 = thread_cpu();
    plain(&p.open).insert(id, (name.to_string(), start));
    let out = f();
    let end = Instant::now();
    let cpu1 = thread_cpu();
    plain(&p.open).remove(&id);
    {
        let mut ph = plain(&p.phases);
        if ph.len() >= 4096 {
            ph.pop_front();
        }
        ph.push_back((name.to_string(), start, end));
    }
    emit(json!({
        "kind": "phase", "wall": round3(wall()), "name": name,
        "ms": ms(end - start), "cpu_ms": ((cpu1 - cpu0) * 1000.0).round() as i64,
    }));
    out
}

/// Take `m`, timing the wait when it is held by another thread.
pub fn lock<'a, T>(m: &'a Mutex<T>, lock_name: &'static str, by: &'static str) -> MutexGuard<'a, T> {
    match m.try_lock() {
        Ok(g) => return g,
        Err(std::sync::TryLockError::Poisoned(e)) => return e.into_inner(),
        Err(std::sync::TryLockError::WouldBlock) => {}
    }
    let p = probe();
    let id = p.next_id.fetch_add(1, Ordering::Relaxed);
    let start = Instant::now();
    plain(&p.waits_open).insert(id, (lock_name, by, start));
    let g = m.lock().unwrap_or_else(|e| e.into_inner());
    let end = Instant::now();
    plain(&p.waits_open).remove(&id);
    let waited = end - start;
    if waited >= Duration::from_millis(5) {
        let mut d = plain(&p.waits_done);
        if d.len() >= 4096 {
            d.pop_front();
        }
        d.push_back((lock_name, by, start, end));
    }
    if waited >= WAIT_LOG {
        emit(json!({"kind": "lockwait", "wall": round3(wall()), "lock": lock_name, "by": by, "ms": ms(waited)}));
    }
    g
}

/// Print a request that took 100 ms or more inside the server.
pub fn slow_request(method: &str, path: &str, took: Duration) {
    if took >= REPORT {
        emit(json!({"kind": "slowreq", "wall": round3(wall()), "method": method, "path": path, "ms": ms(took)}));
    }
}

fn ms(d: Duration) -> i64 {
    (d.as_secs_f64() * 1000.0).round() as i64
}

fn round3(x: f64) -> f64 {
    (x * 1000.0).round() / 1000.0
}

pub fn blocked_seconds() -> f64 {
    probe().blocked_us.load(Ordering::Relaxed) as f64 / 1e6
}

/// The heartbeat task: run it on the request runtime.
pub async fn beat() {
    let p = probe();
    let mut prev = Instant::now();
    loop {
        tokio::time::sleep(TICK).await;
        let now = Instant::now();
        if now.duration_since(prev) >= TICK + REPORT {
            plain(&p.late).push_back((prev + TICK, now, wall()));
        }
        prev = now;
    }
}

/// EventLoopMonitor: sleep 0.5 s, add lateness over 10 ms.
pub async fn loop_monitor() {
    let p = probe();
    loop {
        let started = Instant::now();
        tokio::time::sleep(Duration::from_millis(500)).await;
        let late = started.elapsed().as_secs_f64() - 0.5;
        if late > 0.01 {
            p.blocked_us.fetch_add((late * 1e6) as u64, Ordering::Relaxed);
        }
    }
}

fn kernel() -> serde_json::Map<String, serde_json::Value> {
    let mut out = serde_json::Map::new();
    if let Ok(s) = std::fs::read_to_string("/sys/fs/cgroup/cpu.stat") {
        for line in s.lines() {
            if let Some(v) = line.strip_prefix("throttled_usec ") {
                if let Ok(x) = v.trim().parse::<f64>() {
                    out.insert("throttled_ms".into(), json!(x / 1e3));
                }
            }
            if let Some(v) = line.strip_prefix("nr_throttled ") {
                if let Ok(x) = v.trim().parse::<f64>() {
                    out.insert("nr_throttled".into(), json!(x));
                }
            }
        }
    }
    if let Ok(s) = std::fs::read_to_string("/proc/self/stat") {
        if let Some(rest) = s.rsplit_once(')').map(|x| x.1) {
            if let Some(v) = rest.split_whitespace().nth(9).and_then(|x| x.parse::<f64>().ok()) {
                out.insert("majflt".into(), json!(v));
            }
        }
    }
    out.insert("process_cpu_ms".into(), json!(process_cpu() * 1000.0));
    out
}

fn overlap_ms(s: Instant, e: Instant, a: Instant, b: Instant) -> i64 {
    let lo = if s > a { s } else { a };
    let hi = if e < b { e } else { b };
    if hi > lo {
        ms(hi - lo)
    } else {
        0
    }
}

fn report(stall: (Instant, Instant, f64), kernels: &VecDeque<(Instant, serde_json::Map<String, serde_json::Value>)>) {
    let p = probe();
    let (a, b, w) = stall;
    p.stalls.fetch_add(1, Ordering::Relaxed);
    p.stall_us.fetch_add((b - a).as_micros() as u64, Ordering::Relaxed);
    let now = Instant::now();
    let mut phases: HashMap<String, i64> = HashMap::new();
    for (name, s, e) in plain(&p.phases).iter() {
        let o = overlap_ms(*s, *e, a, b);
        if o > 5 {
            *phases.entry(name.clone()).or_default() += o;
        }
    }
    for (name, s) in plain(&p.open).values() {
        let o = overlap_ms(*s, b, a, b);
        if o > 5 {
            *phases.entry(name.clone()).or_default() += o;
        }
    }
    let mut waits: HashMap<String, (i64, i64)> = HashMap::new();
    for (l, by, s, e) in plain(&p.waits_done).iter() {
        let o = overlap_ms(*s, *e, a, b);
        if o > 5 {
            let x = waits.entry(format!("{l} by {by}")).or_default();
            x.0 += 1;
            x.1 = x.1.max(o);
        }
    }
    for (l, by, s) in plain(&p.waits_open).values() {
        let o = overlap_ms(*s, now, a, b);
        if o > 5 {
            let x = waits.entry(format!("{l} by {by} (still waiting)")).or_default();
            x.0 += 1;
            x.1 = x.1.max(o);
        }
    }
    let k0 = kernels.iter().rev().find(|k| k.0 <= a).or_else(|| kernels.front());
    let k1 = kernel();
    let mut kd = serde_json::Map::new();
    if let Some((t0, k0)) = k0 {
        for (k, v) in &k1 {
            if let (Some(x1), Some(x0)) = (v.as_f64(), k0.get(k).and_then(|x| x.as_f64())) {
                kd.insert(k.clone(), json!((x1 - x0).round()));
            }
        }
        kd.insert("window_ms".into(), json!(ms(now - *t0)));
    }
    let waits: Vec<_> = waits
        .into_iter()
        .map(|(k, (n, m))| json!({"lock": k, "n": n, "max_overlap_ms": m}))
        .collect();
    emit(json!({
        "kind": "stall", "wall": round3(w), "ms": ms(b - a),
        // fields stall_report2.py reads; Rust has no GIL, no GC and no stack sampler
        "samples": 0, "silent_ms": 0, "gc": [], "loop_stacks": [], "other_threads": [], "after": [],
        "phases": phases, "lock_waits": waits, "kernel": kd,
    }));
}

/// The watcher thread: turns late wake-ups into stall records, prints a summary each 30 s.
pub fn start_watcher() {
    std::thread::Builder::new()
        .name("stall-probe".into())
        .spawn(|| {
            let p = probe();
            let mut kernels: VecDeque<(Instant, serde_json::Map<String, serde_json::Value>)> = VecDeque::new();
            kernels.push_back((Instant::now(), kernel()));
            let mut last_summary = Instant::now();
            loop {
                std::thread::sleep(TICK);
                let now = Instant::now();
                loop {
                    let next = plain(&p.late).pop_front();
                    match next {
                        Some(s) => report(s, &kernels),
                        None => break,
                    }
                }
                if now.duration_since(kernels.back().unwrap().0) >= Duration::from_millis(500) {
                    if kernels.len() >= 256 {
                        kernels.pop_front();
                    }
                    kernels.push_back((now, kernel()));
                }
                if now.duration_since(last_summary) >= Duration::from_secs(30) {
                    last_summary = now;
                    emit(json!({
                        "kind": "summary", "wall": round3(wall()),
                        "stalls": p.stalls.load(Ordering::Relaxed),
                        "stall_seconds": p.stall_us.load(Ordering::Relaxed) as f64 / 1e6,
                        "blocked_seconds": blocked_seconds(),
                        "rss_bytes": rss_bytes(),
                        "gc_seconds": [0, 0, 0], "gc_count": [0, 0, 0],
                    }));
                }
            }
        })
        .expect("start the stall-probe thread");
}
