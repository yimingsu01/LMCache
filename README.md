# Rust prototype of the LMCache coordinator API server

This prototype has one purpose: to show that the Python runtime is the root cause of the request stalls that the coordinator has at each checkpoint. It is not a replacement for the coordinator, and it is not complete.

## What it keeps from the Python server

- The same tables and locks: the key directory, the usage view and the LRU order each have one lock.
- The same checkpoint procedure: a worker thread copies each section under its lock (the key directory in parts of 1,000 keys, the other sections in one hold), encodes all copies with one call, writes the file, and frees the copies.
- The same checkpoint file format: msgpack with the same six sections.
- The same chunk keys. `cargo test` checks them against the values in `testdata/keys.json`, which come from the Python code.
- The same Kafka client library (librdkafka), on its own thread.

## What it implements

`/healthz`, `/metrics`, `POST /directory/lookup` (by keys and by tokens), `GET /directory/keys`, `POST /instances`, `GET /instances`, `PUT /instances/{id}/heartbeat`, `GET /quota/{salt}`, `PUT /quota/{salt}`, `POST /cache/pins`, `DELETE /cache/pins`, `POST /cache/prefetches`, `POST /events` (HTTP transport only), and the eviction sweep.

## What it does not implement

- 13 other endpoints of the Python server (for example blend lookup, directory stats, instance usage, quota configuration, `/status`).
- API key authentication.
- The load of a checkpoint at start. The prototype loses its state at each restart.

## Build and run

```bash
cargo test
cargo build --release
docker build -t rust-coordinator .
docker build -t rust-coordinator-one-thread --build-arg RUNTIME=current .
```

The binary reads the same flags as `lmcache coordinator` (for example `--host`, `--port`, `--checkpoint-path`, `--checkpoint-interval`, `--event-transport kafka`). It ignores a flag that it does not know, with a warning.

Environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `COORD_RUNTIME` | `multi` | `multi`: one request thread for each CPU. `current`: one request thread, the same shape as the Python server. |
| `COORD_WORKER_THREADS` | number of CPUs | Request threads of the `multi` runtime. |
| `COORD_CAPTURE_PART_SIZE` | `1000` | Keys in each part of the key directory copy. |

A stall probe writes a `STALLPROBE` JSON line to the log for each wake-up of the request runtime that is 100 ms or more late, and for each checkpoint step.

## Images

- `yimingsu01/lmcache-coordinator-perf-fix:rust-mt-05a41d6` (`COORD_RUNTIME=multi`)
- `yimingsu01/lmcache-coordinator-perf-fix:rust-ct-05a41d6` (`COORD_RUNTIME=current`)

These images were built before the last source change. That change adds the worker count to one startup log line.

This prototype was written with an AI coding assistant.
