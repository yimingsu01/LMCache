//! ingest/kafka_event_source.py: one OS thread polls librdkafka (the library
//! confluent-kafka wraps too), decodes each record and offers its batches to
//! the gate in partition order, then records the offset.

use crate::app::App;
use crate::model::decode_events;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::Message;
use rdkafka::{Offset, TopicPartitionList};
use std::ffi::CString;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

pub fn start(app: Arc<App>) {
    std::thread::Builder::new()
        .name("kafka-cache-events".into())
        .spawn(move || run(app))
        .expect("start the Kafka thread");
}

fn run(app: Arc<App>) {
    let cfg = &app.cfg;
    let consumer: BaseConsumer = loop {
        match ClientConfig::new()
            .set("bootstrap.servers", &cfg.kafka_bootstrap)
            .set("group.id", &cfg.kafka_group)
            .set("client.id", "lmcache-coordinator")
            .set("auto.offset.reset", "earliest")
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .create()
        {
            Ok(c) => break c,
            Err(e) => {
                eprintln!("WARN Kafka consumer: {e}; retrying");
                std::thread::sleep(Duration::from_secs(2));
            }
        }
    };
    let topic = cfg.kafka_topic.clone();
    // DEVIATION: Python subscribes with the group and seeks in on_assign; this
    // assigns every partition of the topic from its beginning (no checkpoint
    // restore here, so the position is always "beginning"). Same records, same order.
    let partitions: Vec<i32> = loop {
        match consumer.fetch_metadata(Some(&topic), Duration::from_secs(10)) {
            Ok(md) => {
                let ps: Vec<i32> = md
                    .topics()
                    .iter()
                    .filter(|t| t.name() == topic)
                    .flat_map(|t| t.partitions().iter().map(|p| p.id()))
                    .collect();
                if !ps.is_empty() {
                    break ps;
                }
                eprintln!("WARN Kafka topic {topic} has no partitions yet; retrying");
            }
            Err(e) => eprintln!("WARN Kafka metadata for {topic}: {e}; retrying"),
        }
        std::thread::sleep(Duration::from_secs(2));
    };
    let mut tpl = TopicPartitionList::new();
    for p in &partitions {
        tpl.add_partition_offset(&topic, *p, Offset::Beginning).expect("partition offset");
    }
    consumer.assign(&tpl).expect("assign the Kafka partitions");
    app.kafka.partitions.store(partitions.len() as u64, Ordering::Relaxed);
    eprintln!("INFO Kafka ingest assigned {} partition(s) of {topic} from the beginning", partitions.len());
    let ctopic = CString::new(topic.clone()).unwrap();

    loop {
        let msg = match consumer.poll(Duration::from_secs(1)) {
            None => {
                update_watermark(&consumer, &ctopic, partitions[0], &app);
                continue;
            }
            Some(Err(e)) => {
                eprintln!("WARN Kafka cache-event consumer error on topic {topic}: {e}");
                continue;
            }
            Some(Ok(m)) => m,
        };
        let payload = msg.payload().unwrap_or(&[]);
        match decode_events(payload) {
            Err(e) => {
                app.kafka.undecodable.fetch_add(1, Ordering::Relaxed);
                eprintln!("WARN dropping undecodable cache-event record {}[{}]@{}: {e}", msg.topic(), msg.partition(), msg.offset());
            }
            Ok(batches) => {
                let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    for b in &batches {
                        app.ingest(b);
                    }
                }));
                if r.is_err() {
                    app.kafka.failed.fetch_add(1, Ordering::Relaxed);
                } else {
                    app.kafka.applied.fetch_add(1, Ordering::Relaxed);
                }
                // the batches are freed here, on the poll thread
                drop(batches);
            }
        }
        app.record_position(msg.topic(), msg.partition(), msg.offset());
        app.kafka.next_offset.store(msg.offset() + 1, Ordering::Relaxed);
        update_watermark(&consumer, &ctopic, msg.partition(), &app);
    }
}

/// The cached high watermark (no broker round trip), as get_watermark_offsets(cached=True).
fn update_watermark(consumer: &BaseConsumer, topic: &CString, partition: i32, app: &App) {
    let mut low: i64 = -1;
    let mut high: i64 = -1;
    unsafe {
        rdkafka::bindings::rd_kafka_get_watermark_offsets(
            consumer.client().native_ptr(),
            topic.as_ptr(),
            partition,
            &mut low,
            &mut high,
        );
    }
    if high >= 0 {
        app.kafka.high_watermark.store(high, Ordering::Relaxed);
    }
}
