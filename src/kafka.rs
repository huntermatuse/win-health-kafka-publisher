use std::time::Duration;

use anyhow::{Context, Result};
use rdkafka::producer::Producer;
use rdkafka::{
    config::ClientConfig,
    producer::{FutureProducer, FutureRecord},
    util::Timeout,
};

use crate::config::RuntimeConfig;

pub fn create_producer(cfg: &RuntimeConfig) -> Result<FutureProducer> {
    ClientConfig::new()
        .set("bootstrap.servers", &cfg.kafka_bootstrap_servers)
        .set("client.id", &cfg.kafka_client_id)
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .set("compression.type", &cfg.kafka_compression_type)
        .set("linger.ms", "100")
        .set("batch.size", "65536")
        .set("delivery.timeout.ms", "30000")
        .set("retries", "2147483647")
        .create()
        .context("creating Kafka producer")
}

pub async fn publish_metric_event(
    producer: &FutureProducer,
    topic: &str,
    key: &str,
    payload: &[u8],
) -> Result<(i32, i64)> {
    producer
        .send(
            FutureRecord::to(topic).key(key).payload(payload),
            Timeout::After(Duration::from_secs(5)),
        )
        .await
        .map(|delivery| (delivery.partition, delivery.offset))
        .map_err(|(err, _owned_message)| err)
        .context("publishing metric event")
}

pub fn flush_producer(producer: &FutureProducer) {
    let _ = producer.flush(Timeout::After(Duration::from_secs(10)));
}
