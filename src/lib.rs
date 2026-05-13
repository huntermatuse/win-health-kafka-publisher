use anyhow::Result;
use chrono::{DateTime, Utc};
use prost::Message;
use tracing::{error, info, warn};

pub mod collector;
pub mod config;
pub mod kafka;

pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/diagstream.v1.rs"));
}

pub use collector::MetricCollector;
pub use kafka::{create_producer, flush_producer, publish_metric_event};

use config::RuntimeConfig;

pub(crate) const SCHEMA_VERSION: u32 = 1;
pub(crate) const AGENT_VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Debug)]
pub struct HealthMetricEvent {
    pub schema_version: u32,
    pub timestamp: DateTime<Utc>,
    pub agent: AgentInfo,
    pub host: HostInfo,
    pub cpu: CpuMetrics,
    pub memory: MemoryMetrics,
    pub swap: SwapMetrics,
    pub disk: Vec<DiskMetrics>,
    pub network: Vec<NetworkMetrics>,
    pub sensors: Vec<SensorMetrics>,
    pub process: ProcessMetrics,
    pub health: HealthStatus,
}

#[derive(Debug)]
pub struct AgentInfo {
    pub id: String,
    pub version: String,
}

#[derive(Debug)]
pub struct HostInfo {
    pub hostname: Option<String>,
    pub os: Option<String>,
    pub os_version: Option<String>,
    pub kernel_version: Option<String>,
    pub arch: String,
    pub environment: String,
    pub region: String,
    pub uptime_seconds: u64,
    pub boot_time_epoch_seconds: u64,
}

#[derive(Debug)]
pub struct CpuMetrics {
    pub usage_percent: f32,
    pub logical_cores: usize,
    pub physical_cores: Option<usize>,
    pub frequency_mhz: Option<u64>,
    pub per_core_usage_percent: Vec<f32>,
}

#[derive(Debug)]
pub struct MemoryMetrics {
    pub total_bytes: u64,
    pub used_bytes: u64,
    pub available_bytes: u64,
    pub usage_percent: f32,
}

#[derive(Debug)]
pub struct SwapMetrics {
    pub total_bytes: u64,
    pub used_bytes: u64,
    pub usage_percent: f32,
}

#[derive(Debug)]
pub struct DiskMetrics {
    pub name: String,
    pub mount: String,
    pub file_system: String,
    pub total_bytes: u64,
    pub available_bytes: u64,
    pub used_bytes: u64,
    pub usage_percent: f32,
}

#[derive(Debug)]
pub struct NetworkMetrics {
    pub interface: String,
    pub rx_bytes_per_sec: f64,
    pub tx_bytes_per_sec: f64,
    pub rx_total_bytes: u64,
    pub tx_total_bytes: u64,
    pub mac_address: String,
    pub operational_state: String,
}

#[derive(Debug)]
pub struct SensorMetrics {
    pub label: String,
    pub temperature_celsius: Option<f32>,
    pub max_celsius: Option<f32>,
    pub critical_celsius: Option<f32>,
}

#[derive(Debug)]
pub struct ProcessMetrics {
    pub count: usize,
}

#[derive(Debug)]
pub struct HealthStatus {
    pub status: String,
    pub warnings: Vec<String>,
}

pub async fn run_agent(cfg: RuntimeConfig) -> Result<()> {
    let producer = create_producer(&cfg)?;
    let mut collector = MetricCollector::new();

    info!(
        topic = %cfg.kafka_topic,
        brokers = %cfg.kafka_bootstrap_servers,
        interval_secs = cfg.sample_interval.as_secs(),
        "health agent started"
    );

    let mut ticker = tokio::time::interval(cfg.sample_interval);

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let event = collector.collect(&cfg);
                let key = format!("{}/{}/{}", cfg.environment, cfg.region, cfg.agent_id);
                let payload = encode_event(event);

                match publish_metric_event(&producer, &cfg.kafka_topic, &key, &payload).await {
                    Ok((partition, offset)) => {
                        info!(partition, offset, key = %key, "metric event delivered");
                    }
                    Err(err) => {
                        error!(error = %err, key = %key, "failed to deliver metric event");
                    }
                }
            }
            signal = tokio::signal::ctrl_c() => {
                if let Err(err) = signal {
                    warn!(error = %err, "failed to listen for shutdown signal");
                }
                info!("shutdown requested");
                break;
            }
        }
    }

    flush_producer(&producer);
    Ok(())
}

pub fn encode_event(event: HealthMetricEvent) -> Vec<u8> {
    to_proto_event(event).encode_to_vec()
}

pub fn to_proto_event(event: HealthMetricEvent) -> proto::HealthMetricEvent {
    proto::HealthMetricEvent {
        schema_version: event.schema_version,
        timestamp: Some(prost_types::Timestamp {
            seconds: event.timestamp.timestamp(),
            nanos: event.timestamp.timestamp_subsec_nanos() as i32,
        }),
        agent: Some(proto::AgentInfo {
            id: event.agent.id,
            version: event.agent.version,
        }),
        host: Some(proto::HostInfo {
            hostname: event.host.hostname,
            os: event.host.os,
            os_version: event.host.os_version,
            kernel_version: event.host.kernel_version,
            arch: event.host.arch,
            environment: event.host.environment,
            region: event.host.region,
            uptime_seconds: event.host.uptime_seconds,
            boot_time_epoch_seconds: event.host.boot_time_epoch_seconds,
        }),
        cpu: Some(proto::CpuMetrics {
            usage_percent: event.cpu.usage_percent,
            logical_cores: event.cpu.logical_cores as u64,
            physical_cores: event.cpu.physical_cores.map(|v| v as u64),
            frequency_mhz: event.cpu.frequency_mhz,
            per_core_usage_percent: event.cpu.per_core_usage_percent,
        }),
        memory: Some(proto::MemoryMetrics {
            total_bytes: event.memory.total_bytes,
            used_bytes: event.memory.used_bytes,
            available_bytes: event.memory.available_bytes,
            usage_percent: event.memory.usage_percent,
        }),
        swap: Some(proto::SwapMetrics {
            total_bytes: event.swap.total_bytes,
            used_bytes: event.swap.used_bytes,
            usage_percent: event.swap.usage_percent,
        }),
        disk: event
            .disk
            .into_iter()
            .map(|disk| proto::DiskMetrics {
                name: disk.name,
                mount: disk.mount,
                file_system: disk.file_system,
                total_bytes: disk.total_bytes,
                available_bytes: disk.available_bytes,
                used_bytes: disk.used_bytes,
                usage_percent: disk.usage_percent,
            })
            .collect(),
        network: event
            .network
            .into_iter()
            .map(|network| proto::NetworkMetrics {
                interface: network.interface,
                rx_bytes_per_sec: network.rx_bytes_per_sec,
                tx_bytes_per_sec: network.tx_bytes_per_sec,
                rx_total_bytes: network.rx_total_bytes,
                tx_total_bytes: network.tx_total_bytes,
                mac_address: network.mac_address,
                operational_state: network.operational_state,
            })
            .collect(),
        sensors: event
            .sensors
            .into_iter()
            .map(|sensor| proto::SensorMetrics {
                label: sensor.label,
                temperature_celsius: sensor.temperature_celsius,
                max_celsius: sensor.max_celsius,
                critical_celsius: sensor.critical_celsius,
            })
            .collect(),
        process: Some(proto::ProcessMetrics {
            count: event.process.count as u64,
        }),
        health: Some(proto::HealthStatus {
            status: event.health.status,
            warnings: event.health.warnings,
        }),
    }
}
