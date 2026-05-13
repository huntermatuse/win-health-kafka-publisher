use std::{env, fs, path::PathBuf, time::Duration};

use anyhow::{Context, Result};
use serde::Deserialize;
use sysinfo::System;

#[derive(Debug, Clone, Deserialize)]
struct FileConfig {
    kafka: Option<KafkaConfig>,
    agent: Option<AgentConfig>,
}

#[derive(Debug, Clone, Deserialize)]
struct KafkaConfig {
    bootstrap_servers: Option<String>,
    topic: Option<String>,
    client_id: Option<String>,
    compression_type: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct AgentConfig {
    id: Option<String>,
    environment: Option<String>,
    region: Option<String>,
    sample_interval_seconds: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    pub kafka_bootstrap_servers: String,
    pub kafka_topic: String,
    pub kafka_client_id: String,
    pub kafka_compression_type: String,
    pub agent_id: String,
    pub environment: String,
    pub region: String,
    pub sample_interval: Duration,
}

impl RuntimeConfig {
    pub fn load(path: Option<PathBuf>) -> Result<Self> {
        let file_cfg = match path {
            Some(path) => {
                let raw = fs::read_to_string(&path)
                    .with_context(|| format!("reading config file {}", path.display()))?;
                toml::from_str::<FileConfig>(&raw).context("parsing config file")?
            }
            None => FileConfig {
                kafka: None,
                agent: None,
            },
        };

        let kafka = file_cfg.kafka.unwrap_or(KafkaConfig {
            bootstrap_servers: None,
            topic: None,
            client_id: None,
            compression_type: None,
        });
        let agent = file_cfg.agent.unwrap_or(AgentConfig {
            id: None,
            environment: None,
            region: None,
            sample_interval_seconds: None,
        });

        let agent_id = env_or(agent.id, "AGENT_ID")
            .or_else(System::host_name)
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

        let sample_interval_seconds = env::var("AGENT_SAMPLE_INTERVAL_SECONDS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .or(agent.sample_interval_seconds)
            .unwrap_or(5)
            .max(1);

        Ok(Self {
            kafka_bootstrap_servers: env_or(kafka.bootstrap_servers, "KAFKA_BOOTSTRAP_SERVERS")
                .unwrap_or_else(|| "localhost:9092".to_string()),
            kafka_topic: env_or(kafka.topic, "KAFKA_TOPIC")
                .unwrap_or_else(|| "host.health.metrics.v1".to_string()),
            kafka_client_id: env_or(kafka.client_id, "KAFKA_CLIENT_ID")
                .unwrap_or_else(|| "windows-health-agent".to_string()),
            kafka_compression_type: env_or(kafka.compression_type, "KAFKA_COMPRESSION_TYPE")
                .unwrap_or_else(|| "gzip".to_string()),
            agent_id,
            environment: env_or(agent.environment, "AGENT_ENVIRONMENT")
                .unwrap_or_else(|| "dev".to_string()),
            region: env_or(agent.region, "AGENT_REGION").unwrap_or_else(|| "local".to_string()),
            sample_interval: Duration::from_secs(sample_interval_seconds),
        })
    }
}

fn env_or(file_value: Option<String>, env_key: &str) -> Option<String> {
    env::var(env_key)
        .ok()
        .filter(|v| !v.is_empty())
        .or(file_value)
}
