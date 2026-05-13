use chrono::Utc;
use sysinfo::{Components, Disks, Networks, System};
use tokio::time::Instant;

use crate::config::RuntimeConfig;
use crate::{
    AGENT_VERSION, AgentInfo, CpuMetrics, DiskMetrics, HealthMetricEvent, HealthStatus, HostInfo,
    MemoryMetrics, NetworkMetrics, ProcessMetrics, SCHEMA_VERSION, SensorMetrics, SwapMetrics,
};

pub struct MetricCollector {
    system: System,
    disks: Disks,
    networks: Networks,
    components: Components,
    last_sample: Instant,
}

impl MetricCollector {
    pub fn new() -> Self {
        let mut system = System::new_all();
        let mut disks = Disks::new_with_refreshed_list();
        let mut networks = Networks::new_with_refreshed_list();
        let mut components = Components::new_with_refreshed_list();

        // CPU and network usage are delta-based. A warm-up refresh gives the next sample a baseline.
        system.refresh_cpu_all();
        system.refresh_memory();
        disks.refresh(true);
        networks.refresh(true);
        components.refresh(true);

        Self {
            system,
            disks,
            networks,
            components,
            last_sample: Instant::now(),
        }
    }

    pub fn collect(&mut self, cfg: &RuntimeConfig) -> HealthMetricEvent {
        let now = Instant::now();
        let elapsed_secs = now.duration_since(self.last_sample).as_secs_f64().max(1.0);
        self.last_sample = now;

        self.system.refresh_all();
        self.disks.refresh(true);
        self.networks.refresh(true);
        self.components.refresh(true);

        let cpu = self.cpu_metrics();
        let memory = self.memory_metrics();
        let swap = self.swap_metrics();
        let disk = self.disk_metrics();
        let network = self.network_metrics(elapsed_secs);
        let sensors = self.sensor_metrics();
        let process = ProcessMetrics {
            count: self.system.processes().len(),
        };
        let health = build_health_status(&cpu, &memory, &disk);

        HealthMetricEvent {
            schema_version: SCHEMA_VERSION,
            timestamp: Utc::now(),
            agent: AgentInfo {
                id: cfg.agent_id.clone(),
                version: AGENT_VERSION.to_string(),
            },
            host: HostInfo {
                hostname: System::host_name(),
                os: System::name(),
                os_version: System::os_version(),
                kernel_version: System::kernel_version(),
                arch: std::env::consts::ARCH.to_string(),
                environment: cfg.environment.clone(),
                region: cfg.region.clone(),
                uptime_seconds: System::uptime(),
                boot_time_epoch_seconds: System::boot_time(),
            },
            cpu,
            memory,
            swap,
            disk,
            network,
            sensors,
            process,
            health,
        }
    }

    fn cpu_metrics(&self) -> CpuMetrics {
        let cpus = self.system.cpus();
        let per_core_usage_percent = cpus.iter().map(|cpu| cpu.cpu_usage()).collect::<Vec<_>>();
        let frequency_mhz = cpus.first().map(|cpu| cpu.frequency());

        CpuMetrics {
            usage_percent: self.system.global_cpu_usage(),
            logical_cores: cpus.len(),
            physical_cores: System::physical_core_count(),
            frequency_mhz,
            per_core_usage_percent,
        }
    }

    fn memory_metrics(&self) -> MemoryMetrics {
        let total = self.system.total_memory();
        let used = self.system.used_memory();
        let available = self.system.available_memory();
        MemoryMetrics {
            total_bytes: total,
            used_bytes: used,
            available_bytes: available,
            usage_percent: percent(used, total),
        }
    }

    fn swap_metrics(&self) -> SwapMetrics {
        let total = self.system.total_swap();
        let used = self.system.used_swap();
        SwapMetrics {
            total_bytes: total,
            used_bytes: used,
            usage_percent: percent(used, total),
        }
    }

    fn disk_metrics(&self) -> Vec<DiskMetrics> {
        self.disks
            .iter()
            .map(|disk| {
                let total = disk.total_space();
                let available = disk.available_space();
                let used = total.saturating_sub(available);
                DiskMetrics {
                    name: disk.name().to_string_lossy().to_string(),
                    mount: disk.mount_point().display().to_string(),
                    file_system: disk.file_system().to_string_lossy().to_string(),
                    total_bytes: total,
                    available_bytes: available,
                    used_bytes: used,
                    usage_percent: percent(used, total),
                }
            })
            .collect()
    }

    fn network_metrics(&self, elapsed_secs: f64) -> Vec<NetworkMetrics> {
        self.networks
            .iter()
            .map(|(interface, data)| NetworkMetrics {
                interface: interface.to_string(),
                rx_bytes_per_sec: data.received() as f64 / elapsed_secs,
                tx_bytes_per_sec: data.transmitted() as f64 / elapsed_secs,
                rx_total_bytes: data.total_received(),
                tx_total_bytes: data.total_transmitted(),
                mac_address: data.mac_address().to_string(),
                operational_state: format!("{:?}", data.operational_state()),
            })
            .collect()
    }

    fn sensor_metrics(&self) -> Vec<SensorMetrics> {
        self.components
            .iter()
            .map(|component| SensorMetrics {
                label: component.label().to_string(),
                temperature_celsius: component.temperature().filter(|v| v.is_finite()),
                max_celsius: component.max().filter(|v| v.is_finite()),
                critical_celsius: component.critical().filter(|v| v.is_finite()),
            })
            .collect()
    }
}

impl Default for MetricCollector {
    fn default() -> Self {
        Self::new()
    }
}

fn percent(part: u64, total: u64) -> f32 {
    if total == 0 {
        0.0
    } else {
        (part as f64 / total as f64 * 100.0) as f32
    }
}

fn build_health_status(
    cpu: &CpuMetrics,
    memory: &MemoryMetrics,
    disks: &[DiskMetrics],
) -> HealthStatus {
    let mut warnings = Vec::new();

    if cpu.usage_percent >= 90.0 {
        warnings.push(format!("cpu usage is high: {:.1}%", cpu.usage_percent));
    }
    if memory.usage_percent >= 90.0 {
        warnings.push(format!(
            "memory usage is high: {:.1}%",
            memory.usage_percent
        ));
    }
    for disk in disks {
        if disk.usage_percent >= 90.0 {
            warnings.push(format!(
                "disk {} usage is high: {:.1}%",
                disk.mount, disk.usage_percent
            ));
        }
    }

    HealthStatus {
        status: if warnings.is_empty() { "ok" } else { "warning" }.to_string(),
        warnings,
    }
}
