use std::{
    collections::BTreeMap,
    fmt::Write as _,
    sync::Mutex,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

type RequestMetricKey = (String, String, u16);
type RequestMetricValue = (u64, u64);

pub struct Metrics {
    pub packets: AtomicU64,
    pub auth_failures: AtomicU64,
    pub jobs_sent: AtomicU64,
    pub jobs_failed: AtomicU64,
    pub webhook_attempts: AtomicU64,
    pub webhook_failures: AtomicU64,
    pub backup_failures: AtomicU64,
    pub backup_last_success_seconds: AtomicU64,
    pub backup_duration_milliseconds: AtomicU64,
    pub backup_size_bytes: AtomicU64,
    pub maintenance_jobs_deleted: AtomicU64,
    pub maintenance_events_deleted: AtomicU64,
    pub critical_tasks_healthy: AtomicBool,
    started_at_seconds: u64,
    request_metrics: Mutex<BTreeMap<RequestMetricKey, RequestMetricValue>>,
}

impl Default for Metrics {
    fn default() -> Self {
        Self {
            packets: AtomicU64::new(0),
            auth_failures: AtomicU64::new(0),
            jobs_sent: AtomicU64::new(0),
            jobs_failed: AtomicU64::new(0),
            webhook_attempts: AtomicU64::new(0),
            webhook_failures: AtomicU64::new(0),
            backup_failures: AtomicU64::new(0),
            backup_last_success_seconds: AtomicU64::new(0),
            backup_duration_milliseconds: AtomicU64::new(0),
            backup_size_bytes: AtomicU64::new(0),
            maintenance_jobs_deleted: AtomicU64::new(0),
            maintenance_events_deleted: AtomicU64::new(0),
            critical_tasks_healthy: AtomicBool::new(true),
            started_at_seconds: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            request_metrics: Mutex::new(BTreeMap::new()),
        }
    }
}

impl Metrics {
    pub fn record_request(&self, method: &str, route: &str, status: u16, elapsed_micros: u64) {
        let mut values = self.request_metrics.lock().expect("request metrics lock");
        let entry = values
            .entry((method.to_string(), route.to_string(), status))
            .or_default();
        entry.0 = entry.0.saturating_add(1);
        entry.1 = entry.1.saturating_add(elapsed_micros);
    }

    pub fn render(
        &self,
        queue_depth: i64,
        oldest_queued_seconds: i64,
        pending_webhooks: i64,
        failed_webhooks: i64,
        database_bytes: i64,
    ) -> String {
        let value = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let mut output = format!(
            concat!(
                "# TYPE goipd_packets_total counter\ngoipd_packets_total {}\n",
                "# TYPE goipd_gateway_auth_failures_total counter\ngoipd_gateway_auth_failures_total {}\n",
                "# TYPE goipd_jobs_sent_total counter\ngoipd_jobs_sent_total {}\n",
                "# TYPE goipd_jobs_failed_total counter\ngoipd_jobs_failed_total {}\n",
                "# TYPE goipd_webhook_attempts_total counter\ngoipd_webhook_attempts_total {}\n",
                "# TYPE goipd_webhook_failures_total counter\ngoipd_webhook_failures_total {}\n",
                "# TYPE goipd_queue_depth gauge\ngoipd_queue_depth {}\n",
                "# TYPE goipd_oldest_queued_seconds gauge\ngoipd_oldest_queued_seconds {}\n",
                "# TYPE goipd_webhook_pending gauge\ngoipd_webhook_pending {}\n",
                "# TYPE goipd_webhook_failed gauge\ngoipd_webhook_failed {}\n",
                "# TYPE goipd_database_size_bytes gauge\ngoipd_database_size_bytes {}\n",
                "# TYPE goipd_backup_failures_total counter\ngoipd_backup_failures_total {}\n",
                "# TYPE goipd_backup_last_success_timestamp_seconds gauge\ngoipd_backup_last_success_timestamp_seconds {}\n",
                "# TYPE goipd_backup_duration_milliseconds gauge\ngoipd_backup_duration_milliseconds {}\n",
                "# TYPE goipd_backup_size_bytes gauge\ngoipd_backup_size_bytes {}\n",
                "# TYPE goipd_maintenance_jobs_deleted_total counter\ngoipd_maintenance_jobs_deleted_total {}\n",
                "# TYPE goipd_maintenance_events_deleted_total counter\ngoipd_maintenance_events_deleted_total {}\n",
                "# TYPE goipd_process_start_time_seconds gauge\ngoipd_process_start_time_seconds {}\n",
                "# TYPE goipd_build_info gauge\ngoipd_build_info{{version=\"{}\",revision=\"{}\"}} 1\n"
            ),
            value(&self.packets),
            value(&self.auth_failures),
            value(&self.jobs_sent),
            value(&self.jobs_failed),
            value(&self.webhook_attempts),
            value(&self.webhook_failures),
            queue_depth,
            oldest_queued_seconds,
            pending_webhooks,
            failed_webhooks,
            database_bytes,
            value(&self.backup_failures),
            value(&self.backup_last_success_seconds),
            value(&self.backup_duration_milliseconds),
            value(&self.backup_size_bytes),
            value(&self.maintenance_jobs_deleted),
            value(&self.maintenance_events_deleted),
            self.started_at_seconds,
            env!("CARGO_PKG_VERSION"),
            option_env!("GOIPD_BUILD_REVISION").unwrap_or("unknown")
        );
        output.push_str("# TYPE goipd_http_requests_total counter\n");
        output.push_str("# TYPE goipd_http_request_duration_seconds_total counter\n");
        for ((method, route, status), (count, micros)) in self
            .request_metrics
            .lock()
            .expect("request metrics lock")
            .iter()
        {
            let labels = format!("method=\"{method}\",route=\"{route}\",status=\"{status}\"");
            writeln!(output, "goipd_http_requests_total{{{labels}}} {count}")
                .expect("writing to a string cannot fail");
            writeln!(
                output,
                "goipd_http_request_duration_seconds_total{{{labels}}} {:.6}",
                *micros as f64 / 1_000_000.0
            )
            .expect("writing to a string cannot fail");
        }
        output
    }
}
