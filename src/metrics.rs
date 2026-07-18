use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default)]
pub struct Metrics {
    pub packets: AtomicU64,
    pub auth_failures: AtomicU64,
    pub jobs_sent: AtomicU64,
    pub jobs_failed: AtomicU64,
    pub webhook_attempts: AtomicU64,
    pub webhook_failures: AtomicU64,
}

impl Metrics {
    pub fn render(&self, queue_depth: i64) -> String {
        let value = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        format!(
            concat!(
                "# TYPE goipd_packets_total counter\ngoipd_packets_total {}\n",
                "# TYPE goipd_gateway_auth_failures_total counter\ngoipd_gateway_auth_failures_total {}\n",
                "# TYPE goipd_jobs_sent_total counter\ngoipd_jobs_sent_total {}\n",
                "# TYPE goipd_jobs_failed_total counter\ngoipd_jobs_failed_total {}\n",
                "# TYPE goipd_webhook_attempts_total counter\ngoipd_webhook_attempts_total {}\n",
                "# TYPE goipd_webhook_failures_total counter\ngoipd_webhook_failures_total {}\n",
                "# TYPE goipd_queue_depth gauge\ngoipd_queue_depth {}\n"
            ),
            value(&self.packets),
            value(&self.auth_failures),
            value(&self.jobs_sent),
            value(&self.jobs_failed),
            value(&self.webhook_attempts),
            value(&self.webhook_failures),
            queue_depth
        )
    }
}
