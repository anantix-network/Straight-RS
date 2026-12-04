//! Client-side observability counters.

use std::sync::atomic::{AtomicU64, Ordering};

/// Live counters owned by the hub.
#[derive(Debug, Default)]
pub struct ClientMetrics {
    pub(crate) nodes_ready: AtomicU64,
    pub(crate) nodes_down: AtomicU64,
    pub(crate) reconnects: AtomicU64,
    pub(crate) failover_migrations: AtomicU64,
    pub(crate) event_lag_drops: AtomicU64,
    pub(crate) rest_errors_4xx: AtomicU64,
    pub(crate) rest_errors_5xx: AtomicU64,
    pub(crate) rest_errors_other: AtomicU64,
}

impl ClientMetrics {
    pub(crate) fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            nodes_ready: self.nodes_ready.load(Ordering::Relaxed),
            nodes_down: self.nodes_down.load(Ordering::Relaxed),
            reconnects: self.reconnects.load(Ordering::Relaxed),
            failover_migrations: self.failover_migrations.load(Ordering::Relaxed),
            event_lag_drops: self.event_lag_drops.load(Ordering::Relaxed),
            rest_errors_4xx: self.rest_errors_4xx.load(Ordering::Relaxed),
            rest_errors_5xx: self.rest_errors_5xx.load(Ordering::Relaxed),
            rest_errors_other: self.rest_errors_other.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn node_ready(&self) {
        self.nodes_ready.fetch_add(1, Ordering::Relaxed);
        tracing::debug!(counter = "nodes_ready", "metrics");
    }
    pub(crate) fn node_down(&self) {
        self.nodes_down.fetch_add(1, Ordering::Relaxed);
        tracing::debug!(counter = "nodes_down", "metrics");
    }
    pub(crate) fn reconnect(&self) {
        self.reconnects.fetch_add(1, Ordering::Relaxed);
        tracing::debug!(counter = "reconnects", "metrics");
    }
    pub(crate) fn failover_migration(&self) {
        self.failover_migrations.fetch_add(1, Ordering::Relaxed);
        tracing::debug!(counter = "failover_migrations", "metrics");
    }
    pub(crate) fn event_lag(&self, n: u64) {
        if n == 0 {
            return;
        }
        self.event_lag_drops.fetch_add(n, Ordering::Relaxed);
        tracing::debug!(counter = "event_lag_drops", n, "metrics");
    }
    pub(crate) fn rest_error(&self, status: u16) {
        match status {
            400..=499 => {
                self.rest_errors_4xx.fetch_add(1, Ordering::Relaxed);
                tracing::debug!(counter = "rest_errors_4xx", status, "metrics");
            }
            500..=599 => {
                self.rest_errors_5xx.fetch_add(1, Ordering::Relaxed);
                tracing::debug!(counter = "rest_errors_5xx", status, "metrics");
            }
            _ => {
                self.rest_errors_other.fetch_add(1, Ordering::Relaxed);
                tracing::debug!(counter = "rest_errors_other", status, "metrics");
            }
        }
    }
}

/// Point-in-time copy of [`ClientMetrics`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MetricsSnapshot {
    pub nodes_ready: u64,
    pub nodes_down: u64,
    pub reconnects: u64,
    pub failover_migrations: u64,
    pub event_lag_drops: u64,
    pub rest_errors_4xx: u64,
    pub rest_errors_5xx: u64,
    pub rest_errors_other: u64,
}

#[cfg(feature = "prometheus")]
mod prom {
    use super::MetricsSnapshot;
    use std::sync::OnceLock;

    fn gauge(name: &str, help: &str) -> prometheus::IntGauge {
        let g = prometheus::IntGauge::new(name, help).expect("metric");
        let _ = prometheus::default_registry().register(Box::new(g.clone()));
        g
    }

    /// Register gauges (idempotent) and set them from `snap`.
    pub fn update_prometheus(snap: &MetricsSnapshot) {
        static NODES_READY: OnceLock<prometheus::IntGauge> = OnceLock::new();
        static NODES_DOWN: OnceLock<prometheus::IntGauge> = OnceLock::new();
        static RECONNECTS: OnceLock<prometheus::IntGauge> = OnceLock::new();
        static FAILOVERS: OnceLock<prometheus::IntGauge> = OnceLock::new();
        static LAG: OnceLock<prometheus::IntGauge> = OnceLock::new();
        static REST4: OnceLock<prometheus::IntGauge> = OnceLock::new();
        static REST5: OnceLock<prometheus::IntGauge> = OnceLock::new();
        static RESTO: OnceLock<prometheus::IntGauge> = OnceLock::new();

        NODES_READY
            .get_or_init(|| gauge("straight_rs_nodes_ready", "Node ready event total"))
            .set(snap.nodes_ready as i64);
        NODES_DOWN
            .get_or_init(|| gauge("straight_rs_nodes_down", "Node down event total"))
            .set(snap.nodes_down as i64);
        RECONNECTS
            .get_or_init(|| gauge("straight_rs_reconnects", "Reconnect total"))
            .set(snap.reconnects as i64);
        FAILOVERS
            .get_or_init(|| {
                gauge(
                    "straight_rs_failover_migrations",
                    "Failover migration total",
                )
            })
            .set(snap.failover_migrations as i64);
        LAG.get_or_init(|| gauge("straight_rs_event_lag_drops", "Event lag drop total"))
            .set(snap.event_lag_drops as i64);
        REST4
            .get_or_init(|| gauge("straight_rs_rest_errors_4xx", "REST 4xx total"))
            .set(snap.rest_errors_4xx as i64);
        REST5
            .get_or_init(|| gauge("straight_rs_rest_errors_5xx", "REST 5xx total"))
            .set(snap.rest_errors_5xx as i64);
        RESTO
            .get_or_init(|| gauge("straight_rs_rest_errors_other", "REST other total"))
            .set(snap.rest_errors_other as i64);
    }
}

#[cfg(feature = "prometheus")]
pub use prom::update_prometheus;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_bump() {
        let m = ClientMetrics::default();
        m.node_ready();
        m.node_down();
        m.reconnect();
        m.failover_migration();
        m.event_lag(3);
        m.rest_error(404);
        m.rest_error(503);
        m.rest_error(0);
        let s = m.snapshot();
        assert_eq!(s.nodes_ready, 1);
        assert_eq!(s.nodes_down, 1);
        assert_eq!(s.reconnects, 1);
        assert_eq!(s.failover_migrations, 1);
        assert_eq!(s.event_lag_drops, 3);
        assert_eq!(s.rest_errors_4xx, 1);
        assert_eq!(s.rest_errors_5xx, 1);
        assert_eq!(s.rest_errors_other, 1);
    }
}
