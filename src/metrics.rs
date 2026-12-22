//! Prometheus histograms use microseconds for counters, seconds on the wire.
use std::fmt::Write;

pub struct Started(pub u64);
impl Default for Started {
    fn default() -> Self {
        Self(chrono::Utc::now().timestamp_millis() as u64)
    }
}

const BOUNDS_US: [u64; 19] = [
    25, 50, 100, 200, 500, 1000, 2000, 5000, 10000, 20000, 35000, 50000, 60000, 100000, 150000,
    200000, 300000, 500000, 1000000,
];

#[derive(Default)]
pub struct Histogram {
    counts: [u64; BOUNDS_US.len()],
    total: u64,
    sum: u128,
}
impl Histogram {
    pub fn observe(&mut self, us: u64) {
        let i = BOUNDS_US.partition_point(|&v| v < us);
        if i < self.counts.len() {
            self.counts[i] += 1;
        }
        self.total += 1;
        self.sum += us as u128;
    }
    pub fn report(&self, out: &mut String, name: &str) {
        let metric = format!("cosmos_edge_{name}_seconds");
        writeln!(out, "# TYPE {metric} histogram").unwrap();
        let mut cumulative = 0;
        for (bound, n) in BOUNDS_US.into_iter().zip(self.counts) {
            cumulative += n;
            writeln!(
                out,
                r#"{metric}_bucket{{le="{}"}} {cumulative}"#,
                bound as f64 / 1e6
            )
            .unwrap();
        }
        writeln!(out, r#"{metric}_bucket{{le="+Inf"}} {}"#, self.total).unwrap();
        writeln!(out, "{metric}_count {}", self.total).unwrap();
        writeln!(out, "{metric}_sum {}", self.sum as f64 / 1e6).unwrap();
    }
}
#[test]
fn cumulative_counts_and_outliers() {
    let mut histogram = Histogram::default();
    for value in [5, 1000, 1001, 1000001] {
        histogram.observe(value);
    }
    let mut report = String::new();
    histogram.report(&mut report, "sync");
    assert!(report.contains(r#"bucket{le="0.001"} 2"#));
    assert!(report.contains(r#"bucket{le="1"} 3"#));
    assert!(report.contains(r#"bucket{le="+Inf"} 4"#));
}
