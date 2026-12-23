use serde_json::{Value, json};
use std::time::Duration;
const CAPACITY: usize = 100_000;
#[derive(Default)]
pub struct Latencies {
    samples: Vec<f64>,
    pub count: u64,
    sum: f64,
    min: f64,
    max: f64,
}
impl Latencies {
    pub fn observe(&mut self, elapsed: Duration) {
        let seconds = elapsed.as_secs_f64();
        self.count = self.count.saturating_add(1);
        self.sum += seconds;
        self.min = if self.count == 1 {
            seconds
        } else {
            self.min.min(seconds)
        };
        self.max = self.max.max(seconds);
        if self.samples.len() < CAPACITY {
            self.samples.push(seconds);
        } else {
            let slot = crate::generator::random(self.count) % self.count;
            if slot < CAPACITY as u64 {
                self.samples[slot as usize] = seconds;
            }
        }
    }
    pub fn total(&self) -> f64 {
        self.sum
    }
    pub fn json(&self) -> Value {
        let mut sorted = self.samples.clone();
        sorted.sort_by(f64::total_cmp);
        let quantile = |p: f64| -> Option<f64> {
            if sorted.is_empty() {
                None
            } else {
                Some(
                    sorted[((p * sorted.len() as f64).ceil() as usize)
                        .saturating_sub(1)
                        .min(sorted.len() - 1)]
                        * 1000.0,
                )
            }
        };
        json!({"count":self.count,"sample_count":sorted.len(),"sample_policy":"deterministic reservoir capped at 100000; nearest-rank percentiles","active_seconds":self.sum,"mean_ms":if self.count>0{Some(self.sum*1000.0/self.count as f64)}else{None},"min_ms":if self.count>0{Some(self.min*1000.0)}else{None},"max_ms":if self.count>0{Some(self.max*1000.0)}else{None},"p50_ms":quantile(0.5),"p95_ms":quantile(0.95),"p99_ms":quantile(0.99)})
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn percentiles_are_nearest_rank_and_empty_is_null() {
        let mut x = Latencies::default();
        assert!(x.json()["p50_ms"].is_null());
        for n in [5, 1, 3, 2, 4] {
            x.observe(Duration::from_millis(n));
        }
        let v = x.json();
        assert_eq!(v["p50_ms"], 3.0);
        assert_eq!(v["p99_ms"], 5.0);
        assert_eq!(v["count"], 5);
    }
    #[test]
    fn reservoir_is_bounded_even_for_long_runs() {
        let mut x = Latencies::default();
        for _ in 0..CAPACITY + 50 {
            x.observe(Duration::from_micros(1));
        }
        assert_eq!(x.samples.len(), CAPACITY);
        assert_eq!(x.count, CAPACITY as u64 + 50);
    }
}
