//! Percentile summaries for sampled timelines

use serde::Serialize;

/// Distribution of an active-stream count sampled over a run
#[derive(Clone, Debug, Serialize)]
pub struct StreamStats {
    /// Samples taken
    pub samples: usize,
    /// Smallest sample
    pub min: usize,
    /// 10th percentile
    pub p10: usize,
    /// Median
    pub median: usize,
    /// 90th percentile
    pub p90: usize,
    /// Largest sample
    pub max: usize,
    /// Mean over every sample
    pub mean: f64,
    /// Mean over the last tenth of the run, where a schedule's tail shows
    pub tail_decile_mean: f64,
    /// Mean in each tenth of the run, in order
    pub deciles: Vec<f64>,
}

fn round1(value: f64) -> f64 {
    (value * 10.0).round() / 10.0
}

impl StreamStats {
    /// Summarizes samples in time order
    pub fn of(samples: &[usize]) -> Self {
        if samples.is_empty() {
            return Self {
                samples: 0,
                min: 0,
                p10: 0,
                median: 0,
                p90: 0,
                max: 0,
                mean: 0.0,
                tail_decile_mean: 0.0,
                deciles: Vec::new(),
            };
        }
        let mut sorted = samples.to_vec();
        sorted.sort_unstable();
        let pct = |p: usize| sorted[(sorted.len() - 1) * p / 100];
        let mean = samples.iter().sum::<usize>() as f64 / samples.len() as f64;
        let deciles: Vec<f64> = (0..10)
            .map(|d| {
                let lo = d * samples.len() / 10;
                let hi = ((d + 1) * samples.len() / 10)
                    .max(lo + 1)
                    .min(samples.len());
                round1(samples[lo..hi].iter().sum::<usize>() as f64 / (hi - lo) as f64)
            })
            .collect();
        Self {
            samples: samples.len(),
            min: sorted[0],
            p10: pct(10),
            median: pct(50),
            p90: pct(90),
            max: sorted[sorted.len() - 1],
            mean: round1(mean),
            tail_decile_mean: deciles[9],
            deciles,
        }
    }
}

/// Spread of a set of rates
#[derive(Clone, Debug, Serialize)]
pub struct RateStats {
    /// Values summarized
    pub count: usize,
    /// Smallest
    pub min: f64,
    /// 10th percentile
    pub p10: f64,
    /// Median
    pub median: f64,
    /// 90th percentile
    pub p90: f64,
    /// Largest
    pub max: f64,
    /// Standard deviation over the mean
    pub cv: f64,
}

impl RateStats {
    /// Summarizes `values` (any order)
    pub fn of(values: &[f64]) -> Self {
        if values.is_empty() {
            return Self {
                count: 0,
                min: 0.0,
                p10: 0.0,
                median: 0.0,
                p90: 0.0,
                max: 0.0,
                cv: 0.0,
            };
        }
        let mut sorted = values.to_vec();
        sorted.sort_by(f64::total_cmp);
        let pct = |p: usize| round1(sorted[(sorted.len() - 1) * p / 100]);
        let mean = sorted.iter().sum::<f64>() / sorted.len() as f64;
        let var = sorted.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / sorted.len() as f64;
        Self {
            count: sorted.len(),
            min: round1(sorted[0]),
            p10: pct(10),
            median: pct(50),
            p90: pct(90),
            max: round1(sorted[sorted.len() - 1]),
            cv: if mean > 0.0 {
                (var.sqrt() / mean * 1000.0).round() / 1000.0
            } else {
                0.0
            },
        }
    }
}
