//! Percentile summaries for sampled timelines, and an upload's steady phase

use std::path::PathBuf;

use clap::Args;
use eyre::{Result, WrapErr, bail, ensure};
use serde::{Deserialize, Serialize};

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

/// The share of the NIC's baseline a steady phase must move to count as saturating it
pub const NIC_SATURATED: f64 = 0.85;

/// The share of the connections that must stay busy (at the 10th percentile of the steady
/// phase) to count as saturating them
pub const STREAMS_SATURATED: f64 = 0.90;

/// `steady` arguments
#[derive(Args, Debug)]
pub struct SteadyArgs {
    /// An `upload` result
    #[arg(long)]
    pub upload: PathBuf,
    /// The machine's baseline network bandwidth, in Gbps
    #[arg(long)]
    pub nic_gbps: f64,
}

/// The fields of an `upload` result the steady phase needs
#[derive(Debug, Deserialize)]
struct UploadTimeline {
    label: String,
    settings: UploadSettings,
    total_bytes: u64,
    timeline: Vec<(u64, usize, usize, u64, u64)>,
}

#[derive(Debug, Deserialize)]
struct UploadSettings {
    connections: usize,
}

/// An upload between 10% and 90% of its bytes confirmed, past the start-up ramp and before
/// the tail; the crossing times are interpolated between samples
#[derive(Debug, Serialize)]
pub struct Steady {
    /// The run
    pub label: String,
    /// Its connection budget
    pub connections: usize,
    /// The NIC baseline it is measured against
    pub nic_gbps: f64,
    /// Where the phase starts and ends, in ms since the upload started
    pub start_ms: u64,
    /// See `start_ms`
    pub end_ms: u64,
    /// Bytes confirmed in the phase (80% of the run's)
    pub bytes: u64,
    /// Confirmed rate over the phase
    pub gbps: f64,
    /// `gbps` over the NIC baseline
    pub nic_fraction: f64,
    /// `UploadPart` plus `PutObject` requests in flight, every sample of the phase
    pub streams: StreamStats,
    /// The 10th percentile of `streams` over the connection budget
    pub streams_fraction_p10: f64,
    /// `nic_fraction` reached [`NIC_SATURATED`]
    pub nic_saturated: bool,
    /// `streams_fraction_p10` reached [`STREAMS_SATURATED`]
    pub streams_saturated: bool,
    /// Either one
    pub saturated: bool,
}

fn round3(value: f64) -> f64 {
    (value * 1000.0).round() / 1000.0
}

/// The steady phase of an upload whose `timeline` holds `[ms, active parts, active puts, bytes
/// confirmed, bytes buffered]` samples in time order
fn steady(
    label: &str,
    connections: usize,
    total_bytes: u64,
    timeline: &[(u64, usize, usize, u64, u64)],
    nic_gbps: f64,
) -> Result<Steady> {
    ensure!(
        nic_gbps.is_finite() && nic_gbps > 0.0,
        "--nic-gbps must be positive"
    );
    ensure!(connections > 0, "{label} has no connections");
    // when the confirmed bytes crossed `target`, interpolated between the samples around it
    // (from the upload's start at 0 ms and 0 bytes), so sample timing cannot move the gate
    let crossing = |target: f64| {
        let index = timeline
            .iter()
            .position(|sample| sample.3 as f64 >= target)?;
        let (ms, bytes) = (timeline[index].0 as f64, timeline[index].3 as f64);
        let (prev_ms, prev_bytes) = match index {
            0 => (0.0, 0.0),
            _ => (timeline[index - 1].0 as f64, timeline[index - 1].3 as f64),
        };
        Some(prev_ms + (target - prev_bytes) / (bytes - prev_bytes) * (ms - prev_ms))
    };
    let total = total_bytes as f64;
    let (Some(start), Some(end)) = (crossing(total * 0.1), crossing(total * 0.9)) else {
        bail!("{label}: the timeline never reaches 90% of {total_bytes} bytes");
    };
    let active: Vec<usize> = timeline
        .iter()
        .filter(|sample| (start..=end).contains(&(sample.0 as f64)))
        .map(|sample| sample.1 + sample.2)
        .collect();
    if end <= start || active.is_empty() {
        bail!("{label}: too few samples between 10% and 90% of its bytes");
    }
    let bytes = total_bytes - total_bytes / 10 * 2;
    let gbps = total * 0.8 * 8.0 / 1e9 / ((end - start) / 1000.0);
    let streams = StreamStats::of(&active);
    let nic_fraction = gbps / nic_gbps;
    let streams_fraction_p10 = streams.p10 as f64 / connections as f64;
    let nic_saturated = nic_fraction >= NIC_SATURATED;
    let streams_saturated = streams_fraction_p10 >= STREAMS_SATURATED;
    Ok(Steady {
        label: label.to_string(),
        connections,
        nic_gbps,
        start_ms: start.round() as u64,
        end_ms: end.round() as u64,
        bytes,
        gbps: round3(gbps),
        nic_fraction: round3(nic_fraction),
        streams,
        streams_fraction_p10: round3(streams_fraction_p10),
        nic_saturated,
        streams_saturated,
        saturated: nic_saturated || streams_saturated,
    })
}

/// Reads an `upload` result and returns its steady phase
pub fn steady_of(args: &SteadyArgs) -> Result<Steady> {
    let text = std::fs::read(&args.upload)
        .wrap_err_with(|| format!("reading {}", args.upload.display()))?;
    let run: UploadTimeline = serde_json::from_slice(&text)
        .wrap_err_with(|| format!("parsing {}", args.upload.display()))?;
    steady(
        &run.label,
        run.settings.connections,
        run.total_bytes,
        &run.timeline,
        args.nic_gbps,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One sample a second: `active` requests in flight and `rate` bytes confirmed a second
    fn timeline(phases: &[(u64, usize, u64)]) -> Vec<(u64, usize, usize, u64, u64)> {
        let mut samples = Vec::new();
        let (mut ms, mut bytes) = (0, 0);
        for &(secs, active, rate) in phases {
            for _ in 0..secs {
                ms += 1000;
                bytes += rate;
                samples.push((ms, active, 0, bytes, 0));
            }
        }
        samples
    }

    #[test]
    fn the_steady_phase_skips_the_ramp_and_the_tail() {
        // a slow 2 s ramp of 1 GB, 10 s at 10 GB/s (80 Gbps) with 96 of 100 busy, then a slow
        // tail of 9 GB over 30 s; 110 GB in all, so the phase runs from 11 GB to 101 GB
        let samples = timeline(&[
            (2, 20, 500_000_000),
            (10, 96, 10_000_000_000),
            (30, 10, 300_000_000),
        ]);
        let total = samples.last().unwrap().3;
        let run = steady("run", 100, total, &samples, 100.0).unwrap();
        // 11 GB lands on the 3 s sample; 99 GB is 80% of the way from 91 GB at 11 s to 101 GB
        assert_eq!((run.start_ms, run.end_ms), (3000, 11800));
        assert_eq!(run.bytes, 88_000_000_000);
        assert_eq!(run.gbps, 80.0);
        assert_eq!(run.nic_fraction, 0.8);
        assert_eq!(run.streams.p10, 96);
        // 80% of the NIC is short of 85%, but 96% of the connections stay busy
        assert!(!run.nic_saturated);
        assert!(run.streams_saturated);
        assert!(run.saturated);

        // the same rate with 200 connections and a 75 Gbps NIC: the NIC, not the streams
        let run = steady("run", 200, total, &samples, 75.0).unwrap();
        assert!(run.nic_saturated);
        assert!(!run.streams_saturated);

        // neither
        let run = steady("run", 200, total, &samples, 100.0).unwrap();
        assert!(!run.saturated);

        // a run that never reached 90% has no steady phase
        assert!(steady("run", 100, total * 2, &samples, 100.0).is_err());
    }
}
