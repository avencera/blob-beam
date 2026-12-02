//! Percentile summaries for sampled timelines, and a run's steady phase

use std::path::{Path, PathBuf};

use clap::Args;
use eyre::{Result, WrapErr, bail, ensure};
use serde::de::DeserializeOwned;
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

/// `steady` arguments: `--upload`, `--download` with `--net`, or `--net` alone
#[derive(Args, Debug)]
pub struct SteadyArgs {
    /// An `upload` result: its own counters give the bytes and the streams
    #[arg(long, conflicts_with_all = ["download", "net"])]
    pub upload: Option<PathBuf>,
    /// A `download` result: its fetcher's counter gives the bytes, `--net` the streams
    #[arg(long, requires = "net")]
    pub download: Option<PathBuf>,
    /// A `netsample` result: the streams of a `--download` run, or alone the bytes and streams
    /// of any tool's run
    #[arg(long)]
    pub net: Option<PathBuf>,
    /// The machine's baseline network bandwidth, in Gbps
    #[arg(long)]
    pub nic_gbps: f64,
}

/// Where a steady phase's numbers come from, parsed from the arguments
enum Input<'a> {
    Upload(&'a Path),
    Download { download: &'a Path, net: &'a Path },
    Net(&'a Path),
}

impl<'a> Input<'a> {
    fn of(args: &'a SteadyArgs) -> Result<Self> {
        Ok(
            match (
                args.upload.as_deref(),
                args.download.as_deref(),
                args.net.as_deref(),
            ) {
                (Some(upload), None, None) => Self::Upload(upload),
                (None, Some(download), Some(net)) => Self::Download { download, net },
                (None, None, Some(net)) => Self::Net(net),
                _ => bail!("give --upload, --download with --net, or --net alone"),
            },
        )
    }
}

fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let text = std::fs::read(path).wrap_err_with(|| format!("reading {}", path.display()))?;
    serde_json::from_slice(&text).wrap_err_with(|| format!("parsing {}", path.display()))
}

/// The fields of an `upload` result the steady phase needs
#[derive(Debug, Deserialize)]
struct UploadTimeline {
    label: String,
    settings: Connections,
    total_bytes: u64,
    timeline: Vec<(u64, usize, usize, u64, u64)>,
}

/// The fields of a `download` result the steady phase needs
#[derive(Debug, Deserialize)]
struct DownloadTimeline {
    label: String,
    settings: Connections,
    total_bytes: u64,
    timeline: Vec<(u64, u64)>,
}

#[derive(Debug, Deserialize)]
struct Connections {
    connections: usize,
}

/// The fields of a `netsample` result the steady phase needs
#[derive(Debug, Deserialize)]
struct NetTimeline {
    label: String,
    timeline: Vec<(u64, usize, usize, u64)>,
}

impl NetTimeline {
    /// `[ms, active connections]`
    fn streams(&self) -> Vec<(u64, usize)> {
        self.timeline.iter().map(|s| (s.0, s.2)).collect()
    }

    /// `[ms, bytes moved so far]`
    fn bytes(&self) -> Vec<(u64, u64)> {
        let mut total = 0;
        self.timeline
            .iter()
            .map(|s| {
                total += s.3;
                (s.0, total)
            })
            .collect()
    }
}

/// Which counter a steady phase's numbers come from
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Counter {
    /// `Uploader::counters()`: bytes confirmed, `UploadPart` plus `PutObject` requests on the
    /// wire
    Uploader,
    /// `Fetcher::bytes_received()`
    Fetcher,
    /// `netsample`'s `ss` samples: bytes moved and connections whose bytes grew
    Netsample,
}

/// A run between 10% and 90% of its bytes moved, past the start-up ramp and before the tail;
/// the crossing times are interpolated between samples
#[derive(Debug, Serialize)]
pub struct Steady {
    /// The run
    pub label: String,
    /// Its connection budget, when it has one
    pub connections: Option<usize>,
    /// The NIC baseline it is measured against
    pub nic_gbps: f64,
    /// Where the byte counts come from
    pub bytes_from: Counter,
    /// Where the stream counts come from
    pub streams_from: Counter,
    /// Where the phase starts and ends, in ms since the run started
    pub start_ms: u64,
    /// See `start_ms`
    pub end_ms: u64,
    /// Bytes moved in the phase (80% of the run's)
    pub bytes: u64,
    /// Rate over the phase
    pub gbps: f64,
    /// `gbps` over the NIC baseline
    pub nic_fraction: f64,
    /// Requests or connections busy, every sample of the phase
    pub streams: StreamStats,
    /// The 10th percentile of `streams` over the connection budget, when there is one
    pub streams_fraction_p10: Option<f64>,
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

/// One run's samples for [`steady`]
struct Run<'a> {
    label: &'a str,
    connections: Option<usize>,
    total_bytes: u64,
    /// `[ms, bytes moved so far]` in time order
    bytes: &'a [(u64, u64)],
    /// `[ms, streams busy]` in time order, on the same clock as `bytes`
    streams: &'a [(u64, usize)],
    bytes_from: Counter,
    streams_from: Counter,
}

/// The steady phase of a run
fn steady(run: &Run<'_>, nic_gbps: f64) -> Result<Steady> {
    let label = run.label;
    ensure!(
        nic_gbps.is_finite() && nic_gbps > 0.0,
        "--nic-gbps must be positive"
    );
    ensure!(run.connections != Some(0), "{label} has no connections");
    let timeline = run.bytes;
    // when the bytes moved crossed `target`, interpolated between the samples around it (from
    // the run's start at 0 ms and 0 bytes), so sample timing cannot move the gate
    let crossing = |target: f64| {
        let index = timeline
            .iter()
            .position(|sample| sample.1 as f64 >= target)?;
        let (ms, bytes) = (timeline[index].0 as f64, timeline[index].1 as f64);
        let (prev_ms, prev_bytes) = match index {
            0 => (0.0, 0.0),
            _ => (timeline[index - 1].0 as f64, timeline[index - 1].1 as f64),
        };
        Some(prev_ms + (target - prev_bytes) / (bytes - prev_bytes) * (ms - prev_ms))
    };
    let total_bytes = run.total_bytes;
    let total = total_bytes as f64;
    let (Some(start), Some(end)) = (crossing(total * 0.1), crossing(total * 0.9)) else {
        bail!("{label}: the timeline never reaches 90% of {total_bytes} bytes");
    };
    let active: Vec<usize> = run
        .streams
        .iter()
        .filter(|sample| (start..=end).contains(&(sample.0 as f64)))
        .map(|sample| sample.1)
        .collect();
    if end <= start || active.is_empty() {
        bail!("{label}: too few samples between 10% and 90% of its bytes");
    }
    let bytes = total_bytes - total_bytes / 10 * 2;
    let gbps = total * 0.8 * 8.0 / 1e9 / ((end - start) / 1000.0);
    let streams = StreamStats::of(&active);
    let nic_fraction = gbps / nic_gbps;
    let streams_fraction_p10 = run
        .connections
        .map(|connections| streams.p10 as f64 / connections as f64);
    let nic_saturated = nic_fraction >= NIC_SATURATED;
    let streams_saturated = streams_fraction_p10.is_some_and(|f| f >= STREAMS_SATURATED);
    Ok(Steady {
        label: label.to_string(),
        connections: run.connections,
        nic_gbps,
        bytes_from: run.bytes_from,
        streams_from: run.streams_from,
        start_ms: start.round() as u64,
        end_ms: end.round() as u64,
        bytes,
        gbps: round3(gbps),
        nic_fraction: round3(nic_fraction),
        streams,
        streams_fraction_p10: streams_fraction_p10.map(round3),
        nic_saturated,
        streams_saturated,
        saturated: nic_saturated || streams_saturated,
    })
}

/// Reads a run's results and returns its steady phase
pub fn steady_of(args: &SteadyArgs) -> Result<Steady> {
    match Input::of(args)? {
        Input::Upload(path) => {
            let run: UploadTimeline = read_json(path)?;
            let bytes: Vec<(u64, u64)> = run.timeline.iter().map(|s| (s.0, s.3)).collect();
            let streams: Vec<(u64, usize)> =
                run.timeline.iter().map(|s| (s.0, s.1 + s.2)).collect();
            steady(
                &Run {
                    label: &run.label,
                    connections: Some(run.settings.connections),
                    total_bytes: run.total_bytes,
                    bytes: &bytes,
                    streams: &streams,
                    bytes_from: Counter::Uploader,
                    streams_from: Counter::Uploader,
                },
                args.nic_gbps,
            )
        }
        Input::Download { download, net } => {
            let run: DownloadTimeline = read_json(download)?;
            let net: NetTimeline = read_json(net)?;
            ensure!(
                net.label == run.label,
                "the netsample result is of {}, not {}",
                net.label,
                run.label
            );
            // netsample's clock starts when it spawns the downloader, a few ms before the
            // downloader's own, so the streams of the phase are off by its start-up only
            steady(
                &Run {
                    label: &run.label,
                    connections: Some(run.settings.connections),
                    total_bytes: run.total_bytes,
                    bytes: &run.timeline,
                    streams: &net.streams(),
                    bytes_from: Counter::Fetcher,
                    streams_from: Counter::Netsample,
                },
                args.nic_gbps,
            )
        }
        Input::Net(path) => {
            let net: NetTimeline = read_json(path)?;
            let bytes = net.bytes();
            // the phase is of the bytes `ss` saw, a little under the run's own (bytes after a
            // connection's last sample before it closes are missed)
            let total_bytes = bytes.last().map_or(0, |sample| sample.1);
            steady(
                &Run {
                    label: &net.label,
                    connections: None,
                    total_bytes,
                    bytes: &bytes,
                    streams: &net.streams(),
                    bytes_from: Counter::Netsample,
                    streams_from: Counter::Netsample,
                },
                args.nic_gbps,
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A run's `[ms, bytes moved so far]` and `[ms, streams busy]` samples
    type Samples = (Vec<(u64, u64)>, Vec<(u64, usize)>);

    /// One sample a second: `active` requests in flight and `rate` bytes moved a second
    fn timeline(phases: &[(u64, usize, u64)]) -> Samples {
        let (mut bytes, mut streams) = (Vec::new(), Vec::new());
        let (mut ms, mut total) = (0, 0);
        for &(secs, active, rate) in phases {
            for _ in 0..secs {
                ms += 1000;
                total += rate;
                bytes.push((ms, total));
                streams.push((ms, active));
            }
        }
        (bytes, streams)
    }

    fn run<'a>(
        connections: Option<usize>,
        total_bytes: u64,
        (bytes, streams): &'a Samples,
    ) -> Run<'a> {
        Run {
            label: "run",
            connections,
            total_bytes,
            bytes,
            streams,
            bytes_from: Counter::Uploader,
            streams_from: Counter::Uploader,
        }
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
        let total = samples.0.last().unwrap().1;
        let phase = steady(&run(Some(100), total, &samples), 100.0).unwrap();
        // 11 GB lands on the 3 s sample; 99 GB is 80% of the way from 91 GB at 11 s to 101 GB
        assert_eq!((phase.start_ms, phase.end_ms), (3000, 11800));
        assert_eq!(phase.bytes, 88_000_000_000);
        assert_eq!(phase.gbps, 80.0);
        assert_eq!(phase.nic_fraction, 0.8);
        assert_eq!(phase.streams.p10, 96);
        // 80% of the NIC is short of 85%, but 96% of the connections stay busy
        assert!(!phase.nic_saturated);
        assert!(phase.streams_saturated);
        assert!(phase.saturated);

        // the same rate with 200 connections and a 75 Gbps NIC: the NIC, not the streams
        let phase = steady(&run(Some(200), total, &samples), 75.0).unwrap();
        assert!(phase.nic_saturated);
        assert!(!phase.streams_saturated);

        // neither
        let phase = steady(&run(Some(200), total, &samples), 100.0).unwrap();
        assert!(!phase.saturated);

        // a tool's run has no connection budget, so only the NIC can show it saturated
        let phase = steady(&run(None, total, &samples), 100.0).unwrap();
        assert_eq!(phase.streams_fraction_p10, None);
        assert!(!phase.streams_saturated);
        assert_eq!(phase.gbps, 80.0);

        // a run that never reached 90% has no steady phase
        assert!(steady(&run(Some(100), total * 2, &samples), 100.0).is_err());
    }

    #[test]
    fn a_tools_steady_phase_comes_from_netsample_alone() {
        let work = tempfile::tempdir().unwrap();
        let net = work.path().join("net.json");
        // 1 GB in the first second, then 8 GB/s for 10 s with 40 connections busy, then 1 GB
        let mut timeline = vec![(1000u64, 4usize, 2usize, 1_000_000_000u64)];
        for second in 2..=11 {
            timeline.push((second * 1000, 40, 40, 8_000_000_000));
        }
        timeline.push((12_000, 4, 1, 1_000_000_000));
        let json = serde_json::json!({ "label": "dl-s5cmd", "timeline": timeline });
        std::fs::write(&net, serde_json::to_vec(&json).unwrap()).unwrap();
        let args = SteadyArgs {
            upload: None,
            download: None,
            net: Some(net),
            nic_gbps: 100.0,
        };
        let phase = steady_of(&args).unwrap();
        assert_eq!(phase.label, "dl-s5cmd");
        assert_eq!(
            (phase.bytes_from, phase.streams_from),
            (Counter::Netsample, Counter::Netsample)
        );
        // 82 GB in all: the phase runs from 8.2 GB to 73.8 GB, all at 8 GB/s (64 Gbps)
        assert_eq!(phase.gbps, 64.0);
        assert_eq!(phase.streams.median, 40);
        assert_eq!(phase.connections, None);
    }
}
