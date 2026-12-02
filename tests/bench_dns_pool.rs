//! Local multi-VIP benchmark of host name resolution: one host name in front of several
//! in-process front ends ("VIPs"), each with its own bandwidth ceiling shared by all of its
//! connections plus a per-connection ceiling, and one VIP throttled far below the rest
//!
//! Each scenario runs the same `GET` workload (many ranged-size objects pulled through one
//! [`Transport`] by `connections` workers) with [`DnsMode::System`] and with
//! [`DnsMode::Pool`], and reports throughput and per-request latency percentiles. The upstream
//! "DNS" answers each lookup one of two ways:
//!
//! - `rotating`: a random `answer` of the VIPs in random order, like Route 53 multivalue
//!   answers through a resolver that does not cache (the EC2 default)
//! - `fixed`: the same first `answer` VIPs in the same order, like a caching stub resolver
//!   within the TTL
//!
//! Run via `just bench-dns-pool` (excluded from default `cargo test` with `#[ignore]`). Knobs
//! are `DNS_BENCH_*` environment variables (see [`Knobs`]); results are appended as JSON lines
//! to `DNS_BENCH_OUT` (default `_scratch/dns-pool-bench/runs.jsonl`)

use std::fs::OpenOptions;
use std::io::{self, Write};
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use blob_beam::dns::{Answer, DnsMode, DnsPoolConfig, HostLookup, LookupFuture};
use blob_beam::engine::{FetchConfig, Fetcher, silent};
use blob_beam::source::RemoteObject;
use blob_beam::transport::{Transport, TransportConfig};
use blob_beam::types::RedactedUrl;
use bytes::Bytes;
use futures::future::join_all;
use rand::seq::SliceRandom;
use serde::Serialize;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Instant;

const HOST: &str = "vips.test";
const MB: f64 = 1e6;
/// Bytes written to the socket per pacing step
const SLICE: usize = 256 * 1024;

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    match std::env::var(name) {
        Ok(value) => value
            .parse()
            .unwrap_or_else(|_| panic!("{name} is not valid: {value}")),
        Err(_) => default,
    }
}

/// The benchmark's settings, each from `DNS_BENCH_<NAME>`
#[derive(Clone, Debug, Serialize)]
struct Knobs {
    /// Front ends behind the host name
    vips: usize,
    /// Addresses per lookup answer
    answer: usize,
    /// Each VIP's ceiling across all its connections, MB/s
    vip_mbps: f64,
    /// The throttled VIP's ceiling, MB/s
    slow_mbps: f64,
    /// Each connection's ceiling, MB/s
    conn_mbps: f64,
    /// Workers and the transport's connection budget
    connections: usize,
    /// Bytes per request
    request_bytes: usize,
    /// Requests per run
    requests: usize,
    /// Runs of each (answers, mode) pair, interleaved
    repeats: usize,
}

impl Knobs {
    fn from_env() -> Self {
        let knobs = Self {
            vips: env_or("DNS_BENCH_VIPS", 16),
            answer: env_or("DNS_BENCH_ANSWER", 8),
            vip_mbps: env_or("DNS_BENCH_VIP_MBPS", 100.0),
            slow_mbps: env_or("DNS_BENCH_SLOW_MBPS", 10.0),
            conn_mbps: env_or("DNS_BENCH_CONN_MBPS", 50.0),
            connections: env_or("DNS_BENCH_CONNECTIONS", 32),
            request_bytes: env_or("DNS_BENCH_REQUEST_BYTES", 8 << 20),
            requests: env_or("DNS_BENCH_REQUESTS", 600),
            repeats: env_or("DNS_BENCH_REPEATS", 3),
        };
        for (name, count) in [
            ("DNS_BENCH_VIPS", knobs.vips),
            ("DNS_BENCH_ANSWER", knobs.answer),
            ("DNS_BENCH_CONNECTIONS", knobs.connections),
            ("DNS_BENCH_REQUEST_BYTES", knobs.request_bytes),
            ("DNS_BENCH_REQUESTS", knobs.requests),
            ("DNS_BENCH_REPEATS", knobs.repeats),
        ] {
            assert!(count > 0, "{name} must be above zero");
        }
        for (name, rate) in [
            ("DNS_BENCH_VIP_MBPS", knobs.vip_mbps),
            ("DNS_BENCH_SLOW_MBPS", knobs.slow_mbps),
            ("DNS_BENCH_CONN_MBPS", knobs.conn_mbps),
        ] {
            assert!(
                rate.is_finite() && rate > 0.0,
                "{name} must be a positive rate"
            );
        }
        assert!(
            knobs.answer <= knobs.vips,
            "DNS_BENCH_ANSWER ({}) must not exceed DNS_BENCH_VIPS ({})",
            knobs.answer,
            knobs.vips
        );
        knobs
    }
}

/// Paces bytes at a fixed rate: each reservation starts when the previous one ends
struct Pacer {
    bytes_per_sec: f64,
    next: Instant,
}

impl Pacer {
    fn new(mbps: f64) -> Self {
        Self {
            bytes_per_sec: mbps * MB,
            next: Instant::now(),
        }
    }

    /// When `bytes` reserved now may have been sent
    fn reserve(&mut self, bytes: usize) -> Instant {
        let start = self.next.max(Instant::now());
        self.next = start + Duration::from_secs_f64(bytes as f64 / self.bytes_per_sec);
        self.next
    }
}

/// One front end: a keep-alive server answering every request with `request_bytes` zeros
struct Vip {
    addr: SocketAddr,
    bytes: Arc<AtomicU64>,
    connections: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Vip {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Vip {
    async fn start(mbps: f64, conn_mbps: f64, body: Bytes) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let shared = Arc::new(Mutex::new(Pacer::new(mbps)));
        let bytes = Arc::new(AtomicU64::new(0));
        let connections = Arc::new(AtomicUsize::new(0));
        let (sent, accepted) = (bytes.clone(), connections.clone());
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                accepted.fetch_add(1, Ordering::Relaxed);
                let (shared, sent, body) = (shared.clone(), sent.clone(), body.clone());
                tokio::spawn(async move {
                    let _ = serve(stream, &shared, conn_mbps, &sent, &body).await;
                });
            }
        });
        Self {
            addr,
            bytes,
            connections,
            task,
        }
    }
}

async fn serve(
    stream: TcpStream,
    shared: &Mutex<Pacer>,
    conn_mbps: f64,
    sent: &AtomicU64,
    body: &Bytes,
) -> io::Result<()> {
    let _ = stream.set_nodelay(true);
    let mut own = Pacer::new(conn_mbps);
    let mut reader = BufReader::new(stream);
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).await? == 0 {
            return Ok(());
        }
        loop {
            let mut header = String::new();
            reader.read_line(&mut header).await?;
            if header.trim_end().is_empty() {
                break;
            }
        }
        let stream = reader.get_mut();
        let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
        stream.write_all(head.as_bytes()).await?;
        for slice in body.chunks(SLICE) {
            let vip = shared.lock().unwrap().reserve(slice.len());
            let conn = own.reserve(slice.len());
            tokio::time::sleep_until(vip.max(conn)).await;
            // counted first, so a client that has the whole body never sees it uncounted
            sent.fetch_add(slice.len() as u64, Ordering::Relaxed);
            stream.write_all(slice).await?;
        }
        stream.flush().await?;
    }
}

/// How the upstream answers lookups
#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum Answers {
    Rotating,
    Fixed,
}

struct Upstream {
    vips: Vec<SocketAddr>,
    answer: usize,
    answers: Answers,
    lookups: AtomicUsize,
}

impl HostLookup for Upstream {
    fn lookup(&self, host: &str) -> LookupFuture {
        assert_eq!(host, HOST);
        self.lookups.fetch_add(1, Ordering::Relaxed);
        let addrs = match self.answers {
            Answers::Fixed => self.vips[..self.answer].to_vec(),
            Answers::Rotating => {
                let mut vips = self.vips.clone();
                vips.shuffle(&mut rand::rng());
                vips.truncate(self.answer);
                vips
            }
        };
        Box::pin(async move { Ok(Answer { addrs, ttl: None }) })
    }
}

#[derive(Debug, Serialize)]
struct Run {
    answers: Answers,
    mode: &'static str,
    repeat: usize,
    seconds: f64,
    mb_per_sec: f64,
    p50_ms: f64,
    p90_ms: f64,
    p99_ms: f64,
    max_ms: f64,
    lookups: usize,
    /// VIPs that served any bytes
    vips_used: usize,
    /// Connections each VIP accepted, the throttled one first
    connections_per_vip: Vec<usize>,
    knobs: Knobs,
}

fn percentile(sorted: &[Duration], fraction: f64) -> f64 {
    let index = ((sorted.len() as f64 - 1.0) * fraction).round() as usize;
    sorted[index].as_secs_f64() * 1e3
}

async fn run_once(knobs: &Knobs, answers: Answers, pool: bool, repeat: usize) -> Run {
    let body = Bytes::from(vec![0u8; knobs.request_bytes]);
    // the throttled VIP sits in the middle of the fixed answer, never first
    let slow = knobs.answer / 2;
    let vips = join_all((0..knobs.vips).map(|index| {
        let mbps = if index == slow {
            knobs.slow_mbps
        } else {
            knobs.vip_mbps
        };
        Vip::start(mbps, knobs.conn_mbps, body.clone())
    }))
    .await;
    let upstream = Arc::new(Upstream {
        vips: vips.iter().map(|vip| vip.addr).collect(),
        answer: knobs.answer,
        answers,
        lookups: AtomicUsize::new(0),
    });
    let dns = if pool {
        DnsMode::Pool(DnsPoolConfig::default())
    } else {
        DnsMode::System
    };
    let transport = Transport::with_lookup(
        TransportConfig {
            connections: NonZeroUsize::new(knobs.connections).unwrap(),
            stall_timeout: Duration::from_secs(120),
            dns,
            ..TransportConfig::default()
        },
        upstream.clone(),
    )
    .unwrap();
    let fetcher = Fetcher::with_transport(transport, FetchConfig::default(), silent());
    let object = RemoteObject::plain(RedactedUrl::parse(&format!("http://{HOST}/object")).unwrap());
    let next = Arc::new(AtomicUsize::new(0));
    let started = Instant::now();
    let latencies = join_all((0..knobs.connections).map(|_| {
        let (fetcher, object, next) = (fetcher.clone(), object.clone(), next.clone());
        let (requests, limit) = (knobs.requests, knobs.request_bytes);
        tokio::spawn(async move {
            let mut latencies = Vec::new();
            while next.fetch_add(1, Ordering::Relaxed) < requests {
                let begun = Instant::now();
                let body = fetcher
                    .fetch_bytes(&object, limit)
                    .await
                    .unwrap()
                    .into_found()
                    .unwrap();
                assert_eq!(body.len(), limit);
                latencies.push(begun.elapsed());
            }
            latencies
        })
    }))
    .await;
    let seconds = started.elapsed().as_secs_f64();
    let mut latencies: Vec<Duration> = latencies
        .into_iter()
        .flat_map(|joined| joined.unwrap())
        .collect();
    latencies.sort();
    let mut connections_per_vip: Vec<usize> = vips
        .iter()
        .map(|vip| vip.connections.load(Ordering::Relaxed))
        .collect();
    connections_per_vip.swap(0, slow);
    Run {
        answers,
        mode: if pool { "pool" } else { "system" },
        repeat,
        seconds,
        mb_per_sec: (knobs.requests * knobs.request_bytes) as f64 / MB / seconds,
        p50_ms: percentile(&latencies, 0.50),
        p90_ms: percentile(&latencies, 0.90),
        p99_ms: percentile(&latencies, 0.99),
        max_ms: percentile(&latencies, 1.0),
        lookups: upstream.lookups.load(Ordering::Relaxed),
        vips_used: vips
            .iter()
            .filter(|vip| vip.bytes.load(Ordering::Relaxed) > 0)
            .count(),
        connections_per_vip,
        knobs: knobs.clone(),
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "benchmark; run with `just bench-dns-pool`"]
async fn bench_dns_pool() {
    let knobs = Knobs::from_env();
    let out = PathBuf::from(env_or(
        "DNS_BENCH_OUT",
        "_scratch/dns-pool-bench/runs.jsonl".to_string(),
    ));
    if let Some(dir) = out.parent() {
        std::fs::create_dir_all(dir).unwrap();
    }
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&out)
        .unwrap();
    eprintln!("{knobs:?}");
    eprintln!(
        "{:<9} {:<6} {:>3} {:>8} {:>8} {:>8} {:>8} {:>8} {:>7} {:>5}  connections (throttled first)",
        "answers", "mode", "rep", "MB/s", "p50 ms", "p90 ms", "p99 ms", "max ms", "lookups", "vips"
    );
    for answers in [Answers::Rotating, Answers::Fixed] {
        for repeat in 0..knobs.repeats {
            for pool in [false, true] {
                let run = run_once(&knobs, answers, pool, repeat).await;
                eprintln!(
                    "{:<9} {:<6} {:>3} {:>8.0} {:>8.0} {:>8.0} {:>8.0} {:>8.0} {:>7} {:>5}  {:?}",
                    format!("{answers:?}").to_lowercase(),
                    run.mode,
                    repeat,
                    run.mb_per_sec,
                    run.p50_ms,
                    run.p90_ms,
                    run.p99_ms,
                    run.max_ms,
                    run.lookups,
                    run.vips_used,
                    run.connections_per_vip
                );
                writeln!(file, "{}", serde_json::to_string(&run).unwrap()).unwrap();
            }
        }
    }
}
