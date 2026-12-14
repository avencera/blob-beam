//! `netsample`: runs any uploader or downloader as a child and samples its TCP connections with
//! `ss`, so the other tools and blob-beam are measured by the same tool-independent counter
//!
//! Every period it reads `bytes_acked` (`--direction send`, uploads) or `bytes_received`
//! (`--direction receive`, downloads) of each established connection to `--port` that the child
//! opened (connections that existed before it started are left out). A connection is active in
//! a period when that count grew. Per connection and per peer address it
//! reports the rate while active, which shows whether some S3 front ends are slower than
//! others (what an IP-rotating resolver or hedging would fix)

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use clap::{Args, ValueEnum};
use eyre::{Result, WrapErr, bail};
use serde::{Deserialize, Serialize};

use crate::stats::{RateStats, StreamStats};

/// Which way the sampled bytes go
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Direction {
    /// Bytes sent and acknowledged (`bytes_acked`), for uploads
    #[default]
    Send,
    /// Bytes received (`bytes_received`), for downloads
    Receive,
}

impl Direction {
    /// The `ss -i` field that counts this direction's bytes
    fn field(self) -> &'static str {
        match self {
            Self::Send => "bytes_acked:",
            Self::Receive => "bytes_received:",
        }
    }
}

/// `netsample` arguments
#[derive(Args, Debug)]
pub struct NetArgs {
    /// Name of this run in the results
    #[arg(long)]
    pub label: String,
    /// Flush this download filesystem before stopping the process timer
    #[arg(long)]
    pub sync_dir: Option<PathBuf>,
    /// Remote port to sample (0 for all ports on a dedicated DirectPath VM)
    #[arg(long, default_value_t = 443)]
    pub port: u16,
    /// Sampling period in milliseconds
    #[arg(long, default_value_t = 250)]
    pub interval_ms: u64,
    /// Which bytes to count
    #[arg(long, value_enum, default_value_t = Direction::Send)]
    pub direction: Direction,
    /// Where the JSON result goes
    #[arg(long)]
    pub out: PathBuf,
    /// Where the child's stdout and stderr go
    #[arg(long)]
    pub log: PathBuf,
    /// The command to run
    #[arg(last = true, required = true)]
    pub command: Vec<String>,
}

/// One connection's socket line and its bytes in the sampled direction
struct Socket {
    key: String,
    peer: String,
    bytes: u64,
}

/// Parses `ss -tinH state established` output: a socket line, then its indented info line
fn parse_ss(text: &str, direction: Direction) -> Vec<Socket> {
    let mut sockets = Vec::new();
    let mut current: Option<(String, String)> = None;
    for line in text.lines() {
        if line.starts_with(char::is_whitespace) {
            if let Some((key, peer)) = current.take() {
                let bytes = line
                    .split_whitespace()
                    .find_map(|field| field.strip_prefix(direction.field()))
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(0);
                sockets.push(Socket { key, peer, bytes });
            }
        } else {
            // Recv-Q Send-Q Local:Port Peer:Port
            let fields: Vec<&str> = line.split_whitespace().collect();
            if fields.len() >= 4 {
                let peer = fields[3]
                    .rsplit_once(':')
                    .map_or(fields[3], |(host, _)| host)
                    .trim_matches(['[', ']'])
                    .to_string();
                current = Some((format!("{} {}", fields[2], fields[3]), peer));
            }
        }
    }
    sockets
}

fn snapshot(port: u16, direction: Direction) -> Result<Vec<Socket>> {
    let filter = format!("( dport = :{port} )");
    let mut command = Command::new("ss");
    command.args(["-tinH", "state", "established"]);
    if port != 0 {
        command.arg(filter);
    }
    let output = command.output().wrap_err("running ss")?;
    if !output.status.success() {
        bail!("ss failed: {}", String::from_utf8_lossy(&output.stderr));
    }
    Ok(parse_ss(
        &String::from_utf8_lossy(&output.stdout),
        direction,
    ))
}

#[derive(Default)]
struct Conn {
    peer: String,
    bytes: u64,
    /// Seconds between this connection's samples in which its bytes grew
    active_secs: f64,
}

/// One peer address's share of the run
#[derive(Debug, Serialize)]
pub struct PeerStats {
    peer: String,
    connections: usize,
    bytes: u64,
    /// Bytes over the periods its connections were active, per connection
    mb_per_sec_active: f64,
}

/// What `netsample` measured
#[derive(Debug, Serialize)]
pub struct NetResult {
    sync_dir: Option<PathBuf>,
    activity_unit: &'static str,
    label: String,
    command: Vec<String>,
    pub exit_code: Option<i32>,
    wall_secs: f64,
    interval_ms: u64,
    /// Which bytes were counted
    direction: Direction,
    /// Bytes sent and acknowledged, or received, on the child's connections
    bytes: u64,
    gb_per_sec: f64,
    /// Connections the child opened
    connections: usize,
    /// Distinct peer addresses
    peers: usize,
    /// Connections whose bytes grew, every sample
    active_streams: StreamStats,
    /// Established connections of the child, every sample
    established: StreamStats,
    /// MB/s of each connection that moved at least 8 MiB, over its active periods
    per_connection_mb_per_sec: RateStats,
    /// MB/s per connection of each peer address that moved at least 64 MiB
    per_peer_mb_per_sec: RateStats,
    /// The busiest peers
    top_peers: Vec<PeerStats>,
    /// Log lines mentioning a retry (JSON result lines left out)
    retry_lines: usize,
    /// Retry lines for an HTTP `503` or `SlowDown`
    slowdown_lines: usize,
    /// `[ms, established, active, bytes moved in the period]`
    timeline: Vec<(u64, usize, usize, u64)>,
}

/// Runs the command, sampling until it exits
pub fn run(args: &NetArgs) -> Result<NetResult> {
    let before: HashSet<String> = snapshot(args.port, args.direction)?
        .into_iter()
        .map(|s| s.key)
        .collect();
    let log =
        File::create(&args.log).wrap_err_with(|| format!("creating {}", args.log.display()))?;
    let started = Instant::now();
    // its own process group, so a sampler that gives up can stop the uploader behind a wrapper
    // such as `timeout`, not just the wrapper
    let mut child = Command::new(&args.command[0])
        .args(&args.command[1..])
        .process_group(0)
        .stdin(Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log)
        .spawn()
        .wrap_err_with(|| format!("starting {:?}", args.command))?;
    let period = Duration::from_millis(args.interval_ms.max(10));
    // Kills the command's whole process group and waits, up to 10 s, until none of it is left
    fn stop_group(child: &mut std::process::Child) {
        let Ok(group) = libc::pid_t::try_from(child.id()) else {
            let _ = child.kill();
            let _ = child.wait();
            return;
        };
        // SAFETY: kill only sends a signal; a negative pid names the group the child leads
        unsafe {
            libc::kill(-group, libc::SIGKILL);
        }
        let _ = child.wait();
        let deadline = Instant::now() + Duration::from_secs(10);
        // SAFETY: signal 0 only checks whether any process of the group still exists
        while unsafe { libc::kill(-group, 0) } == 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    let mut conns: HashMap<String, Conn> = HashMap::new();
    let mut last: HashMap<String, u64> = HashMap::new();
    let mut timeline = Vec::new();
    let mut beat = (Instant::now(), 0u64);
    let mut total = 0u64;
    let mut last_sample = started;
    let status = loop {
        let tick = Instant::now();
        if let Some(status) = child.try_wait()? {
            break status;
        }
        let sockets = match snapshot(args.port, args.direction) {
            Ok(sockets) => sockets,
            Err(error) => {
                // a sampler that gives up must not leave the uploader running behind the job
                stop_group(&mut child);
                return Err(error);
            }
        };
        // rates use the time actually between samples, which `ss` can stretch past the period
        let since_last = last_sample.elapsed().as_secs_f64();
        last_sample = Instant::now();
        let mut active = 0;
        let mut established = 0;
        let mut moved = 0;
        for socket in sockets {
            if before.contains(&socket.key) {
                continue;
            }
            established += 1;
            let delta = socket
                .bytes
                .saturating_sub(last.get(&socket.key).copied().unwrap_or(0));
            last.insert(socket.key.clone(), socket.bytes);
            let conn = conns.entry(socket.key).or_default();
            conn.peer = socket.peer;
            if delta > 0 {
                active += 1;
                moved += delta;
                conn.bytes += delta;
                conn.active_secs += since_last;
            }
        }
        total += moved;
        timeline.push((
            started.elapsed().as_millis() as u64,
            established,
            active,
            moved,
        ));
        if beat.0.elapsed() >= Duration::from_secs(5) {
            eprintln!(
                "netsample {}: {:.0}s {active} active of {established} connections, {:.2} GB/s, {:.1} GiB moved",
                args.label,
                started.elapsed().as_secs_f64(),
                (total - beat.1) as f64 / 1e9 / beat.0.elapsed().as_secs_f64(),
                total as f64 / (1u64 << 30) as f64,
            );
            beat = (Instant::now(), total);
        }
        // poll for exit between samples, so the wall time is the child's to within 10 ms
        while tick.elapsed() < period {
            if child.try_wait()?.is_some() {
                break;
            }
            std::thread::sleep(
                Duration::from_millis(10).min(period.saturating_sub(tick.elapsed())),
            );
        }
    };
    if status.success()
        && let Some(path) = &args.sync_dir
        && !Command::new("sync")
            .args(["-f", "--"])
            .arg(path)
            .status()?
            .success()
    {
        bail!("download sync failed");
    }
    let wall_secs = started.elapsed().as_secs_f64();

    let per_connection: Vec<f64> = conns
        .values()
        .filter(|conn| conn.bytes >= 8 << 20 && conn.active_secs > 0.0)
        .map(|conn| conn.bytes as f64 / 1e6 / conn.active_secs)
        .collect();
    let mut peers: BTreeMap<&str, (usize, u64, f64)> = BTreeMap::new();
    for conn in conns.values() {
        let entry = peers.entry(&conn.peer).or_default();
        entry.0 += 1;
        entry.1 += conn.bytes;
        entry.2 += conn.active_secs;
    }
    let mut peer_stats: Vec<PeerStats> = peers
        .iter()
        .map(|(peer, &(connections, bytes, secs))| PeerStats {
            peer: (*peer).to_string(),
            connections,
            bytes,
            mb_per_sec_active: if secs > 0.0 {
                bytes as f64 / 1e6 / secs
            } else {
                0.0
            },
        })
        .collect();
    let per_peer: Vec<f64> = peer_stats
        .iter()
        .filter(|peer| peer.bytes >= 64 << 20)
        .map(|peer| peer.mb_per_sec_active)
        .collect();
    peer_stats.sort_by_key(|peer| std::cmp::Reverse(peer.bytes));
    peer_stats.truncate(20);

    let (mut retry_lines, mut slowdown_lines) = (0, 0);
    for line in BufReader::new(File::open(&args.log)?).lines() {
        let line = line.unwrap_or_default();
        // result documents name their retry counters; only log lines count
        if line.starts_with('{') {
            continue;
        }
        if !line.to_ascii_lowercase().contains("retry") {
            continue;
        }
        retry_lines += 1;
        // other uploaders write `HTTP 503 ...`, blob-beam `returned 503 ...`; keys may hold "503"
        if line.contains("HTTP 503") || line.contains("returned 503") || line.contains("SlowDown") {
            slowdown_lines += 1;
        }
    }
    let active: Vec<usize> = timeline.iter().map(|s| s.2).collect();
    let established: Vec<usize> = timeline.iter().map(|s| s.1).collect();
    Ok(NetResult {
        sync_dir: args.sync_dir.clone(),
        activity_unit: "tcp-connections",
        label: args.label.clone(),
        command: args.command.clone(),
        exit_code: status.code(),
        wall_secs,
        interval_ms: args.interval_ms,
        direction: args.direction,
        bytes: total,
        gb_per_sec: total as f64 / 1e9 / wall_secs,
        connections: conns.len(),
        peers: peers.len(),
        active_streams: StreamStats::of(&active),
        established: StreamStats::of(&established),
        per_connection_mb_per_sec: RateStats::of(&per_connection),
        per_peer_mb_per_sec: RateStats::of(&per_peer),
        top_peers: peer_stats,
        retry_lines,
        slowdown_lines,
        timeline,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_socket_and_info_lines() {
        let text = "0      0     10.0.0.5:51826    52.216.1.2:443\n\t cubic wscale:8,10 bytes_sent:2268 bytes_acked:2269 bytes_received:4275\n0 1234 10.0.0.5:60076 [2600:1f18::1]:443\n\t cubic bytes_acked:697265 delivered:510\n";
        let sockets = parse_ss(text, Direction::Send);
        assert_eq!(sockets.len(), 2);
        assert_eq!(sockets[0].peer, "52.216.1.2");
        assert_eq!(sockets[0].bytes, 2269);
        assert_eq!(sockets[1].peer, "2600:1f18::1");
        assert_eq!(sockets[1].bytes, 697_265);
        assert_eq!(sockets[1].key, "10.0.0.5:60076 [2600:1f18::1]:443");
        // a download counts received bytes; a socket without the field moved nothing
        let sockets = parse_ss(text, Direction::Receive);
        assert_eq!(sockets[0].bytes, 4275);
        assert_eq!(sockets[1].bytes, 0);
    }
}
