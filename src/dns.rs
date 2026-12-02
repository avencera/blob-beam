//! Host name resolution for the transport: the system resolver on every new connection (the
//! default), or a rotating per-host address pool ([`DnsMode::Pool`]) that spreads new
//! connections across every address a host has answered with
//!
//! A store such as S3 answers each lookup with a few of its many front-end addresses, and a
//! connection tries the addresses of one answer in order, so connections opened close together
//! land on the same few front ends. The pool keeps the distinct addresses of a host's recent
//! answers (up to [`DnsPoolConfig::max_addrs`]), looks the host up again when its answer
//! expires, starts each new connection one address further round the pool, and puts an
//! address that answered `5xx` or stalled a body last for [`DnsPoolConfig::cooldown`]. Connections
//! already open stay where they are, including one whose peer answered `5xx` (S3's `503
//! SlowDown` throttles a key prefix, not a front end, so dropping the connection would only
//! add handshakes); [`crate::TransportConfig::max_connection_age`] moves a long-lived transport
//! onto fresh connections
//!
//! The pool rotates the addresses reqwest connects to directly: through an HTTP proxy, that is
//! the proxy host's addresses

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::StreamExt;
use futures::stream::FuturesUnordered;
use tokio::sync::{Mutex as AsyncMutex, Semaphore};
use tokio::time::Instant;

/// The shortest time an answer is used before the host is looked up again, whatever its TTL
pub const MIN_REFRESH: Duration = Duration::from_secs(1);

/// Addresses of each family handed to one connection attempt: the first is the one the
/// rotation picked and the rest are fallbacks should it refuse. Kept short because the connect
/// timeout is split evenly across the addresses of a family
const ATTEMPT_ADDRS: usize = 3;

/// The longest one round of lookups runs
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(10);

/// How much longer a round of lookups waits for the rest once one has answered
const LOOKUP_GRACE: Duration = Duration::from_millis(250);

/// System lookups running at once at most: each takes a thread until `getaddrinfo` returns,
/// even after its round has timed out
const MAX_SYSTEM_LOOKUPS: usize = 64;

static SYSTEM_LOOKUPS: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(MAX_SYSTEM_LOOKUPS)));

/// Hosts the pool keeps at most; past it, hosts unused for the retain time leave, then the
/// least recently used, except hosts with a lookup running or connections waiting on one
const MAX_HOSTS: usize = 256;

/// The future a [`HostLookup`] returns
pub type LookupFuture = Pin<Box<dyn Future<Output = io::Result<Answer>> + Send>>;

/// One lookup's answer for a host
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Answer {
    /// The addresses in the resolver's order; port `0` takes the URL's port (or the scheme's),
    /// any other port is used when the URL names none
    pub addrs: Vec<SocketAddr>,
    /// How long the answer may be used, when the resolver says; the pool looks the host up
    /// again after `ttl`, clamped to [`MIN_REFRESH`] and [`DnsPoolConfig::refresh`]
    pub ttl: Option<Duration>,
}

/// Looks host names up for the transport
///
/// [`SystemLookup`] is the system resolver. Another one, such as a DNS client that reports
/// TTLs or a fixed table in a test, plugs in through [`crate::Transport::with_lookup`]
pub trait HostLookup: Send + Sync {
    /// Looks `host` up
    fn lookup(&self, host: &str) -> LookupFuture;
}

/// The system resolver (`getaddrinfo` on a thread of its own): it honors `/etc/hosts` and the
/// system's DNS settings, but reports no TTL, so the pool refreshes every
/// [`DnsPoolConfig::refresh`]
///
/// The thread is not one of Tokio's blocking pool, whose threads a runtime waits for when it
/// shuts down, so a stalled lookup behind a background refresh never holds up process exit.
/// At most 64 run at once across the process; a lookup past that waits for one to return
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemLookup;

impl HostLookup for SystemLookup {
    fn lookup(&self, host: &str) -> LookupFuture {
        let host = host.to_string();
        Box::pin(async move {
            let slot = SYSTEM_LOOKUPS
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| io::Error::other("the system lookup limit closed"))?;
            let (send, answer) = tokio::sync::oneshot::channel();
            std::thread::Builder::new()
                .name("blob-beam-dns".to_string())
                .spawn(move || {
                    // held until getaddrinfo returns, not just until the round gives up
                    let _slot = slot;
                    let addrs = (host.as_str(), 0)
                        .to_socket_addrs()
                        .map(Iterator::collect::<Vec<_>>);
                    let _ = send.send(addrs);
                })?;
            let addrs = answer
                .await
                .map_err(|_| io::Error::other("the lookup thread ended without an answer"))??;
            Ok(Answer { addrs, ttl: None })
        })
    }
}

/// How the transport turns host names into addresses
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DnsMode {
    /// Look the host up for every new connection and try its addresses in the order given
    #[default]
    System,
    /// Keep a rotating pool of each host's addresses
    Pool(DnsPoolConfig),
}

/// Settings of [`DnsMode::Pool`]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DnsPoolConfig {
    /// The most distinct addresses kept per host; when a new one arrives on a full pool, the
    /// address seen longest ago leaves
    pub max_addrs: NonZeroUsize,
    /// The longest an answer is used before the host is looked up again (an answer's TTL can
    /// shorten it, never below [`MIN_REFRESH`]); the lookup starts when a connection opens
    /// after that and runs in the background while connections use the pool
    pub refresh: Duration,
    /// How long an address missing from every answer since stays in the pool, and how long an
    /// unused host stays once the pool holds 256 hosts
    pub retain: Duration,
    /// How long an address goes last in new connections' attempts to a host after it answered
    /// that host `5xx` or stalled a body
    pub cooldown: Duration,
    /// Lookups per refresh, run together and merged: a resolver that answers each query with
    /// a different subset of the host's addresses fills the pool faster, and one that answers
    /// from a cache costs a few extra queries
    pub lookups: NonZeroUsize,
}

impl Default for DnsPoolConfig {
    fn default() -> Self {
        Self {
            max_addrs: NonZeroUsize::new(32).expect("non-zero"),
            refresh: Duration::from_secs(10),
            retain: Duration::from_secs(300),
            cooldown: Duration::from_secs(30),
            lookups: NonZeroUsize::new(4).expect("non-zero"),
        }
    }
}

/// Resolves through a custom [`HostLookup`] the way the system resolver does: one lookup per
/// connection, addresses in the order given
pub(crate) struct LookupResolver(pub(crate) Arc<dyn HostLookup>);

impl reqwest::dns::Resolve for LookupResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let lookup = self.0.lookup(name.as_str());
        let host = name.as_str().to_string();
        Box::pin(async move {
            let answer = lookup.await?;
            if answer.addrs.is_empty() {
                return Err(no_addresses(&host).into());
            }
            let addrs: reqwest::dns::Addrs = Box::new(answer.addrs.into_iter());
            Ok(addrs)
        })
    }
}

fn no_addresses(host: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::NotFound,
        format!("{host} resolved to no addresses"),
    )
}

/// The rotating per-host address pool of [`DnsMode::Pool`]; clones share the pool
#[derive(Clone)]
pub(crate) struct AddrPool {
    inner: Arc<PoolInner>,
}

struct PoolInner {
    lookup: Arc<dyn HostLookup>,
    config: DnsPoolConfig,
    hosts: Mutex<HashMap<String, HostAddrs>>,
}

impl AddrPool {
    pub(crate) fn new(lookup: Arc<dyn HostLookup>, config: DnsPoolConfig) -> Self {
        Self {
            inner: Arc::new(PoolInner {
                lookup,
                config,
                hosts: Mutex::new(HashMap::new()),
            }),
        }
    }

    fn hosts(&self) -> MutexGuard<'_, HashMap<String, HostAddrs>> {
        // every update leaves the map consistent, so a panic elsewhere cannot poison it
        self.inner
            .hosts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Puts `addr` last in new connections to `host` for the cooldown
    ///
    /// Only `host`'s pool changes: hosts sharing front ends (virtual-hosted buckets) answer
    /// for their own requests, and through a proxy `addr` is the proxy's, which no target
    /// host's pool holds
    pub(crate) fn penalize(&self, host: &str, addr: SocketAddr) {
        let until = Instant::now() + self.inner.config.cooldown;
        if let Some(addrs) = self.hosts().get_mut(host) {
            addrs.penalize(addr, until);
        }
    }

    /// The addresses the next connection to `host` tries
    ///
    /// A host with addresses answers at once; when its answer has expired, one background task
    /// looks it up again meanwhile, so a slow resolver never holds up a connection that has
    /// addresses to use. The first connections to a new host wait for one round of lookups,
    /// and when that round fails they all get its error rather than each running another
    async fn addrs_for(&self, host: String) -> io::Result<Vec<SocketAddr>> {
        let gate = {
            let mut hosts = self.hosts();
            let now = Instant::now();
            let addrs = self.host_entry(&mut hosts, &host, now);
            addrs.last_used = now;
            if !addrs.entries.is_empty() {
                if now >= addrs.refresh_at
                    && let Ok(gate) = addrs.gate.clone().try_lock_owned()
                {
                    let pool = self.clone();
                    let host = host.clone();
                    tokio::spawn(async move {
                        let _gate = gate;
                        let _ = pool.refresh(&host).await;
                    });
                }
                return Ok(addrs.pick(now));
            }
            (addrs.gate.clone(), addrs.rounds)
        };
        let (gate, rounds_before) = gate;
        // held through the lookup, and released if this connection is dropped first
        let _gate = gate.lock_owned().await;
        {
            let mut hosts = self.hosts();
            if let Some(addrs) = hosts.get_mut(&host) {
                if !addrs.entries.is_empty() {
                    return Ok(addrs.pick(Instant::now()));
                }
                // a round ended while this connection waited and found nothing
                if let Some(failure) = &addrs.failure
                    && addrs.rounds > rounds_before
                {
                    return Err(failure.error());
                }
            }
        }
        self.refresh(&host).await?;
        let mut hosts = self.hosts();
        let now = Instant::now();
        Ok(self.host_entry(&mut hosts, &host, now).pick(now))
    }

    /// `host`'s entry, added if missing; adding one to a full map first drops idle hosts unused
    /// for the retain time, then the least recently used idle host
    ///
    /// A host with a lookup running or connections waiting on one is not idle and stays, so
    /// that round's answer or failure lands on the entry its connections wait on rather than on
    /// a newer one
    fn host_entry<'a>(
        &self,
        hosts: &'a mut HashMap<String, HostAddrs>,
        host: &str,
        now: Instant,
    ) -> &'a mut HostAddrs {
        if !hosts.contains_key(host) && hosts.len() >= MAX_HOSTS {
            let retain = self.inner.config.retain;
            hosts.retain(|_, addrs| !addrs.idle() || now.duration_since(addrs.last_used) <= retain);
            // busy hosts can push the map past the limit, so it may take several to get back
            while hosts.len() >= MAX_HOSTS
                && let Some(idle) = hosts
                    .iter()
                    .filter(|(_, addrs)| addrs.idle())
                    .min_by_key(|(_, addrs)| addrs.last_used)
                    .map(|(name, _)| name.clone())
            {
                hosts.remove(&idle);
            }
        }
        hosts
            .entry(host.to_string())
            .or_insert_with(|| HostAddrs::new(now))
    }

    /// Looks `host` up and merges the answer, or records the failure; a failed lookup keeps
    /// the addresses already pooled and tries again after [`MIN_REFRESH`]
    async fn refresh(&self, host: &str) -> io::Result<()> {
        let answer = self.look_up(host).await;
        let mut hosts = self.hosts();
        let now = Instant::now();
        let addrs = self.host_entry(&mut hosts, host, now);
        addrs.rounds += 1;
        match answer {
            Ok(answer) => {
                addrs.merge(&answer, now, &self.inner.config);
                addrs.failure = None;
                Ok(())
            }
            Err(error) => {
                addrs.refresh_at = now + MIN_REFRESH;
                addrs.failure = Some(Failure {
                    kind: error.kind(),
                    message: error.to_string(),
                });
                Err(error)
            }
        }
    }

    /// Runs [`DnsPoolConfig::lookups`] lookups of `host` together and joins their answers in
    /// the order they arrive, with the shortest TTL. Once one answer has addresses, the rest
    /// get [`LOOKUP_GRACE`] more; the round ends after [`LOOKUP_TIMEOUT`] whatever is left, and
    /// fails only when no answer had an address
    async fn look_up(&self, host: &str) -> io::Result<Answer> {
        let mut pending: FuturesUnordered<LookupFuture> = (0..self.inner.config.lookups.get())
            .map(|_| self.inner.lookup.lookup(host))
            .collect();
        let mut deadline = Instant::now() + LOOKUP_TIMEOUT;
        let mut joined = Answer {
            addrs: Vec::new(),
            ttl: None,
        };
        let mut failure = None;
        while let Ok(Some(answer)) = tokio::time::timeout_at(deadline, pending.next()).await {
            match answer {
                Ok(answer) if !answer.addrs.is_empty() => {
                    if joined.addrs.is_empty() {
                        deadline = deadline.min(Instant::now() + LOOKUP_GRACE);
                    }
                    joined.addrs.extend(answer.addrs);
                    joined.ttl = match (joined.ttl, answer.ttl) {
                        (Some(a), Some(b)) => Some(a.min(b)),
                        (a, b) => a.or(b),
                    };
                }
                Ok(_) => failure = failure.or_else(|| Some(no_addresses(host))),
                Err(error) => failure = failure.or(Some(error)),
            }
        }
        if joined.addrs.is_empty() {
            return Err(failure.unwrap_or_else(|| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("looking up {host} took over {LOOKUP_TIMEOUT:?}"),
                )
            }));
        }
        Ok(joined)
    }
}

/// A host's latest failed lookup, handed to the connections that waited on it
#[derive(Debug)]
struct Failure {
    kind: io::ErrorKind,
    message: String,
}

impl Failure {
    fn error(&self) -> io::Error {
        io::Error::new(self.kind, self.message.clone())
    }
}

impl reqwest::dns::Resolve for AddrPool {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let pool = self.clone();
        let host = name.as_str().to_string();
        Box::pin(async move {
            let addrs: reqwest::dns::Addrs = Box::new(pool.addrs_for(host).await?.into_iter());
            Ok(addrs)
        })
    }
}

/// One host's pooled addresses
#[derive(Debug)]
struct HostAddrs {
    entries: Vec<Entry>,
    /// Counts the connections picked, so each one starts one address further round the pool
    cursor: usize,
    /// Answers merged so far, which orders entries by how recently they were seen
    answers: u64,
    /// Whether the latest answer listed an IPv6 address first, as the system's address
    /// selection does when IPv6 is preferred
    prefer_v6: bool,
    refresh_at: Instant,
    last_used: Instant,
    /// Rounds of lookups ended, so a waiting connection can tell one ended meanwhile
    rounds: u64,
    failure: Option<Failure>,
    /// Held by the one task looking the host up, and cloned by connections waiting on it
    gate: Arc<AsyncMutex<()>>,
}

#[derive(Debug)]
struct Entry {
    addr: SocketAddr,
    /// The answer that last listed it
    seen_in: u64,
    last_seen: Instant,
    cooling_until: Option<Instant>,
}

impl Entry {
    fn live(&self, now: Instant) -> bool {
        self.cooling_until.is_none_or(|until| until <= now)
    }
}

impl HostAddrs {
    fn new(now: Instant) -> Self {
        Self {
            entries: Vec::new(),
            cursor: 0,
            answers: 0,
            prefer_v6: false,
            refresh_at: now,
            last_used: now,
            rounds: 0,
            failure: None,
            gate: Arc::new(AsyncMutex::new(())),
        }
    }

    /// Whether no lookup runs and no connection waits on one
    fn idle(&self) -> bool {
        Arc::strong_count(&self.gate) == 1
    }

    /// Adds `answer` (which is not empty), drops addresses unseen for longer than the retain
    /// time and then the longest unseen beyond the size limit, and schedules the next refresh
    fn merge(&mut self, answer: &Answer, now: Instant, config: &DnsPoolConfig) {
        self.answers += 1;
        let mut fresh = 0;
        for addr in &answer.addrs {
            if fresh == config.max_addrs.get() {
                break;
            }
            match self.entries.iter_mut().find(|entry| entry.addr == *addr) {
                Some(entry) if entry.seen_in == self.answers => continue,
                Some(entry) => {
                    entry.seen_in = self.answers;
                    entry.last_seen = now;
                }
                None => self.entries.push(Entry {
                    addr: *addr,
                    seen_in: self.answers,
                    last_seen: now,
                    cooling_until: None,
                }),
            }
            fresh += 1;
        }
        self.entries.retain(|entry| {
            entry.seen_in == self.answers || now.duration_since(entry.last_seen) <= config.retain
        });
        while self.entries.len() > config.max_addrs.get() {
            // the latest answer was cut to the limit, so an older entry is always there
            let oldest = self
                .entries
                .iter()
                .enumerate()
                .min_by_key(|(_, entry)| entry.seen_in)
                .map(|(index, _)| index)
                .expect("over the limit, so not empty");
            self.entries.remove(oldest);
        }
        self.prefer_v6 = answer.addrs.first().is_some_and(SocketAddr::is_ipv6);
        let ttl = answer.ttl.unwrap_or(config.refresh).min(config.refresh);
        self.refresh_at = now + ttl.max(MIN_REFRESH);
    }

    fn penalize(&mut self, addr: SocketAddr, until: Instant) {
        for entry in &mut self.entries {
            // a lookup's port 0 means whatever port the connection used
            let port_matches = entry.addr.port() == 0 || entry.addr.port() == addr.port();
            if entry.addr.ip() == addr.ip() && port_matches {
                entry.cooling_until = Some(until);
            }
        }
    }

    /// The addresses for the next connection: the leading family's, then the other's (a
    /// family with a usable address leads, the latest answer's first family when both have
    /// one); see [`HostAddrs::family`] for the addresses of each
    fn pick(&mut self, now: Instant) -> Vec<SocketAddr> {
        let turn = self.cursor;
        self.cursor = self.cursor.wrapping_add(1);
        let (v6, v6_live) = self.family(true, turn, now);
        let (v4, v4_live) = self.family(false, turn, now);
        let v6_leads = if v6_live == v4_live {
            self.prefer_v6 && !v6.is_empty() || v4.is_empty()
        } else {
            v6_live
        };
        if v6_leads {
            v6.into_iter().chain(v4).collect()
        } else {
            v4.into_iter().chain(v6).collect()
        }
    }

    /// Up to [`ATTEMPT_ADDRS`] addresses of one family for the connection on `turn`, and
    /// whether any is usable: the usable ones in ring order from the turn, then the cooling
    /// ones in ring order as a last resort, with the last slot going to an address from the
    /// latest answer when none was picked (a usable one, else a cooling one: after a failover
    /// the pool still holds addresses DNS no longer lists, which may be down)
    fn family(&self, v6: bool, turn: usize, now: Instant) -> (Vec<SocketAddr>, bool) {
        let (live, cooling): (Vec<&Entry>, Vec<&Entry>) = self
            .entries
            .iter()
            .filter(|entry| entry.addr.is_ipv6() == v6)
            .partition(|entry| entry.live(now));
        let mut picked = rotated(&live, turn);
        picked.extend(rotated(&cooling, turn));
        picked.truncate(ATTEMPT_ADDRS);
        let latest = |entry: &&Entry| entry.seen_in == self.answers;
        if !picked.iter().any(latest) {
            let usable: Vec<&Entry> = live.iter().copied().filter(latest).collect();
            let resting: Vec<&Entry> = cooling.iter().copied().filter(latest).collect();
            let fresh = rotated(&usable, turn)
                .first()
                .or(rotated(&resting, turn).first())
                .copied();
            if let Some(fresh) = fresh {
                if picked.len() == ATTEMPT_ADDRS {
                    picked.pop();
                }
                picked.push(fresh);
            }
        }
        let addrs = picked.into_iter().map(|entry| entry.addr).collect();
        (addrs, !live.is_empty())
    }
}

/// Up to [`ATTEMPT_ADDRS`] of `items` in ring order from `turn`
fn rotated<T: Copy>(items: &[T], turn: usize) -> Vec<T> {
    if items.is_empty() {
        return Vec::new();
    }
    let start = turn % items.len();
    items
        .iter()
        .cycle()
        .skip(start)
        .take(items.len().min(ATTEMPT_ADDRS))
        .copied()
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::FutureExt;
    use futures::future::join_all;

    use super::*;

    fn v4(last: u8) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, last)), 0)
    }

    fn v6(last: u16) -> SocketAddr {
        SocketAddr::new(IpAddr::V6(Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, last)), 0)
    }

    fn answer(addrs: &[SocketAddr], ttl: Option<Duration>) -> Answer {
        Answer {
            addrs: addrs.to_vec(),
            ttl,
        }
    }

    fn config(max_addrs: usize) -> DnsPoolConfig {
        DnsPoolConfig {
            max_addrs: NonZeroUsize::new(max_addrs).unwrap(),
            ..DnsPoolConfig::default()
        }
    }

    fn one_lookup() -> DnsPoolConfig {
        DnsPoolConfig {
            lookups: NonZeroUsize::new(1).unwrap(),
            ..DnsPoolConfig::default()
        }
    }

    /// The first address of each of `n` picks
    fn heads(addrs: &mut HostAddrs, now: Instant, n: usize) -> Vec<SocketAddr> {
        (0..n).map(|_| addrs.pick(now)[0]).collect()
    }

    #[test]
    fn new_connections_start_round_robin_across_the_pool() {
        let now = Instant::now();
        let mut addrs = HostAddrs::new(now);
        addrs.merge(
            &answer(&[v4(1), v4(2), v4(3), v4(4)], None),
            now,
            &config(32),
        );
        assert_eq!(
            heads(&mut addrs, now, 8),
            [v4(1), v4(2), v4(3), v4(4), v4(1), v4(2), v4(3), v4(4)]
        );
        // each attempt carries fallbacks that follow the picked address round the ring
        assert_eq!(addrs.pick(now), [v4(1), v4(2), v4(3)]);
        assert_eq!(addrs.pick(now), [v4(2), v4(3), v4(4)]);
        assert_eq!(addrs.pick(now), [v4(3), v4(4), v4(1)]);
    }

    #[test]
    fn answers_accumulate_up_to_the_limit_dropping_the_longest_unseen() {
        let now = Instant::now();
        let mut addrs = HostAddrs::new(now);
        let config = config(4);
        addrs.merge(&answer(&[v4(1), v4(2)], None), now, &config);
        addrs.merge(&answer(&[v4(3), v4(2)], None), now, &config);
        addrs.merge(&answer(&[v4(4)], None), now, &config);
        let pooled = |addrs: &HostAddrs| -> Vec<SocketAddr> {
            addrs.entries.iter().map(|entry| entry.addr).collect()
        };
        assert_eq!(pooled(&addrs), [v4(1), v4(2), v4(3), v4(4)]);
        // v4(1) was seen only in the first answer, so it leaves first
        addrs.merge(&answer(&[v4(5)], None), now, &config);
        assert_eq!(pooled(&addrs), [v4(2), v4(3), v4(4), v4(5)]);
        // an answer larger than the limit keeps its first addresses and replaces the rest
        addrs.merge(
            &answer(&[v4(6), v4(7), v4(8), v4(9), v4(10)], None),
            now,
            &config,
        );
        assert_eq!(pooled(&addrs), [v4(6), v4(7), v4(8), v4(9)]);
        // addresses unseen for longer than the retain time leave even below the limit
        let later = now + DnsPoolConfig::default().retain + Duration::from_secs(1);
        addrs.merge(&answer(&[v4(7)], None), later, &config);
        assert_eq!(pooled(&addrs), [v4(7)]);
    }

    #[test]
    fn refresh_follows_the_ttl_within_bounds() {
        let now = Instant::now();
        let mut addrs = HostAddrs::new(now);
        let config = DnsPoolConfig {
            refresh: Duration::from_secs(10),
            ..DnsPoolConfig::default()
        };
        addrs.merge(
            &answer(&[v4(1)], Some(Duration::from_secs(4))),
            now,
            &config,
        );
        assert_eq!(addrs.refresh_at, now + Duration::from_secs(4));
        addrs.merge(
            &answer(&[v4(1)], Some(Duration::from_secs(300))),
            now,
            &config,
        );
        assert_eq!(addrs.refresh_at, now + Duration::from_secs(10));
        addrs.merge(&answer(&[v4(1)], Some(Duration::ZERO)), now, &config);
        assert_eq!(addrs.refresh_at, now + MIN_REFRESH);
        addrs.merge(&answer(&[v4(1)], None), now, &config);
        assert_eq!(addrs.refresh_at, now + Duration::from_secs(10));
    }

    #[test]
    fn the_latest_answers_first_family_leads_and_the_other_follows() {
        let now = Instant::now();
        let mut addrs = HostAddrs::new(now);
        addrs.merge(
            &answer(&[v6(1), v4(1), v6(2), v4(2)], None),
            now,
            &config(32),
        );
        assert_eq!(addrs.pick(now), [v6(1), v6(2), v4(1), v4(2)]);
        assert_eq!(addrs.pick(now), [v6(2), v6(1), v4(2), v4(1)]);
        // an IPv4-first answer flips the preference without dropping the IPv6 addresses
        addrs.merge(&answer(&[v4(3), v6(1)], None), now, &config(32));
        assert_eq!(addrs.pick(now), [v4(3), v4(1), v4(2), v6(1), v6(2)]);
    }

    #[test]
    fn a_single_address_host_always_gets_that_address() {
        let now = Instant::now();
        let mut addrs = HostAddrs::new(now);
        addrs.merge(&answer(&[v4(9)], None), now, &config(32));
        for _ in 0..3 {
            assert_eq!(addrs.pick(now), [v4(9)]);
        }
        // a cooling sole address is still used, since nothing else is left
        addrs.penalize(v4(9), now + Duration::from_secs(30));
        assert_eq!(addrs.pick(now), [v4(9)]);
    }

    #[test]
    fn a_penalized_address_is_skipped_until_its_cooldown_ends() {
        let now = Instant::now();
        let mut addrs = HostAddrs::new(now);
        addrs.merge(&answer(&[v4(1), v4(2), v4(3)], None), now, &config(32));
        // the connection's real port matches a lookup's port 0
        let mut seen = v4(2);
        seen.set_port(443);
        addrs.penalize(seen, now + Duration::from_secs(30));
        assert_eq!(heads(&mut addrs, now, 4), [v4(1), v4(3), v4(1), v4(3)]);
        // it stays as the last resort of each attempt
        assert_eq!(addrs.pick(now), [v4(1), v4(3), v4(2)]);
        let later = now + Duration::from_secs(30);
        assert!(heads(&mut addrs, later, 3).contains(&v4(2)));
        // with every address cooling, new connections still go round all of them
        for last in 1..=3 {
            addrs.penalize(v4(last), later + Duration::from_secs(30));
        }
        let mut cooling = heads(&mut addrs, later, 3);
        cooling.sort();
        assert_eq!(cooling, [v4(1), v4(2), v4(3)]);
        // and when the latest answer lists only one of them, that one stays in every attempt
        // without taking the lead every time
        addrs.merge(&answer(&[v4(3)], None), later, &config(32));
        addrs.penalize(v4(3), later + Duration::from_secs(30));
        for _ in 0..3 {
            assert!(addrs.pick(later).contains(&v4(3)));
        }
        let mut cooling = heads(&mut addrs, later, 3);
        cooling.sort();
        assert_eq!(cooling, [v4(1), v4(2), v4(3)]);
    }

    /// Answers from a queue, counting lookups
    struct Scripted {
        answers: Mutex<VecDeque<io::Result<Answer>>>,
        lookups: AtomicUsize,
    }

    impl HostLookup for Scripted {
        fn lookup(&self, _host: &str) -> LookupFuture {
            self.lookups.fetch_add(1, Ordering::SeqCst);
            let next = self.answers.lock().unwrap().pop_front();
            Box::pin(async move { next.expect("an answer left") })
        }
    }

    /// Lets spawned refreshes run up to their next wait: paused time moves on to this sleep's
    /// end only once every task is waiting
    async fn settle() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn expired_answers_refresh_in_the_background_and_a_failed_refresh_keeps_the_pool() {
        let lookup = Arc::new(Scripted {
            answers: Mutex::new(VecDeque::from([
                Ok(answer(&[v4(1), v4(2)], Some(Duration::ZERO))),
                Err(io::Error::other("resolver down")),
                Ok(answer(&[v4(3)], None)),
            ])),
            lookups: AtomicUsize::new(0),
        });
        let pool = AddrPool::new(lookup.clone(), one_lookup());
        let host = || "bucket.example".to_string();
        assert_eq!(pool.addrs_for(host()).await.unwrap(), [v4(1), v4(2)]);
        assert_eq!(pool.addrs_for(host()).await.unwrap(), [v4(2), v4(1)]);
        assert_eq!(lookup.lookups.load(Ordering::SeqCst), 1);

        // the answer is due after MIN_REFRESH: the connection gets the pool at once and the
        // failed refresh behind it keeps the pool
        tokio::time::sleep(MIN_REFRESH).await;
        assert_eq!(pool.addrs_for(host()).await.unwrap(), [v4(1), v4(2)]);
        settle().await;
        assert_eq!(lookup.lookups.load(Ordering::SeqCst), 2);
        assert_eq!(pool.addrs_for(host()).await.unwrap(), [v4(2), v4(1)]);
        assert_eq!(lookup.lookups.load(Ordering::SeqCst), 2);

        tokio::time::sleep(MIN_REFRESH).await;
        pool.addrs_for(host()).await.unwrap();
        settle().await;
        assert_eq!(lookup.lookups.load(Ordering::SeqCst), 3);
        let refreshed = pool.addrs_for(host()).await.unwrap();
        assert_eq!(refreshed.len(), 3);
        assert!(refreshed.contains(&v4(3)));

        // a host whose first lookup fails has nothing to fall back on
        let empty = AddrPool::new(
            Arc::new(Scripted {
                answers: Mutex::new(VecDeque::from([Ok(answer(&[], None))])),
                lookups: AtomicUsize::new(0),
            }),
            one_lookup(),
        );
        let error = empty.addrs_for(host()).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
    }

    /// Answers the first lookup, then never answers
    struct Hangs(AtomicUsize);

    impl HostLookup for Hangs {
        fn lookup(&self, _host: &str) -> LookupFuture {
            if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                Box::pin(async { Ok(answer(&[v4(1)], Some(Duration::ZERO))) })
            } else {
                Box::pin(std::future::pending())
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_stalled_refresh_never_holds_up_connections_and_ends_at_the_lookup_timeout() {
        let lookup = Arc::new(Hangs(AtomicUsize::new(0)));
        let pool = AddrPool::new(lookup.clone(), one_lookup());
        let host = || "bucket.example".to_string();
        pool.addrs_for(host()).await.unwrap();
        tokio::time::sleep(MIN_REFRESH).await;
        for _ in 0..5 {
            let addrs = pool.addrs_for(host()).now_or_never();
            assert_eq!(addrs.unwrap().unwrap(), [v4(1)]);
            settle().await;
        }
        // one refresh runs for all of them
        assert_eq!(lookup.0.load(Ordering::SeqCst), 2);
        tokio::time::sleep(LOOKUP_TIMEOUT).await;
        settle().await;
        let failure = pool.hosts()[&host()]
            .failure
            .as_ref()
            .map(|failure| failure.kind);
        assert_eq!(failure, Some(io::ErrorKind::TimedOut));
        tokio::time::sleep(MIN_REFRESH).await;
        assert_eq!(pool.addrs_for(host()).await.unwrap(), [v4(1)]);
        settle().await;
        assert_eq!(lookup.0.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn connections_waiting_on_a_failed_first_lookup_share_its_error() {
        struct Down(AtomicUsize);
        impl HostLookup for Down {
            fn lookup(&self, _host: &str) -> LookupFuture {
                self.0.fetch_add(1, Ordering::SeqCst);
                Box::pin(async {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    Err(io::Error::new(io::ErrorKind::NotFound, "no such host"))
                })
            }
        }
        let lookup = Arc::new(Down(AtomicUsize::new(0)));
        let pool = AddrPool::new(lookup.clone(), one_lookup());
        let results = join_all((0..6).map(|_| pool.addrs_for("gone.example".to_string()))).await;
        for result in results {
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::NotFound);
        }
        assert_eq!(lookup.0.load(Ordering::SeqCst), 1);
        // a later connection tries again
        assert!(pool.addrs_for("gone.example".to_string()).await.is_err());
        assert_eq!(lookup.0.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_lookup_round_keeps_the_answers_that_arrive_within_the_grace() {
        struct Staggered(AtomicUsize);
        impl HostLookup for Staggered {
            fn lookup(&self, _host: &str) -> LookupFuture {
                let (delay, addr) = match self.0.fetch_add(1, Ordering::SeqCst) {
                    0 => (Duration::ZERO, v4(1)),
                    1 => (LOOKUP_GRACE / 2, v4(2)),
                    2 => (LOOKUP_GRACE * 2, v4(3)),
                    _ => return Box::pin(std::future::pending()),
                };
                Box::pin(async move {
                    tokio::time::sleep(delay).await;
                    Ok(answer(&[addr], None))
                })
            }
        }
        let pool = AddrPool::new(
            Arc::new(Staggered(AtomicUsize::new(0))),
            DnsPoolConfig::default(),
        );
        let started = Instant::now();
        let addrs = pool.addrs_for("bucket.example".to_string()).await.unwrap();
        assert_eq!(addrs, [v4(1), v4(2)]);
        assert_eq!(started.elapsed(), LOOKUP_GRACE);
    }

    #[test]
    fn every_attempt_keeps_an_address_from_the_latest_answer() {
        let now = Instant::now();
        let mut addrs = HostAddrs::new(now);
        addrs.merge(
            &answer(&[v4(1), v4(2), v4(3), v4(4)], None),
            now,
            &config(32),
        );
        // DNS moved the host to one new address; the old four stay pooled for the retain time
        addrs.merge(&answer(&[v4(5)], None), now, &config(32));
        for _ in 0..10 {
            let picked = addrs.pick(now);
            assert_eq!(picked.len(), 3);
            assert!(picked.contains(&v4(5)), "{picked:?}");
        }
        // and keep it while it cools after a 5xx, rather than only the addresses DNS dropped
        addrs.penalize(v4(5), now + Duration::from_secs(30));
        for _ in 0..4 {
            let picked = addrs.pick(now);
            assert_eq!(picked.len(), 3);
            assert_eq!(picked[2], v4(5), "{picked:?}");
        }
    }

    #[test]
    fn a_family_whose_only_address_is_cooling_goes_after_a_usable_family_and_stays_in() {
        let now = Instant::now();
        let mut addrs = HostAddrs::new(now);
        addrs.merge(&answer(&[v4(1), v6(1)], None), now, &config(32));
        assert_eq!(addrs.pick(now), [v4(1), v6(1)]);
        addrs.penalize(v4(1), now + Duration::from_secs(30));
        assert_eq!(addrs.pick(now), [v6(1), v4(1)]);
    }

    #[tokio::test]
    async fn a_penalty_applies_to_the_host_that_answered_only() {
        let pool = AddrPool::new(
            Arc::new(Rotating {
                sets: vec![vec![v4(1), v4(2)]],
                delay: Duration::ZERO,
                lookups: AtomicUsize::new(0),
            }),
            one_lookup(),
        );
        pool.addrs_for("a.example".to_string()).await.unwrap();
        pool.addrs_for("b.example".to_string()).await.unwrap();
        pool.penalize("a.example", v4(1));
        let now = Instant::now();
        let hosts = pool.hosts();
        let live = |host: &str| -> Vec<bool> {
            hosts[host]
                .entries
                .iter()
                .map(|entry| entry.live(now))
                .collect()
        };
        assert_eq!(live("a.example"), [false, true]);
        assert_eq!(live("b.example"), [true, true]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_full_host_map_drops_hosts_unused_for_the_retain_time() {
        let pool = AddrPool::new(
            Arc::new(Rotating {
                sets: vec![vec![v4(1)]],
                delay: Duration::ZERO,
                lookups: AtomicUsize::new(0),
            }),
            one_lookup(),
        );
        for index in 0..MAX_HOSTS {
            pool.addrs_for(format!("host-{index}.example"))
                .await
                .unwrap();
        }
        // a connection waiting on host-1's lookup keeps it in
        let waiting = pool.hosts()["host-1.example"].gate.clone();
        tokio::time::sleep(DnsPoolConfig::default().retain).await;
        pool.addrs_for("host-0.example".to_string()).await.unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        pool.addrs_for("new.example".to_string()).await.unwrap();
        let mut kept: Vec<String> = pool.hosts().keys().cloned().collect();
        kept.sort();
        assert_eq!(kept, ["host-0.example", "host-1.example", "new.example"]);
        drop(waiting);

        // hosts busy all at once push the map past the limit; once they are idle, the next new
        // host brings it back down, even with every host used within the retain time
        let waiting: Vec<_> = (0..MAX_HOSTS + 4)
            .map(|index| {
                let host = format!("busy-{index}.example");
                let mut hosts = pool.hosts();
                pool.host_entry(&mut hosts, &host, Instant::now())
                    .gate
                    .clone()
            })
            .collect();
        assert_eq!(pool.hosts().len(), MAX_HOSTS + 4);
        drop(waiting);
        pool.addrs_for("after.example".to_string()).await.unwrap();
        assert_eq!(pool.hosts().len(), MAX_HOSTS);
    }

    /// Answers each lookup with the next of `sets`, after `delay`
    struct Rotating {
        sets: Vec<Vec<SocketAddr>>,
        delay: Duration,
        lookups: AtomicUsize,
    }

    impl HostLookup for Rotating {
        fn lookup(&self, _host: &str) -> LookupFuture {
            let turn = self.lookups.fetch_add(1, Ordering::SeqCst);
            let addrs = self.sets[turn % self.sets.len()].clone();
            let delay = self.delay;
            Box::pin(async move {
                tokio::time::sleep(delay).await;
                Ok(answer(&addrs, None))
            })
        }
    }

    #[tokio::test]
    async fn first_connections_share_one_round_of_lookups_that_merges_every_answer() {
        let lookup = Arc::new(Rotating {
            sets: vec![
                vec![v4(1), v4(2)],
                vec![v4(3), v4(1)],
                vec![v4(4), v4(5)],
                vec![v4(2), v4(6)],
            ],
            delay: Duration::from_millis(20),
            lookups: AtomicUsize::new(0),
        });
        let pool = AddrPool::new(lookup.clone(), DnsPoolConfig::default());
        let picks = join_all((0..12).map(|_| pool.addrs_for("bucket.example".to_string()))).await;
        // twelve connections arrived together, and one of them ran the four lookups
        assert_eq!(lookup.lookups.load(Ordering::SeqCst), 4);
        let pooled: Vec<SocketAddr> = pool.hosts()["bucket.example"]
            .entries
            .iter()
            .map(|entry| entry.addr)
            .collect();
        assert_eq!(pooled, [v4(1), v4(2), v4(3), v4(4), v4(5), v4(6)]);
        // and their first addresses went twice round the six
        let mut heads: Vec<SocketAddr> = picks.into_iter().map(|pick| pick.unwrap()[0]).collect();
        heads.sort();
        let twice: Vec<SocketAddr> = (1..=6).flat_map(|last| [v4(last), v4(last)]).collect();
        assert_eq!(heads, twice);
    }
}
