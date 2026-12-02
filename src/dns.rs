//! Host name resolution for the transport: the system resolver on every new connection (the
//! default), or a rotating per-host address pool ([`DnsMode::Pool`]) that spreads new
//! connections across every address a host has answered with
//!
//! A store such as S3 answers each lookup with a few of its many front-end addresses, and a
//! connection tries the addresses of one answer in order, so connections opened close together
//! land on the same few front ends. The pool keeps the distinct addresses of a host's recent
//! answers (up to [`DnsPoolConfig::max_addrs`]), looks the host up again when its answer
//! expires, starts each new connection one address further round the pool, and skips an
//! address that answered `5xx` or stalled a body for [`DnsPoolConfig::cooldown`]. Connections
//! already open stay where they are; [`crate::TransportConfig::max_connection_age`] moves a
//! long-lived transport onto fresh connections

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::future::join_all;
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};
use tokio::time::Instant;

/// The shortest time an answer is used before the host is looked up again, whatever its TTL
pub const MIN_REFRESH: Duration = Duration::from_secs(1);

/// Addresses of each family handed to one connection attempt: the first is the one the
/// rotation picked and the rest are fallbacks should it refuse. Kept short because the connect
/// timeout is split evenly across the addresses of a family
const ATTEMPT_ADDRS: usize = 3;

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

/// The system resolver (`getaddrinfo` on a blocking thread): it honors `/etc/hosts` and the
/// system's DNS settings, but reports no TTL, so the pool refreshes every
/// [`DnsPoolConfig::refresh`]
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemLookup;

impl HostLookup for SystemLookup {
    fn lookup(&self, host: &str) -> LookupFuture {
        let host = host.to_string();
        Box::pin(async move {
            let addrs = tokio::net::lookup_host((host.as_str(), 0)).await?.collect();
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
    /// shorten it, never below [`MIN_REFRESH`]); lookups happen only when a connection opens
    pub refresh: Duration,
    /// How long an address missing from every answer since stays in the pool
    pub retain: Duration,
    /// How long new connections skip an address after it answered `5xx` or stalled a body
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

    /// Skips `addr` for new connections for the cooldown, in every host listing it
    pub(crate) fn penalize(&self, addr: SocketAddr) {
        let until = Instant::now() + self.inner.config.cooldown;
        for host in self.hosts().values_mut() {
            host.penalize(addr, until);
        }
    }

    /// The addresses the next connection to `host` tries, looking the host up first when it
    /// has no addresses yet or its answer expired
    ///
    /// One connection at a time looks a host up: the first connections to a new host wait
    /// for its answer, and once a host has addresses the others use them while one refreshes
    async fn addrs_for(&self, host: String) -> io::Result<Vec<SocketAddr>> {
        let next = {
            let mut hosts = self.hosts();
            let now = Instant::now();
            let addrs = hosts
                .entry(host.clone())
                .or_insert_with(|| HostAddrs::new(now));
            if addrs.entries.is_empty() {
                Next::Wait(addrs.gate.clone())
            } else if now < addrs.refresh_at {
                Next::Pick(addrs.pick(now))
            } else {
                match addrs.gate.clone().try_lock_owned() {
                    Ok(gate) => Next::Refresh(gate),
                    Err(_) => Next::Pick(addrs.pick(now)),
                }
            }
        };
        // held until the answer is merged, and released if this connection is dropped first
        let _gate = match next {
            Next::Pick(addrs) => return Ok(addrs),
            Next::Refresh(gate) => gate,
            Next::Wait(gate) => {
                let gate = gate.lock_owned().await;
                let mut hosts = self.hosts();
                // the connection that held the gate before may have filled the pool
                if let Some(addrs) = hosts.get_mut(&host)
                    && !addrs.entries.is_empty()
                {
                    return Ok(addrs.pick(Instant::now()));
                }
                gate
            }
        };
        let answer = self.look_up(&host).await;
        let mut hosts = self.hosts();
        let now = Instant::now();
        let addrs = hosts
            .entry(host.clone())
            .or_insert_with(|| HostAddrs::new(now));
        match answer {
            Ok(answer) => {
                addrs.merge(&answer, now, &self.inner.config);
                Ok(addrs.pick(now))
            }
            // a failed lookup keeps the addresses that worked until one succeeds
            Err(_) if !addrs.entries.is_empty() => {
                addrs.refresh_at = now + MIN_REFRESH;
                Ok(addrs.pick(now))
            }
            Err(error) => Err(error),
        }
    }

    /// Runs [`DnsPoolConfig::lookups`] lookups of `host` together and joins their answers: the
    /// addresses in order with the first answer's leading, and the shortest TTL; fails only
    /// when no lookup found an address
    async fn look_up(&self, host: &str) -> io::Result<Answer> {
        let lookups = (0..self.inner.config.lookups.get()).map(|_| self.inner.lookup.lookup(host));
        let mut joined = Answer {
            addrs: Vec::new(),
            ttl: None,
        };
        let mut failure = None;
        for answer in join_all(lookups).await {
            match answer {
                Ok(answer) if !answer.addrs.is_empty() => {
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
            return Err(failure.unwrap_or_else(|| no_addresses(host)));
        }
        Ok(joined)
    }
}

/// What a connection does next for a host's addresses
enum Next {
    /// Use these
    Pick(Vec<SocketAddr>),
    /// Refresh the host's addresses holding its gate
    Refresh(OwnedMutexGuard<()>),
    /// Wait for the gate, since the host has no addresses yet
    Wait(Arc<AsyncMutex<()>>),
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
    /// Held by the one connection looking the host up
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

impl HostAddrs {
    fn new(now: Instant) -> Self {
        Self {
            entries: Vec::new(),
            cursor: 0,
            answers: 0,
            prefer_v6: false,
            refresh_at: now,
            gate: Arc::new(AsyncMutex::new(())),
        }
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

    /// The addresses for the next connection: up to [`ATTEMPT_ADDRS`] of the preferred family
    /// starting at the rotation's next one, then up to as many of the other family, skipping
    /// cooling addresses unless every one is cooling
    fn pick(&mut self, now: Instant) -> Vec<SocketAddr> {
        let live = |entry: &&Entry| entry.cooling_until.is_none_or(|until| until <= now);
        let all_cooling = !self.entries.iter().any(|entry| live(&entry));
        let usable = |entry: &&Entry| all_cooling || live(entry);
        let (v6, v4): (Vec<SocketAddr>, Vec<SocketAddr>) = self
            .entries
            .iter()
            .filter(usable)
            .map(|entry| entry.addr)
            .partition(SocketAddr::is_ipv6);
        let (first, second) = if self.prefer_v6 && !v6.is_empty() || v4.is_empty() {
            (v6, v4)
        } else {
            (v4, v6)
        };
        let turn = self.cursor;
        self.cursor = self.cursor.wrapping_add(1);
        let mut picked = rotated(&first, turn);
        picked.extend(rotated(&second, turn));
        picked
    }
}

/// Up to [`ATTEMPT_ADDRS`] of `addrs` in ring order from `turn`
fn rotated(addrs: &[SocketAddr], turn: usize) -> Vec<SocketAddr> {
    if addrs.is_empty() {
        return Vec::new();
    }
    let start = turn % addrs.len();
    addrs
        .iter()
        .cycle()
        .skip(start)
        .take(addrs.len().min(ATTEMPT_ADDRS))
        .copied()
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
    use std::sync::atomic::{AtomicUsize, Ordering};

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
        assert!(!addrs.pick(now).contains(&v4(2)));
        let later = now + Duration::from_secs(30);
        assert!(heads(&mut addrs, later, 3).contains(&v4(2)));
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

    #[tokio::test]
    async fn the_pool_looks_up_once_per_answer_and_serves_stale_addresses_when_a_refresh_fails() {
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

        // the answer is due after MIN_REFRESH; the failed refresh keeps the pool
        tokio::time::sleep(MIN_REFRESH).await;
        assert_eq!(pool.addrs_for(host()).await.unwrap(), [v4(1), v4(2)]);
        assert_eq!(lookup.lookups.load(Ordering::SeqCst), 2);
        assert!(pool.hosts()[&host()].gate.try_lock().is_ok());

        tokio::time::sleep(MIN_REFRESH).await;
        let refreshed = pool.addrs_for(host()).await.unwrap();
        assert_eq!(lookup.lookups.load(Ordering::SeqCst), 3);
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

    #[tokio::test]
    async fn a_refresh_dropped_mid_lookup_lets_the_next_connection_refresh() {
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
        let lookup = Arc::new(Hangs(AtomicUsize::new(0)));
        let pool = AddrPool::new(lookup.clone(), one_lookup());
        let host = || "bucket.example".to_string();
        pool.addrs_for(host()).await.unwrap();
        tokio::time::sleep(MIN_REFRESH).await;
        let refresh = pool.addrs_for(host());
        assert!(
            tokio::time::timeout(Duration::from_millis(20), refresh)
                .await
                .is_err()
        );
        assert!(pool.hosts()[&host()].gate.try_lock().is_ok());
        // the next connection claims the refresh again instead of waiting on a flag left set
        let again = pool.addrs_for(host());
        assert!(
            tokio::time::timeout(Duration::from_millis(20), again)
                .await
                .is_err()
        );
        assert_eq!(lookup.0.load(Ordering::SeqCst), 3);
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
