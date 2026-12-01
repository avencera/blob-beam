//! DNS for the shared client: every new connection starts at a different one of a name's
//! addresses, so parallel connections spread across a store's frontends instead of piling
//! onto the first address in a cached answer
//!
//! S3 answers each query with several frontend addresses, and a caching stub resolver hands
//! every lookup the same answer in the same order, so without this all of a download's
//! connections land on one frontend host. Answers are cached for [`REFRESH`] and looked up
//! again after that; while a lookup fails, the last answer keeps serving. An address whose
//! connection stalled goes to the back of the order for [`PENALTY`]

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use reqwest::dns::{Addrs, Name, Resolve, Resolving};

/// How long one answer is used before the name is looked up again
pub(crate) const REFRESH: Duration = Duration::from_secs(30);

/// How long an address whose connection stalled stays at the back of the order
pub(crate) const PENALTY: Duration = Duration::from_secs(60);

type LookupFuture = Pin<Box<dyn Future<Output = io::Result<Vec<SocketAddr>>> + Send>>;

/// Looks a host name up; the system resolver outside tests
type Lookup = Arc<dyn Fn(String) -> LookupFuture + Send + Sync>;

struct Answer {
    addrs: Arc<[SocketAddr]>,
    looked_up: Instant,
    /// Rotates the starting address for each connection
    next: Arc<AtomicUsize>,
}

struct Inner {
    lookup: Lookup,
    answers: Mutex<HashMap<String, Answer>>,
    /// Addresses whose connections stalled, and when
    penalized: Mutex<HashMap<IpAddr, Instant>>,
    /// One lookup per name at a time, so a burst of new connections waits for one answer
    refreshing: tokio::sync::Mutex<()>,
}

/// The spreading resolver; clones share the cache
#[derive(Clone)]
pub(crate) struct SpreadResolver {
    inner: Arc<Inner>,
}

impl fmt::Debug for SpreadResolver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpreadResolver").finish_non_exhaustive()
    }
}

impl SpreadResolver {
    /// A resolver over the system's `getaddrinfo`
    pub(crate) fn system() -> Self {
        Self::with_lookup(Arc::new(|host: String| {
            Box::pin(
                async move { Ok(tokio::net::lookup_host((host.as_str(), 0)).await?.collect()) },
            ) as LookupFuture
        }))
    }

    fn with_lookup(lookup: Lookup) -> Self {
        Self {
            inner: Arc::new(Inner {
                lookup,
                answers: Mutex::new(HashMap::new()),
                penalized: Mutex::new(HashMap::new()),
                refreshing: tokio::sync::Mutex::new(()),
            }),
        }
    }

    /// Moves `ip` to the back of the order for [`PENALTY`]
    pub(crate) fn penalize(&self, ip: IpAddr) {
        self.inner
            .penalized
            .lock()
            .expect("penalty lock")
            .insert(ip, Instant::now());
    }

    /// The cached answer for `host`, if it is fresh enough (or `stale_ok`)
    fn cached(&self, host: &str, stale_ok: bool) -> Option<(Arc<[SocketAddr]>, usize)> {
        let answers = self.inner.answers.lock().expect("answer lock");
        let answer = answers.get(host)?;
        if !stale_ok && answer.looked_up.elapsed() >= REFRESH {
            return None;
        }
        let start = answer.next.fetch_add(1, Ordering::Relaxed);
        Some((answer.addrs.clone(), start))
    }

    async fn resolve_host(&self, host: String) -> io::Result<Vec<SocketAddr>> {
        if let Some((addrs, start)) = self.cached(&host, false) {
            return Ok(self.order(&addrs, start));
        }
        let _refreshing = self.inner.refreshing.lock().await;
        // another connection may have looked it up while this one waited
        if let Some((addrs, start)) = self.cached(&host, false) {
            return Ok(self.order(&addrs, start));
        }
        match (self.inner.lookup)(host.clone()).await {
            Ok(addrs) if !addrs.is_empty() => {
                let addrs: Arc<[SocketAddr]> = addrs.into();
                let next = {
                    let mut answers = self.inner.answers.lock().expect("answer lock");
                    // the rotation carries on across refreshes rather than restarting at the
                    // first address
                    let next = answers
                        .get(&host)
                        .map(|answer| answer.next.clone())
                        .unwrap_or_default();
                    answers.insert(
                        host,
                        Answer {
                            addrs: addrs.clone(),
                            looked_up: Instant::now(),
                            next: next.clone(),
                        },
                    );
                    next
                };
                Ok(self.order(&addrs, next.fetch_add(1, Ordering::Relaxed)))
            }
            failed => match self.cached(&host, true) {
                // a failed refresh keeps serving the last answer
                Some((addrs, start)) => Ok(self.order(&addrs, start)),
                None => failed.and_then(|_| {
                    Err(io::Error::new(
                        io::ErrorKind::NotFound,
                        format!("{host} has no addresses"),
                    ))
                }),
            },
        }
    }

    /// `addrs` rotated to start at `start`, within each address family, keeping the family of
    /// the resolver's first address first (so happy eyeballs still prefers it), with recently
    /// stalled addresses moved to the back
    fn order(&self, addrs: &[SocketAddr], start: usize) -> Vec<SocketAddr> {
        let first_v6 = addrs.first().is_some_and(SocketAddr::is_ipv6);
        let rotated = |v6: bool| {
            let family: Vec<SocketAddr> = addrs
                .iter()
                .copied()
                .filter(|addr| addr.is_ipv6() == v6)
                .collect();
            let len = family.len().max(1);
            let mut family = family;
            family.rotate_left(start % len);
            family
        };
        let mut ordered = rotated(first_v6);
        ordered.extend(rotated(!first_v6));
        let mut penalized = self.inner.penalized.lock().expect("penalty lock");
        penalized.retain(|_, when| when.elapsed() < PENALTY);
        if !penalized.is_empty() {
            // a stable sort keeps the rotation among the healthy and among the penalized
            ordered.sort_by_key(|addr| penalized.contains_key(&addr.ip()));
        }
        ordered
    }
}

impl Resolve for SpreadResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let this = self.clone();
        let host = name.as_str().to_string();
        Box::pin(async move {
            let addrs = this.resolve_host(host).await?;
            Ok(Box::new(addrs.into_iter()) as Addrs)
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicU32;

    use super::*;

    fn addr(text: &str) -> SocketAddr {
        text.parse().unwrap()
    }

    /// A resolver whose lookups return `answers` in turn (the last one repeating), counting
    /// lookups; an empty answer is a failed lookup
    fn scripted(answers: Vec<Vec<SocketAddr>>) -> (SpreadResolver, Arc<AtomicU32>) {
        let calls = Arc::new(AtomicU32::new(0));
        let counter = calls.clone();
        let answers = Arc::new(answers);
        let resolver = SpreadResolver::with_lookup(Arc::new(move |_host| {
            let call = counter.fetch_add(1, Ordering::SeqCst) as usize;
            let answer = answers[call.min(answers.len() - 1)].clone();
            Box::pin(async move {
                if answer.is_empty() {
                    Err(io::Error::other("lookup failed"))
                } else {
                    Ok(answer)
                }
            }) as LookupFuture
        }));
        (resolver, calls)
    }

    #[tokio::test]
    async fn connections_rotate_across_addresses_within_a_family() {
        let a = addr("10.0.0.1:0");
        let b = addr("10.0.0.2:0");
        let c = addr("10.0.0.3:0");
        let v6 = addr("[2001:db8::1]:0");
        let (resolver, calls) = scripted(vec![vec![a, v6, b, c]]);
        let mut firsts = Vec::new();
        for _ in 0..6 {
            let order = resolver.resolve_host("s3.test".into()).await.unwrap();
            // every address once, the IPv4 family first since the answer started with it
            assert_eq!(order.len(), 4);
            assert_eq!(order[3], v6);
            firsts.push(order[0]);
        }
        assert_eq!(firsts, vec![a, b, c, a, b, c]);
        // one lookup served all six connections
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn stalled_addresses_go_last_and_failed_refreshes_keep_the_old_answer() {
        let a = addr("10.0.0.1:0");
        let b = addr("10.0.0.2:0");
        let (resolver, calls) = scripted(vec![vec![a, b], vec![]]);
        resolver.penalize(a.ip());
        for _ in 0..3 {
            let order = resolver.resolve_host("s3.test".into()).await.unwrap();
            assert_eq!(order, vec![b, a]);
        }
        // an expired answer is looked up again; the failed lookup falls back to the old one
        resolver
            .inner
            .answers
            .lock()
            .unwrap()
            .get_mut("s3.test")
            .unwrap()
            .looked_up -= REFRESH;
        let order = resolver.resolve_host("s3.test".into()).await.unwrap();
        assert_eq!(order.len(), 2);
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        // a name that never resolved fails
        let (resolver, _) = scripted(vec![vec![]]);
        assert!(resolver.resolve_host("gone.test".into()).await.is_err());
    }

    #[tokio::test]
    async fn the_client_connects_to_each_address_in_turn() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // two listeners on the same port of two loopback addresses, each counting connections
        let first = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = first.local_addr().unwrap().port();
        let Ok(second) = tokio::net::TcpListener::bind(("127.0.0.2", port)).await else {
            // a host without 127.0.0.2 cannot run this
            return;
        };
        let mut counts = Vec::new();
        for listener in [first, second] {
            let count = Arc::new(AtomicU32::new(0));
            counts.push(count.clone());
            tokio::spawn(async move {
                loop {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    count.fetch_add(1, Ordering::SeqCst);
                    tokio::spawn(async move {
                        let mut buf = [0u8; 4096];
                        let _ = stream.read(&mut buf).await;
                        let _ = stream
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            )
                            .await;
                    });
                }
            });
        }
        let (resolver, _) = scripted(vec![vec![addr("127.0.0.1:0"), addr("127.0.0.2:0")]]);
        let client = reqwest::Client::builder()
            .dns_resolver(Arc::new(resolver))
            .pool_max_idle_per_host(0)
            .build()
            .unwrap();
        for _ in 0..4 {
            let response = client
                .get(format!("http://spread.test:{port}/"))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 200);
        }
        let counts: Vec<u32> = counts
            .iter()
            .map(|count| count.load(Ordering::SeqCst))
            .collect();
        assert_eq!(counts, vec![2, 2]);
    }
}
