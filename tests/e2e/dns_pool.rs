//! The rotating DNS pool and the max connection age, against several keep-alive servers
//! behind one host name

use std::io;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use blob_beam::dns::{Answer, DnsMode, DnsPoolConfig, HostLookup, LookupFuture};
use blob_beam::engine::{Fetcher, silent};
use blob_beam::source::RemoteObject;
use blob_beam::transport::{Transport, TransportConfig};
use blob_beam::types::RedactedUrl;
use futures::future::join_all;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use crate::support;

const HOST: &str = "pool.test";
const BODY: &[u8] = b"pooled";

/// One front end: a keep-alive HTTP/1.1 server answering every request with [`BODY`]
struct Peer {
    addr: SocketAddr,
    stats: Arc<PeerStats>,
    task: tokio::task::JoinHandle<()>,
}

#[derive(Default)]
struct PeerStats {
    connections: AtomicUsize,
    requests: AtomicUsize,
    /// Requests left to answer `503` and close
    failures: AtomicUsize,
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Peer {
    /// Starts a peer that holds each reply for `delay`, so concurrent requests need their own
    /// connections
    async fn start(delay: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stats = Arc::new(PeerStats::default());
        let shared = stats.clone();
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                shared.connections.fetch_add(1, Ordering::SeqCst);
                let stats = shared.clone();
                tokio::spawn(async move {
                    let _ = serve(stream, &stats, delay).await;
                });
            }
        });
        Self { addr, stats, task }
    }

    fn connections(&self) -> usize {
        self.stats.connections.load(Ordering::SeqCst)
    }

    fn requests(&self) -> usize {
        self.stats.requests.load(Ordering::SeqCst)
    }
}

async fn serve(stream: TcpStream, stats: &PeerStats, delay: Duration) -> io::Result<()> {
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
        stats.requests.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(delay).await;
        let failing = stats
            .failures
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok();
        let stream = reader.get_mut();
        if failing {
            stream
                .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbusy")
                .await?;
            return stream.flush().await;
        }
        let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", BODY.len());
        stream.write_all(head.as_bytes()).await?;
        stream.write_all(BODY).await?;
        stream.flush().await?;
    }
}

/// Answers [`HOST`] with the peers' addresses, in order
struct Table(Vec<SocketAddr>);

impl HostLookup for Table {
    fn lookup(&self, host: &str) -> LookupFuture {
        assert_eq!(host, HOST);
        let answer = Answer {
            addrs: self.0.clone(),
            ttl: None,
        };
        Box::pin(async move { Ok(answer) })
    }
}

fn fetcher(
    peers: &[Peer],
    dns: DnsMode,
    max_connection_age: Option<Duration>,
    connections: usize,
) -> Fetcher {
    let transport = Transport::with_lookup(
        TransportConfig {
            connections: NonZeroUsize::new(connections).unwrap(),
            dns,
            max_connection_age,
            ..support::transport_config()
        },
        Arc::new(Table(peers.iter().map(|peer| peer.addr).collect())),
    )
    .unwrap();
    Fetcher::with_transport(transport, support::config(), silent())
}

fn object() -> RemoteObject {
    RemoteObject::plain(RedactedUrl::parse(&format!("http://{HOST}/object")).unwrap())
}

async fn fetch(fetcher: &Fetcher) {
    let body = fetcher
        .fetch_bytes(&object(), 1024)
        .await
        .unwrap()
        .into_found()
        .unwrap();
    assert_eq!(&body[..], BODY);
}

async fn peers(count: usize, delay: Duration) -> Vec<Peer> {
    join_all((0..count).map(|_| Peer::start(delay))).await
}

fn pool() -> DnsMode {
    DnsMode::Pool(DnsPoolConfig::default())
}

#[tokio::test]
async fn the_pool_spreads_new_connections_where_the_system_order_piles_them_on_one_address() {
    let peers = peers(4, Duration::from_millis(100)).await;
    let system = fetcher(&peers, DnsMode::System, None, 8);
    join_all((0..8).map(|_| fetch(&system))).await;
    let connections: Vec<usize> = peers.iter().map(Peer::connections).collect();
    assert_eq!(connections, [8, 0, 0, 0]);

    let peers = self::peers(4, Duration::from_millis(100)).await;
    let pooled = fetcher(&peers, pool(), None, 8);
    join_all((0..8).map(|_| fetch(&pooled))).await;
    let connections: Vec<usize> = peers.iter().map(Peer::connections).collect();
    assert_eq!(connections, [2, 2, 2, 2]);
}

#[tokio::test]
async fn new_connections_skip_an_address_that_answered_503() {
    let peers = peers(2, Duration::from_millis(50)).await;
    peers[0].stats.failures.store(1, Ordering::SeqCst);
    let fetcher = fetcher(&peers, pool(), None, 8);
    // the first connection lands on peer 0, whose 503 sends the retry to peer 1
    fetch(&fetcher).await;
    assert_eq!((peers[0].requests(), peers[1].requests()), (1, 1));
    // round-robin alone would put two of these four new connections on peer 0
    join_all((0..4).map(|_| fetch(&fetcher))).await;
    assert_eq!((peers[0].requests(), peers[1].requests()), (1, 5));
    assert_eq!(peers[0].connections(), 1);
}

#[tokio::test]
async fn a_max_connection_age_moves_a_long_lived_transport_onto_fresh_addresses() {
    let peers = peers(3, Duration::ZERO).await;
    let kept = fetcher(&peers, pool(), None, 1);
    for _ in 0..6 {
        fetch(&kept).await;
    }
    // one keep-alive connection carries everything
    let requests: Vec<usize> = peers.iter().map(Peer::requests).collect();
    assert_eq!(requests, [6, 0, 0]);
    assert_eq!(peers[0].connections(), 1);

    let peers = self::peers(3, Duration::ZERO).await;
    let aged = fetcher(&peers, pool(), Some(Duration::from_millis(1)), 1);
    for _ in 0..6 {
        tokio::time::sleep(Duration::from_millis(5)).await;
        fetch(&aged).await;
    }
    let connections: Vec<usize> = peers.iter().map(Peer::connections).collect();
    assert_eq!(connections, [2, 2, 2]);
    let requests: Vec<usize> = peers.iter().map(Peer::requests).collect();
    assert_eq!(requests, [2, 2, 2]);
}

#[tokio::test]
async fn a_zero_max_connection_age_is_refused() {
    let error = Transport::new(TransportConfig {
        max_connection_age: Some(Duration::ZERO),
        ..TransportConfig::default()
    })
    .unwrap_err();
    assert!(error.to_string().contains("max connection age"), "{error}");
}
