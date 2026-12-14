//! One lookup cache per accepted route and credential identity

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use http::{HeaderValue, uri::PathAndQuery};
use tokio::sync::watch;
use tokio::time::{Instant, timeout};
use tonic::client::Grpc;
use tonic_prost::ProstCodec;

use super::{
    Control,
    ads::{ClusterName, unpack},
};
use crate::gcs::grpc::wire::lookup::{
    PATH, Reason, RouteLookupClusterSpecifier, RouteLookupRequest, RouteLookupResponse,
};

const SERVICE: &str = "google.storage.v2.Storage";
const PARAMS: &str = "x-goog-request-params";
const LIMIT: usize = 1 << 20;
const MAX_PENDING: usize = 64;

type Key = BTreeMap<String, String>;

pub(super) struct Config {
    keys: [String; 4],
    methods: Vec<String>,
    timeout: Duration,
    max: Duration,
    stale: Duration,
    limit: usize,
    pub default: ClusterName,
}

pub(super) fn duration(raw: Option<prost_types::Duration>, default: u64) -> Option<Duration> {
    let Some(raw) = raw else {
        return Some(Duration::from_secs(default));
    };
    if !(0..1_000_000_000).contains(&raw.nanos) || !(0..=86400).contains(&raw.seconds) {
        return None;
    }
    let d = Duration::new(raw.seconds as u64, raw.nanos as u32);
    (!d.is_zero()).then_some(d)
}

impl Config {
    pub fn parse(any: &prost_types::Any) -> Option<Self> {
        let spec: RouteLookupClusterSpecifier =
            unpack(any, "grpc.lookup.v1.RouteLookupClusterSpecifier")?;
        let mut cfg = spec.route_lookup_config?;
        if !matches!(
            cfg.lookup_service.as_str(),
            "dns:///storage.googleapis.com" | "dns:///storage.googleapis.com:443"
        ) || cfg.grpc_keybuilders.len() != 1
        {
            return None;
        }
        let mut builder = cfg.grpc_keybuilders.pop()?;
        let methods: Vec<_> = builder
            .names
            .into_iter()
            .filter(|n| n.service == SERVICE)
            .map(|n| n.method)
            .collect();
        let extra = builder.extra_keys?;
        let header = builder.headers.pop()?;
        if methods.is_empty()
            || !builder.headers.is_empty()
            || header.required_match
            || header.names != [PARAMS]
        {
            return None;
        }
        let keys = [extra.host, extra.service, extra.method, header.key];
        for (i, key) in keys.iter().enumerate() {
            if key.is_empty() || keys[..i].contains(key) {
                return None;
            }
        }
        let default = ClusterName::parse(cfg.default_target)?;
        if !default.is_cfe() {
            return None;
        }
        let max = duration(cfg.max_age, 300)?.min(Duration::from_secs(300));
        let limit = match cfg.cache_size_bytes {
            0 => LIMIT,
            n => usize::try_from(n).ok()?.min(LIMIT),
        };
        Some(Self {
            keys,
            methods,
            default,
            max,
            limit,
            stale: duration(cfg.stale_age, 290)?.min(max),
            timeout: duration(cfg.lookup_service_timeout, 2)?,
        })
    }

    fn key(&self, method: &str, params: &str) -> Option<Key> {
        if !self.methods.iter().any(|m| m.is_empty() || m == method) {
            return None;
        }
        Some(
            self.keys
                .iter()
                .cloned()
                .zip(["storage.googleapis.com", SERVICE, method, params].map(str::to_owned))
                .collect(),
        )
    }
}

#[derive(Clone)]
pub(super) struct Answer {
    pub targets: Vec<ClusterName>,
    pub header: Option<HeaderValue>,
}

impl Answer {
    fn parse(reply: RouteLookupResponse) -> Option<Self> {
        if reply.targets.is_empty() || reply.targets.len() > 16 || !reply.extensions.is_empty() {
            return None;
        }
        let targets = reply
            .targets
            .into_iter()
            .map(ClusterName::parse)
            .collect::<Option<_>>()?;
        let header = if reply.header_data.is_empty() {
            None
        } else {
            let mut h = HeaderValue::from_str(&reply.header_data).ok()?;
            h.to_str().ok()?;
            h.set_sensitive(true);
            Some(h)
        };
        Some(Self { targets, header })
    }
}

struct Entry {
    value: Option<Answer>,
    expires: Instant,
    refresh: Instant,
    size: usize,
}

#[derive(Default)]
struct Cache {
    entries: HashMap<Key, Entry>,
    pending: HashMap<Key, watch::Receiver<Option<Answer>>>,
    bytes: usize,
}

impl Cache {
    fn remove(&mut self, key: &Key) {
        if let Some(old) = self.entries.remove(key) {
            self.bytes -= old.size
        }
    }

    fn store(&mut self, key: Key, value: Option<Answer>, cfg: &Config) {
        let now = Instant::now();
        let retry = now + Duration::from_secs(1);
        if value.is_none()
            && let Some(old) = self.entries.get_mut(&key)
            && old.expires > now
        {
            old.refresh = retry;
            return;
        }
        self.remove(&key);
        let mut size = std::mem::size_of::<Entry>()
            + key
                .iter()
                .map(|(k, v)| k.len() + v.len() + 64)
                .sum::<usize>();
        let (expires, refresh) = if let Some(answer) = &value {
            size += answer
                .targets
                .iter()
                .map(|n| n.as_str().len() + 24)
                .sum::<usize>();
            size += answer.header.as_ref().map_or(0, HeaderValue::len);
            (now + cfg.max, now + cfg.stale)
        } else {
            (retry, retry)
        };
        if size > cfg.limit {
            return;
        }
        while self.bytes + size > cfg.limit {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, v)| v.expires)
                .expect("nonempty cache")
                .0
                .clone();
            self.remove(&oldest);
        }
        self.entries.insert(
            key,
            Entry {
                value,
                expires,
                refresh,
                size,
            },
        );
        self.bytes += size;
    }
}

pub(super) struct Lookup {
    config: Config,
    control: Control,
    cache: Mutex<Cache>,
}

impl Lookup {
    pub fn new(config: Config, control: Control) -> Arc<Self> {
        Arc::new(Self {
            config,
            control,
            cache: Mutex::default(),
        })
    }

    pub async fn resolve(self: &Arc<Self>, method: &str, params: &str) -> Answer {
        if let Some(key) = self.config.key(method, params)
            && let Some(answer) = self.cached(key).await
        {
            return answer;
        }
        Answer {
            targets: vec![self.config.default.clone()],
            header: None,
        }
    }

    async fn cached(self: &Arc<Self>, key: Key) -> Option<Answer> {
        let mut pending = {
            let mut cache = self.cache.lock().expect("RLS cache");
            let now = Instant::now();
            let entry = cache.entries.get(&key).filter(|e| now < e.expires);
            if let Some(e) = entry
                && now < e.refresh
            {
                return e.value.clone();
            }
            let stale = entry.and_then(|e| e.value.clone());
            let pending = if let Some(rx) = cache.pending.get(&key) {
                rx.clone()
            } else {
                if cache.pending.len() >= MAX_PENDING {
                    return stale;
                }
                let (tx, rx) = watch::channel(None);
                cache.pending.insert(key.clone(), rx.clone());
                let this = self.clone();
                let old = stale.clone();
                // cancellation of the first waiter must not strand other requests
                tokio::spawn(async move {
                    let answer = timeout(this.config.timeout, this.fetch(&key, old))
                        .await
                        .ok()
                        .flatten();
                    let mut cache = this.cache.lock().expect("RLS cache");
                    cache.pending.remove(&key);
                    cache.store(key, answer.clone(), &this.config);
                    tx.send_replace(answer);
                });
                rx
            };
            if stale.is_some() {
                return stale;
            }
            pending
        };
        pending.changed().await.ok()?;
        pending.borrow_and_update().clone()
    }

    async fn fetch(&self, key: &Key, old: Option<Answer>) -> Option<Answer> {
        let reason = if old.is_some() {
            Reason::Stale
        } else {
            Reason::Miss
        };
        let stale_header_data = old
            .and_then(|a| a.header)
            .map(|h| h.to_str().expect("ASCII header").to_owned())
            .unwrap_or_default();
        let req = RouteLookupRequest {
            target_type: "grpc".into(),
            key_map: key.clone(),
            reason: reason as i32,
            stale_header_data,
        };
        let req = self.control.request(req).await?;
        let mut grpc = Grpc::new(self.control.rls.clone()).max_decoding_message_size(64 << 10);
        grpc.ready().await.ok()?;
        self.control.metrics.lookup();
        diagnostic!("lookup {reason:?}");
        let reply = grpc
            .unary(req, PathAndQuery::from_static(PATH), ProstCodec::default())
            .await
            .inspect_err(|s| diagnostic!("rls {}", s.code() as i32))
            .ok()?;
        let answer = Answer::parse(reply.into_inner());
        diagnostic!("answer {}", answer.is_some());
        answer
    }
}

#[cfg(test)]
mod tests {
    use super::{Answer, Cache, ClusterName, Config, Key};
    use std::time::Duration;
    use tokio::time::{Instant, advance};

    #[tokio::test(start_paused = true)]
    async fn byte_budget_and_stale_refresh_do_not_extend_hard_expiry() {
        let default=ClusterName::parse("xdstp://traffic-director-c2p.xds.googleapis.com/envoy.config.cluster.v3.Cluster/google_cfe_storage.googleapis.com".into()).unwrap();
        let mut cfg = Config {
            default: default.clone(),
            keys: Default::default(),
            methods: vec![],
            timeout: Duration::from_secs(2),
            max: Duration::from_secs(300),
            stale: Duration::from_secs(290),
            limit: 1 << 20,
        };
        let answer = Answer {
            targets: vec![default],
            header: Some("test".parse().unwrap()),
        };
        let mut cache = Cache::default();
        let key = Key::from([("method".into(), "ReadObject".into())]);
        cache.store(key.clone(), Some(answer.clone()), &cfg);
        cfg.limit = cache.bytes;
        advance(Duration::from_secs(290)).await;
        assert_eq!(cache.entries[&key].refresh, Instant::now());
        cache.store(key.clone(), None, &cfg);
        assert!(cache.entries[&key].value.is_some());
        advance(Duration::from_secs(10)).await;
        assert_eq!(cache.entries[&key].expires, Instant::now());
        let other = Key::from([("method".into(), "Method".into())]);
        cache.store(other.clone(), Some(answer.clone()), &cfg);
        assert!(!cache.entries.contains_key(&key));
        assert!(cache.entries[&other].value.is_some());
        cache.store(
            Key::from([("k".into(), "a".repeat(cfg.limit))]),
            Some(answer),
            &cfg,
        );
        assert_eq!(cache.entries.len(), 1);
        assert!(cache.bytes <= cfg.limit);
    }
}
