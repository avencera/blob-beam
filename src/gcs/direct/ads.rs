//! The captured google-c2p SotW resource graph, scoped to one storage authority

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use http::uri::PathAndQuery;
use prost::Message;
use prost_types::{Any, Struct, Value, value::Kind};
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, sleep, timeout};
use tokio_stream::wrappers::ReceiverStream;
use tonic::client::Grpc;
use tonic_prost::ProstCodec;

use super::{
    Control,
    picker::{self, Algorithm, Peer, Picker},
    rls::{self, Lookup},
};
use crate::gcs::grpc::wire::{discovery as wire, status::Status};

const ROOT: &str = "xdstp://traffic-director-c2p.xds.googleapis.com/";
const LDS: &str = "envoy.config.listener.v3.Listener";
const RDS: &str = "envoy.config.route.v3.RouteConfiguration";
const CDS: &str = "envoy.config.cluster.v3.Cluster";
const EDS: &str = "envoy.config.endpoint.v3.ClusterLoadAssignment";
const PREFIX: &str = "type.googleapis.com/";
const CFE: &str = "google_cfe_storage.googleapis.com";
const TYPES: [&str; 4] = [LDS, RDS, CDS, EDS];

fn listener() -> String {
    format!("{ROOT}{LDS}/storage.googleapis.com")
}

fn suffix<'a>(name: &'a str, kind: &str) -> Option<&'a str> {
    let id = name
        .strip_prefix(ROOT)?
        .strip_prefix(kind)?
        .strip_prefix('/')?;
    (!id.is_empty()
        && id.len() <= 2048
        && !id.contains(['?', '#'])
        && id.bytes().all(|b| b.is_ascii_graphic()))
    .then_some(id)
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct ClusterName(String);

impl ClusterName {
    pub fn parse(raw: String) -> Option<Self> {
        let id = suffix(&raw, CDS)?;
        if id.starts_with("google_cfe_") && id != CFE {
            return None;
        }
        Some(Self(raw))
    }
    pub fn is_cfe(&self) -> bool {
        suffix(&self.0, CDS) == Some(CFE)
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

pub(super) fn unpack<M: Message + Default>(any: &Any, kind: &str) -> Option<M> {
    if any.type_url.strip_prefix(PREFIX)? != kind {
        return None;
    }
    let decoded = M::decode(any.value.as_slice()).ok()?;
    // fail closed on policy fields that this narrow decoder would silently discard
    if decoded.encoded_len() != any.value.len() {
        diagnostic!(
            "unsupported fields {}",
            std::any::type_name::<M>()
                .rsplit("::")
                .next()
                .unwrap_or_default()
        );
        return None;
    }
    Some(decoded)
}

fn ads(source: wire::ConfigSource) -> Option<()> {
    (source.ads.is_some() && source.self_source.is_none() && source.resource_api_version == 2)
        .then_some(())
}

#[derive(Clone)]
enum Resource {
    Routes {
        lookup: Arc<Lookup>,
        initial: ClusterName,
        default: ClusterName,
    },
    Remote(String),
    Backend {
        assignment: String,
        algorithm: Algorithm,
    },
    Dns,
    Endpoints(Arc<Picker>),
}

fn routes(mut cfg: wire::RouteConfiguration, control: &Control) -> Option<Resource> {
    if cfg.virtual_hosts.len() != 1 || cfg.cluster_specifier_plugins.len() != 1 {
        return None;
    }
    let host = cfg.virtual_hosts.pop()?;
    let [first, second] = host.routes.as_slice() else {
        return None;
    };
    if host.domains != ["*"]
        || host
            .routes
            .iter()
            .any(|r| r.matcher.as_ref().and_then(|m| m.prefix.as_deref()) != Some(""))
    {
        return None;
    }
    let plugin = cfg.cluster_specifier_plugins.pop()?.extension?;
    let a = first.route.as_ref()?;
    let b = second.route.as_ref()?;
    if plugin.name.is_empty()
        || a.cluster.is_some()
        || a.plugin.as_ref()? != &plugin.name
        || b.plugin.is_some()
    {
        return None;
    }
    let initial = ClusterName::parse(b.cluster.clone()?)?;
    let config = rls::Config::parse(plugin.typed_config.as_ref()?)?;
    Some(Resource::Routes {
        default: config.default.clone(),
        initial,
        lookup: Lookup::new(config, control.clone()),
    })
}

fn manager(any: &Any, control: &Control) -> Option<Resource> {
    let mgr: wire::HttpConnectionManager = unpack(
        any,
        "envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager",
    )?;
    let [fault, router] = mgr.http_filters.as_slice() else {
        return None;
    };
    unpack::<wire::HttpFault>(
        fault.typed_config.as_ref()?,
        "envoy.extensions.filters.http.fault.v3.HTTPFault",
    )?;
    unpack::<wire::Router>(
        router.typed_config.as_ref()?,
        "envoy.extensions.filters.http.router.v3.Router",
    )?;
    match (mgr.route_config, mgr.rds) {
        (Some(cfg), None) => routes(cfg, control),
        (None, Some(rds)) => {
            ads(rds.config_source?)?;
            suffix(&rds.route_config_name, RDS)?;
            Some(Resource::Remote(rds.route_config_name))
        }
        _ => None,
    }
}

fn cluster(cfg: wire::Cluster) -> Option<(String, Resource)> {
    let name = ClusterName::parse(cfg.name)?;
    if let Some(breakers) = cfg.circuit_breakers {
        let [limits] = breakers.thresholds.as_slice() else {
            return None;
        };
        if [
            limits.connections,
            limits.pending,
            limits.requests,
            limits.retries,
        ]
        .iter()
        .any(|v| *v != Some(i32::MAX as u32))
        {
            return None;
        }
    }
    if let Some(lrs) = cfg.lrs_server
        && (lrs.ads.is_some()
            || lrs.resource_api_version != 2
            || lrs.self_source?.transport_api_version != 2)
    {
        return None;
    }
    let resource = match cfg.kind {
        3 if !name.is_cfe() && cfg.load_assignment.is_none() => {
            let eds = cfg.eds_cluster_config?;
            ads(eds.eds_config?)?;
            suffix(&eds.service_name, EDS)?;
            Resource::Backend {
                assignment: eds.service_name,
                algorithm: Algorithm::parse(cfg.load_balancing_policy?)?,
            }
        }
        2 if name.is_cfe()
            && cfg.eds_cluster_config.is_none()
            && cfg.load_balancing_policy.is_none() =>
        {
            let mut groups = cfg.load_assignment?.endpoints;
            if groups.len() != 1 {
                return None;
            }
            let mut endpoints = groups.pop()?.lb_endpoints;
            if endpoints.len() != 1 || picker::socket(endpoints.pop()?)?.port_value != 443 {
                return None;
            }
            // DNS names in the response never become dial targets
            Resource::Dns
        }
        _ => return None,
    };
    Some((name.0, resource))
}

fn parse(
    kind: &str,
    any: &Any,
    control: &Control,
    snapshot: &Snapshot,
) -> Option<(String, Resource)> {
    match kind {
        LDS => {
            let l: wire::Listener = unpack(any, LDS)?;
            if l.name != listener() {
                return None;
            }
            Some((l.name, manager(&l.api_listener?.api_listener?, control)?))
        }
        RDS => {
            let cfg: wire::RouteConfiguration = unpack(any, RDS)?;
            Some((cfg.name.clone(), routes(cfg, control)?))
        }
        CDS => cluster(unpack(any, CDS)?),
        EDS => {
            let assignment: wire::ClusterLoadAssignment = unpack(any, EDS)?;
            let previous = match snapshot.records.get(&assignment.cluster_name) {
                Some(Record {
                    value: Resource::Endpoints(picker),
                    ..
                }) => Some(picker.as_ref()),
                _ => None,
            };
            Some((
                assignment.cluster_name,
                Resource::Endpoints(Arc::new(Picker::parse(
                    assignment.endpoints,
                    control.ipv6,
                    previous,
                )?)),
            ))
        }
        _ => None,
    }
}

#[derive(Clone)]
struct Record {
    value: Resource,
    expires: Option<Instant>,
}

#[derive(Default, Clone)]
struct Snapshot {
    records: BTreeMap<String, Record>,
    rejected: BTreeSet<&'static str>,
}

impl Snapshot {
    fn get(&self, name: &str) -> Option<&Resource> {
        let record = self.records.get(name)?;
        if record.expires.is_some_and(|t| t <= Instant::now()) {
            return None;
        }
        Some(&record.value)
    }

    fn lookup(&self) -> Option<Arc<Lookup>> {
        if !self.rejected.is_empty() {
            return None;
        }
        let route = match self.get(&listener())? {
            Resource::Remote(name) => self.get(name)?,
            other => other,
        };
        if let Resource::Routes { lookup, .. } = route {
            Some(lookup.clone())
        } else {
            None
        }
    }

    fn update(
        &self,
        kind: &'static str,
        resources: &[Any],
        names: &BTreeSet<String>,
        control: &Control,
    ) -> Option<Self> {
        let mut next = self.clone();
        let mut seen = BTreeSet::new();
        for any in resources {
            let (name, record) =
                if any.type_url == "type.googleapis.com/envoy.service.discovery.v3.Resource" {
                    let wrapper = wire::Resource::decode(any.value.as_slice()).ok()?;
                    // ignore resources from an earlier subscription racing with reconcile
                    if !names.contains(&wrapper.name) {
                        continue;
                    }
                    let expires = match wrapper.ttl {
                        Some(ttl) => Some(Instant::now() + rls::duration(Some(ttl), 0)?),
                        None => None,
                    };
                    let value = if let Some(resource) = wrapper.resource {
                        let (name, value) = parse(kind, &resource, control, self)?;
                        if name != wrapper.name {
                            return None;
                        }
                        value
                    } else {
                        expires?;
                        self.get(&wrapper.name)?.clone()
                    };
                    (wrapper.name, Record { value, expires })
                } else {
                    let (name, value) = parse(kind, any, control, self)?;
                    if !names.contains(&name) {
                        continue;
                    }
                    (
                        name,
                        Record {
                            value,
                            expires: None,
                        },
                    )
                };
            if !seen.insert(name.clone()) {
                return None;
            }
            next.records.insert(name, record);
        }
        // c2p requests ignore_resource_deletion for LDS/CDS, EDS updates are incremental
        if !seen.is_empty() {
            next.rejected.remove(kind);
        }
        Some(next)
    }
}

#[derive(Default)]
struct Subscription {
    names: BTreeSet<String>,
    version: String,
    nonce: String,
}

impl Subscription {
    fn request(
        &self,
        kind: &str,
        node: Option<wire::Node>,
        reject: bool,
    ) -> wire::DiscoveryRequest {
        wire::DiscoveryRequest {
            type_url: format!("{PREFIX}{kind}"),
            node,
            resource_names: self.names.iter().cloned().collect(),
            version_info: self.version.clone(),
            response_nonce: self.nonce.clone(),
            error_detail: reject.then(|| Status {
                code: 3,
                details: vec![],
            }),
        }
    }
}

type Names = BTreeMap<&'static str, BTreeSet<String>>;

const MAX_DYNAMIC_TARGETS: usize = 128;

#[derive(Default)]
struct DynamicTargets {
    order: VecDeque<ClusterName>,
}

impl DynamicTargets {
    fn touch(&mut self, target: ClusterName) {
        if let Some(pos) = self.order.iter().position(|existing| existing == &target) {
            self.order.remove(pos);
        } else if self.order.len() >= MAX_DYNAMIC_TARGETS {
            // evict the least-recently-used dynamic cluster so new routes keep discovering
            self.order.pop_front();
        }
        self.order.push_back(target);
    }

    fn clear(&mut self) {
        self.order.clear();
    }

    fn iter(&self) -> impl Iterator<Item = &ClusterName> {
        self.order.iter()
    }
}

fn subscriptions(snapshot: &Snapshot, dynamic: &DynamicTargets) -> Names {
    let mut names = Names::from([(LDS, BTreeSet::from([listener()]))]);
    let mut route = snapshot.records.get(&listener());
    if let Some(Record {
        value: Resource::Remote(name),
        ..
    }) = route
    {
        names.entry(RDS).or_default().insert(name.clone());
        route = snapshot.records.get(name);
    }
    if let Some(Record {
        value: Resource::Routes {
            initial, default, ..
        },
        ..
    }) = route
    {
        for cluster in [initial, default].into_iter().chain(dynamic.iter()) {
            names.entry(CDS).or_default().insert(cluster.0.clone());
            if let Some(Record {
                value: Resource::Backend { assignment, .. },
                ..
            }) = snapshot.records.get(&cluster.0)
            {
                names.entry(EDS).or_default().insert(assignment.clone());
            }
        }
    }
    names
}

struct Stream {
    control: Control,
    node: wire::Node,
    subscriptions: BTreeMap<&'static str, Subscription>,
    retired: BTreeSet<&'static str>,
    dynamic: DynamicTargets,
    snapshot: watch::Sender<Snapshot>,
    targets: mpsc::Receiver<ClusterName>,
}

enum Accept {
    Ack(Box<wire::DiscoveryRequest>),
    Ignore,
    Close,
}

impl Stream {
    fn reconcile(&mut self) -> Vec<wire::DiscoveryRequest> {
        let names = subscriptions(&self.snapshot.borrow(), &self.dynamic);
        self.snapshot.send_if_modified(|s| {
            let old_rejected = s.rejected.len();
            s.rejected.retain(|kind| names.contains_key(kind));
            let n = s.records.len();
            s.records
                .retain(|name, _| names.values().any(|v| v.contains(name)));
            n != s.records.len() || old_rejected != s.rejected.len()
        });
        let mut requests = Vec::new();
        for kind in TYPES {
            let Some(wanted) = names.get(kind) else {
                if self.subscriptions.remove(kind).is_some() {
                    self.retired.insert(kind);
                }
                continue;
            };
            self.retired.remove(kind);
            let sub = self.subscriptions.entry(kind).or_default();
            if sub.names != *wanted {
                sub.names.clone_from(wanted);
                requests.push(sub.request(kind, None, false));
            }
        }
        requests
    }

    fn accept(&mut self, reply: wire::DiscoveryResponse) -> Accept {
        let Some(kind) = TYPES
            .into_iter()
            .find(|k| Some(*k) == reply.type_url.strip_prefix(PREFIX))
        else {
            return Accept::Close;
        };
        let Some(sub) = self.subscriptions.get_mut(kind) else {
            return if self.retired.contains(kind) {
                Accept::Ignore
            } else {
                Accept::Close
            };
        };
        sub.nonce = reply.nonce;
        let previous_lookup = self.snapshot.borrow().lookup();
        let update =
            self.snapshot
                .borrow()
                .update(kind, &reply.resources, &sub.names, &self.control);
        let reject = update.is_none();
        let resource = match kind {
            LDS => "LDS",
            RDS => "RDS",
            CDS => "CDS",
            _ => "EDS",
        };
        diagnostic!("{} {resource}", if reject { "nack" } else { "ack" });
        if let Some(snapshot) = update {
            let same_lookup = match (&previous_lookup, snapshot.lookup()) {
                (Some(prev), Some(next)) => Arc::ptr_eq(prev, &next),
                (None, None) => true,
                _ => false,
            };
            if matches!(kind, LDS | RDS) && !same_lookup {
                self.dynamic.clear()
            }
            sub.version = reply.version_info;
            self.snapshot.send_replace(snapshot);
        } else {
            self.snapshot.send_modify(|s| {
                s.rejected.insert(kind);
            });
        }
        Accept::Ack(Box::new(sub.request(kind, None, reject)))
    }

    async fn exchange(&mut self) -> Option<()> {
        let (tx, rx) = mpsc::channel(16);
        self.retired.clear();
        self.reconcile();
        let mut node = Some(self.node.clone());
        for kind in TYPES {
            if let Some(sub) = self.subscriptions.get_mut(kind) {
                sub.nonce.clear();
                tx.send(sub.request(kind, node.take(), false)).await.ok()?;
            }
        }
        let mut grpc = Grpc::new(self.control.ads.clone());
        let req = self.control.request(ReceiverStream::new(rx)).await?;
        grpc.ready().await.ok()?;
        self.control.metrics.discovery();
        let mut replies = timeout(
            Duration::from_secs(10),
            grpc.streaming(
                req,
                PathAndQuery::from_static(wire::PATH),
                ProstCodec::<_, wire::DiscoveryResponse>::default(),
            ),
        )
        .await
        .ok()?
        .inspect_err(|s| diagnostic!("ads {}", s.code() as i32))
        .ok()?
        .into_inner();
        loop {
            tokio::select! {
                target=self.targets.recv()=>{
                    let target=target?;
                    self.dynamic.touch(target);
                }
                result=replies.message()=>{
                    let reply=result.inspect_err(|s| diagnostic!("ads {}",s.code() as i32)).ok()??;
                    match self.accept(reply) {
                        Accept::Ack(ack) => tx.send(*ack).await.ok()?,
                        Accept::Ignore => continue,
                        Accept::Close => return None,
                    }
                }
            }
            for request in self.reconcile() {
                tx.send(request).await.ok()?
            }
        }
    }

    async fn run(mut self) {
        let mut delay = 100;
        loop {
            let started = Instant::now();
            let snapshot = self.snapshot.clone();
            let provider = self.control.provider.clone();
            tokio::select! {
                ()=snapshot.closed()=>return,
                ()=provider.closed()=>return,
                _=self.exchange()=>{}
            }
            if started.elapsed() > Duration::from_secs(10) {
                delay = 100
            }
            tokio::select! {
                ()=snapshot.closed()=>return,
                ()=provider.closed()=>return,
                ()=sleep(Duration::from_millis(
                    delay + rand::random_range(0..=delay / 2),
                ))=>{}
            }
            delay = (delay * 2).min(10000);
        }
    }
}

pub(super) struct Discovery {
    snapshot: watch::Receiver<Snapshot>,
    targets: mpsc::Sender<ClusterName>,
    channels: usize,
}

pub(super) struct Pick {
    pub peer: Peer,
    pub header: Option<http::HeaderValue>,
    snapshot: watch::Receiver<Snapshot>,
    lookup: Arc<Lookup>,
    cluster: ClusterName,
    algorithm: Algorithm,
    picker: Arc<Picker>,
}

impl Pick {
    pub fn current(&self) -> bool {
        let s = self.snapshot.borrow();
        if !s.lookup().is_some_and(|l| Arc::ptr_eq(&l, &self.lookup)) {
            return false;
        }
        matches!(s.get(&self.cluster.0),Some(Resource::Backend{assignment, algorithm})
            if *algorithm == self.algorithm
                && matches!(s.get(assignment),Some(Resource::Endpoints(p)) if Arc::ptr_eq(p,&self.picker)))
    }
}

impl Discovery {
    pub fn start(control: Control, zone: String) -> Self {
        let node = wire::Node {
            id: format!("C2P-{}", rand::random::<u64>()),
            locality: Some(wire::Locality {
                zone,
                ..Default::default()
            }),
            metadata: control.ipv6.then(|| Struct {
                fields: BTreeMap::from([(
                    "TRAFFICDIRECTOR_DIRECTPATH_C2P_IPV6_CAPABLE".into(),
                    Value {
                        kind: Some(Kind::BoolValue(true)),
                    },
                )]),
            }),
            user_agent_name: "blob-beam".into(),
            user_agent_version: env!("CARGO_PKG_VERSION").into(),
            client_features: vec![
                "envoy.lb.does_not_support_overprovisioning".into(),
                "xds.config.resource-in-sotw".into(),
            ],
        };
        let (tx, snapshot) = watch::channel(Snapshot::default());
        let (targets, rx) = mpsc::channel(64);
        let channels = control.channels;
        tokio::spawn(
            Stream {
                control,
                node,
                subscriptions: Default::default(),
                retired: Default::default(),
                dynamic: Default::default(),
                snapshot: tx,
                targets: rx,
            }
            .run(),
        );
        Self {
            snapshot,
            targets,
            channels,
        }
    }

    pub async fn pick(&self, method: &str, params: &str) -> Option<Pick> {
        let mut state = self.snapshot.clone();
        let lookup = loop {
            {
                let snapshot = state.borrow_and_update();
                if !snapshot.rejected.is_empty() {
                    return None;
                }
                if let Some(l) = snapshot.lookup() {
                    break l;
                }
            }
            state.changed().await.ok()?;
        };
        let answer = lookup.resolve(method, params).await;
        // subscribe to every DirectPath target up front so fallback targets warm in parallel
        for cluster in &answer.targets {
            if !cluster.is_cfe() {
                self.targets.send(cluster.clone()).await.ok()?;
            }
        }
        let target_count = answer.targets.len();
        for (idx, cluster) in answer.targets.into_iter().enumerate() {
            if cluster.is_cfe() {
                diagnostic!("cfe");
                return None;
            }
            let deadline =
                (idx + 1 < target_count).then(|| Instant::now() + Duration::from_millis(500));
            loop {
                {
                    let s = state.borrow_and_update();
                    if !Arc::ptr_eq(&lookup, &s.lookup()?) {
                        return None;
                    }
                    if s.records.contains_key(cluster.as_str()) && s.get(cluster.as_str()).is_none()
                    {
                        break;
                    }
                    if let Some(Resource::Backend { assignment, .. }) = s.get(cluster.as_str())
                        && s.records.contains_key(assignment)
                        && s.get(assignment).is_none()
                    {
                        break;
                    }
                    if let Some(Resource::Backend {
                        assignment,
                        algorithm,
                    }) = s.get(&cluster.0)
                        && let Some(Resource::Endpoints(picker)) = s.get(assignment)
                    {
                        if let Some(peer) = picker.pick(*algorithm, self.channels) {
                            return Some(Pick {
                                peer,
                                header: answer.header,
                                snapshot: self.snapshot.clone(),
                                lookup,
                                cluster,
                                algorithm: *algorithm,
                                picker: picker.clone(),
                            });
                        }
                        break;
                    }
                }
                if let Some(until) = deadline {
                    let Some(rem) = until.checked_duration_since(Instant::now()) else {
                        break;
                    };
                    match timeout(rem, state.changed()).await {
                        Ok(Ok(())) => {}
                        Ok(Err(_)) => return None,
                        Err(_) => break,
                    }
                } else {
                    state.changed().await.ok()?;
                }
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::{CDS, ClusterName, DynamicTargets, MAX_DYNAMIC_TARGETS, ROOT};

    #[test]
    fn cluster_resource_ids_can_span_path_segments() {
        let name = format!("{ROOT}{CDS}/storage/backend/region");
        assert_eq!(ClusterName::parse(name.clone()).unwrap().as_str(), name);
        assert!(ClusterName::parse(format!("{name}#fragment")).is_none());
        assert!(ClusterName::parse(format!("{ROOT}{CDS}/google_cfe_other")).is_none());
    }

    #[test]
    fn dynamic_targets_evicts_least_recently_used_at_capacity() {
        let cluster = |i: usize| ClusterName::parse(format!("{ROOT}{CDS}/backend-{i}")).unwrap();
        let mut dynamic = DynamicTargets::default();
        for i in 0..MAX_DYNAMIC_TARGETS {
            dynamic.touch(cluster(i));
        }
        // promote cluster 0 so cluster 1 becomes the least-recently-used entry
        dynamic.touch(cluster(0));
        dynamic.touch(cluster(MAX_DYNAMIC_TARGETS));
        let retained: Vec<&str> = dynamic.iter().map(ClusterName::as_str).collect();
        assert_eq!(retained.len(), MAX_DYNAMIC_TARGETS);
        assert!(retained.contains(&cluster(0).as_str()));
        assert!(!retained.contains(&cluster(1).as_str()));
        assert_eq!(
            retained.last().copied(),
            Some(cluster(MAX_DYNAMIC_TARGETS).as_str())
        );
    }
}
