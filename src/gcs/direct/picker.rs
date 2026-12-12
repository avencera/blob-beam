//! Priority failover and smooth weighted round robin at both locality and socket level

use std::collections::BTreeMap;
use std::hash::{BuildHasher, RandomState};
use std::net::SocketAddr;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use prost::Message;
use tokio::time::Instant;
use tonic::metadata::MetadataMap;

use super::{ads::unpack, rls::duration};
use crate::gcs::grpc::wire::discovery::{
    ClientSideWeightedRoundRobin, HealthStatus, LbEndpoint, LoadBalancingPolicy,
    LocalityLbEndpoints, OrcaLoadReport, Policy, RoundRobin, SocketAddress, WrrLocality,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Algorithm {
    RoundRobin,
    Weighted(Duration),
}

fn extension(policy: &Policy) -> Option<&prost_types::Any> {
    policy
        .typed_extension_config
        .as_ref()?
        .typed_config
        .as_ref()
}

impl Algorithm {
    pub fn parse(lb: LoadBalancingPolicy) -> Option<Self> {
        let [locality] = lb.policies.as_slice() else {
            return None;
        };
        let wrr: WrrLocality = unpack(
            extension(locality)?,
            "envoy.extensions.load_balancing_policies.wrr_locality.v3.WrrLocality",
        )?;
        let nested = wrr.endpoint_picking_policy?;
        let mut selected = None;
        for policy in &nested.policies {
            let any = extension(policy)?;
            let algorithm = if let Some(wrr) = unpack::<ClientSideWeightedRoundRobin>(
                any,
                "envoy.extensions.load_balancing_policies.client_side_weighted_round_robin.v3.ClientSideWeightedRoundRobin",
            ) {
                Self::Weighted(duration(wrr.weight_expiration_period, 30)?)
            } else {
                unpack::<RoundRobin>(
                    any,
                    "envoy.extensions.load_balancing_policies.round_robin.v3.RoundRobin",
                )?;
                Self::RoundRobin
            };
            selected.get_or_insert(algorithm);
        }
        selected
    }
}

pub(super) fn socket(lb: LbEndpoint) -> Option<SocketAddress> {
    lb.endpoint?.address?.socket_address
}

struct Member<T> {
    value: T,
    weight: f64,
    credit: f64,
}

fn choose<T>(items: &mut [Member<T>]) -> Option<&mut T> {
    let mut total = 0.;
    let mut best = None;
    let mut max = f64::NEG_INFINITY;
    for (i, item) in items.iter_mut().enumerate() {
        if item.weight <= 0. {
            continue;
        }
        total += item.weight;
        item.credit += item.weight;
        if item.credit > max {
            max = item.credit;
            best = Some(i)
        }
    }
    let picked = &mut items[best?];
    picked.credit -= total;
    Some(&mut picked.value)
}

#[derive(Default)]
struct Load {
    sample: Option<(Instant, f64)>,
    failed_until: Option<Instant>,
}

#[derive(Clone)]
pub(super) struct Peer {
    pub addr: SocketAddr,
    load: Arc<Mutex<Load>>,
}

impl Peer {
    pub fn failed(&self) {
        self.load.lock().expect("endpoint").failed_until =
            Some(Instant::now() + Duration::from_secs(30));
    }

    pub fn report(&self, trailers: &MetadataMap) {
        let Some(raw) = trailers
            .get_bin("endpoint-load-metrics-bin")
            .and_then(|v| v.to_bytes().ok())
        else {
            return;
        };
        let Ok(report) = OrcaLoadReport::decode(raw) else {
            return;
        };
        let rps = report.rps_fractional;
        let utilization = if report.application_utilization == 0. {
            report.cpu_utilization
        } else {
            report.application_utilization
        };
        let weight = rps / (utilization + report.eps / rps);
        if rps > 0. && utilization > 0. && report.eps >= 0. && weight.is_finite() && weight > 0. {
            self.load.lock().expect("endpoint").sample = Some((Instant::now(), weight.min(1e12)));
        }
    }
}

struct Group {
    weight: f64,
    peers: Vec<Member<Peer>>,
}

impl Group {
    fn update(&mut self, algorithm: Algorithm, now: Instant, mut capacity: usize) -> f64 {
        let mut total = 0.;
        let mut count = 0;
        let mut available = false;
        for p in &mut self.peers {
            let load = p.value.load.lock().expect("endpoint");
            if capacity == 0 || load.failed_until.is_some_and(|t| t > now) {
                p.weight = 0.;
                continue;
            }
            capacity -= 1;
            available = true;
            p.weight = match (algorithm, load.sample) {
                (Algorithm::Weighted(ttl), Some((t, w))) if now.duration_since(t) < ttl => {
                    count += 1;
                    total += w;
                    w
                }
                _ => -1.,
            };
        }
        // no reports means ordinary round robin, missing reports get the mean
        for p in &mut self.peers {
            if p.weight < 0. {
                p.weight = 1.;
            } else if count > 0 {
                // normalize without reciprocal overflow on small positive samples
                p.weight = (p.weight / total) * f64::from(count);
            }
        }
        if available { self.weight } else { 0. }
    }
}

pub(super) struct Picker(Mutex<BTreeMap<u32, Vec<Member<Group>>>>);

impl Picker {
    pub fn parse(
        groups: Vec<LocalityLbEndpoints>,
        ipv6: bool,
        previous: Option<&Self>,
    ) -> Option<Self> {
        let mut carried = std::collections::HashMap::new();
        if let Some(prev) = previous {
            for priority in prev.0.lock().expect("picker").values() {
                for group in priority {
                    for member in &group.value.peers {
                        carried.insert(member.value.addr, member.value.load.clone());
                    }
                }
            }
        }
        static ORDER: LazyLock<RandomState> = LazyLock::new(RandomState::new);
        let mut priorities = BTreeMap::<_, Vec<_>>::new();
        for group in groups {
            let weight = group.load_balancing_weight?;
            if weight == 0 {
                continue;
            }
            let mut peers = Vec::new();
            for lb in group.lb_endpoints {
                if !matches!(
                    HealthStatus::try_from(lb.health_status).ok()?,
                    HealthStatus::Healthy | HealthStatus::Unknown
                ) {
                    continue;
                }
                if lb.load_balancing_weight.is_some() {
                    return None;
                }
                let address = socket(lb)?;
                let addr = SocketAddr::new(
                    address.address.parse().ok()?,
                    address.port_value.try_into().ok()?,
                );
                if addr.is_ipv6() && !ipv6 {
                    continue;
                }
                super::peer_class(addr)?;
                let load = carried.get(&addr).cloned().unwrap_or_default();
                peers.push(Member {
                    value: Peer { addr, load },
                    weight: 1.,
                    credit: 0.,
                });
            }
            if !peers.is_empty() {
                // spread clients across peers but keep the same set on EDS reorder or resend
                peers.sort_unstable_by_key(|p| ORDER.hash_one(p.value.addr));
                let weight = f64::from(weight);
                priorities.entry(group.priority).or_default().push(Member {
                    value: Group { weight, peers },
                    weight,
                    credit: 0.,
                });
            }
        }
        for groups in priorities.values_mut() {
            groups.sort_unstable_by_key(|g| ORDER.hash_one(g.value.peers[0].value.addr));
        }
        Some(Self(Mutex::new(priorities)))
    }

    pub fn pick(&self, algorithm: Algorithm, channels: usize) -> Option<Peer> {
        let now = Instant::now();
        let budget = channels.max(1);
        for groups in self.0.lock().expect("picker").values_mut() {
            // apply one working-set budget across the priority level so active peers stay within the channel cap
            let mut remaining = budget;
            if groups.len() <= budget {
                let base = budget / groups.len();
                let extra = budget % groups.len();
                for (i, group) in groups.iter_mut().enumerate() {
                    let cap = base + usize::from(i < extra);
                    group.weight = group.value.update(algorithm, now, cap);
                }
            } else {
                for group in groups.iter_mut() {
                    if remaining == 0 {
                        group.weight = 0.;
                        continue;
                    }
                    group.weight = group.value.update(algorithm, now, 1);
                    if group.weight > 0. {
                        remaining -= 1;
                    }
                }
            }
            if let Some(group) = choose(groups) {
                return choose(&mut group.peers).cloned();
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::{Algorithm, Picker};
    use crate::gcs::grpc::wire::discovery::{
        Address, Endpoint, HealthStatus, LbEndpoint, LocalityLbEndpoints, OrcaLoadReport,
        SocketAddress,
    };
    use prost::Message;
    use std::time::Duration;
    use tonic::metadata::{MetadataMap, MetadataValue};

    fn group(priority: u32, weight: u32, ports: &[u32]) -> LocalityLbEndpoints {
        LocalityLbEndpoints {
            priority,
            load_balancing_weight: Some(weight),
            lb_endpoints: ports
                .iter()
                .map(|&port| LbEndpoint {
                    endpoint: Some(Endpoint {
                        address: Some(Address {
                            socket_address: Some(SocketAddress {
                                address: "34.126.0.1".into(),
                                port_value: port,
                            }),
                        }),
                    }),
                    health_status: if port == 1 {
                        HealthStatus::Timeout
                    } else {
                        HealthStatus::Healthy
                    } as i32,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn large_locality_reuses_a_bounded_working_set_and_replaces_failures() {
        let ports: Vec<_> = (2..82).collect();
        let p = Picker::parse(vec![group(0, 1, &ports)], false, None).unwrap();
        let mut peers = std::collections::BTreeMap::new();
        for _ in 0..160 {
            let peer = p.pick(Algorithm::RoundRobin, 8).unwrap();
            peers.insert(peer.addr, peer);
        }
        assert_eq!(peers.len(), 8);
        let mut wide = std::collections::BTreeSet::new();
        for _ in 0..320 {
            wide.insert(p.pick(Algorithm::RoundRobin, 32).unwrap().addr);
        }
        assert_eq!(wide.len(), 32);
        let rotated = Picker::parse(
            vec![group(0, 1, &ports.into_iter().rev().collect::<Vec<_>>())],
            false,
            Some(&p),
        )
        .unwrap();
        for _ in 0..8 {
            assert!(peers.contains_key(&rotated.pick(Algorithm::RoundRobin, 8).unwrap().addr));
        }
        for peer in peers.values() {
            peer.failed()
        }
        assert!(!peers.contains_key(&p.pick(Algorithm::RoundRobin, 8).unwrap().addr));
        // cooldown carries across EDS replacement for unchanged sockets
        assert!(!peers.contains_key(&rotated.pick(Algorithm::RoundRobin, 8).unwrap().addr));
    }

    #[test]
    fn healthy_priority_and_locality_weights() {
        let p = Picker::parse(
            vec![group(1, 100, &[9]), group(0, 1, &[1, 2]), group(0, 3, &[3])],
            false,
            None,
        )
        .unwrap();
        let mut counts = [0; 10];
        for _ in 0..40 {
            counts[p.pick(Algorithm::RoundRobin, 8).unwrap().addr.port() as usize] += 1
        }
        assert_eq!((counts[2], counts[3]), (10, 30));
        for _ in 0..2 {
            p.pick(Algorithm::RoundRobin, 8).unwrap().failed()
        }
        assert_eq!(p.pick(Algorithm::RoundRobin, 8).unwrap().addr.port(), 9);
    }

    #[test]
    fn nine_localities_stay_within_connection_pool_and_tiny_orca_does_not_overflow() {
        let localities: Vec<_> = (2..11).map(|port| group(0, 1, &[port])).collect();
        let p = Picker::parse(localities, false, None).unwrap();
        let mut seen = std::collections::BTreeSet::new();
        for _ in 0..80 {
            seen.insert(p.pick(Algorithm::RoundRobin, 8).unwrap().addr);
        }
        assert_eq!(seen.len(), 8);

        let tiny = Picker::parse(vec![group(0, 1, &[2])], false, None).unwrap();
        let policy = Algorithm::Weighted(Duration::from_secs(30));
        let peer = tiny.pick(policy, 8).unwrap();
        let report = OrcaLoadReport {
            rps_fractional: 1e-310,
            cpu_utilization: 1.0,
            ..Default::default()
        };
        let mut meta = MetadataMap::new();
        meta.insert_bin(
            "endpoint-load-metrics-bin",
            MetadataValue::from_bytes(&report.encode_to_vec()),
        );
        peer.report(&meta);
        assert_eq!(tiny.pick(policy, 8).unwrap().addr.port(), 2);
        assert_eq!(tiny.pick(policy, 8).unwrap().addr.port(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn load_reports_expire_to_round_robin() {
        let p = Picker::parse(vec![group(0, 1, &[2, 3])], false, None).unwrap();
        let policy = Algorithm::Weighted(Duration::from_secs(30));
        for _ in 0..2 {
            let peer = p.pick(policy, 8).unwrap();
            let report = OrcaLoadReport {
                rps_fractional: if peer.addr.port() == 2 { 10. } else { 30. },
                cpu_utilization: 0.5,
                ..Default::default()
            };
            let mut meta = MetadataMap::new();
            meta.insert_bin(
                "endpoint-load-metrics-bin",
                MetadataValue::from_bytes(&report.encode_to_vec()),
            );
            peer.report(&meta);
        }
        let count = || {
            (0..40)
                .filter(|_| p.pick(policy, 8).unwrap().addr.port() == 3)
                .count()
        };
        assert_eq!(count(), 30);
        tokio::time::advance(Duration::from_secs(30)).await;
        assert_eq!(count(), 20);
    }
}
