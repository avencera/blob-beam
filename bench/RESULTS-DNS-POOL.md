# DNS pool: local multi-VIP results

`just bench-dns-pool` (`tests/bench_dns_pool.rs`), release build, 2026-12-02 on `code` (24 cores,
loopback). The mock is a model, not S3: each front end ("VIP") has a 100 MB/s ceiling shared by
its connections, every connection a 50 MB/s ceiling, and one VIP is throttled to 10 MB/s.
Settings: 16 VIPs, 8 addresses per answer, 32 connections, 600 requests of 8 MiB per run,
three interleaved repeats. Latency is per request, from send to last body byte.

`rotating`: each lookup answers a random 8 of the 16 VIPs in random order (a resolver that does
not cache). `fixed`: every lookup answers the same first 8 VIPs in the same order (a caching stub
within the TTL); the throttled VIP is fifth in that list.

| answers  | mode   | MB/s (3 runs)   | p50 ms      | p99 ms          | max ms           | VIPs used |
|----------|--------|-----------------|-------------|-----------------|------------------|-----------|
| rotating | system | 924, 748, 943   | 208–257     | 918, 1679, 462  | 2092, 2518, 467  | 14–16     |
| rotating | pool   | 998, 999, 999   | 207–234     | 258, 289, 299   | 1679–1681        | 14–16     |
| fixed    | system | 100, 99, 99     | 2683–2684   | 2777, 3037, 3236| 2886–3634        | 1         |
| fixed    | pool   | 500, 497, 500   | 335–336     | 3354–3356       | 3357–3421        | 8         |

Connections per VIP, throttled VIP first (repeat 1):

- rotating, system: `[3, 1, 1, 2, 3, 4, 3, 1, 4, 1, 2, 0, 1, 0, 4, 3]`
- rotating, pool: `[2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 2, 2, 2, 2, 2, 2]`
- fixed, system: all 33 on the first VIP
- fixed, pool: `[4, 4, 4, 4, 5, 4, 4, 4, 0, …]`

What it shows:

- With a resolver whose answers change per query, the system order already reaches most VIPs,
  but at random: some get 4 connections (capped by the VIP) while others get none. The pool
  places 2 per VIP, which kept throughput at 999 MB/s in every run (system: 748–943) and cut
  p99 latency 1.5–6x. The pool ran 4 lookups per run against 32–33 for the system order.
- With a caching stub, the system order puts every connection on the first address, so one
  VIP's ceiling is the whole transfer's (100 MB/s). The pool spreads over the 8 addresses it
  is given: 5x the throughput, 8x better p50.
- Neither mode avoids the throttled VIP: the pool skips an address only after a `5xx` or a
  stalled body, and a slow but steady front end is neither. Its requests set the max (and,
  in the fixed case, the p99), and they dominate the end of these short runs, which is why the
  pool's MB/s stays below the sum of the ceilings. Steering new connections away from slow
  front ends by measured throughput is a follow-up.

The pool stays off by default. The gain depends on per-VIP ceilings that bind, which this mock
assumes; on real S3 at 100 Gbps, system resolution reached the uplink and NVMe ceilings
(`RESULTS-P4.md`, `RESULTS-DOWNLOAD.md`), so there is no measured case yet where it was the
limit. The pool also keeps an address for up to 5 minutes after it leaves every answer, so after
a DNS failover new connections still try it first (the connect then falls back to the next
pooled address after its share of the connect timeout). Turn it on with `--dns-pool` for
200+ Gbps links, behind caching resolvers, and with `--max-connection-age` for long-lived
transports.
