# DNS pool: local multi-VIP results

`just bench-dns-pool` (`tests/bench_dns_pool.rs`), release build, 2026-12-02 on `code` (24 cores,
loopback). The mock is a model, not S3: each front end ("VIP") has a 100 MB/s ceiling shared by
its connections, every connection a 50 MB/s ceiling, and one VIP is throttled to 10 MB/s.
Settings: 16 VIPs, 8 addresses per answer, 32 connections, 600 requests of 8 MiB per run,
three interleaved repeats. Latency is per request: the time around one `fetch_bytes` call, from
starting it to the checked body, so a request on a new connection includes its lookup and
connect.

`rotating`: each lookup answers a random 8 of the 16 VIPs in random order (a resolver that does
not cache). `fixed`: every lookup answers the same first 8 VIPs in the same order (a caching stub
within the TTL); the throttled VIP is fifth in that list. The table is from the pool after
review fixes; each run's JSON line goes to `_scratch/dns-pool-bench/runs.jsonl`.

| answers  | mode   | MB/s (3 runs)   | p50 ms      | p99 ms           | max ms           | VIPs used |
|----------|--------|-----------------|-------------|------------------|------------------|-----------|
| rotating | system | 666, 905, 749   | 238–260     | 2511, 463, 3305  | 2524, 922, 3369  | 11–15     |
| rotating | pool   | 998, 999, 989   | 230–249     | 319, 281, 311    | 1694–2519        | 14–16     |
| fixed    | system | 99, 100, 100    | 2684        | 3335, 2701, 2700 | 2719–3354        | 1         |
| fixed    | pool   | 545, 500, 500   | 337–343     | 3306–3352        | 3363–3376        | 8         |

An earlier run of the first version of the pool (before the review fixes: background refresh,
per-host penalties, the latest-answer slot) gave the same picture: rotating system 748–943 MB/s
with p99 462–1679 ms against pool 998–999 MB/s with p99 258–299 ms, and fixed system 99–100
MB/s against pool 497–500 MB/s.

Connections per VIP, throttled VIP first (repeat 2):

- rotating, system: `[4, 3, 1, 2, 2, 1, 2, 1, 3, 0, 3, 3, 2, 2, 2, 2]`
- rotating, pool: `[2, 2, 2, 2, 2, 2, 3, 2, 2, 2, 2, 2, 2, 2, 2, 2]`
- fixed, system: all 33 on the first VIP
- fixed, pool: `[4, 4, 4, 4, 5, 4, 4, 4, 0, …]`

What it shows:

- With a resolver whose answers change per query, the system order already reaches most VIPs,
  but at random: some get 4 connections (capped by the VIP) while others get none. The pool
  places 2 per VIP, which kept throughput at 989–999 MB/s in every run (system: 666–905) and
  cut p99 latency 1.6–10x. The pool ran 4 lookups per run against 33 for the system order.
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
limit. The pool also keeps an address for 5 minutes after it leaves every answer (longer while
refreshes fail, since only a successful one drops it), so after a DNS failover a new connection
can still try it first (the connect then falls back to the next pooled address after its share
of the connect timeout). Turn it on with `--dns-pool` for
200+ Gbps links, behind caching resolvers, and with `--max-connection-age` for long-lived
transports.
