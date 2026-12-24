# Workload for later comparison

**Unrun plan.** There is no Rust transport or benchmark in this baseline. The [Python driver](https://github.com/Leydotpy/jrtc/blob/cdde8bdb718af71d86b075f74a3ce2b26f12585b/benchmarks/control_plane.py), [performance notes](https://github.com/Leydotpy/jrtc/blob/cdde8bdb718af71d86b075f74a3ce2b26f12585b/docs/control-plane-performance.md) and [archived sample](https://github.com/Leydotpy/jrtc/blob/cdde8bdb718af71d86b075f74a3ce2b26f12585b/docs/agent-audit/evidence/implementation-core-benchmark.json) describe synthetic work. Their hashes are in the [core manifest](sources/jrtc-cdde8bdb718af71d86b075f74a3ce2b26f12585b.sha256). The sample reports Python 3.12.14 on Linux x86-64. The smaller Windows example in the notes is a different run.

## Reproduction profile

Use an isolated, disposable development harness with immutable core A and its frozen dependencies. Keep it outside the Rust runtime and the reference repositories. With the development environment already provisioned from the reviewed lock, the reference command is

```text
python benchmarks/control_plane.py --transactions 2000 --stalled-transactions 1000 --events 20000 --ice-candidates 1024 --queue-capacity 64
```

| Driver scenario | Input and completion boundary |
|---|---|
| A, lines 40–59 and 168–266 | Burst of 2,000 requests distributed over 1, 2 and 4 loopback connections, replies reversed per connection. The driver synthesizes success for a ping-shaped request. Real root ping returns pong. |
| B, 269–326 | 1,000 synthetic event replies on one connection with a healthy consumer, then one stalled consumer. One worker, queue 64. Count completed transactions and separately count accepted and delivered events. Use an external sink in the comparison harness. |
| C, 329–371 | Offer 20,000 events to the bounded queue. Record accepted, coalesced, dropped, delivered, peak depth and bytes. Admission rate alone cannot establish successful delivery. |
| D, 374–405 | 1,024 synthetic candidates in batches of 1, 4, 8, 16 and 32, followed by one completion request. Expect ceil(1024 / batch size) + 1 requests. Measure construction separately from network acknowledgement. |

The reverse-order harness withholds replies until the full burst arrives. For that synthetic profile alone, provision a finite pending and byte budget for the entire burst on both sides. A smaller cap can deadlock that harness. Exercise the [proposed SDK limits](transport.md) separately with a responding peer and explicit overload accounting.

Use one unmeasured warm-up and five measured repetitions per point, alternating order. The synthetic runs are fixed-work bursts measured to drain or deadline. Record raw per-trial sample counts, payload byte distributions, elapsed time, error classes and variability. Keep fixture inputs, CPU affinity, two-core budget, 2 GiB memory limit, worker counts, compiler optimization, OS, dependencies, node configuration, TLS and network shaping identical where applicable. Record deviations and actual versions. Preserve sanitized raw results and hashes privately.

## Live prerequisites and review

The qualification owner must supply an isolated Janus 1.1.2 build with immutable digest, ordinary WSS and HTTPS, a test certificate chain, credentials, session configuration, an external test plugin and a peer capable of two-way trickle. Add a pinned browser, codecs and TURN server for relay/media cases. Record endpoint isolation and reset procedures. There is no broker requirement in this crate. Confirmed external delivery would require a separately provisioned consumer and backend.

For each transport, warm up 30 s then offer one operation per second per connection for 120 s, five trials at 1, 10, 50, 100, 250, 500 and 1,000 control connections where capacity permits. Stagger starts evenly. Measure ping and the full session/handle lifecycle separately. Repeat with one stalled consumer, delayed ACKs, loss, restart and recovery. Record offered, admitted, completed, timed out, rejected, dropped and actually delivered counts, p50/p95/p99 latency, CPU per success, peak and steady RSS, backlog in bytes and entries, recovery time and remaining waiters. Measure first decoded frame separately on direct and TURN-only runs. Control connections do not count as media participants.

Proposed review thresholds at matched delivery are zero incorrect or duplicate resolutions, zero pending entries after drain, zero silent critical losses and no more than 10% p95 regression versus the paired reference in the healthy supported range. Obtain owner agreement before measurement. No supported capacity, latency, production readiness or speedup has been demonstrated.
