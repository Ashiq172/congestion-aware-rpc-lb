# Congestion-Aware RPC Load Balancing

Latency-aware Layer-7 gRPC proxy in Go that routes each unary RPC independently using **Round Robin**, **P2C Least-Requests**, or **EWMA + P2C** to mitigate tail latency under dynamic backend congestion.

## Live Telemetry & Architecture

<table>
  <tr>
    <td width="52%" valign="top">
      <a href="assets/telemetry-hud.svg">
        <img src="assets/telemetry-hud.svg" alt="Live Telemetry & Benchmark Highlights" width="100%" />
      </a>
    </td>
    <td width="48%" valign="top">
      <a href="assets/architecture.svg">
        <img src="assets/architecture.svg" alt="Congestion-Aware RPC Load Balancer Architecture" width="100%" />
      </a>
    </td>
  </tr>
</table>

## Problem
gRPC multiplexes many RPCs over long-lived HTTP/2 connections, so L4 load balancers balance *connections* rather than individual *requests*. Static L7 Round Robin distributes RPCs evenly even when one backend degrades, inflating tail latency (p95/p99).

## Architecture
```
loadgen ──(1 HTTP/2 conn)──► rpclb proxy (Acquire → Policy.Pick → Lease.Done) ──► b1 / b2 / b3
                                  │  /metrics  /debug/backends (Prometheus/JSON)      (/admin/delay)
```
Implemented on `grpc.UnknownServiceHandler` with a passthrough codec (service-agnostic) and exact per-RPC active-request leases (`sync.Once`).

## Routing Policies & Restart-on-Stale Fix
- **`round-robin`**: cycles healthy backends sequentially.
- **`p2c-least-requests`**: Power-of-Two-Choices picking the candidate with fewer in-flight RPCs.
- **`ewma-p2c`**: scores two random healthy backends by `max(EWMA_i, epsilon) * (1 + active_weight * A_i)` (`alpha=0.3`, `stale_after=3s`).
- **Restart-on-stale fix**: if a backend receives no traffic for `stale_after`, its EWMA is treated as unknown (`peer-mean`) AND resets (`Fresh()` returns false -> `Reset()` on next sample), preventing stale high-latency readings from starving recovered backends indefinitely.

## Headline Benchmark Results (`results/core-eval`, `results/recovery-ablation`)
- **Dynamic congestion (`dynamic-local`, slow +40 ms shifts `b1→b2→b3`)**: `ewma-p2c` cuts tail latency **-87% p99** (`p95 = 5.5 ± 0.2 ms`, `p99 = 5.8 ± 0.1 ms`) vs Round Robin (`p95 = 45.5 ± 0.2 ms`, `p99 = 45.9 ± 0.1 ms`) and P2C-LR (`p95 = 44.6 ± 0.0 ms`, `p99 = 45.2 ± 0.1 ms`).
- **Clean baseline (`clean`)**: all three policies overlap within 95% CIs (`p95 = 5.4 ms`, `p99 = 5.7–5.8 ms`) with zero adaptivity penalty.
- **Recovery ablation (`recovery`)**: default `stale_after=3s` with restart-on-stale recovers backend traffic share in **4.08 s – 9.15 s** post-degradation (vs indefinite starvation when `stale_after=0`).

## Quickstart
```bash
make build                                  # builds bin/rpclb + proxy/backend/loadgen symlinks
make run-local POLICY=ewma-p2c              # starts 3 backends + proxy (make stop-local to stop)
make benchmark SCENARIO=overload            # single run via bench.py
make experiment OUT=results/core-eval       # 3 policies x 3 local scenarios x 3 reps
make analyze OUT=results/core-eval          # generates processed/*.csv, report.md, figures/*.png
```

## Archived Extras (`_extras/`)
Full Linux `netns`/`tc` orchestrator (`_extras/experiments/orchestrator.py`, `_extras/network/`), standalone analyzer (`_extras/analysis/analyze.py`), full 9-scenario catalog (`_extras/configs/`), offline unit/integration suite (`make test-offline`), smoke test (`make smoke-test`), Prometheus/Grafana stack (`_extras/metrics/`), and full documentation (`_extras/docs/`) live under `_extras/`.
