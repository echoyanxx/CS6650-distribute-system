# ChatFlow Performance Report

## Test Setup

- Runtime: local `server-v2` + `consumer-v3` + RabbitMQ + PostgreSQL
- Selected persistence config from the 5-case sweep: `batchSize=5000`, `flushIntervalMs=1000`
- Winning tuning result from `load-tests/results/tuning/summary.csv`: `214.43 msg/s`, `DLQ=0`
- Throughput and client delivery latency come from the load-tester logs.
- DB write latency, queue depth, connection, and system observations come from the collector CSVs and post-run metrics report.
- Report windows include warmup traffic and retry-generated republishes, so persisted totals are higher than the nominal scenario sizes.

## Write Performance

- Maximum sustained throughput observed: `399.33 msg/s` during the stress run.
- Chosen batch configuration: `5000 / 1000ms`

### Batch Size Optimization

| Batch Size | Flush Interval | Throughput (msg/s) | DLQ |
| --- | --- | ---: | ---: |
| 100 | 100ms | 178.81 | 0 |
| 500 | 100ms | 173.68 | 0 |
| 500 | 500ms | 208.50 | 0 |
| 1000 | 500ms | 176.52 | 0 |
| 5000 | 1000ms | 214.43 | 0 |

`5000 / 1000ms` delivered the best throughput without DLQ growth, so it was used for the larger runs.

### Baseline

- Throughput: `347.81 msg/s`
- Client success / fail: `496,776 / 3,224`
- Runtime: `1428.309 sec`
- Broadcast latency: mean `57.536 ms`, median `15.514 ms`, p95 `236.527 ms`, p99 `294.824 ms`
- DB write latency: p50 `14 ms`, p95 `36 ms`, p99 `62 ms`

### Stress

- Throughput: `399.33 msg/s`
- Client success / fail: `986,023 / 13,977`
- Runtime: `2469.211 sec`
- Broadcast latency: mean `60.723 ms`, median `16.181 ms`, p95 `239.972 ms`, p99 `302.148 ms`
- DB write latency: p50 `21 ms`, p95 `58 ms`, p99 `124 ms`

### Endurance

- Endurance target: `80%` of best observed throughput
- Derived target rate: `319.46 msg/s`
- Current load tester does not enforce strict rate limiting, so endurance was run as a 30-minute-equivalent message volume.
- Throughput: `382.27 msg/s`
- Client success / fail: `603,112 / 3,923`
- Runtime: `1577.728 sec` (`26.30 minutes`)
- Broadcast latency: mean `52.463 ms`, median `14.498 ms`, p95 `223.768 ms`, p99 `288.566 ms`
- DB write latency: p50 `24 ms`, p95 `70 ms`, p99 `146 ms`

### Resource Utilization

- Baseline:
  - CPU avg/max `38.04% / 75.2%`
  - memory avg/max `81.5% / 84.8%`
  - PostgreSQL active connections avg/max `1.23 / 3`
  - buffer hit ratio avg `98.53%`
- Stress:
  - CPU avg/max `42.18% / 80.2%`
  - memory avg/max `80.33% / 85.1%`
  - PostgreSQL active connections avg/max `1.29 / 4`
  - buffer hit ratio avg `96.13%`
- Endurance:
  - CPU avg/max `41.27% / 80.2%`
  - memory avg/max `79.88% / 84.6%`
  - PostgreSQL active connections avg/max `1.31 / 3`
  - buffer hit ratio avg `94.52%`

## System Stability

- Every completed run drained to `deliveryQueueDepth=0`, `persistenceQueueDepth=0`, and `pendingStatsFlushes=0`.
- No run produced DLQ growth.
- Peak total RabbitMQ depth observed:
  - baseline `2295`
  - stress `3304`
  - endurance `3251`
- PostgreSQL stayed between `1` and `4` active connections, and Hikari never exhausted the pool.
- `pgLockWaiting` stayed low with max value `2`.
- DB write failures remained `0`, and the DB circuit breaker never opened.
- System memory stayed near `80%` without obvious unbounded growth during endurance.

## Bottleneck Analysis

- Primary bottleneck:
  - end-to-end client delivery path, not raw DB insert speed
  - evidence: client p95/p99 delivery latency is consistently higher than DB write latency
- Secondary bottleneck:
  - analytics rollup lag under higher load
  - stats backlog spiked at times even when DB writers were healthy
- Key trade-off:
  - large DB batches improved throughput but increased burstiness and DB tail latency
  - separating persistence behind RabbitMQ preserved real-time delivery responsiveness
- Observed side effect:
  - retry publishes create new server-side messages with new `messageId` values, which increases persisted totals above the nominal test size

### Proposed Improvements

- add a client-generated idempotency token so retries do not create extra logical messages
- add a true rate-limited endurance harness
- increase stats worker parallelism or split analytics writes further from raw inserts
- consider time partitioning for `chat_messages`
- replace polling `basicGet` workers with push-based consumption if higher throughput is needed

## Required Attachments

- Screenshot of the client-side post-run metrics JSON
- Raw outputs:
  - `load-tests/results/baseline-client.txt`
  - `load-tests/results/stress-client.txt`
  - `load-tests/results/endurance-client.txt`
  - `load-tests/results/baseline-report.json`
  - `load-tests/results/stress-report.json`
  - `load-tests/results/endurance-report.json`
- Collector CSVs:
  - `load-tests/results/baseline-metrics.csv`
  - `load-tests/results/stress-metrics.csv`
  - `load-tests/results/endurance-metrics.csv`
