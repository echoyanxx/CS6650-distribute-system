# ChatFlow Performance Report

## Test Setup

- Runtime: local `server-v2` + `consumer-v3` + RabbitMQ + PostgreSQL
- Database/persistence config selected from the 5-case tuning sweep:
  - `batchSize=5000`
  - `flushIntervalMs=1000`
- Winning tuning result from `load-tests/results/tuning/summary.csv`: `214.43 msg/s`, `DLQ=0`
- Throughput and client-side delivery latency are taken from the load tester logs.
- DB write latency, queue depth, connection, and resource observations are taken from the collector CSVs and the post-run metrics report.
- Important note: the post-run report windows include warmup traffic and successful retry publishes, so `windowSummary.messageCount` and `persistedMessages` are higher than the nominal scenario sizes.

## Write Performance

- Maximum sustained throughput observed: `399.33 msg/s` during the stress test.
- Chosen batch size / flush interval: `5000 / 1000ms`

### Batch Size Optimization

| Batch Size | Flush Interval | Throughput (msg/s) | DLQ |
| --- | --- | ---: | ---: |
| 100 | 100ms | 178.81 | 0 |
| 500 | 100ms | 173.68 | 0 |
| 500 | 500ms | 208.50 | 0 |
| 1000 | 500ms | 176.52 | 0 |
| 5000 | 1000ms | 214.43 | 0 |

Interpretation:
- Small batches reduced end-to-end efficiency because the DB writers flushed too often.
- `5000 / 1000ms` gave the best throughput without DLQ growth, so it was used for the larger tests.
- The trade-off is higher queue burstiness and slightly higher DB-tail latency, which was acceptable for this assignment.

### Baseline: 500,000 Scenario

- Client throughput: `347.81 msg/s`
- Client successful / failed messages: `496,776 / 3,224`
- Client runtime: `1428.309 sec`
- Broadcast latency: mean `57.536 ms`, median `15.514 ms`, p95 `236.527 ms`, p99 `294.824 ms`
- DB write latency from the final metrics report: p50 `14 ms`, p95 `36 ms`, p99 `62 ms`
- Window summary from the metrics API:
  - `messageCount=559,447`
  - `distinctRooms=20`
  - `distinctUsers=99,346`

### Stress: 1,000,000 Scenario

- Client throughput: `399.33 msg/s`
- Client successful / failed messages: `986,023 / 13,977`
- Client runtime: `2469.211 sec`
- Broadcast latency: mean `60.723 ms`, median `16.181 ms`, p95 `239.972 ms`, p99 `302.148 ms`
- DB write latency from the final metrics report: p50 `21 ms`, p95 `58 ms`, p99 `124 ms`
- Window summary from the metrics API:
  - `messageCount=1,138,245`
  - `distinctRooms=20`
  - `distinctUsers=99,995`

### Endurance: 30-Minute-Equivalent Sustained Run

- Endurance target was derived from `80%` of the best measured throughput:
  - best observed throughput = `399.33 msg/s`
  - target throughput = `319.46 msg/s`
- The current load tester does not provide strict rate limiting, so endurance was run as a 30-minute-equivalent message volume using the derived target rate.
- Client throughput: `382.27 msg/s`
- Client successful / failed messages: `603,112 / 3,923`
- Client runtime: `1577.728 sec` (`26.30 minutes`)
- Broadcast latency: mean `52.463 ms`, median `14.498 ms`, p95 `223.768 ms`, p99 `288.566 ms`
- DB write latency from the final metrics report: p50 `24 ms`, p95 `70 ms`, p99 `146 ms`
- Window summary from the metrics API:
  - `messageCount=669,827`
  - `distinctRooms=20`
  - `distinctUsers=99,773`

### Resource Utilization Summary

Collector highlights:

- Baseline:
  - system CPU avg/max: `38.04% / 75.2%`
  - system memory avg/max: `81.5% / 84.8%`
  - PostgreSQL active connections avg/max: `1.23 / 3`
  - PostgreSQL buffer hit ratio avg: `98.53%`
- Stress:
  - system CPU avg/max: `42.18% / 80.2%`
  - system memory avg/max: `80.33% / 85.1%`
  - PostgreSQL active connections avg/max: `1.29 / 4`
  - PostgreSQL buffer hit ratio avg: `96.13%`
- Endurance:
  - system CPU avg/max: `41.27% / 80.2%`
  - system memory avg/max: `79.88% / 84.6%`
  - PostgreSQL active connections avg/max: `1.31 / 3`
  - PostgreSQL buffer hit ratio avg: `94.52%`

## System Stability

- Queue depth behavior:
  - every completed run drained to `deliveryQueueDepth=0`, `persistenceQueueDepth=0`, and `pendingStatsFlushes=0`
  - no run produced DLQ growth
  - the collector showed temporary backlog spikes but they remained bounded
  - peak total RabbitMQ depth observed:
    - baseline: `2295`
    - stress: `3304`
    - endurance: `3251`
- Connection pool behavior:
  - PostgreSQL stayed between `1` and `4` active connections
  - Hikari never exhausted the configured pool
- Memory usage:
  - system memory stayed in a narrow band around `80%`
  - no obvious unbounded growth appeared during the endurance run
- Locking / DB health:
  - `pgLockWaiting` stayed low with max value `2`
  - DB write failures stayed at `0`
  - the DB circuit breaker never opened

## Bottleneck Analysis

- Primary bottleneck:
  - the dominant bottleneck is the end-to-end client delivery path, not raw DB insert speed
  - evidence: client-side p95/p99 delivery latency is much higher than DB write latency in every run
  - the system spends more time on broadcast acknowledgement and retry behavior than on batched inserts
- Secondary bottleneck:
  - analytics rollup lag is the second pressure point under higher load
  - stats queue / pending stats flushes occasionally spiked even when DB writers were keeping up
- Observed side effect:
  - the persisted message totals are higher than the nominal scenario sizes because client retries publish new server-side messages with new `messageId` values
  - this is visible when comparing client success counts with the post-run `windowSummary.messageCount`
- Trade-offs made:
  - large DB batches improved throughput and reduced steady-state DB cost
  - the same choice increased burstiness and raised DB p95/p99 write latency compared with smaller batches
  - using a separate persistence queue preserved delivery responsiveness by decoupling client fanout from DB writes
- Proposed follow-up improvements:
  - add a client-generated idempotency token so retries do not create additional logical messages
  - add a true rate-limited endurance harness rather than using a throughput-derived message volume
  - increase stats worker parallelism or batch rollup writes separately from message inserts
  - consider table partitioning by time for `chat_messages` as the dataset grows
  - replace polling `basicGet` workers with a push-based consumption model if throughput needs to go higher

## Required Attachments

- Client log screenshot after the post-test metrics API call:
  - still needs to be captured manually from the saved client/report output
- Raw outputs:
  - `load-tests/results/baseline-client.txt`
  - `load-tests/results/stress-client.txt`
  - `load-tests/results/endurance-client.txt`
  - `load-tests/results/baseline-report.json`
  - `load-tests/results/stress-report.json`
  - `load-tests/results/endurance-report.json`
- Local collector CSVs:
  - `load-tests/results/baseline-metrics.csv`
  - `load-tests/results/stress-metrics.csv`
  - `load-tests/results/endurance-metrics.csv`
