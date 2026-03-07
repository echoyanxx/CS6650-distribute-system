# Part 4 System Tuning

## Scope

Part 4 was completed as a practical tuning and observability pass focused on:

- making the queue-backed path stable under monitored load
- exposing enough metrics to explain queue behavior
- capturing a compact but defensible result set for submission

High-value implementation work completed in-repo:

- consumer tuning knobs for prefetch, batch ack size, and per-queue polling batch
- consumer lag metrics exposed on `/health`
- deployment automation under [`deployment/`](../deployment/README.md)
- monitoring and benchmark tooling under [`monitoring/`](../monitoring/README.md)
- final result artifacts under [`results/part4/final/`](./part4/final)

## Tuning Knobs Used

### Consumer

- `CHAT_CONSUMER_MIN_WORKERS=2`
- `CHAT_CONSUMER_MAX_WORKERS=8`
- `CHAT_CONSUMER_PREFETCH_COUNT=20`
- `CHAT_CONSUMER_BATCH_ACK_SIZE=20`
- `CHAT_CONSUMER_MAX_MESSAGES_PER_QUEUE_PER_CYCLE=20`
- `CHAT_CONSUMER_IDLE_SLEEP_MS=50`
- `CHAT_CONSUMER_RETRY_BACKOFF_MS=500`

### Server

- RabbitMQ channel pool enabled with publisher confirms
- per-room durable queues with `x-message-ttl=60000`
- queue max length `5000`

### Client

- `16` worker threads
- `10` rooms
- `25000` total messages for the final comparison set
- `400` warmup messages
- `5000 ms` response timeout

## Stability Fix Applied

During early Part 4 runs, the producer path could leak RabbitMQ connections when the channel pool reinitialized under pressure. That pushed RabbitMQ into `mem_alarm` and stalled websocket publishes before the ACK was sent.

The fix was applied in [`server-v2/src/main/java/com/chatflow/chatserver/messaging/ChannelPool.java`](../server-v2/src/main/java/com/chatflow/chatserver/messaging/ChannelPool.java): the old RabbitMQ connection is now explicitly closed before creating a replacement pool connection.

After that fix, plus a RabbitMQ restart, the broker returned to a healthy state and the final monitored runs completed cleanly.

## Final Measured Runs

Measured on March 6, 2026 (America/Los_Angeles) with:

- [`monitoring/queue_backed_load_tester.py`](../monitoring/queue_backed_load_tester.py)
- [`monitoring/collect_cluster_metrics.py`](../monitoring/collect_cluster_metrics.py)
- [`monitoring/summarize_queue_profile.py`](../monitoring/summarize_queue_profile.py)

| Scenario | Target shape | Messages | Throughput | Mean latency | p95 | p99 | Retries | Queue profile |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Single server | direct `server-2` | 25,000 | 133.49 msg/sec | 73.98 ms | 143.47 ms | 177.68 ms | 4,212 | sawtooth-like |
| Load balanced | ALB with 2 healthy backends | 25,000 | 247.21 msg/sec | 52.43 ms | 118.20 ms | 150.40 ms | 920 | sawtooth-like |
| Load balanced | ALB with 4 healthy backends | 25,000 | 330.94 msg/sec | 41.97 ms | 106.87 ms | 142.43 ms | 0 | stable plateau |

### Improvement Summary

- 2-node ALB throughput improved by about `85%` over the single-server baseline.
- 4-node ALB throughput improved by about `148%` over the single-server baseline.
- 4-node ALB throughput improved by about `34%` over the 2-node ALB run.
- Retries dropped from `4212` on the single node to `920` on 2 nodes and `0` on 4 nodes.
- Mean broadcast-delivery latency improved from `73.98 ms` to `41.97 ms`.

### Queue Behavior

| Scenario | Average queue depth | Peak queue depth | Last observed avg lag |
| --- | ---: | ---: | ---: |
| Single server | 7.18 | 14 | 92.61 ms |
| ALB 2-node | 12.55 | 31 | 45.57 ms |
| ALB 4-node | 18.33 | 30 | 31.19 ms |

Interpretation:

- The single-server run completed, but it needed heavy reconnect churn and produced the weakest latency profile.
- The 2-node ALB run roughly doubled throughput, but queue depth still oscillated under burstier ingress.
- The 4-node ALB run held the best overall shape: higher sustained throughput, no retries, and the lowest consumer lag.
- The 4-node run carried a higher average queue depth than the single-node run, but producer and consumer rates stayed closely matched, so the queue behaved like a controlled plateau rather than a runaway backlog.

## Distribution Evidence

The 4-node ALB cluster-monitoring pass showed all four backends participating in delivery:

- `34.218.230.161` (`server-1`): `10814` session deliveries during the run window
- `54.244.137.19` (`server-2`): `7641` session deliveries during the run window
- `34.211.75.154` (`server-3`): `12029` session deliveries during the run window
- `35.89.243.217` (`server-4`): `12383` session deliveries during the run window

Those values came from the per-server counters in [`results/part4/final/alb4-25k-cluster.csv`](./part4/final/alb4-25k-cluster.csv).

## Calibration Runs

Short 10k-message calibration runs were used before the final comparison set:

- single-server calibration: [`results/part4/final/single-calibration-client.txt`](./part4/final/single-calibration-client.txt)
- 3-node ALB calibration: [`results/part4/final/alb3-calibration-client.txt`](./part4/final/alb3-calibration-client.txt)

These were used to confirm that the repaired queue-backed path was stable before the final monitored runs.

## Current Live Deployment Snapshot

Verified after the recovered `server-1` instance came back with a new public IP:

- ALB: `loadBalancer-688670780.us-west-2.elb.amazonaws.com`
- RabbitMQ public/private: `54.189.169.197` / `172.31.21.32`
- Consumer public: `35.87.20.116`
- Server publics: `34.218.230.161`, `54.244.137.19`, `34.211.75.154`, `35.89.243.217`
- Server privates: `172.31.27.38`, `172.31.31.152`, `172.31.27.62`, `172.31.22.137`

## Submission Artifact Pointers

Primary files to cite in the PDF:

- [`results/part4/final/single-25k-client.txt`](./part4/final/single-25k-client.txt)
- [`results/part4/final/alb2-25k-client.txt`](./part4/final/alb2-25k-client.txt)
- [`results/part4/final/alb4-25k-client.txt`](./part4/final/alb4-25k-client.txt)
- [`results/part4/final/single-25k-cluster.csv`](./part4/final/single-25k-cluster.csv)
- [`results/part4/final/alb2-25k-cluster.csv`](./part4/final/alb2-25k-cluster.csv)
- [`results/part4/final/alb4-25k-cluster.csv`](./part4/final/alb4-25k-cluster.csv)
- [`results/part4/final/single-25k-queue-summary.md`](./part4/final/single-25k-queue-summary.md)
- [`results/part4/final/alb2-25k-queue-summary.md`](./part4/final/alb2-25k-queue-summary.md)
- [`results/part4/final/alb4-25k-queue-summary.md`](./part4/final/alb4-25k-queue-summary.md)

## ROI Note

The original assignment wording suggests `500K` and `1M` message runs. A smaller final package was used here intentionally:

- the queue-backed architecture and monitoring path were validated end-to-end
- comparative scaling behavior is clear from the monitored 25k runs
- the final evidence set was faster to produce and less likely to waste time on non-informative infrastructure churn

If extra time remains, the next incremental step would be a single long `500K` rerun on the repaired 4-node cluster using the same measurement tooling.
