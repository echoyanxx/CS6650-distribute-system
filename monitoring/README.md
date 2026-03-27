# Monitoring

Monitoring and tuning tools for Part 4.

## Files

- `run_queue_backed_load_test.sh` - wrapper for the queue-backed assignment-specific load sender
- `queue_backed_load_tester.py` - standalone WebSocket load tester for `server-v2` + consumer fan-out
- `requirements.txt` - Python dependency list for the queue-backed load sender
- `collect_cluster_metrics.py` - polls ALB, `server-v2`, consumer, RabbitMQ management, and optional EC2 system stats into CSV
- `collect_local_persistence_metrics.py` - polls local `consumer-v3`, `server-v2`, RabbitMQ, PostgreSQL, and system metrics into CSV
- `summarize_queue_profile.py` - turns the collected CSV into a short queue-profile assessment
- `run_tuning_matrix.sh` - runs a client-thread/consumer-worker sweep and stores per-run outputs
- `run_persistence_tuning_matrix.sh` - runs the required local batch-size / flush-interval sweep for `consumer-v3`

## Metrics Collected

`collect_cluster_metrics.py` records:

- consumer throughput counters and error counters
- queue depth over time
- RabbitMQ publish, deliver/get, and ack rates
- estimated queue lag from depth and ack rate
- consumer lag samples from message timestamp to consumer processing time
- active WebSocket connections per server
- broadcast and delivery counters per server
- optional CPU, memory, and network I/O snapshots over SSH

## Example

Queue-backed load test:

```bash
./monitoring/run_queue_backed_load_test.sh \
  --host=loadBalancer-688670780.us-west-2.elb.amazonaws.com \
  --port=80 \
  --scheme=ws \
  --totalMessages=500000 \
  --warmupThreads=32 \
  --warmupMessagesPerThread=1000 \
  --mainThreads=64 \
  --roomCount=20 \
  --metricsCsv=results/part4/queue-backed-client.csv
```

The wrapper creates an isolated venv in `/tmp/chatflow-monitoring-venv` on first run and installs `websockets`.

Cluster metrics collection:

```bash
python3 monitoring/collect_cluster_metrics.py \
  --output-csv results/part4/live-cluster.csv \
  --duration-seconds 120 \
  --interval-seconds 5 \
  --alb-dns loadBalancer-688670780.us-west-2.elb.amazonaws.com \
  --consumer-public 34.219.118.250 \
  --server-publics 34.214.50.104 44.247.149.123 34.219.135.28 100.23.166.172 \
  --rabbit-public 44.252.12.95 \
  --rabbit-user guest \
  --rabbit-password guest \
  --ssh-key ./chat.pem
```

Then summarize the queue shape:

```bash
python3 monitoring/summarize_queue_profile.py \
  --input-csv results/part4/live-cluster.csv \
  --output-md results/part4/live-cluster-summary.md
```

## Tuning Matrix

`run_tuning_matrix.sh` expects a filled-in `deployment/cluster.env` and uses these default sweeps:

- client threads: `64 128 256 512`
- consumer workers: `10 20 40 80`

You can override them:

```bash
CLIENT_THREADS_LIST="64 128" \
CONSUMER_WORKERS_LIST="10 20" \
TOTAL_MESSAGES=100000 \
./monitoring/run_tuning_matrix.sh
```

This script is the expensive part of Part 4. It is intended for when you want the full benchmark matrix, not for every iteration.

## Boundary

- `client-part1/` and `client-part2/` stay as previous-assignment clients.
- `monitoring/queue_backed_load_tester.py` is the isolated load sender for the queue-backed deployment in this assignment and now also fetches the post-run metrics report from `consumer-v3`.
