# Client Part 2 (Performance Analysis)

Enhanced load-testing client with per-message metrics and statistical analysis.

## What It Adds

- Per-message latency tracking.
- Per-message CSV output:
  - `timestamp,messageType,latency,statusCode,roomId`
- Post-run statistics:
  - mean/median response time
  - 95th/99th percentile
  - min/max response time
  - throughput per room
  - message type distribution

## Run

Start server first, then run from this directory:

```bash
cd client-part2
mvn -DskipTests compile
mvn -q -DincludeScope=runtime -Dmdep.outputFile=cp.txt dependency:build-classpath
java -cp "target/classes:$(cat cp.txt)" com.chatflow.chatserver.client.ChatLoadTestClient
```

Example against EC2:

```bash
java -cp "target/classes:$(cat cp.txt)" com.chatflow.chatserver.client.ChatLoadTestClient \
  --host=<EC2_PUBLIC_IP> --port=8080 --scheme=ws
```

## Key Args

- `--totalMessages=500000`
- `--warmupThreads=32`
- `--warmupMessagesPerThread=1000`
- `--mainThreads=64`
- `--roomCount=20`
- `--connectionsPerRoom=3`
- `--queueCapacity=100000`
- `--maxRetries=5`
- `--responseTimeoutMs=5000`
- `--metricsCsv=metrics-part3.csv`

By default, CSV is written to `client-part2/metrics-part3.csv`.
