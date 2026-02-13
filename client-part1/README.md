# Client Part 1

Multithreaded WebSocket load-testing client.

## What It Does

- Generates `500,000` total messages.
- Warmup phase: `32` threads, `1,000` messages each.
- Main phase: configurable threads and connection pool.
- Retry policy: up to `5` retries with exponential backoff.
- Outputs throughput and send/failure stats.

## Run

Start server first, then run from this directory:

```bash
cd client-part1
mvn -DskipTests compile
mvn -q -DincludeScope=runtime -Dmdep.outputFile=cp.txt dependency:build-classpath
java -cp "target/classes:$(cat cp.txt)" com.chatflow.chatserver.client.ChatLoadTestClient
```

Example against EC2:

```bash
java -cp "target/classes:$(cat cp.txt)" com.chatflow.chatserver.client.ChatLoadTestClient \
  --host=<EC2_PUBLIC_IP> --port=8080 --scheme=ws
```

## Optional Args

- `--totalMessages=500000`
- `--warmupThreads=32`
- `--warmupMessagesPerThread=1000`
- `--mainThreads=64`
- `--roomCount=20`
- `--connectionsPerRoom=3`
- `--queueCapacity=100000`
- `--maxRetries=5`
- `--responseTimeoutMs=5000`
