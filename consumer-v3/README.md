# Consumer V3

Spring Boot RabbitMQ consumer that keeps the existing room-broadcast path and adds:

- PostgreSQL persistence
- rollup-table analytics
- a JSON report API
- DB writer and stats worker pools
- DLQ handling for failed persistence / analytics writes

## Pipeline

1. Consume room messages from RabbitMQ.
2. Broadcast to `server-v2`.
3. Publish the delivered message to the durable persistence queue.
4. DB writers batch insert into PostgreSQL.
5. Stats workers upsert rollup tables from the stats queue.

## Local Run

Start PostgreSQL:

```bash
cd database
docker compose -f docker-compose.postgres.yml up -d
```

Start RabbitMQ:

```bash
cd server-v2
docker compose -f docker-compose.rabbitmq.yml up -d
```

Start `server-v2`, then start `consumer-v3`:

```bash
cd consumer-v3
mvn spring-boot:run
```

## Key Endpoints

- `GET /health`
- `GET /api/v1/metrics/report?startTime=...&endTime=...&roomId=&userId=&topN=10`

If `roomId` or `userId` is omitted, `consumer-v3` resolves them to the busiest room / top active user for the requested window.

## Useful Environment Variables

- `CHAT_DB_URL`
- `CHAT_DB_USERNAME`
- `CHAT_DB_PASSWORD`
- `CHAT_DB_BATCH_SIZE`
- `CHAT_DB_FLUSH_INTERVAL_MS`
- `CHAT_DB_WRITER_THREADS`
- `CHAT_STATS_WORKER_THREADS`
- `CHAT_DB_MAX_RETRIES`
- `CHAT_DB_CIRCUIT_THRESHOLD`
- `CHAT_DB_CIRCUIT_OPEN_MS`
- `CHAT_QUERY_CACHE_TTL_MS`
- `CHAT_CONSUMER_BROADCAST_TARGETS`

## Build

```bash
cd consumer-v3
mvn -DskipTests package
```

## Health Highlights

`GET /health` includes:

- `deliveryQueueDepth`
- `persistenceQueueDepth`
- `pendingDbWrites`
- `pendingStatsFlushes`
- `dbCircuitOpen`
- `dlqDepth`
- `persistedMessages`
- `dbWriteLatencyP50Ms`
- `dbWriteLatencyP95Ms`
- `dbWriteLatencyP99Ms`
