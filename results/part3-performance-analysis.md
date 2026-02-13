# Part 3 Performance Analysis (Condensed)

## Architecture Diagram

```mermaid
flowchart LR
  subgraph Client[client-part2]
    A[ChatLoadTestClient]
    B[MessageGenerator]
    C[Warmup/Main Workers]
    D[ConnectionPool]
    E[ChatWebSocketConnection]
    F[MetricsCsvWriter]
    G[ClientMetrics + LatencyStats]
  end

  subgraph Server[server]
    H[WebSocketConfig]
    I[ChatWebSocketHandler]
    J[roomSessions]
    K[HealthController]
  end

  A --> B
  A --> C
  C --> D --> E
  E <--> I
  H --> I --> J
  C --> F
  C --> G
```

## Major Classes and Relationships

### Server

- `ChatServerApplication`: entry point.
- `WebSocketConfig`: binds `/chat/*`.
- `ChatWebSocketHandler`: validates JSON, manages `roomSessions`, returns `SUCCESS`/`ERROR`.
- `HealthController`: `GET /health`.
- `IncomingChatMessage`, `MessageType`: shared schema.

### Client (Part 2)

- `ChatLoadTestClient`: runs warmup/main phases and prints final metrics.
- `MessageGenerator`: single producer for all generated messages.
- `ConnectionPool`: room-based pooled persistent connections.
- `ChatWebSocketConnection`: connect/send/ack/retry/reconnect, returns `SendResult`.
- `MetricsCsvWriter`: writes CSV rows.
- `ClientMetrics`: counters + latency samples + room/type aggregation.
- `LatencyStats`: mean/median/p95/p99/min/max.

Relationship:

- `ChatLoadTestClient` orchestrates `MessageGenerator`, `ConnectionPool`, `MetricsCsvWriter`, `ClientMetrics`.
- `ConnectionPool` manages many `ChatWebSocketConnection` objects.
- `SendResult + GeneratedChatMessage` -> `MessageMetric` -> CSV row.

## Threading Model

- 1 generator thread.
- Warmup worker pool (`warmupThreads`, default 32).
- Main worker pool (`mainThreads`).
- 1 CSV writer thread.
- JDK WebSocket callback threads.

Concurrency safety:

- Messages: bounded `ArrayBlockingQueue`.
- Room pools: `ConcurrentMap<Integer, BlockingQueue<ChatWebSocketConnection>>`.
- Server send: synchronized per `WebSocketSession`.
- Metrics: `LongAdder` + guarded latency/map snapshots.
- CSV writes serialized in writer thread.

## WebSocket Connection Management Strategy

### Server

- On connect: parse `roomId`, reject invalid, add to room set.
- On message: validate fields and return either:
  - `SUCCESS` + echoed message + `serverTimestamp`
  - `ERROR` + validation list
- On close: remove session and clear empty room entries.

### Client

- Warmup: each worker uses one connection for its full warmup batch.
- Main: pre-create `roomCount * connectionsPerRoom` pooled connections.
- Retry: max 5 retries with exponential backoff.
- On failed send/ack: drop connection and reconnect on next attempt.
- ACK success requires matching message timestamp.

## Little's Law Calculations and Predictions

Little’s Law:

- `X = L / W`
- `X`: throughput (msg/sec)
- `L`: concurrency (in-flight sends)
- `W`: average response time (sec)

Known values:

- Total `500,000`
- Warmup `32,000` (32 * 1,000)
- Main `468,000`
- Sample mean latency `W = 0.595 ms = 0.000595 s`
- Main config: `mainThreads=32`, `roomCount=20`, `connectionsPerRoom=2`
- Main connection capacity `= 40`, worker limit `= 32` -> use `L=32`

Predictions:

- Warmup throughput: `32 / 0.000595 = 53,781.51 msg/sec`
- Warmup duration: `32,000 / 53,781.51 = 0.595 s`
- Main throughput (`L=32`): `53,781.51 msg/sec`
- Main duration: `468,000 / 53,781.51 = 8.702 s`
- Main upper bound (`L=40`): `67,226.89 msg/sec`
- Total predicted time (`L=32`): `500,000 / 53,781.51 = 9.297 s`

Sample actuals:

- Warmup: `25,656.91 msg/sec`
- Main: `40,808.88 msg/sec`
- Overall: `39,305.39 msg/sec`
- Total runtime: `12.721 s`

Summary: prediction is higher than actual due to queueing/scheduling/connection overhead not fully captured by mean message RTT alone.
