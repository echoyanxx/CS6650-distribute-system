# ChatFlow Database Design

## Database Choice Justification

PostgreSQL is the system of record for this assignment. It was chosen because it supports transactional batch inserts, transactional rollup updates, flexible SQL for the required room/user/history queries, and simple local deployment with Docker. It also integrates cleanly with Spring JDBC and HikariCP, which made prepared statements, batching, and connection pooling straightforward.

The main trade-off is that PostgreSQL is not the highest-ingest option for pure append-only analytics workloads. We accepted that trade-off because this assignment needs both high write throughput and flexible query support in one database.

## Complete Schema Design

The schema is defined in `database/01-schema.sql`.

Base table:
- `chat_messages`
  - primary key: `message_id UUID`
  - key fields: `room_id`, `user_id`, `message_ts`, `username`, `message_text`, `message_type`, `server_id`, `client_ip`
  - purpose: canonical message history for room-range queries, user-history queries, active-user counts, and top-user/top-room analytics

Rollup tables:
- `user_room_activity`
  - primary key: `(user_id, room_id)`
  - stores first activity, last activity, message count, and last message id
  - supports fast lookup of rooms a user has participated in
- `room_activity_minute`
  - primary key: `(bucket_minute, room_id)`
  - stores per-room minute aggregates
- `user_activity_minute`
  - primary key: `(bucket_minute, user_id)`
  - stores per-user minute aggregates
- `message_counts_second`
  - primary key: `bucket_second`
  - stores per-second message counts

Integrity table:
- `analytics_message_guard`
  - primary key: `message_id`
  - prevents double-counting analytics updates when stats messages are retried

## Indexing Strategy

Indexes were selected directly from the assignment’s query patterns:

- `(room_id, message_ts DESC, message_id)` on `chat_messages`
  - supports ordered room-range reads
- `(user_id, message_ts DESC, message_id)` on `chat_messages`
  - supports ordered user-history reads
- `(message_ts, user_id)` on `chat_messages`
  - supports active-user window scans
- `BRIN(message_ts)` on `chat_messages`
  - keeps large time-based scans efficient as the table grows
- `(user_id, last_activity DESC)` on `user_room_activity`
  - supports “rooms a user participated in” lookups

These indexes improve read performance for the required APIs, but they also add write cost. To control that trade-off, only indexes tied to explicit assignment queries were added.

## Scaling Considerations

The system scales writes by splitting the pipeline into three stages:

- delivery workers consume room queues and trigger broadcast
- DB writer workers consume `chat.persistence.queue` and batch insert into `chat_messages`
- stats workers consume `chat.persistence.stats` and update the rollup tables

RabbitMQ acts as the write-behind buffer between delivery and persistence, which prevents database work from blocking room fanout. This design keeps real-time delivery responsive while still persisting every message and maintaining analytics state.

The current design is suitable for a single-node local deployment. The next scaling steps would be:
- time partitioning for `chat_messages`
- more aggressive separation of analytics writes from raw inserts
- push-based consumers instead of polling workers if higher throughput is needed

## Backup and Recovery Approach

Local operational assets are included in:
- `database/docker-compose.postgres.yml`
- `database/backup-local.sh`
- `database/restore-local.sh`

Recovery behavior in the running system:
- raw message writes use `message_id` with `ON CONFLICT DO NOTHING`
- analytics rollups are protected by `analytics_message_guard`
- failed DB batches retry with exponential backoff
- repeated failures can open the circuit breaker temporarily
- messages that exhaust retries are routed to `chat.persistence.dlq`

Backups use `pg_dump`, and restore uses `psql` into a clean PostgreSQL instance. Because PostgreSQL is the only system of record, backup and restore stay simple and do not require cross-system coordination.
