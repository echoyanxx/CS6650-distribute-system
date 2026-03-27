# ChatFlow Database Design

## Database Choice Justification

PostgreSQL is the system of record for this assignment.

Why PostgreSQL was chosen:
- it supports transactional batch inserts and transactional rollup updates in the same system
- it handles the required room-range and user-history queries well with composite indexes
- it is easy to run locally with Docker, which matches the local-first assignment plan
- it integrates cleanly with Spring JDBC and HikariCP, so the consumer can use prepared statements and pooled connections

Trade-off summary:
- PostgreSQL is not the absolute highest-ingest option for append-only analytics workloads
- in exchange, it gives stronger query flexibility, simpler recovery, and a single relational source of truth for both core queries and analytics

## Complete Schema Design

The schema lives in `database/01-schema.sql` and is organized into one raw message table plus rollup tables.

Core tables:

- `chat_messages`
  - primary key: `message_id UUID`
  - key fields: `room_id`, `user_id`, `message_ts`, `username`, `message_text`, `message_type`, `server_id`, `client_ip`
  - role: canonical persisted message history and source for the core queries
- `user_room_activity`
  - primary key: `(user_id, room_id)`
  - fields: `first_activity`, `last_activity`, `message_count`, `last_message_id`
  - role: fast lookup of rooms a user participated in

Analytics rollup tables:

- `room_activity_minute`
  - primary key: `(bucket_minute, room_id)`
  - role: room activity aggregates by minute
- `user_activity_minute`
  - primary key: `(bucket_minute, user_id)`
  - role: user activity aggregates by minute
- `message_counts_second`
  - primary key: `bucket_second`
  - role: per-second message statistics

Integrity / idempotency helper:

- `analytics_message_guard`
  - primary key: `message_id`
  - role: prevents double-counting in rollups when analytics messages are retried

## Indexing Strategy

Primary access patterns and matching indexes:

- Room time-range query:
  - index: `(room_id, message_ts DESC, message_id)`
  - supports ordered reads for `roomId + startTime + endTime`
- User history query:
  - index: `(user_id, message_ts DESC, message_id)`
  - supports ordered reads for one user across rooms
- Active-user window query:
  - index: `(message_ts, user_id)`
  - plus BRIN index on `message_ts`
  - supports distinct-user scans in time windows while keeping broader scans efficient
- Rooms-for-user query:
  - index: `(user_id, last_activity DESC)` on `user_room_activity`
  - supports fast retrieval of a user’s recent room participation

Selectivity / write trade-off:

- the composite room/user indexes match the assignment’s most selective read predicates directly
- the BRIN index keeps time-based scans lightweight as the base table grows
- every additional index increases write cost, so only indexes tied to an explicit assignment query were added

## Scaling Considerations

The implementation scales writes by separating the pipeline into stages:

- delivery workers consume room queues and trigger broadcast
- DB writer workers consume `chat.persistence.queue` and batch insert into `chat_messages`
- stats workers consume `chat.persistence.stats` and upsert rollup tables

Why this helps:

- RabbitMQ acts as the write-behind buffer between delivery and persistence
- slow DB writes do not directly block room message fanout
- analytics updates are separated from raw inserts so they can lag slightly without affecting real-time delivery

Current scaling limits / next steps:

- `chat_messages` is still a single table, so time partitioning would be the next scaling step
- rollup writes share the same PostgreSQL instance, so a future version could isolate analytics more aggressively
- the current worker model uses polling; moving to a push-based consumer pattern could reduce overhead at higher scale

## Backup and Recovery Approach

Local operational assets:

- backup script: `database/backup-local.sh`
- restore script: `database/restore-local.sh`
- startup/deployment: `database/docker-compose.postgres.yml`

Recovery behavior in the running system:

- message writes are idempotent through `message_id` with `ON CONFLICT DO NOTHING`
- analytics rollups are protected by `analytics_message_guard`
- failed persistence or analytics batches retry with exponential backoff
- repeated DB failures can open the circuit breaker temporarily
- batches that exhaust retries are written to `chat.persistence.dlq` for inspection and replay

Backup strategy:

- use `pg_dump` for logical backups during reportable runs
- restore with `psql` into a clean local PostgreSQL instance
- because PostgreSQL is the single source of truth, the backup boundary is simple and does not require coordinating multiple datastores
