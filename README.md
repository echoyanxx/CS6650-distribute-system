# ChatFlow Distributed Chat Project

Repository structure:

- `server/` - Original echo-only WebSocket server from the committed baseline.
- `server-v2/` - RabbitMQ-backed WebSocket producer and broadcaster.
- `consumer/` - RabbitMQ consumer application for room delivery.
- `consumer-v3/` - RabbitMQ consumer with PostgreSQL persistence, analytics rollups, and report API.
- `database/` - Local PostgreSQL schema, compose file, and backup/restore helpers.
- `deployment/` - EC2/ALB deployment scripts and cluster configuration templates.
- `monitoring/` - Cluster metrics collection and tuning-matrix tooling for Part 4.
- `load-tests/` - Local persistence-assignment scenario configs, screenshots, generated results, and final Part 5 writeups.
- `client-part1/` - Part 1 multithreaded load testing client.
- `client-part2/` - Part 3 metrics-enhanced load testing client.
- `results/` - Miscellaneous result files outside the Part 5 submission bundle.

## Quick Start

1. For the original baseline, start `server/` as the echo-only server.
2. For the queue-backed version, start `server-v2/` and `consumer/`.
3. For the persistence/analytics version, start PostgreSQL from `database/`, RabbitMQ from `server-v2/docker-compose.rabbitmq.yml`, then run `server-v2/` and `consumer-v3/`.
4. For Part 3/Part 4 ALB tests, use `server-v2/README.md`, `consumer/README.md`, `deployment/README.md`, and `monitoring/README.md`.
5. Run load client:
`client-part1/README.md` for base load test.
`client-part2/README.md` for metrics/statistical analysis.
`monitoring/run_queue_backed_load_test.sh` for the persistence assignment client/report flow.
6. Store/report the persistence-assignment outcomes in `load-tests/results/`.

## Notes

- Existing key files (`chat.pem`, `cs6650-lab1-key.pem`) remain at repository root for EC2 access.
