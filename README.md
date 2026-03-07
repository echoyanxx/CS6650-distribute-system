# ChatFlow Distributed Chat Project

Repository structure:

- `server/` - Original echo-only WebSocket server from the committed baseline.
- `server-v2/` - RabbitMQ-backed WebSocket producer and broadcaster.
- `consumer/` - RabbitMQ consumer application for room delivery.
- `deployment/` - EC2/ALB deployment scripts and cluster configuration templates.
- `monitoring/` - Cluster metrics collection and tuning-matrix tooling for Part 4.
- `client-part1/` - Part 1 multithreaded load testing client.
- `client-part2/` - Part 3 metrics-enhanced load testing client.
- `results/` - Test results and analysis documents.

## Quick Start

1. For the original baseline, start `server/` as the echo-only server.
2. For the queue-backed version, start `server-v2/` and `consumer/`.
3. For Part 3/Part 4 ALB tests, use `server-v2/README.md`, `consumer/README.md`, `deployment/README.md`, and `monitoring/README.md`.
4. Run load client:
`client-part1/README.md` for base load test.
`client-part2/README.md` for metrics/statistical analysis.
5. Store/report outcomes in `results/`.

## Notes

- Existing key files (`chat.pem`, `cs6650-lab1-key.pem`) remain at repository root for EC2 access.
