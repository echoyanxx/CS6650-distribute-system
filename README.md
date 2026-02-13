# ChatFlow Distributed Chat Project

Repository structure:

- `server/` - WebSocket server implementation with deployment instructions.
- `client-part1/` - Part 1 multithreaded load testing client.
- `client-part2/` - Part 3 metrics-enhanced load testing client.
- `results/` - Test results and analysis documents.

## Quick Start

1. Start server (see `server/README.md`).
2. Run load client:
`client-part1/README.md` for base load test.
`client-part2/README.md` for metrics/statistical analysis.
3. Store/report outcomes in `results/`.

## Notes

- Existing key files (`chat.pem`, `cs6650-lab1-key.pem`) remain at repository root for EC2 access.
