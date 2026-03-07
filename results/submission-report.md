# ChatFlow Submission Report

## 1. Git Repository URL

Repository URL:

- [https://github.com/echoyanxx/CS6650-distribute-system](https://github.com/echoyanxx/CS6650-distribute-system)

Required repository folders present:

- [`server-v2/`](https://github.com/echoyanxx/CS6650-distribute-system/tree/main/server-v2)
- [`consumer/`](https://github.com/echoyanxx/CS6650-distribute-system/tree/main/consumer)
- [`deployment/`](https://github.com/echoyanxx/CS6650-distribute-system/tree/main/deployment)
- [`monitoring/`](https://github.com/echoyanxx/CS6650-distribute-system/tree/main/monitoring)

## 2. Architecture Document

Section 2 is provided as a separate PDF:

- [Architecture.pdf](https://github.com/echoyanxx/CS6650-distribute-system/blob/main/results/Architecture.pdf)

That PDF contains:

- system architecture diagram
- message flow sequence diagram
- queue topology design
- consumer threading model
- load balancing configuration
- failure handling strategies

## 3. Test Results

### Final Comparative Runs

All final runs used the same client profile:

- `25000` messages
- `400` warmup messages
- `16` client threads
- `10` rooms

| Scenario | Target | Throughput | Mean latency | p95 | p99 | Retries | Success/Fail |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| Single instance | direct `server-2` | 133.49 msg/sec | 73.98 ms | 143.47 ms | 177.68 ms | 4212 | 24998 / 2 |
| Load balanced | ALB with 2 healthy instances | 247.21 msg/sec | 52.43 ms | 118.20 ms | 150.40 ms | 920 | 25000 / 0 |
| Load balanced | ALB with 4 healthy instances | 330.94 msg/sec | 41.97 ms | 106.87 ms | 142.43 ms | 0 | 25000 / 0 |

### Queue Metrics Comparison

| Scenario | Queue profile | Avg queue depth | Peak queue depth | Observed avg lag |
| --- | --- | ---: | ---: | ---: |
| Single instance | sawtooth-like | 7.18 | 14 | 92.61 ms |
| 2-instance ALB | sawtooth-like | 12.55 | 31 | 45.57 ms |
| 4-instance ALB | stable plateau | 18.33 | 30 | 31.19 ms |

### Performance Improvement Analysis

- 2-instance ALB improved throughput by about `85%` over the single-instance run.
- 4-instance ALB improved throughput by about `148%` over the single-instance run.
- 4-instance ALB improved throughput by about `34%` over the 2-instance ALB run.
- Retries decreased from `4212` to `920` to `0` as capacity increased.
- The 4-instance ALB run produced the best latency profile and the cleanest queue shape.

### Load Distribution Evidence

During the 4-instance run, every backend contributed session deliveries:

- `34.218.230.161` (`server-1`): `10814`
- `54.244.137.19` (`server-2`): `7641`
- `34.211.75.154` (`server-3`): `12029`
- `35.89.243.217` (`server-4`): `12383`

Source artifact:

- [`results/part4/final/alb4-25k-cluster.csv`](https://github.com/echoyanxx/CS6650-distribute-system/blob/main/results/part4/final/alb4-25k-cluster.csv)

### Artifacts to Use for Screenshots

Client output files:

- single instance: [`results/part4/final/single-25k-client.txt`](https://github.com/echoyanxx/CS6650-distribute-system/blob/main/results/part4/final/single-25k-client.txt)
- 2-instance ALB: [`results/part4/final/alb2-25k-client.txt`](https://github.com/echoyanxx/CS6650-distribute-system/blob/main/results/part4/final/alb2-25k-client.txt)
- 4-instance ALB: [`results/part4/final/alb4-25k-client.txt`](https://github.com/echoyanxx/CS6650-distribute-system/blob/main/results/part4/final/alb4-25k-client.txt)

Queue and cluster metric files:

- [`results/part4/final/single-25k-cluster.csv`](https://github.com/echoyanxx/CS6650-distribute-system/blob/main/results/part4/final/single-25k-cluster.csv)
- [`results/part4/final/alb2-25k-cluster.csv`](https://github.com/echoyanxx/CS6650-distribute-system/blob/main/results/part4/final/alb2-25k-cluster.csv)
- [`results/part4/final/alb4-25k-cluster.csv`](https://github.com/echoyanxx/CS6650-distribute-system/blob/main/results/part4/final/alb4-25k-cluster.csv)
- [`results/part4/final/single-25k-queue-summary.md`](https://github.com/echoyanxx/CS6650-distribute-system/blob/main/results/part4/final/single-25k-queue-summary.md)
- [`results/part4/final/alb2-25k-queue-summary.md`](https://github.com/echoyanxx/CS6650-distribute-system/blob/main/results/part4/final/alb2-25k-queue-summary.md)
- [`results/part4/final/alb4-25k-queue-summary.md`](https://github.com/echoyanxx/CS6650-distribute-system/blob/main/results/part4/final/alb4-25k-queue-summary.md)

RabbitMQ Management screenshots to capture manually:

- queue depths over time during one ALB run
- publish / get / ack message rates
- RabbitMQ connection detail page showing producer and consumer connections

ALB screenshots to capture manually:

- target health / distribution view during the 4-instance run
- any request-count distribution panel available in the console

## 4. Configuration Details

### Queue Configuration Parameters

- RabbitMQ exchange: `chat.exchange`
- Routing key prefix: `room`
- Queue prefix: `room`
- Room count: `20`
- Channel pool size: `8`
- Message TTL: `60000 ms`
- Max queue length: `5000`
- Publish confirm timeout: `3000 ms`
- Circuit breaker threshold: `3`
- Circuit breaker open interval: `15000 ms`

### Consumer Configuration

- Worker range: `2` to `8`
- Backlog per worker: `25`
- Prefetch count: `20`
- Batch ACK size: `20`
- Max messages per queue per cycle: `20`
- Monitor interval: `5000 ms`
- Idle sleep: `50 ms`
- Retry backoff: `500 ms`
- Dedup TTL: `600000 ms`
- Broadcast fan-out target list: current private IPs of the `server-v2` instances

### ALB Settings

- ALB DNS: `loadBalancer-688670780.us-west-2.elb.amazonaws.com`
- Target protocol: `HTTP`
- Target port: `8080`
- Health check path: `/health`
- Stickiness enabled: yes
- Idle timeout: greater than `60s`

### Instance Types Used

| Role | Public IP | Instance ID | Instance type |
| --- | --- | --- | --- |
| RabbitMQ | `54.189.169.197` | `i-0101070f91680be85` | `t3.micro` |
| consumer | `35.87.20.116` | `i-08067a355927ecac5` | `t3.micro` |
| server-1 | `34.218.230.161` | `i-0e7d35c272534991a` | `t3.micro` |
| server-2 | `54.244.137.19` | `i-0984fdb1c7a2cb4c5` | `t3.micro` |
| server-3 | `34.211.75.154` | `i-0994c3aa02e2f417b` | `t3.micro` |
| server-4 | `35.89.243.217` | `i-0ae98429cbf51c334` | `t3.micro` |

## Supporting Documents

- architecture source: [`results/Architecture.pdf`](https://github.com/echoyanxx/CS6650-distribute-system/blob/main/results/Architecture.pdf)
- tuning/results source: [`results/part4-system-tuning.md`](https://github.com/echoyanxx/CS6650-distribute-system/blob/main/results/part4-system-tuning.md)
- deployment details: [`deployment/README.md`](https://github.com/echoyanxx/CS6650-distribute-system/blob/main/deployment/README.md)
- monitoring details: [`monitoring/README.md`](https://github.com/echoyanxx/CS6650-distribute-system/blob/main/monitoring/README.md)
