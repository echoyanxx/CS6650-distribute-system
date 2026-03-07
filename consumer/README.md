# Consumer

Spring Boot RabbitMQ consumer that reads room queues and forwards each message to WebSocket broadcasters on `server-v2`.

## Pipeline

- RabbitMQ queue poll
- duplicate check and delivery tracking
- HTTP fan-out to one or more `server-v2` targets
- `basicAck` only after successful broadcast fan-out
- `basicNack(requeue=true)` on broadcast failure

## Features

- Configurable worker pool with room partitioning
- Backlog-based scaling between `CHAT_CONSUMER_MIN_WORKERS` and `CHAT_CONSUMER_MAX_WORKERS`
- Tunable queue polling via `CHAT_CONSUMER_PREFETCH_COUNT`, `CHAT_CONSUMER_BATCH_ACK_SIZE`, and `CHAT_CONSUMER_MAX_MESSAGES_PER_QUEUE_PER_CYCLE`
- At-least-once queue delivery
- In-memory duplicate suppression by `messageId`
- Health endpoint at `GET /health`

## Broadcast Target Configuration

You can run in either mode:

- Single target: `CHAT_CONSUMER_BROADCAST_BASE_URL=http://host:8080`
- Multi-target fan-out (Part 3): `CHAT_CONSUMER_BROADCAST_TARGETS=http://host1:8080,http://host2:8080,...`

If `CHAT_CONSUMER_BROADCAST_TARGETS` is set, it is used as the full fan-out target set. Otherwise, consumer falls back to `CHAT_CONSUMER_BROADCAST_BASE_URL`.

## Run Locally

This assumes:

- RabbitMQ is reachable
- `server-v2` is running on `http://localhost:8080`

```bash
cd consumer
mvn -Dmaven.repo.local=/tmp/chatflow-m2 spring-boot:run
```

Health check:

```bash
curl -i http://localhost:8081/health
```

## Part 3 Simplest Deployment Topology

- ALB fronts 4 `server-v2` instances
- RabbitMQ runs on dedicated EC2
- One consumer instance runs on separate EC2
- Consumer fans each message out directly to all 4 server private IPs

Example:

```bash
RABBITMQ_IP=35.95.12.54
S1=10.0.1.11
S2=10.0.1.12
S3=10.0.1.13
S4=10.0.1.14

nohup env \
CHAT_RABBITMQ_HOST=$RABBITMQ_IP \
CHAT_RABBITMQ_PORT=5672 \
CHAT_RABBITMQ_USERNAME=guest \
CHAT_RABBITMQ_PASSWORD=guest \
CHAT_RABBITMQ_VHOST=/ \
CHAT_CONSUMER_BROADCAST_TARGETS=http://$S1:8080,http://$S2:8080,http://$S3:8080,http://$S4:8080 \
CHAT_CONSUMER_MIN_WORKERS=2 \
CHAT_CONSUMER_MAX_WORKERS=8 \
java -jar ~/chatflow-chat-consumer.jar \
> ~/chatflow-consumer.log 2>&1 &
```

## Build

```bash
cd consumer
mvn -DskipTests package
```

## Part 4 Tuning Variables

Additional queue-tuning variables:

```bash
CHAT_CONSUMER_PREFETCH_COUNT=1
CHAT_CONSUMER_BATCH_ACK_SIZE=1
CHAT_CONSUMER_MAX_MESSAGES_PER_QUEUE_PER_CYCLE=1
```

## Deploy to EC2

From laptop:

```bash
cd consumer
mvn -DskipTests package
scp -i ../chat.pem -o IdentitiesOnly=yes target/chatflow-chat-consumer-0.0.1-SNAPSHOT.jar ec2-user@54.245.201.176:~/chatflow-chat-consumer.jar
```

On consumer EC2:

```bash
sudo yum update -y
sudo yum install -y java-17-amazon-corretto-headless
java -version
```

Then start with the Part 3 env vars shown above.

## Security Group Requirements

- RabbitMQ EC2: allow `5672` from consumer EC2
- Each `server-v2` EC2: allow `8080` from consumer EC2
- Consumer EC2: allow `8081` from your IP (optional, for health checks)

## Health Fields

`GET /health` includes:

- `rabbitMqConnected`
- `activeWorkers`
- `messagesProcessed`
- `duplicateMessages`
- `retryCount`
- `broadcastFailures`
- `queuedBacklog`
- `lagSamples`
- `lastMessageLagMs`
- `averageMessageLagMs`
- `maxMessageLagMs`
- `prefetchCount`
- `batchAckSize`
- `maxMessagesPerQueuePerCycle`
- `broadcastTargets`
- `workerStatuses`
