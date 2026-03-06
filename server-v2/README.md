# Server V2

Spring Boot WebSocket server that accepts client WebSocket messages, publishes them to RabbitMQ, and exposes an internal HTTP broadcast endpoint for the separate consumer application.

## Endpoints

- WebSocket: `/chat/{roomId}`
- Health: `GET /health`
- Internal broadcaster: `POST /internal/messages/broadcast`

## RabbitMQ Topology

The server publishes validated chat events to RabbitMQ instead of echoing the message payload back over the WebSocket.

- Exchange: `chat.exchange` (`topic`, durable)
- Routing keys: `room.{roomId}`
- Queues: `room.1` through `room.20`
- Queue limits:
  - `x-message-ttl=60000`
  - `x-max-length=5000`

Published message format:

```json
{
  "messageId": "UUID",
  "roomId": "string",
  "userId": "string",
  "username": "string",
  "message": "string",
  "timestamp": "ISO-8601",
  "messageType": "TEXT|JOIN|LEAVE",
  "serverId": "string",
  "clientIp": "string"
}
```

## Run RabbitMQ Locally

With Docker:

```bash
cd server-v2
docker compose -f docker-compose.rabbitmq.yml up -d
```

RabbitMQ ports:

- AMQP: `localhost:5672`
- Management UI: `http://localhost:15672`

Default credentials:

- Username: `guest`
- Password: `guest`

## Runtime Role

`server-v2` is responsible for:

- validating inbound WebSocket messages
- publishing valid messages to RabbitMQ
- keeping room and session state for connected WebSocket clients
- receiving consumer-delivered messages on `/internal/messages/broadcast`
- broadcasting those messages to all connected sessions in the room

This means `server-v2` is not the consumer. The separate app under `consumer/` pulls from RabbitMQ and calls the internal broadcast endpoint.

## Part 3 Load Balancing (Simplest Setup)

Recommended simplest setup that meets the assignment requirements:

- 4 EC2 instances running `server-v2` on port `8080`
- 1 RabbitMQ EC2 instance
- 1 consumer EC2 instance running `consumer/`
- 1 AWS Application Load Balancer (ALB) in front of the 4 `server-v2` instances
- Consumer configured with `CHAT_CONSUMER_BROADCAST_TARGETS` pointing to all 4 server private IPs

### ALB Configuration (AWS Console)

1. Create an ALB (internet-facing) in the same VPC/subnets as your server instances.
2. Create a target group for `server-v2`:
   - Target type: `Instances`
   - Protocol/port: `HTTP:8080`
   - Health check path: `/health`
   - Health check interval: `30` seconds
   - Health check timeout: `5` seconds
   - Healthy threshold: `2`
   - Unhealthy threshold: `3`
3. Register all 4 server instances in that target group.
4. Listener:
   - `HTTP:80` (or `HTTPS:443`) forwarding to the target group
5. Target group stickiness:
   - Enable stickiness (`lb_cookie`)
   - Set cookie duration (e.g. `1 day`)
6. ALB idle timeout:
   - Set to `> 60` seconds (e.g. `120` seconds)

### Why Consumer Fan-Out Is Needed

Clients connected through ALB may land on different server instances. Consumer fan-out to all server instances ensures room broadcasts reach participants regardless of which backend instance they are connected to.

### Server Start Command (Each Server Instance)

```bash
nohup env \
CHAT_RABBITMQ_HOST=35.95.12.54 \
CHAT_RABBITMQ_PORT=5672 \
CHAT_RABBITMQ_USERNAME=guest \
CHAT_RABBITMQ_PASSWORD=guest \
CHAT_RABBITMQ_VHOST=/ \
CHAT_SERVER_ID=server-a \
java -jar ~/chatflow-chat-server-0.0.1-SNAPSHOT.jar \
> ~/chatflow-server-v2.log 2>&1 &
```

Use a unique `CHAT_SERVER_ID` per instance (`server-a`, `server-b`, `server-c`, `server-d`).

## Run the Server

By default, the server connects to a RabbitMQ broker on `localhost:5672`.

### Use Local RabbitMQ

```bash
cd server-v2
mvn -Dmaven.repo.local=/tmp/chatflow-m2 spring-boot:run
```

Server starts on `http://localhost:8080`.

The server will create the exchange, room queues, and bindings during startup if RabbitMQ is reachable.

### Use RabbitMQ on EC2

Set the broker host and credentials when starting the server:

```bash
RABBITMQ_IP=35.164.22.248

cd server-v2

CHAT_RABBITMQ_HOST=$RABBITMQ_IP \
CHAT_RABBITMQ_PORT=5672 \
CHAT_RABBITMQ_USERNAME=chatflow \
CHAT_RABBITMQ_PASSWORD=chatflowpass \
CHAT_RABBITMQ_VHOST=/ \
CHAT_RABBITMQ_EXCHANGE=chat.exchange \
CHAT_SERVER_ID=local-server-1 \
mvn -Dmaven.repo.local=/tmp/chatflow-m2 spring-boot:run
```

Use your actual RabbitMQ username and password if they differ from the example above.

### Validated Remote RabbitMQ Example

This exact setup was verified end-to-end against the current EC2 RabbitMQ broker:

```bash
RABBITMQ_IP=44.248.73.198

cd server-v2

CHAT_RABBITMQ_HOST=$RABBITMQ_IP \
CHAT_RABBITMQ_PORT=5672 \
CHAT_RABBITMQ_USERNAME=guest \
CHAT_RABBITMQ_PASSWORD=guest \
CHAT_RABBITMQ_VHOST=/ \
CHAT_SERVER_ID=local-server-v2 \
mvn -Dmaven.repo.local=/tmp/chatflow-m2 spring-boot:run
```

In this validated setup, the broker accepted remote `guest/guest`. Do not assume that will work on a different RabbitMQ deployment unless it is configured the same way.

## Configuration

The RabbitMQ producer is configured through environment variables:

```bash
CHAT_RABBITMQ_ENABLED=true
CHAT_RABBITMQ_HOST=localhost
CHAT_RABBITMQ_PORT=5672
CHAT_RABBITMQ_USERNAME=guest
CHAT_RABBITMQ_PASSWORD=guest
CHAT_RABBITMQ_VHOST=/
CHAT_RABBITMQ_EXCHANGE=chat.exchange
CHAT_RABBITMQ_ROOM_COUNT=20
CHAT_RABBITMQ_CHANNEL_POOL_SIZE=8
CHAT_RABBITMQ_MESSAGE_TTL_MS=60000
CHAT_RABBITMQ_MAX_QUEUE_LENGTH=5000
CHAT_RABBITMQ_PUBLISH_CONFIRM_TIMEOUT_MS=3000
CHAT_RABBITMQ_CIRCUIT_THRESHOLD=3
CHAT_RABBITMQ_CIRCUIT_OPEN_MS=15000
CHAT_SERVER_ID=chat-server-1
```

Example local run:

```bash
cd server-v2
CHAT_SERVER_ID=local-server-1 mvn -Dmaven.repo.local=/tmp/chatflow-m2 spring-boot:run
```

## Build

```bash
cd server-v2
mvn -DskipTests package
```

## Deploy to EC2 (Jar)

From local machine:

```bash
cd server-v2
mvn -DskipTests package
scp -i ../chat.pem -o IdentitiesOnly=yes target/chatflow-chat-server-0.0.1-SNAPSHOT.jar ec2-user@<EC2_PUBLIC_IP>:~/chatflow.jar
```

On EC2:

```bash
CHAT_RABBITMQ_HOST=<RABBITMQ_PRIVATE_IP> CHAT_SERVER_ID=server-a java -jar ~/chatflow.jar
```

Run in background:

```bash
nohup env CHAT_RABBITMQ_HOST=<RABBITMQ_PRIVATE_IP> CHAT_SERVER_ID=server-a java -jar ~/chatflow.jar > ~/chatflow.log 2>&1 &
```

For the assignment deployment model:

- WebSocket server runs on one EC2 instance
- RabbitMQ runs on a separate EC2 instance
- The server publishes to RabbitMQ over the broker's private IP or private DNS name

## Deploy RabbitMQ to EC2 with Docker

On the RabbitMQ EC2 instance, install Docker:

```bash
sudo yum update -y
sudo yum install -y docker
sudo systemctl enable docker
sudo systemctl start docker
sudo usermod -aG docker ec2-user
```

Install Docker Compose plugin:

```bash
DOCKER_CONFIG=${DOCKER_CONFIG:-$HOME/.docker}
mkdir -p "$DOCKER_CONFIG/cli-plugins"
curl -SL https://github.com/docker/compose/releases/download/v2.39.1/docker-compose-linux-x86_64 -o "$DOCKER_CONFIG/cli-plugins/docker-compose"
chmod +x "$DOCKER_CONFIG/cli-plugins/docker-compose"
docker compose version
```

Log out and back in so the `docker` group change applies, then copy the compose file to the instance:

```bash
scp -i ../chat.pem -o IdentitiesOnly=yes docker-compose.rabbitmq.yml ec2-user@<RABBITMQ_EC2_PUBLIC_IP>:~/docker-compose.rabbitmq.yml
```

Start RabbitMQ on the EC2 instance:

```bash
docker compose -f ~/docker-compose.rabbitmq.yml up -d
docker compose -f ~/docker-compose.rabbitmq.yml ps
docker logs chatflow-rabbitmq --tail 50
```

Stop or restart RabbitMQ later with:

```bash
docker compose -f ~/docker-compose.rabbitmq.yml stop
docker compose -f ~/docker-compose.rabbitmq.yml start
docker compose -f ~/docker-compose.rabbitmq.yml down
```

Verify the broker is listening:

```bash
sudo ss -ltnp | grep 5672
sudo ss -ltnp | grep 15672
```

Recommended security group rules for the RabbitMQ EC2 instance:

- Allow TCP `5672` only from the WebSocket server EC2 security group
- Allow TCP `15672` only from your own IP address if you need the management UI
- Do not expose `5672` to `0.0.0.0/0`

Then start the WebSocket server on its EC2 instance pointing to the RabbitMQ private IP:

```bash
CHAT_RABBITMQ_HOST=<RABBITMQ_PRIVATE_IP> CHAT_RABBITMQ_PORT=5672 CHAT_SERVER_ID=server-a java -jar ~/chatflow.jar
```

## Verify

```bash
curl -i http://localhost:8080/health
```

The health payload includes RabbitMQ producer state and current room broadcast counters:

- `rabbitMqConnected`
- `availableChannels`
- `activeRooms`
- `activeUsers`
- `messagesBroadcast`
- `sessionDeliveries`
- `queueCircuitOpen`

External check:

```bash
curl -i http://<EC2_PUBLIC_IP>:8080/health
```

A successful WebSocket publish now returns a lightweight acknowledgement similar to:

```json
{
  "status": "SUCCESS",
  "roomId": "1",
  "serverTimestamp": "2026-03-03T22:00:00Z",
  "messageId": "4ad5f2ba-2a0d-4fd9-a787-4b7c6be79b2d",
  "brokerExchange": "chat.exchange",
  "routingKey": "room.1"
}
```

If RabbitMQ is unavailable, the server returns an error response over the WebSocket instead of echoing the message.

## End-to-End Flow

For the queue-backed chat flow, run both:

1. `server-v2/` for WebSocket ingress and room broadcasting
2. `consumer/` for RabbitMQ consumption and delivery back into `server-v2`

Expected sequence for one chat message:

1. Client sends message to `ws://<host>:8080/chat/{roomId}`
2. `server-v2` validates and publishes to RabbitMQ
3. Consumer reads from `room.{roomId}`
4. Consumer calls `POST /internal/messages/broadcast`
5. `server-v2` broadcasts the queued message to connected WebSocket sessions in that room

## Part 3 Validation Checklist

1. Connection distribution:
   - Open many WebSocket connections through ALB DNS.
   - Confirm connections spread across the 4 instances (via per-instance logs or `/health` checks).
2. Sticky session behavior:
   - Reconnect the same client and confirm it stays pinned while cookie is valid.
3. Failover:
   - Stop one server instance process.
   - Confirm ALB marks it unhealthy and new connections route to healthy instances.
4. Latency impact:
   - Run `client-part2` against ALB DNS:
     - `--host=<ALB_DNS_NAME> --port=80 --scheme=ws`
   - Compare p95/p99 latency and throughput against your single-server baseline.
