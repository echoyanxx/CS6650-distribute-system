# Deployment

Operational scripts and configuration for the Part 3/Part 4 EC2 deployment.

## Files

- `cluster.env.example` - cluster variables template
- `deploy-rabbitmq.sh` - copy the RabbitMQ compose file and start the broker on the RabbitMQ EC2
- `deploy-server-v2.sh` - build, copy, and restart `server-v2` on every server instance
- `deploy-consumer.sh` - build, copy, and restart the consumer with fan-out targets
- `check-cluster.sh` - quick health sweep for ALB, consumer, and all server instances

## ALB Settings

Use these values for the HTTP target group that fronts `server-v2`:

- Protocol/port: `HTTP:8080`
- Health check path: `/health`
- Interval: `30s`
- Timeout: `5s`
- Healthy threshold: `2`
- Unhealthy threshold: `3`
- Stickiness: enabled with `lb_cookie`
- Idle timeout: `> 60s` to avoid WebSocket `1006` disconnects

## Usage

1. Copy `cluster.env.example` to `cluster.env`.
2. Update the SSH key path, instance IPs, credentials, and any tuning values.
3. Start RabbitMQ:

```bash
./deployment/deploy-rabbitmq.sh
```

4. Deploy the producer tier:

```bash
./deployment/deploy-server-v2.sh
```

5. Deploy the consumer tier:

```bash
./deployment/deploy-consumer.sh
```

6. Validate health:

```bash
./deployment/check-cluster.sh
```

## Notes

- `SERVER_IDS` should be unique. They make ALB distribution evidence easier to attribute during Part 3/Part 4 validation.
- The deployment scripts assume Amazon Linux style home directories under `/home/ec2-user`.
- The scripts intentionally preserve the current RabbitMQ credentials and only restart the application processes.
