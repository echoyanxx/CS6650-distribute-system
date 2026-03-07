#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CONFIG_PATH="${1:-$ROOT_DIR/deployment/cluster.env}"

if [[ ! -f "$CONFIG_PATH" ]]; then
  echo "Missing config: $CONFIG_PATH" >&2
  exit 1
fi

# shellcheck source=/dev/null
source "$CONFIG_PATH"

SSH_OPTS=(-i "$KEY_PATH" -o IdentitiesOnly=yes -o StrictHostKeyChecking=no -o LogLevel=ERROR)
COMPOSE_REMOTE="/home/ec2-user/docker-compose.rabbitmq.yml"

scp "${SSH_OPTS[@]}" "$ROOT_DIR/server-v2/docker-compose.rabbitmq.yml" "$SSH_USER@$RABBIT_PUBLIC:$COMPOSE_REMOTE"

ssh "${SSH_OPTS[@]}" "$SSH_USER@$RABBIT_PUBLIC" "\
  sudo systemctl start docker; \
  if sudo docker ps -a --format '{{.Names}}' | grep -qx chatflow-rabbitmq; then \
    sudo docker start chatflow-rabbitmq >/dev/null; \
  else \
    if sudo docker compose version >/dev/null 2>&1; then \
      sudo docker compose -f '$COMPOSE_REMOTE' up -d; \
    else \
      sudo docker run -d \
        --name chatflow-rabbitmq \
        --restart unless-stopped \
        -p 5672:5672 \
        -p 15672:15672 \
        -e RABBITMQ_DEFAULT_USER='$CHAT_RABBITMQ_USERNAME' \
        -e RABBITMQ_DEFAULT_PASS='$CHAT_RABBITMQ_PASSWORD' \
        rabbitmq:3.13-management; \
    fi; \
  fi"

echo "RabbitMQ started on $RABBIT_PUBLIC"
