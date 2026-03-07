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

pushd "$ROOT_DIR/consumer" >/dev/null
mvn -DskipTests package
popd >/dev/null

CONSUMER_JAR_LOCAL="$ROOT_DIR/consumer/target/chatflow-chat-consumer-0.0.1-SNAPSHOT.jar"
SSH_OPTS=(-i "$KEY_PATH" -o IdentitiesOnly=yes -o StrictHostKeyChecking=no -o LogLevel=ERROR)
target_urls=()
for private_ip in "${SERVER_PRIVATES[@]}"; do
  target_urls+=("http://$private_ip:8080")
done

fanout_targets="$(IFS=,; printf '%s' "${target_urls[*]}")"

scp "${SSH_OPTS[@]}" "$CONSUMER_JAR_LOCAL" "$SSH_USER@$CONSUMER_PUBLIC:$CHAT_CONSUMER_JAR_REMOTE"

ssh "${SSH_OPTS[@]}" "$SSH_USER@$CONSUMER_PUBLIC" "\
  pkill -f '^java -jar $CHAT_CONSUMER_JAR_REMOTE' || true; \
  nohup env \
    CHAT_RABBITMQ_HOST='$RABBIT_PRIVATE' \
    CHAT_RABBITMQ_PORT='$CHAT_RABBITMQ_PORT' \
    CHAT_RABBITMQ_USERNAME='$CHAT_RABBITMQ_USERNAME' \
    CHAT_RABBITMQ_PASSWORD='$CHAT_RABBITMQ_PASSWORD' \
    CHAT_RABBITMQ_VHOST='$CHAT_RABBITMQ_VHOST' \
    CHAT_CONSUMER_BROADCAST_TARGETS='$fanout_targets' \
    CHAT_CONSUMER_MIN_WORKERS='$CHAT_CONSUMER_MIN_WORKERS' \
    CHAT_CONSUMER_MAX_WORKERS='$CHAT_CONSUMER_MAX_WORKERS' \
    CHAT_CONSUMER_BACKLOG_PER_WORKER='$CHAT_CONSUMER_BACKLOG_PER_WORKER' \
    CHAT_CONSUMER_PREFETCH_COUNT='$CHAT_CONSUMER_PREFETCH_COUNT' \
    CHAT_CONSUMER_BATCH_ACK_SIZE='$CHAT_CONSUMER_BATCH_ACK_SIZE' \
    CHAT_CONSUMER_MAX_MESSAGES_PER_QUEUE_PER_CYCLE='$CHAT_CONSUMER_MAX_MESSAGES_PER_QUEUE_PER_CYCLE' \
    CHAT_CONSUMER_MONITOR_INTERVAL_MS='$CHAT_CONSUMER_MONITOR_INTERVAL_MS' \
    CHAT_CONSUMER_IDLE_SLEEP_MS='$CHAT_CONSUMER_IDLE_SLEEP_MS' \
    CHAT_CONSUMER_RETRY_BACKOFF_MS='$CHAT_CONSUMER_RETRY_BACKOFF_MS' \
    $JAVA_BIN -jar '$CHAT_CONSUMER_JAR_REMOTE' \
    > '$CHAT_CONSUMER_LOG_REMOTE' 2>&1 &"

echo "consumer deployed to $CONSUMER_PUBLIC"
