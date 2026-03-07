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

if [[ ${#SERVER_PUBLICS[@]} -eq 0 ]]; then
  echo "SERVER_PUBLICS is empty" >&2
  exit 1
fi

pushd "$ROOT_DIR/server-v2" >/dev/null
mvn -DskipTests package
popd >/dev/null

SERVER_JAR_LOCAL="$ROOT_DIR/server-v2/target/chatflow-chat-server-0.0.1-SNAPSHOT.jar"
SSH_OPTS=(-i "$KEY_PATH" -o IdentitiesOnly=yes -o StrictHostKeyChecking=no -o LogLevel=ERROR)

for idx in "${!SERVER_PUBLICS[@]}"; do
  host="${SERVER_PUBLICS[$idx]}"
  server_id="${SERVER_IDS[$idx]:-server-$((idx + 1))}"

  scp "${SSH_OPTS[@]}" "$SERVER_JAR_LOCAL" "$SSH_USER@$host:$CHAT_SERVER_JAR_REMOTE"

  ssh "${SSH_OPTS[@]}" "$SSH_USER@$host" "\
    pkill -f '^java -jar $CHAT_SERVER_JAR_REMOTE' || true; \
    nohup env \
      CHAT_RABBITMQ_HOST='$RABBIT_PRIVATE' \
      CHAT_RABBITMQ_PORT='$CHAT_RABBITMQ_PORT' \
      CHAT_RABBITMQ_USERNAME='$CHAT_RABBITMQ_USERNAME' \
      CHAT_RABBITMQ_PASSWORD='$CHAT_RABBITMQ_PASSWORD' \
      CHAT_RABBITMQ_VHOST='$CHAT_RABBITMQ_VHOST' \
      CHAT_SERVER_ID='$server_id' \
      $JAVA_BIN -jar '$CHAT_SERVER_JAR_REMOTE' \
      > '$CHAT_SERVER_LOG_REMOTE' 2>&1 &"
done

echo "server-v2 deployed to ${#SERVER_PUBLICS[@]} hosts"
