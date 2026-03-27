CREATE TABLE IF NOT EXISTS chat_messages (
  message_id UUID PRIMARY KEY,
  room_id INTEGER NOT NULL,
  user_id INTEGER NOT NULL,
  username VARCHAR(32) NOT NULL,
  message_text TEXT NOT NULL,
  message_ts TIMESTAMPTZ NOT NULL,
  message_type VARCHAR(16) NOT NULL,
  server_id VARCHAR(64) NOT NULL,
  client_ip TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS user_room_activity (
  user_id INTEGER NOT NULL,
  room_id INTEGER NOT NULL,
  first_activity TIMESTAMPTZ NOT NULL,
  last_activity TIMESTAMPTZ NOT NULL,
  message_count BIGINT NOT NULL DEFAULT 0,
  last_message_id UUID,
  PRIMARY KEY (user_id, room_id)
);

CREATE TABLE IF NOT EXISTS room_activity_minute (
  bucket_minute TIMESTAMPTZ NOT NULL,
  room_id INTEGER NOT NULL,
  message_count BIGINT NOT NULL DEFAULT 0,
  last_activity TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (bucket_minute, room_id)
);

CREATE TABLE IF NOT EXISTS user_activity_minute (
  bucket_minute TIMESTAMPTZ NOT NULL,
  user_id INTEGER NOT NULL,
  message_count BIGINT NOT NULL DEFAULT 0,
  last_activity TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (bucket_minute, user_id)
);

CREATE TABLE IF NOT EXISTS message_counts_second (
  bucket_second TIMESTAMPTZ PRIMARY KEY,
  message_count BIGINT NOT NULL DEFAULT 0,
  last_activity TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS analytics_message_guard (
  message_id UUID PRIMARY KEY,
  message_ts TIMESTAMPTZ NOT NULL,
  processed_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_chat_messages_room_time
  ON chat_messages (room_id, message_ts DESC, message_id);

CREATE INDEX IF NOT EXISTS idx_chat_messages_user_time
  ON chat_messages (user_id, message_ts DESC, message_id);

CREATE INDEX IF NOT EXISTS idx_chat_messages_time_user
  ON chat_messages (message_ts, user_id);

CREATE INDEX IF NOT EXISTS idx_chat_messages_time_brin
  ON chat_messages USING BRIN (message_ts);

CREATE INDEX IF NOT EXISTS idx_user_room_activity_user_last
  ON user_room_activity (user_id, last_activity DESC);

CREATE INDEX IF NOT EXISTS idx_room_activity_minute_room
  ON room_activity_minute (room_id, bucket_minute DESC);

CREATE INDEX IF NOT EXISTS idx_user_activity_minute_user
  ON user_activity_minute (user_id, bucket_minute DESC);
