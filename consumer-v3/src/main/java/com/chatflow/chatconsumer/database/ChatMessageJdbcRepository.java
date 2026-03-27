package com.chatflow.chatconsumer.database;

import com.chatflow.chatconsumer.model.QueuedChatMessage;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class ChatMessageJdbcRepository {

  private static final String INSERT_MESSAGE_SQL = """
      INSERT INTO chat_messages (
        message_id,
        room_id,
        user_id,
        username,
        message_text,
        message_ts,
        message_type,
        server_id,
        client_ip
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT (message_id) DO NOTHING
      """;

  private static final String INSERT_GUARD_SQL = """
      INSERT INTO analytics_message_guard (
        message_id,
        message_ts,
        processed_at
      ) VALUES (?, ?, now())
      ON CONFLICT (message_id) DO NOTHING
      """;

  private static final String UPSERT_USER_ROOM_SQL = """
      INSERT INTO user_room_activity (
        user_id,
        room_id,
        first_activity,
        last_activity,
        message_count,
        last_message_id
      ) VALUES (?, ?, ?, ?, 1, ?)
      ON CONFLICT (user_id, room_id) DO UPDATE
      SET
        first_activity = LEAST(user_room_activity.first_activity, EXCLUDED.first_activity),
        last_activity = GREATEST(user_room_activity.last_activity, EXCLUDED.last_activity),
        message_count = user_room_activity.message_count + 1,
        last_message_id = EXCLUDED.last_message_id
      """;

  private static final String UPSERT_ROOM_MINUTE_SQL = """
      INSERT INTO room_activity_minute (
        bucket_minute,
        room_id,
        message_count,
        last_activity
      ) VALUES (?, ?, 1, ?)
      ON CONFLICT (bucket_minute, room_id) DO UPDATE
      SET
        message_count = room_activity_minute.message_count + 1,
        last_activity = GREATEST(room_activity_minute.last_activity, EXCLUDED.last_activity)
      """;

  private static final String UPSERT_USER_MINUTE_SQL = """
      INSERT INTO user_activity_minute (
        bucket_minute,
        user_id,
        message_count,
        last_activity
      ) VALUES (?, ?, 1, ?)
      ON CONFLICT (bucket_minute, user_id) DO UPDATE
      SET
        message_count = user_activity_minute.message_count + 1,
        last_activity = GREATEST(user_activity_minute.last_activity, EXCLUDED.last_activity)
      """;

  private static final String UPSERT_SECOND_SQL = """
      INSERT INTO message_counts_second (
        bucket_second,
        message_count,
        last_activity
      ) VALUES (?, 1, ?)
      ON CONFLICT (bucket_second) DO UPDATE
      SET
        message_count = message_counts_second.message_count + 1,
        last_activity = GREATEST(message_counts_second.last_activity, EXCLUDED.last_activity)
      """;

  private final DataSource dataSource;
  private final JdbcTemplate jdbcTemplate;

  public ChatMessageJdbcRepository(DataSource dataSource, JdbcTemplate jdbcTemplate) {
    this.dataSource = dataSource;
    this.jdbcTemplate = jdbcTemplate;
  }

  public DatabaseWriteResult insertMessages(List<QueuedChatMessage> messages) throws SQLException {
    if (messages.isEmpty()) {
      return new DatabaseWriteResult(0, 0);
    }

    try (Connection connection = dataSource.getConnection()) {
      connection.setAutoCommit(false);
      try (PreparedStatement statement = connection.prepareStatement(INSERT_MESSAGE_SQL)) {
        for (QueuedChatMessage message : messages) {
          bindMessage(statement, message);
          statement.addBatch();
        }

        int[] results = statement.executeBatch();
        connection.commit();
        int inserted = 0;
        int duplicates = 0;
        for (int result : results) {
          if (result > 0) {
            inserted++;
          } else {
            duplicates++;
          }
        }
        return new DatabaseWriteResult(inserted, duplicates);
      } catch (SQLException exception) {
        connection.rollback();
        throw exception;
      } finally {
        connection.setAutoCommit(true);
      }
    }
  }

  public int applyAnalyticsBatch(List<QueuedChatMessage> messages) throws SQLException {
    if (messages.isEmpty()) {
      return 0;
    }

    try (Connection connection = dataSource.getConnection()) {
      connection.setAutoCommit(false);
      try (
          PreparedStatement guardStatement = connection.prepareStatement(INSERT_GUARD_SQL);
          PreparedStatement userRoomStatement = connection.prepareStatement(UPSERT_USER_ROOM_SQL);
          PreparedStatement roomMinuteStatement = connection.prepareStatement(UPSERT_ROOM_MINUTE_SQL);
          PreparedStatement userMinuteStatement = connection.prepareStatement(UPSERT_USER_MINUTE_SQL);
          PreparedStatement secondStatement = connection.prepareStatement(UPSERT_SECOND_SQL)
      ) {
        for (QueuedChatMessage message : messages) {
          Instant messageInstant = parseTimestamp(message.timestamp());
          guardStatement.setObject(1, java.util.UUID.fromString(message.messageId()));
          guardStatement.setTimestamp(2, Timestamp.from(messageInstant));
          guardStatement.addBatch();
        }

        int[] guardResults = guardStatement.executeBatch();
        int processed = 0;
        for (int index = 0; index < messages.size(); index++) {
          if (guardResults[index] <= 0) {
            continue;
          }

          processed++;
          QueuedChatMessage message = messages.get(index);
          Instant messageInstant = parseTimestamp(message.timestamp());
          Timestamp ts = Timestamp.from(messageInstant);
          Timestamp minuteBucket = Timestamp.from(messageInstant.truncatedTo(ChronoUnit.MINUTES));
          Timestamp secondBucket = Timestamp.from(messageInstant.truncatedTo(ChronoUnit.SECONDS));
          int userId = Integer.parseInt(message.userId());
          int roomId = Integer.parseInt(message.roomId());

          userRoomStatement.setInt(1, userId);
          userRoomStatement.setInt(2, roomId);
          userRoomStatement.setTimestamp(3, ts);
          userRoomStatement.setTimestamp(4, ts);
          userRoomStatement.setObject(5, java.util.UUID.fromString(message.messageId()));
          userRoomStatement.addBatch();

          roomMinuteStatement.setTimestamp(1, minuteBucket);
          roomMinuteStatement.setInt(2, roomId);
          roomMinuteStatement.setTimestamp(3, ts);
          roomMinuteStatement.addBatch();

          userMinuteStatement.setTimestamp(1, minuteBucket);
          userMinuteStatement.setInt(2, userId);
          userMinuteStatement.setTimestamp(3, ts);
          userMinuteStatement.addBatch();

          secondStatement.setTimestamp(1, secondBucket);
          secondStatement.setTimestamp(2, ts);
          secondStatement.addBatch();
        }

        if (processed > 0) {
          userRoomStatement.executeBatch();
          roomMinuteStatement.executeBatch();
          userMinuteStatement.executeBatch();
          secondStatement.executeBatch();
        }

        connection.commit();
        return processed;
      } catch (SQLException exception) {
        connection.rollback();
        throw exception;
      } finally {
        connection.setAutoCommit(true);
      }
    }
  }

  public Optional<Integer> resolveBusiestRoom(Instant start, Instant end) {
    List<Integer> results = jdbcTemplate.query(
        """
            SELECT room_id
            FROM chat_messages
            WHERE message_ts >= ? AND message_ts <= ?
            GROUP BY room_id
            ORDER BY COUNT(*) DESC, room_id ASC
            LIMIT 1
            """,
        (resultSet, rowNum) -> resultSet.getInt("room_id"),
        Timestamp.from(start),
        Timestamp.from(end)
    );
    return results.isEmpty() ? Optional.empty() : Optional.of(results.get(0));
  }

  public Optional<Integer> resolveMostActiveUser(Instant start, Instant end) {
    List<Integer> results = jdbcTemplate.query(
        """
            SELECT user_id
            FROM chat_messages
            WHERE message_ts >= ? AND message_ts <= ?
            GROUP BY user_id
            ORDER BY COUNT(*) DESC, user_id ASC
            LIMIT 1
            """,
        (resultSet, rowNum) -> resultSet.getInt("user_id"),
        Timestamp.from(start),
        Timestamp.from(end)
    );
    return results.isEmpty() ? Optional.empty() : Optional.of(results.get(0));
  }

  public List<Map<String, Object>> findRoomMessages(int roomId, Instant start, Instant end, int limit) {
    return jdbcTemplate.queryForList(
        """
            SELECT
              message_id AS "messageId",
              room_id AS "roomId",
              user_id AS "userId",
              username,
              message_text AS message,
              message_ts AS timestamp,
              message_type AS "messageType",
              server_id AS "serverId",
              client_ip AS "clientIp"
            FROM chat_messages
            WHERE room_id = ? AND message_ts >= ? AND message_ts <= ?
            ORDER BY message_ts ASC, message_id ASC
            LIMIT ?
            """,
        roomId,
        Timestamp.from(start),
        Timestamp.from(end),
        limit
    );
  }

  public List<Map<String, Object>> findUserMessageHistory(int userId, Instant start, Instant end, int limit) {
    return jdbcTemplate.queryForList(
        """
            SELECT
              message_id AS "messageId",
              room_id AS "roomId",
              user_id AS "userId",
              username,
              message_text AS message,
              message_ts AS timestamp,
              message_type AS "messageType",
              server_id AS "serverId",
              client_ip AS "clientIp"
            FROM chat_messages
            WHERE user_id = ? AND message_ts >= ? AND message_ts <= ?
            ORDER BY message_ts DESC, message_id DESC
            LIMIT ?
            """,
        userId,
        Timestamp.from(start),
        Timestamp.from(end),
        limit
    );
  }

  public long countActiveUsers(Instant start, Instant end) {
    Long result = jdbcTemplate.queryForObject(
        """
            SELECT COUNT(DISTINCT user_id)
            FROM chat_messages
            WHERE message_ts >= ? AND message_ts <= ?
            """,
        Long.class,
        Timestamp.from(start),
        Timestamp.from(end)
    );
    return result == null ? 0L : result;
  }

  public List<Map<String, Object>> findUserRooms(int userId) {
    return jdbcTemplate.queryForList(
        """
            SELECT
              room_id AS "roomId",
              first_activity AS "firstActivity",
              last_activity AS "lastActivity",
              message_count AS "messageCount",
              last_message_id AS "lastMessageId"
            FROM user_room_activity
            WHERE user_id = ?
            ORDER BY last_activity DESC, room_id ASC
            """,
        userId
    );
  }

  public List<Map<String, Object>> findMessagesPerSecond(Instant start, Instant end) {
    return jdbcTemplate.queryForList(
        """
            SELECT
              date_trunc('second', message_ts) AS second,
              COUNT(*) AS "messageCount"
            FROM chat_messages
            WHERE message_ts >= ? AND message_ts <= ?
            GROUP BY date_trunc('second', message_ts)
            ORDER BY date_trunc('second', message_ts) ASC
            """,
        Timestamp.from(start),
        Timestamp.from(end)
    );
  }

  public List<Map<String, Object>> findMessagesPerMinute(Instant start, Instant end) {
    return jdbcTemplate.queryForList(
        """
            SELECT
              date_trunc('minute', message_ts) AS minute,
              COUNT(*) AS "messageCount"
            FROM chat_messages
            WHERE message_ts >= ? AND message_ts <= ?
            GROUP BY date_trunc('minute', message_ts)
            ORDER BY date_trunc('minute', message_ts) ASC
            """,
        Timestamp.from(start),
        Timestamp.from(end)
    );
  }

  public List<Map<String, Object>> findTopUsers(Instant start, Instant end, int topN) {
    return jdbcTemplate.queryForList(
        """
            SELECT
              user_id AS "userId",
              COUNT(*) AS "messageCount",
              MAX(message_ts) AS "lastActivity"
            FROM chat_messages
            WHERE message_ts >= ? AND message_ts <= ?
            GROUP BY user_id
            ORDER BY COUNT(*) DESC, user_id ASC
            LIMIT ?
            """,
        Timestamp.from(start),
        Timestamp.from(end),
        topN
    );
  }

  public List<Map<String, Object>> findTopRooms(Instant start, Instant end, int topN) {
    return jdbcTemplate.queryForList(
        """
            SELECT
              room_id AS "roomId",
              COUNT(*) AS "messageCount",
              MAX(message_ts) AS "lastActivity"
            FROM chat_messages
            WHERE message_ts >= ? AND message_ts <= ?
            GROUP BY room_id
            ORDER BY COUNT(*) DESC, room_id ASC
            LIMIT ?
            """,
        Timestamp.from(start),
        Timestamp.from(end),
        topN
    );
  }

  public List<Map<String, Object>> findUserParticipationPattern(int userId, Instant start, Instant end) {
    return jdbcTemplate.queryForList(
        """
            SELECT
              date_trunc('hour', message_ts) AS hour,
              COUNT(*) AS "messageCount",
              COUNT(DISTINCT room_id) AS "distinctRooms"
            FROM chat_messages
            WHERE user_id = ? AND message_ts >= ? AND message_ts <= ?
            GROUP BY date_trunc('hour', message_ts)
            ORDER BY date_trunc('hour', message_ts) ASC
            """,
        userId,
        Timestamp.from(start),
        Timestamp.from(end)
    );
  }

  public Map<String, Object> summarizeWindow(Instant start, Instant end) {
    List<Map<String, Object>> rows = jdbcTemplate.queryForList(
        """
            SELECT
              COUNT(*) AS "messageCount",
              COUNT(DISTINCT room_id) AS "distinctRooms",
              COUNT(DISTINCT user_id) AS "distinctUsers"
            FROM chat_messages
            WHERE message_ts >= ? AND message_ts <= ?
            """,
        Timestamp.from(start),
        Timestamp.from(end)
    );
    if (rows.isEmpty()) {
      return Map.of("messageCount", 0, "distinctRooms", 0, "distinctUsers", 0);
    }
    return new LinkedHashMap<>(rows.get(0));
  }

  private void bindMessage(PreparedStatement statement, QueuedChatMessage message) throws SQLException {
    statement.setObject(1, java.util.UUID.fromString(message.messageId()));
    statement.setInt(2, Integer.parseInt(message.roomId()));
    statement.setInt(3, Integer.parseInt(message.userId()));
    statement.setString(4, message.username());
    statement.setString(5, message.message());
    statement.setTimestamp(6, Timestamp.from(parseTimestamp(message.timestamp())));
    statement.setString(7, message.messageType());
    statement.setString(8, message.serverId());
    statement.setString(9, message.clientIp());
  }

  private Instant parseTimestamp(String rawTimestamp) {
    return Instant.parse(rawTimestamp);
  }

  public record DatabaseWriteResult(int insertedMessages, int duplicateMessages) {
  }
}
