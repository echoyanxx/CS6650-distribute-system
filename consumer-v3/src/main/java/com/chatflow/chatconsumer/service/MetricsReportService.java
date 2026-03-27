package com.chatflow.chatconsumer.service;

import com.chatflow.chatconsumer.config.ConsumerProperties;
import com.chatflow.chatconsumer.database.ChatMessageJdbcRepository;
import com.chatflow.chatconsumer.messaging.ConsumerMetrics;
import com.chatflow.chatconsumer.messaging.DatabaseCircuitBreaker;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.springframework.stereotype.Service;

@Service
public class MetricsReportService {

  private final ChatMessageJdbcRepository repository;
  private final ConsumerMetrics consumerMetrics;
  private final ConsumerProperties consumerProperties;
  private final DatabaseCircuitBreaker databaseCircuitBreaker;
  private final ConcurrentMap<String, CacheEntry> cache = new ConcurrentHashMap<>();

  public MetricsReportService(
      ChatMessageJdbcRepository repository,
      ConsumerMetrics consumerMetrics,
      ConsumerProperties consumerProperties,
      DatabaseCircuitBreaker databaseCircuitBreaker
  ) {
    this.repository = repository;
    this.consumerMetrics = consumerMetrics;
    this.consumerProperties = consumerProperties;
    this.databaseCircuitBreaker = databaseCircuitBreaker;
  }

  public Map<String, Object> buildReport(Instant start, Instant end, Integer roomId, Integer userId, int topN) {
    int normalizedTopN = Math.max(1, topN);
    String cacheKey = start + "|" + end + "|" + roomId + "|" + userId + "|" + normalizedTopN;
    CacheEntry cached = cache.get(cacheKey);
    if (cached != null && cached.expiresAt().isAfter(Instant.now())) {
      return cached.payload();
    }

    Integer resolvedRoomId = roomId != null ? roomId : repository.resolveBusiestRoom(start, end).orElse(null);
    Integer resolvedUserId = userId != null ? userId : repository.resolveMostActiveUser(start, end).orElse(null);

    Map<String, Object> report = new LinkedHashMap<>();
    report.put("generatedAt", Instant.now().toString());
    report.put("window", Map.of("startTime", start.toString(), "endTime", end.toString()));
    report.put("resolvedInputs", buildResolvedInputs(resolvedRoomId, resolvedUserId, normalizedTopN));
    report.put("windowSummary", repository.summarizeWindow(start, end));
    report.put("coreQueries", buildCoreQueries(start, end, resolvedRoomId, resolvedUserId));
    report.put("analytics", buildAnalytics(start, end, resolvedUserId, normalizedTopN));
    report.put("pipeline", buildPipeline());

    CacheEntry entry = new CacheEntry(report, Instant.now().plusMillis(consumerProperties.getQueryCacheTtlMs()));
    cache.put(cacheKey, entry);
    return report;
  }

  private Map<String, Object> buildResolvedInputs(Integer roomId, Integer userId, int topN) {
    Map<String, Object> resolved = new LinkedHashMap<>();
    resolved.put("roomId", roomId);
    resolved.put("userId", userId);
    resolved.put("topN", topN);
    return resolved;
  }

  private Map<String, Object> buildCoreQueries(Instant start, Instant end, Integer roomId, Integer userId) {
    Map<String, Object> core = new LinkedHashMap<>();
    Map<String, Object> messagesForRoom = new LinkedHashMap<>();
    messagesForRoom.put("roomId", roomId);
    messagesForRoom.put(
        "messages",
        roomId == null
            ? java.util.List.of()
            : repository.findRoomMessages(roomId, start, end, consumerProperties.getReportMessageLimit())
    );
    core.put("messagesForRoom", messagesForRoom);

    Map<String, Object> userMessageHistory = new LinkedHashMap<>();
    userMessageHistory.put("userId", userId);
    userMessageHistory.put(
        "messages",
        userId == null
            ? java.util.List.of()
            : repository.findUserMessageHistory(userId, start, end, consumerProperties.getReportMessageLimit())
    );
    core.put("userMessageHistory", userMessageHistory);

    core.put(
        "activeUsersInWindow",
        Map.of(
            "startTime",
            start.toString(),
            "endTime",
            end.toString(),
            "activeUserCount",
            repository.countActiveUsers(start, end)
        )
    );
    Map<String, Object> roomsForUser = new LinkedHashMap<>();
    roomsForUser.put("userId", userId);
    roomsForUser.put("rooms", userId == null ? java.util.List.of() : repository.findUserRooms(userId));
    core.put("roomsForUser", roomsForUser);
    return core;
  }

  private Map<String, Object> buildAnalytics(Instant start, Instant end, Integer userId, int topN) {
    Map<String, Object> analytics = new LinkedHashMap<>();
    analytics.put("messagesPerSecond", repository.findMessagesPerSecond(start, end));
    analytics.put("messagesPerMinute", repository.findMessagesPerMinute(start, end));
    analytics.put("mostActiveUsers", repository.findTopUsers(start, end, topN));
    analytics.put("mostActiveRooms", repository.findTopRooms(start, end, topN));
    Map<String, Object> participationPatterns = new LinkedHashMap<>();
    participationPatterns.put("userId", userId);
    participationPatterns.put(
        "hourlyActivity",
        userId == null ? java.util.List.of() : repository.findUserParticipationPattern(userId, start, end)
    );
    analytics.put("userParticipationPatterns", participationPatterns);
    return analytics;
  }

  private Map<String, Object> buildPipeline() {
    Map<String, Object> pipeline = new LinkedHashMap<>();
    pipeline.put("deliveryQueueDepth", consumerMetrics.deliveryQueueDepth());
    pipeline.put("persistenceQueueDepth", consumerMetrics.persistenceQueueDepth());
    pipeline.put("statsQueueDepth", consumerMetrics.statsQueueDepth());
    pipeline.put("pendingDbWrites", consumerMetrics.pendingDbWrites());
    pipeline.put("pendingStatsFlushes", consumerMetrics.pendingStatsFlushes() + consumerMetrics.statsQueueDepth());
    pipeline.put("persistedMessages", consumerMetrics.persistedMessages());
    pipeline.put("duplicatePersistedMessages", consumerMetrics.duplicatePersistedMessages());
    pipeline.put("dbWriteFailures", consumerMetrics.dbWriteFailures());
    pipeline.put("dbCircuitOpen", databaseCircuitBreaker.isOpen());
    pipeline.put("dbWriteLatencyP50Ms", consumerMetrics.dbWriteLatencyP50Ms());
    pipeline.put("dbWriteLatencyP95Ms", consumerMetrics.dbWriteLatencyP95Ms());
    pipeline.put("dbWriteLatencyP99Ms", consumerMetrics.dbWriteLatencyP99Ms());
    pipeline.put("dlqDepth", consumerMetrics.dlqDepth());
    return pipeline;
  }

  private record CacheEntry(Map<String, Object> payload, Instant expiresAt) {

    private CacheEntry {
      Objects.requireNonNull(payload);
      Objects.requireNonNull(expiresAt);
    }
  }
}
