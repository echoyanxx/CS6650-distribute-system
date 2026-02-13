package com.chatflow.chatserver.client;

import java.util.HashMap;
import java.util.Map;

public record ClientConfig(
    String host,
    int port,
    String scheme,
    int totalMessages,
    int warmupThreads,
    int warmupMessagesPerThread,
    int mainWorkerThreads,
    int roomCount,
    int connectionsPerRoom,
    int queueCapacity,
    int maxRetries,
    int responseTimeoutMs,
    int connectTimeoutSeconds,
    int baseBackoffMs,
    int prefillWaitSeconds,
    String metricsCsvPath
) {
  private static final int DEFAULT_TOTAL_MESSAGES = 500_000;
  private static final int DEFAULT_WARMUP_THREADS = 32;
  private static final int DEFAULT_WARMUP_MESSAGES_PER_THREAD = 1_000;
  private static final int DEFAULT_ROOM_COUNT = 20;
  private static final int DEFAULT_QUEUE_CAPACITY = 100_000;
  private static final int DEFAULT_MAX_RETRIES = 5;
  private static final int DEFAULT_RESPONSE_TIMEOUT_MS = 5_000;
  private static final int DEFAULT_CONNECT_TIMEOUT_SECONDS = 10;
  private static final int DEFAULT_BASE_BACKOFF_MS = 100;
  private static final int DEFAULT_PREFILL_WAIT_SECONDS = 30;
  private static final String DEFAULT_METRICS_CSV_PATH = "metrics-part3.csv";

  public static ClientConfig fromArgs(String[] args) {
    Map<String, String> values = parseArgs(args);

    int warmupThreads = intValue(values, "warmupThreads", DEFAULT_WARMUP_THREADS);
    int warmupMessagesPerThread = intValue(values, "warmupMessagesPerThread", DEFAULT_WARMUP_MESSAGES_PER_THREAD);
    int totalMessages = intValue(values, "totalMessages", DEFAULT_TOTAL_MESSAGES);
    int roomCount = intValue(values, "roomCount", DEFAULT_ROOM_COUNT);

    int defaultMainWorkers = Math.max(32, Runtime.getRuntime().availableProcessors() * 4);
    int mainWorkerThreads = intValue(values, "mainThreads", defaultMainWorkers);
    int defaultConnectionsPerRoom = Math.max(2, mainWorkerThreads / roomCount);
    int connectionsPerRoom = intValue(values, "connectionsPerRoom", defaultConnectionsPerRoom);

    ClientConfig config = new ClientConfig(
        values.getOrDefault("host", "localhost"),
        intValue(values, "port", 8080),
        values.getOrDefault("scheme", "ws"),
        totalMessages,
        warmupThreads,
        warmupMessagesPerThread,
        mainWorkerThreads,
        roomCount,
        connectionsPerRoom,
        intValue(values, "queueCapacity", DEFAULT_QUEUE_CAPACITY),
        intValue(values, "maxRetries", DEFAULT_MAX_RETRIES),
        intValue(values, "responseTimeoutMs", DEFAULT_RESPONSE_TIMEOUT_MS),
        intValue(values, "connectTimeoutSeconds", DEFAULT_CONNECT_TIMEOUT_SECONDS),
        intValue(values, "baseBackoffMs", DEFAULT_BASE_BACKOFF_MS),
        intValue(values, "prefillWaitSeconds", DEFAULT_PREFILL_WAIT_SECONDS),
        values.getOrDefault("metricsCsv", DEFAULT_METRICS_CSV_PATH)
    );
    config.validate();
    return config;
  }

  public int warmupMessageCount() {
    return warmupThreads * warmupMessagesPerThread;
  }

  public int mainMessageCount() {
    return totalMessages - warmupMessageCount();
  }

  public int mainConnectionCount() {
    return roomCount * connectionsPerRoom;
  }

  public int prefillTarget() {
    int target = warmupMessageCount() + 5_000;
    return Math.min(totalMessages, Math.min(queueCapacity, target));
  }

  public String websocketBaseUrl() {
    return scheme + "://" + host + ":" + port;
  }

  private void validate() {
    if (totalMessages <= 0) {
      throw new IllegalArgumentException("totalMessages must be > 0");
    }
    if (warmupThreads <= 0) {
      throw new IllegalArgumentException("warmupThreads must be > 0");
    }
    if (warmupMessagesPerThread <= 0) {
      throw new IllegalArgumentException("warmupMessagesPerThread must be > 0");
    }
    if (warmupMessageCount() > totalMessages) {
      throw new IllegalArgumentException("warmupMessages exceed totalMessages");
    }
    if (mainWorkerThreads <= 0) {
      throw new IllegalArgumentException("mainThreads must be > 0");
    }
    if (roomCount <= 0) {
      throw new IllegalArgumentException("roomCount must be > 0");
    }
    if (connectionsPerRoom <= 0) {
      throw new IllegalArgumentException("connectionsPerRoom must be > 0");
    }
    if (queueCapacity <= 0) {
      throw new IllegalArgumentException("queueCapacity must be > 0");
    }
    if (maxRetries < 0) {
      throw new IllegalArgumentException("maxRetries must be >= 0");
    }
    if (responseTimeoutMs <= 0) {
      throw new IllegalArgumentException("responseTimeoutMs must be > 0");
    }
    if (connectTimeoutSeconds <= 0) {
      throw new IllegalArgumentException("connectTimeoutSeconds must be > 0");
    }
    if (baseBackoffMs <= 0) {
      throw new IllegalArgumentException("baseBackoffMs must be > 0");
    }
    if (prefillWaitSeconds <= 0) {
      throw new IllegalArgumentException("prefillWaitSeconds must be > 0");
    }
    if (metricsCsvPath == null || metricsCsvPath.isBlank()) {
      throw new IllegalArgumentException("metricsCsv must be set");
    }
  }

  private static int intValue(Map<String, String> values, String key, int defaultValue) {
    String raw = values.get(key);
    return raw == null ? defaultValue : Integer.parseInt(raw);
  }

  private static Map<String, String> parseArgs(String[] args) {
    Map<String, String> values = new HashMap<>();
    for (String arg : args) {
      if (!arg.startsWith("--")) {
        continue;
      }
      String trimmed = arg.substring(2);
      int eq = trimmed.indexOf('=');
      if (eq <= 0 || eq == trimmed.length() - 1) {
        continue;
      }
      values.put(trimmed.substring(0, eq), trimmed.substring(eq + 1));
    }
    return values;
  }
}
