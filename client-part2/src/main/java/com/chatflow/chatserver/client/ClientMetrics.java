package com.chatflow.chatserver.client;

import com.chatflow.chatserver.model.MessageType;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

public class ClientMetrics {
  private final LongAdder successfulMessages = new LongAdder();
  private final LongAdder failedMessages = new LongAdder();
  private final LongAdder retries = new LongAdder();
  private final LongAdder totalConnections = new LongAdder();
  private final LongAdder reconnections = new LongAdder();
  private final LongAdder totalProcessed = new LongAdder();

  private final Object latencyLock = new Object();
  private long[] successfulLatenciesNanos = new long[8_192];
  private int successfulLatencyCount = 0;

  private final Object countersLock = new Object();
  private final Map<Integer, LongAdder> successByRoom = new HashMap<>();
  private final EnumMap<MessageType, LongAdder> messageTypeCounts = new EnumMap<>(MessageType.class);

  public ClientMetrics() {
    for (MessageType type : MessageType.values()) {
      messageTypeCounts.put(type, new LongAdder());
    }
  }

  public void recordMessage(GeneratedChatMessage message, SendResult result) {
    totalProcessed.increment();

    LongAdder typeCounter = messageTypeCounts.get(message.messageType());
    if (typeCounter != null) {
      typeCounter.increment();
    }

    if (result.success()) {
      successfulMessages.increment();
      synchronized (latencyLock) {
        if (successfulLatencyCount == successfulLatenciesNanos.length) {
          long[] grown = new long[successfulLatenciesNanos.length * 2];
          System.arraycopy(successfulLatenciesNanos, 0, grown, 0, successfulLatenciesNanos.length);
          successfulLatenciesNanos = grown;
        }
        successfulLatenciesNanos[successfulLatencyCount++] = result.latencyNanos();
      }
      synchronized (countersLock) {
        successByRoom.computeIfAbsent(message.roomId(), ignored -> new LongAdder()).increment();
      }
    } else {
      failedMessages.increment();
    }
  }

  public void recordRetry() {
    retries.increment();
  }

  public void recordConnectionCreated() {
    totalConnections.increment();
  }

  public void recordReconnection() {
    reconnections.increment();
  }

  public long successfulMessages() {
    return successfulMessages.sum();
  }

  public long failedMessages() {
    return failedMessages.sum();
  }

  public long retries() {
    return retries.sum();
  }

  public long totalConnections() {
    return totalConnections.sum();
  }

  public long reconnections() {
    return reconnections.sum();
  }

  public long totalProcessed() {
    return totalProcessed.sum();
  }

  public long[] successfulLatenciesNanosSnapshot() {
    synchronized (latencyLock) {
      long[] snapshot = new long[successfulLatencyCount];
      System.arraycopy(successfulLatenciesNanos, 0, snapshot, 0, successfulLatencyCount);
      return snapshot;
    }
  }

  public Map<Integer, Long> successByRoomSnapshot() {
    Map<Integer, Long> snapshot = new HashMap<>();
    synchronized (countersLock) {
      for (Map.Entry<Integer, LongAdder> entry : successByRoom.entrySet()) {
        snapshot.put(entry.getKey(), entry.getValue().sum());
      }
    }
    return snapshot;
  }

  public Map<MessageType, Long> messageTypeCountsSnapshot() {
    EnumMap<MessageType, Long> snapshot = new EnumMap<>(MessageType.class);
    synchronized (countersLock) {
      for (Map.Entry<MessageType, LongAdder> entry : messageTypeCounts.entrySet()) {
        snapshot.put(entry.getKey(), entry.getValue().sum());
      }
    }
    return snapshot;
  }
}
