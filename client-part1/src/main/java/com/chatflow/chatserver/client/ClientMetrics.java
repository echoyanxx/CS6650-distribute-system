package com.chatflow.chatserver.client;

import java.util.concurrent.atomic.LongAdder;

public class ClientMetrics {
  private final LongAdder successfulMessages = new LongAdder();
  private final LongAdder failedMessages = new LongAdder();
  private final LongAdder retries = new LongAdder();
  private final LongAdder totalConnections = new LongAdder();
  private final LongAdder reconnections = new LongAdder();

  public void recordSuccess() {
    successfulMessages.increment();
  }

  public void recordFailure() {
    failedMessages.increment();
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
}
