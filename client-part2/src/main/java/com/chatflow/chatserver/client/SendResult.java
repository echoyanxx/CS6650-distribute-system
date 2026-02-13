package com.chatflow.chatserver.client;

import java.time.Instant;

public record SendResult(
    boolean success,
    String statusCode,
    long latencyNanos,
    Instant sendTimestamp
) {
  public double latencyMs() {
    return latencyNanos / 1_000_000.0;
  }

  public static SendResult success(Instant sendTimestamp, long latencyNanos) {
    return new SendResult(true, "SUCCESS", latencyNanos, sendTimestamp);
  }

  public static SendResult failure(Instant sendTimestamp, String statusCode, long latencyNanos) {
    return new SendResult(false, statusCode, Math.max(latencyNanos, 0L), sendTimestamp);
  }
}
