package com.chatflow.chatserver.client;

public record MessageMetric(
    String timestamp,
    String messageType,
    double latencyMs,
    String statusCode,
    int roomId
) {
  public static MessageMetric from(GeneratedChatMessage message, SendResult result) {
    return new MessageMetric(
        result.sendTimestamp().toString(),
        message.messageType().name(),
        result.latencyMs(),
        result.statusCode(),
        message.roomId()
    );
  }

  public String toCsvRow() {
    return String.format("%s,%s,%.3f,%s,%d", timestamp, messageType, latencyMs, statusCode, roomId);
  }
}
