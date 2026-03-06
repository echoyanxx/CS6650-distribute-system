package com.chatflow.chatconsumer.model;

public record QueuedChatMessage(
    String messageId,
    String roomId,
    String userId,
    String username,
    String message,
    String timestamp,
    String messageType,
    String serverId,
    String clientIp
) {
}
