package com.chatflow.chatserver.model;

public record IncomingChatMessage(
    String userId,
    String username,
    String message,
    String timestamp,
    String messageType
) {
}
