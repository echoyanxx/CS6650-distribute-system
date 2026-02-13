package com.chatflow.chatserver.client;

import com.chatflow.chatserver.model.IncomingChatMessage;
import com.chatflow.chatserver.model.MessageType;

public record GeneratedChatMessage(
    long sequenceNumber,
    int roomId,
    int userId,
    String username,
    String message,
    String timestamp,
    MessageType messageType
) {
  public IncomingChatMessage toIncomingChatMessage() {
    return new IncomingChatMessage(
        String.valueOf(userId),
        username,
        message,
        timestamp,
        messageType.name()
    );
  }
}
