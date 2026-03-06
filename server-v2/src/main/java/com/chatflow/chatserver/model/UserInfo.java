package com.chatflow.chatserver.model;

import java.time.Instant;

public record UserInfo(
    String sessionId,
    String roomId,
    String userId,
    String username,
    Instant connectedAt,
    Instant lastSeenAt
) {

  public UserInfo withLastSeenAt(Instant updatedLastSeenAt) {
    return new UserInfo(sessionId, roomId, userId, username, connectedAt, updatedLastSeenAt);
  }
}
