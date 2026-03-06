package com.chatflow.chatserver.room;

import com.chatflow.chatserver.model.QueuedChatMessage;
import com.chatflow.chatserver.model.UserInfo;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.time.Instant;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

@Component
public class RoomSessionManager {

  private final ObjectMapper objectMapper;
  private final ConcurrentMap<String, Set<WebSocketSession>> roomSessions = new ConcurrentHashMap<>();
  private final ConcurrentMap<String, UserInfo> activeUsers = new ConcurrentHashMap<>();
  private final AtomicLong messagesBroadcast = new AtomicLong();
  private final AtomicLong sessionDeliveries = new AtomicLong();

  public RoomSessionManager(ObjectMapper objectMapper) {
    this.objectMapper = objectMapper;
  }

  public void registerSession(String roomId, WebSocketSession session) {
    roomSessions.computeIfAbsent(roomId, ignored -> ConcurrentHashMap.newKeySet()).add(session);
  }

  public void touchUser(String roomId, WebSocketSession session, String userId, String username) {
    Instant now = Instant.now();
    activeUsers.compute(
        session.getId(),
        (sessionId, existing) -> {
          if (existing == null) {
            return new UserInfo(sessionId, roomId, userId, username, now, now);
          }
          return new UserInfo(sessionId, roomId, userId, username, existing.connectedAt(), now);
        }
    );
  }

  public void unregisterSession(String roomId, WebSocketSession session) {
    Set<WebSocketSession> sessions = roomSessions.get(roomId);
    if (sessions != null) {
      sessions.remove(session);
      if (sessions.isEmpty()) {
        roomSessions.remove(roomId, sessions);
      }
    }

    activeUsers.remove(session.getId());
  }

  public BroadcastSummary broadcast(QueuedChatMessage queuedChatMessage) {
    Set<WebSocketSession> sessions = roomSessions.get(queuedChatMessage.roomId());
    if (sessions == null || sessions.isEmpty()) {
      messagesBroadcast.incrementAndGet();
      return new BroadcastSummary(queuedChatMessage.roomId(), queuedChatMessage.messageId(), 0);
    }

    String payload = serialize(queuedChatMessage);
    int deliveredCount = 0;
    for (WebSocketSession session : sessions) {
      if (!session.isOpen()) {
        unregisterSession(queuedChatMessage.roomId(), session);
        continue;
      }

      try {
        send(session, payload);
        deliveredCount++;
      } catch (IOException e) {
        unregisterSession(queuedChatMessage.roomId(), session);
      }
    }

    messagesBroadcast.incrementAndGet();
    sessionDeliveries.addAndGet(deliveredCount);
    return new BroadcastSummary(queuedChatMessage.roomId(), queuedChatMessage.messageId(), deliveredCount);
  }

  public int activeRoomCount() {
    return roomSessions.size();
  }

  public int activeUserCount() {
    return activeUsers.size();
  }

  public long messagesBroadcast() {
    return messagesBroadcast.get();
  }

  public long sessionDeliveries() {
    return sessionDeliveries.get();
  }

  private String serialize(QueuedChatMessage queuedChatMessage) {
    try {
      return objectMapper.writeValueAsString(queuedChatMessage);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Failed to serialize queued chat message", e);
    }
  }

  private void send(WebSocketSession session, String payload) throws IOException {
    synchronized (session) {
      if (session.isOpen()) {
        session.sendMessage(new TextMessage(payload));
      }
    }
  }

  public record BroadcastSummary(String roomId, String messageId, int deliveredSessions) {
  }
}
