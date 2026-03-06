package com.chatflow.chatserver.controller;

import com.chatflow.chatserver.model.QueuedChatMessage;
import com.chatflow.chatserver.room.RoomSessionManager;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/internal/messages")
public class InternalBroadcastController {

  private final RoomSessionManager roomSessionManager;

  public InternalBroadcastController(RoomSessionManager roomSessionManager) {
    this.roomSessionManager = roomSessionManager;
  }

  @PostMapping("/broadcast")
  public Map<String, Object> broadcast(@RequestBody QueuedChatMessage queuedChatMessage) {
    RoomSessionManager.BroadcastSummary summary = roomSessionManager.broadcast(queuedChatMessage);

    Map<String, Object> response = new LinkedHashMap<>();
    response.put("status", "DELIVERED");
    response.put("serverTimestamp", Instant.now().toString());
    response.put("roomId", summary.roomId());
    response.put("messageId", summary.messageId());
    response.put("deliveredSessions", summary.deliveredSessions());
    return response;
  }
}
