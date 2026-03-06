package com.chatflow.chatserver.controller;

import com.chatflow.chatserver.messaging.ChannelPool;
import com.chatflow.chatserver.messaging.QueueCircuitBreaker;
import com.chatflow.chatserver.room.RoomSessionManager;
import java.time.Instant;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/health")
public class HealthController {

  private final ChannelPool channelPool;
  private final QueueCircuitBreaker queueCircuitBreaker;
  private final RoomSessionManager roomSessionManager;
  private final String serverId;

  public HealthController(
      ChannelPool channelPool,
      QueueCircuitBreaker queueCircuitBreaker,
      RoomSessionManager roomSessionManager,
      @Value("${chat.server.id:${spring.application.name}}") String serverId
  ) {
    this.channelPool = channelPool;
    this.queueCircuitBreaker = queueCircuitBreaker;
    this.roomSessionManager = roomSessionManager;
    this.serverId = serverId;
  }

  @GetMapping
  public Map<String, Object> health() {
    return Map.ofEntries(
        Map.entry("status", "UP"),
        Map.entry("timestamp", Instant.now().toString()),
        Map.entry("serverId", serverId),
        Map.entry("messageBroker", "RabbitMQ"),
        Map.entry("rabbitMqConnected", channelPool.isConnected()),
        Map.entry("availableChannels", channelPool.availableChannels()),
        Map.entry("queueCircuitOpen", queueCircuitBreaker.isOpen()),
        Map.entry("activeRooms", roomSessionManager.activeRoomCount()),
        Map.entry("activeUsers", roomSessionManager.activeUserCount()),
        Map.entry("messagesBroadcast", roomSessionManager.messagesBroadcast()),
        Map.entry("sessionDeliveries", roomSessionManager.sessionDeliveries())
    );
  }
}
