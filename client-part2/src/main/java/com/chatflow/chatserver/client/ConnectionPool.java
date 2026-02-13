package com.chatflow.chatserver.client;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.LinkedBlockingQueue;

public class ConnectionPool implements AutoCloseable {
  private final ConcurrentMap<Integer, BlockingQueue<ChatWebSocketConnection>> roomPools = new ConcurrentHashMap<>();
  private final List<ChatWebSocketConnection> allConnections = new ArrayList<>();

  public ConnectionPool(ClientConfig config, ObjectMapper objectMapper, ClientMetrics metrics) {
    for (int roomId = 1; roomId <= config.roomCount(); roomId++) {
      LinkedBlockingQueue<ChatWebSocketConnection> queue = new LinkedBlockingQueue<>();
      for (int i = 0; i < config.connectionsPerRoom(); i++) {
        ChatWebSocketConnection connection = new ChatWebSocketConnection(config, roomId, objectMapper, metrics);
        queue.offer(connection);
        allConnections.add(connection);
      }
      roomPools.put(roomId, queue);
    }
  }

  public void primeConnections() {
    for (ChatWebSocketConnection connection : allConnections) {
      connection.connect();
    }
  }

  public ChatWebSocketConnection borrow(int roomId) throws InterruptedException {
    BlockingQueue<ChatWebSocketConnection> queue = roomPools.get(roomId);
    if (queue == null) {
      throw new IllegalArgumentException("No pool for roomId=" + roomId);
    }
    return queue.take();
  }

  public void release(ChatWebSocketConnection connection) {
    BlockingQueue<ChatWebSocketConnection> queue = roomPools.get(connection.roomId());
    if (queue != null) {
      queue.offer(connection);
    }
  }

  @Override
  public void close() {
    for (ChatWebSocketConnection connection : allConnections) {
      connection.close();
    }
  }
}
