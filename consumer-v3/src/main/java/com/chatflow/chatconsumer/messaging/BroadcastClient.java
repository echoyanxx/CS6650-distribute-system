package com.chatflow.chatconsumer.messaging;

import com.chatflow.chatconsumer.config.ConsumerProperties;
import com.chatflow.chatconsumer.model.QueuedChatMessage;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.springframework.stereotype.Component;

@Component
public class BroadcastClient {

  private final ObjectMapper objectMapper;
  private final HttpClient httpClient;
  private final List<URI> broadcastUris;
  private final int broadcastReadTimeoutMs;

  public BroadcastClient(ObjectMapper objectMapper, ConsumerProperties consumerProperties) {
    this.objectMapper = objectMapper;
    this.broadcastReadTimeoutMs = consumerProperties.getBroadcastReadTimeoutMs();
    this.httpClient = HttpClient.newBuilder()
        .connectTimeout(Duration.ofMillis(consumerProperties.getBroadcastConnectTimeoutMs()))
        .build();

    this.broadcastUris = consumerProperties.resolvedBroadcastTargets().stream()
        .map(this::toBroadcastUri)
        .toList();

    if (this.broadcastUris.isEmpty()) {
      throw new IllegalStateException(
          "No broadcast targets configured. Set CHAT_CONSUMER_BROADCAST_TARGETS or CHAT_CONSUMER_BROADCAST_BASE_URL.");
    }
  }

  public void broadcast(QueuedChatMessage queuedChatMessage) throws IOException, InterruptedException {
    String payload = serialize(queuedChatMessage);
    for (URI broadcastUri : broadcastUris) {
      HttpRequest request = HttpRequest.newBuilder()
          .uri(broadcastUri)
          .timeout(Duration.ofMillis(broadcastReadTimeoutMs))
          .header("Content-Type", "application/json")
          .POST(HttpRequest.BodyPublishers.ofString(payload))
          .build();

      HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
      if (response.statusCode() < 200 || response.statusCode() >= 300) {
        throw new IOException("Broadcast endpoint " + broadcastUri + " returned HTTP " + response.statusCode());
      }
    }
  }

  public List<String> broadcastTargets() {
    List<String> targets = new ArrayList<>(broadcastUris.size());
    for (URI broadcastUri : broadcastUris) {
      targets.add(broadcastUri.toString());
    }
    return targets;
  }

  private String serialize(QueuedChatMessage queuedChatMessage) {
    try {
      return objectMapper.writeValueAsString(queuedChatMessage);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Failed to serialize queued chat message", e);
    }
  }

  private URI toBroadcastUri(String baseTarget) {
    String normalized = baseTarget.endsWith("/") ? baseTarget.substring(0, baseTarget.length() - 1) : baseTarget;
    return URI.create(normalized + "/internal/messages/broadcast");
  }
}
