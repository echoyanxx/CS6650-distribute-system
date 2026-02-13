package com.chatflow.chatserver.client;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class ChatWebSocketConnection implements AutoCloseable {
  private static final String STATUS_SUCCESS = "SUCCESS";

  private final ClientConfig config;
  private final int roomId;
  private final ObjectMapper objectMapper;
  private final ClientMetrics metrics;
  private final HttpClient httpClient;
  private final BlockingQueue<String> inboundMessages;
  private final AtomicBoolean open = new AtomicBoolean(false);
  private final AtomicBoolean everConnected = new AtomicBoolean(false);
  private final Object connectLock = new Object();

  private volatile WebSocket webSocket;

  public ChatWebSocketConnection(
      ClientConfig config,
      int roomId,
      ObjectMapper objectMapper,
      ClientMetrics metrics
  ) {
    this.config = config;
    this.roomId = roomId;
    this.objectMapper = objectMapper;
    this.metrics = metrics;
    this.httpClient = HttpClient.newBuilder()
        .connectTimeout(Duration.ofSeconds(config.connectTimeoutSeconds()))
        .build();
    this.inboundMessages = new ArrayBlockingQueue<>(2_048);
  }

  public int roomId() {
    return roomId;
  }

  public boolean connect() {
    if (open.get() && webSocket != null) {
      return true;
    }

    synchronized (connectLock) {
      if (open.get() && webSocket != null) {
        return true;
      }
      try {
        URI uri = URI.create(config.websocketBaseUrl() + "/chat/" + roomId);
        webSocket = httpClient.newWebSocketBuilder()
            .connectTimeout(Duration.ofSeconds(config.connectTimeoutSeconds()))
            .buildAsync(uri, new Listener(inboundMessages, open))
            .join();
        boolean reconnect = everConnected.getAndSet(true);
        metrics.recordConnectionCreated();
        if (reconnect) {
          metrics.recordReconnection();
        }
        return true;
      } catch (Exception e) {
        open.set(false);
        webSocket = null;
        return false;
      }
    }
  }

  public SendResult sendWithRetry(GeneratedChatMessage message) {
    int maxAttempts = config.maxRetries() + 1;
    SendResult lastFailure = SendResult.failure(Instant.now(), "UNAVAILABLE", 0);

    for (int attempt = 1; attempt <= maxAttempts; attempt++) {
      Instant sendTimestamp = Instant.now();
      long attemptStart = System.nanoTime();

      if (!connect()) {
        lastFailure = SendResult.failure(sendTimestamp, "CONNECT_ERROR", System.nanoTime() - attemptStart);
      } else {
        SendResult attemptResult = sendOnce(message, sendTimestamp, attemptStart);
        if (attemptResult.success()) {
          return attemptResult;
        }
        lastFailure = attemptResult;
        disconnect();
      }

      if (attempt < maxAttempts) {
        metrics.recordRetry();
        retrySleep(attempt);
      }
    }

    return lastFailure;
  }

  private SendResult sendOnce(GeneratedChatMessage message, Instant sendTimestamp, long attemptStartNanos) {
    try {
      String payload = objectMapper.writeValueAsString(message.toIncomingChatMessage());
      webSocket.sendText(payload, true).join();

      AckResult ack = awaitAck(message.timestamp(), config.responseTimeoutMs());
      long latencyNanos = ack.ackNanos() - attemptStartNanos;
      if (ack.success()) {
        return SendResult.success(sendTimestamp, latencyNanos);
      }
      return SendResult.failure(sendTimestamp, ack.statusCode(), latencyNanos);
    } catch (Exception e) {
      return SendResult.failure(sendTimestamp, "SEND_ERROR", System.nanoTime() - attemptStartNanos);
    }
  }

  private AckResult awaitAck(String expectedTimestamp, long timeoutMs) throws InterruptedException {
    long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    while (System.nanoTime() < deadlineNanos) {
      long remaining = deadlineNanos - System.nanoTime();
      if (remaining <= 0) {
        break;
      }

      String response = inboundMessages.poll(remaining, TimeUnit.NANOSECONDS);
      if (response == null) {
        break;
      }

      JsonNode node;
      try {
        node = objectMapper.readTree(response);
      } catch (Exception ignored) {
        return new AckResult(false, "BAD_RESPONSE", System.nanoTime());
      }

      String status = node.path("status").asText("UNKNOWN");
      if (!STATUS_SUCCESS.equals(status)) {
        return new AckResult(false, status, System.nanoTime());
      }

      String ackTimestamp = node.path("message").path("timestamp").asText("");
      if (expectedTimestamp.equals(ackTimestamp)) {
        return new AckResult(true, status, System.nanoTime());
      }
    }

    return new AckResult(false, "TIMEOUT", System.nanoTime());
  }

  private void disconnect() {
    open.set(false);
    inboundMessages.clear();
    WebSocket socket = webSocket;
    webSocket = null;
    if (socket != null) {
      try {
        socket.abort();
      } catch (Exception ignored) {
      }
    }
  }

  private void retrySleep(int attemptNumber) {
    long delay = (long) config.baseBackoffMs() * (1L << Math.min(attemptNumber - 1, 10));
    try {
      Thread.sleep(Math.min(delay, 5_000L));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  @Override
  public void close() {
    open.set(false);
    inboundMessages.clear();
    WebSocket socket = webSocket;
    webSocket = null;
    if (socket != null) {
      try {
        socket.sendClose(WebSocket.NORMAL_CLOSURE, "done").get(2, TimeUnit.SECONDS);
      } catch (Exception ignored) {
        socket.abort();
      }
    }
  }

  private record AckResult(boolean success, String statusCode, long ackNanos) {
  }

  private static final class Listener implements WebSocket.Listener {
    private final BlockingQueue<String> inboundMessages;
    private final AtomicBoolean open;
    private final StringBuilder partialText = new StringBuilder();

    private Listener(BlockingQueue<String> inboundMessages, AtomicBoolean open) {
      this.inboundMessages = inboundMessages;
      this.open = open;
    }

    @Override
    public void onOpen(WebSocket webSocket) {
      open.set(true);
      webSocket.request(1);
    }

    @Override
    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
      partialText.append(data);
      if (last) {
        String fullMessage = partialText.toString();
        partialText.setLength(0);
        inboundMessages.offer(fullMessage);
      }
      webSocket.request(1);
      return null;
    }

    @Override
    public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
      open.set(false);
      return WebSocket.Listener.super.onClose(webSocket, statusCode, reason);
    }

    @Override
    public void onError(WebSocket webSocket, Throwable error) {
      open.set(false);
    }
  }
}
