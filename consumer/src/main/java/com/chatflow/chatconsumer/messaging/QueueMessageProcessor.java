package com.chatflow.chatconsumer.messaging;

import com.chatflow.chatconsumer.model.QueuedChatMessage;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.GetResponse;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import org.springframework.stereotype.Component;

@Component
public class QueueMessageProcessor {

  private final ObjectMapper objectMapper;
  private final BroadcastClient broadcastClient;
  private final MessageDeliveryTracker deliveryTracker;
  private final ConsumerMetrics consumerMetrics;

  public QueueMessageProcessor(
      ObjectMapper objectMapper,
      BroadcastClient broadcastClient,
      MessageDeliveryTracker deliveryTracker,
      ConsumerMetrics consumerMetrics
  ) {
    this.objectMapper = objectMapper;
    this.broadcastClient = broadcastClient;
    this.deliveryTracker = deliveryTracker;
    this.consumerMetrics = consumerMetrics;
  }

  public boolean process(String queueName, GetResponse response, AcknowledgementBatcher acknowledgementBatcher)
      throws IOException, InterruptedException {
    long deliveryTag = response.getEnvelope().getDeliveryTag();
    QueuedChatMessage queuedChatMessage = deserialize(response.getBody());
    if (queuedChatMessage == null || queuedChatMessage.messageId() == null || queuedChatMessage.messageId().isBlank()) {
      acknowledgementBatcher.reject(deliveryTag, false);
      consumerMetrics.recordDiscarded();
      return true;
    }

    if (deliveryTracker.isDelivered(queuedChatMessage.messageId())) {
      acknowledgementBatcher.ack(deliveryTag);
      consumerMetrics.recordDuplicate();
      return true;
    }

    boolean broadcastCompleted = false;
    long messageLagMs = calculateMessageLagMs(queuedChatMessage);
    try {
      broadcastClient.broadcast(queuedChatMessage);
      broadcastCompleted = true;
      deliveryTracker.markDelivered(queuedChatMessage.messageId());
      acknowledgementBatcher.ack(deliveryTag);
      consumerMetrics.recordProcessed(messageLagMs);
      return true;
    } catch (IOException | InterruptedException e) {
      if (!broadcastCompleted) {
        deliveryTracker.recordFailure(queuedChatMessage.messageId());
        consumerMetrics.recordRetry();
        consumerMetrics.recordBroadcastFailure();
        acknowledgementBatcher.nack(deliveryTag, true);
      }
      throw e;
    } catch (RuntimeException e) {
      deliveryTracker.recordFailure(queuedChatMessage.messageId());
      consumerMetrics.recordRetry();
      consumerMetrics.recordBroadcastFailure();
      acknowledgementBatcher.nack(deliveryTag, true);
      throw e;
    }
  }

  private QueuedChatMessage deserialize(byte[] payload) {
    try {
      return objectMapper.readValue(payload, QueuedChatMessage.class);
    } catch (IOException e) {
      return null;
    }
  }

  private long calculateMessageLagMs(QueuedChatMessage queuedChatMessage) {
    if (queuedChatMessage.timestamp() == null || queuedChatMessage.timestamp().isBlank()) {
      return -1L;
    }

    try {
      return Math.max(0L, Duration.between(Instant.parse(queuedChatMessage.timestamp()), Instant.now()).toMillis());
    } catch (DateTimeParseException e) {
      return -1L;
    }
  }
}
