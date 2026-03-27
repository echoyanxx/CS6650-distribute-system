package com.chatflow.chatconsumer.messaging;

import com.chatflow.chatconsumer.config.RabbitMqProperties;
import com.chatflow.chatconsumer.model.QueuedChatMessage;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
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
  private final RabbitMqProperties rabbitMqProperties;

  public QueueMessageProcessor(
      ObjectMapper objectMapper,
      BroadcastClient broadcastClient,
      MessageDeliveryTracker deliveryTracker,
      ConsumerMetrics consumerMetrics,
      RabbitMqProperties rabbitMqProperties
  ) {
    this.objectMapper = objectMapper;
    this.broadcastClient = broadcastClient;
    this.deliveryTracker = deliveryTracker;
    this.consumerMetrics = consumerMetrics;
    this.rabbitMqProperties = rabbitMqProperties;
  }

  public boolean process(
      String queueName,
      GetResponse response,
      Channel channel,
      AcknowledgementBatcher acknowledgementBatcher
  )
      throws IOException, InterruptedException {
    long deliveryTag = response.getEnvelope().getDeliveryTag();
    QueuedChatMessage queuedChatMessage = deserialize(response.getBody());
    if (queuedChatMessage == null || queuedChatMessage.messageId() == null || queuedChatMessage.messageId().isBlank()) {
      acknowledgementBatcher.reject(deliveryTag, false);
      consumerMetrics.recordDiscarded();
      return true;
    }

    if (deliveryTracker.isCompleted(queuedChatMessage.messageId())) {
      acknowledgementBatcher.ack(deliveryTag);
      consumerMetrics.recordDuplicate();
      return true;
    }

    long messageLagMs = calculateMessageLagMs(queuedChatMessage);
    try {
      if (!deliveryTracker.isBroadcasted(queuedChatMessage.messageId())) {
        broadcastClient.broadcast(queuedChatMessage);
        deliveryTracker.markBroadcasted(queuedChatMessage.messageId());
      }
      publishForPersistence(channel, queuedChatMessage);
      deliveryTracker.markCompleted(queuedChatMessage.messageId());
      acknowledgementBatcher.ack(deliveryTag);
      consumerMetrics.recordProcessed(messageLagMs);
      return true;
    } catch (IOException | InterruptedException e) {
      consumerMetrics.recordRetry();
      if (!deliveryTracker.isBroadcasted(queuedChatMessage.messageId())) {
        consumerMetrics.recordBroadcastFailure();
      }
      acknowledgementBatcher.nack(deliveryTag, true);
      throw e;
    } catch (RuntimeException e) {
      consumerMetrics.recordRetry();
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

  private void publishForPersistence(Channel channel, QueuedChatMessage queuedChatMessage) throws IOException {
    byte[] payload = objectMapper.writeValueAsBytes(queuedChatMessage);
    AMQP.BasicProperties properties = new AMQP.BasicProperties.Builder()
        .contentType("application/json")
        .deliveryMode(2)
        .messageId(queuedChatMessage.messageId())
        .type("PERSISTENCE")
        .build();
    channel.basicPublish("", rabbitMqProperties.getPersistenceQueue(), properties, payload);
  }
}
