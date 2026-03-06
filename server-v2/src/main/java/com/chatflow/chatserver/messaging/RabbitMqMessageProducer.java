package com.chatflow.chatserver.messaging;

import com.chatflow.chatserver.config.RabbitMqProperties;
import com.chatflow.chatserver.model.IncomingChatMessage;
import com.chatflow.chatserver.model.QueuedChatMessage;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import java.io.IOException;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class RabbitMqMessageProducer {

  private final ObjectMapper objectMapper;
  private final ChannelPool channelPool;
  private final RabbitMqProperties rabbitMqProperties;
  private final QueueCircuitBreaker queueCircuitBreaker;
  private final String serverId;

  public RabbitMqMessageProducer(
      ObjectMapper objectMapper,
      ChannelPool channelPool,
      RabbitMqProperties rabbitMqProperties,
      QueueCircuitBreaker queueCircuitBreaker,
      @Value("${chat.server.id:${spring.application.name}}") String serverId
  ) {
    this.objectMapper = objectMapper;
    this.channelPool = channelPool;
    this.rabbitMqProperties = rabbitMqProperties;
    this.queueCircuitBreaker = queueCircuitBreaker;
    this.serverId = serverId;
  }

  public String publish(String roomId, IncomingChatMessage incomingChatMessage, String clientIp) {
    if (!queueCircuitBreaker.allowRequest()) {
      throw new QueuePublishException("RabbitMQ publishing temporarily unavailable; retry shortly");
    }

    QueuedChatMessage queuedChatMessage = new QueuedChatMessage(
        UUID.randomUUID().toString(),
        roomId,
        incomingChatMessage.userId(),
        incomingChatMessage.username(),
        incomingChatMessage.message(),
        incomingChatMessage.timestamp(),
        incomingChatMessage.messageType(),
        serverId,
        clientIp == null || clientIp.isBlank() ? "unknown" : clientIp
    );

    String payload = serialize(queuedChatMessage);
    Channel channel = null;
    try {
      channel = channelPool.borrowChannel();
      channel.basicPublish(
          rabbitMqProperties.getExchange(),
          rabbitMqProperties.routingKeyForRoom(roomId),
          buildProperties(queuedChatMessage),
          payload.getBytes()
      );
      channel.waitForConfirmsOrDie(rabbitMqProperties.getPublishConfirmTimeoutMs());
      queueCircuitBreaker.recordSuccess();
      channelPool.returnChannel(channel);
      return queuedChatMessage.messageId();
    } catch (IOException | TimeoutException | InterruptedException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      queueCircuitBreaker.recordFailure();
      channelPool.invalidateChannel(channel);
      throw new QueuePublishException("Failed to publish message to RabbitMQ", e);
    } catch (RuntimeException e) {
      queueCircuitBreaker.recordFailure();
      channelPool.invalidateChannel(channel);
      throw e;
    }
  }

  private String serialize(QueuedChatMessage queuedChatMessage) {
    try {
      return objectMapper.writeValueAsString(queuedChatMessage);
    } catch (JsonProcessingException e) {
      throw new QueuePublishException("Failed to serialize outbound queue message", e);
    }
  }

  private AMQP.BasicProperties buildProperties(QueuedChatMessage queuedChatMessage) {
    return new AMQP.BasicProperties.Builder()
        .contentType("application/json")
        .deliveryMode(2)
        .messageId(queuedChatMessage.messageId())
        .type(queuedChatMessage.messageType())
        .timestamp(java.util.Date.from(Instant.now()))
        .build();
  }
}
