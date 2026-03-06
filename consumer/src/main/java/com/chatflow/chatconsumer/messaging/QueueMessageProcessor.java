package com.chatflow.chatconsumer.messaging;

import com.chatflow.chatconsumer.model.QueuedChatMessage;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.GetResponse;
import java.io.IOException;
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

  public boolean process(Channel channel, String queueName, GetResponse response)
      throws IOException, InterruptedException {
    long deliveryTag = response.getEnvelope().getDeliveryTag();
    QueuedChatMessage queuedChatMessage = deserialize(response.getBody());
    if (queuedChatMessage == null || queuedChatMessage.messageId() == null || queuedChatMessage.messageId().isBlank()) {
      channel.basicReject(deliveryTag, false);
      consumerMetrics.recordDiscarded();
      return true;
    }

    if (deliveryTracker.isDelivered(queuedChatMessage.messageId())) {
      channel.basicAck(deliveryTag, false);
      consumerMetrics.recordDuplicate();
      return true;
    }

    boolean broadcastCompleted = false;
    try {
      broadcastClient.broadcast(queuedChatMessage);
      broadcastCompleted = true;
      deliveryTracker.markDelivered(queuedChatMessage.messageId());
      channel.basicAck(deliveryTag, false);
      consumerMetrics.recordProcessed();
      return true;
    } catch (IOException | InterruptedException e) {
      if (!broadcastCompleted) {
        deliveryTracker.recordFailure(queuedChatMessage.messageId());
        consumerMetrics.recordRetry();
        consumerMetrics.recordBroadcastFailure();
        channel.basicNack(deliveryTag, false, true);
      }
      throw e;
    } catch (RuntimeException e) {
      deliveryTracker.recordFailure(queuedChatMessage.messageId());
      consumerMetrics.recordRetry();
      consumerMetrics.recordBroadcastFailure();
      channel.basicNack(deliveryTag, false, true);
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
}
