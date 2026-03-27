package com.chatflow.chatconsumer.messaging;

import com.rabbitmq.client.Channel;
import java.io.IOException;

public class AcknowledgementBatcher {

  private final Channel channel;
  private final int batchAckSize;

  private long lastAckDeliveryTag;
  private int pendingAcks;

  public AcknowledgementBatcher(Channel channel, int batchAckSize) {
    this.channel = channel;
    this.batchAckSize = Math.max(1, batchAckSize);
  }

  public void ack(long deliveryTag) throws IOException {
    if (batchAckSize == 1) {
      channel.basicAck(deliveryTag, false);
      return;
    }

    lastAckDeliveryTag = deliveryTag;
    pendingAcks++;
    if (pendingAcks >= batchAckSize) {
      flush();
    }
  }

  public void reject(long deliveryTag, boolean requeue) throws IOException {
    flush();
    channel.basicReject(deliveryTag, requeue);
  }

  public void nack(long deliveryTag, boolean requeue) throws IOException {
    flush();
    channel.basicNack(deliveryTag, false, requeue);
  }

  public void flush() throws IOException {
    if (pendingAcks == 0) {
      return;
    }

    channel.basicAck(lastAckDeliveryTag, true);
    pendingAcks = 0;
    lastAckDeliveryTag = 0L;
  }
}
