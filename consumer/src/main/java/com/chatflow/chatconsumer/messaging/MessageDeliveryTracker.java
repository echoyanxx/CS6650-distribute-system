package com.chatflow.chatconsumer.messaging;

import com.chatflow.chatconsumer.config.ConsumerProperties;
import java.time.Instant;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.stereotype.Component;

@Component
public class MessageDeliveryTracker {

  private final ConsumerProperties consumerProperties;
  private final ConcurrentMap<String, Instant> deliveredMessages = new ConcurrentHashMap<>();
  private final ConcurrentMap<String, AtomicInteger> deliveryAttempts = new ConcurrentHashMap<>();

  public MessageDeliveryTracker(ConsumerProperties consumerProperties) {
    this.consumerProperties = consumerProperties;
  }

  public boolean isDelivered(String messageId) {
    Instant deliveredAt = deliveredMessages.get(messageId);
    if (deliveredAt == null) {
      return false;
    }

    if (deliveredAt.plusMillis(consumerProperties.getDedupTtlMs()).isBefore(Instant.now())) {
      deliveredMessages.remove(messageId, deliveredAt);
      return false;
    }

    return true;
  }

  public void markDelivered(String messageId) {
    deliveredMessages.put(messageId, Instant.now());
    deliveryAttempts.remove(messageId);
  }

  public int recordFailure(String messageId) {
    return deliveryAttempts.computeIfAbsent(messageId, ignored -> new AtomicInteger()).incrementAndGet();
  }

  public int purgeExpired() {
    Instant cutoff = Instant.now().minusMillis(consumerProperties.getDedupTtlMs());
    int purged = 0;

    Iterator<Map.Entry<String, Instant>> iterator = deliveredMessages.entrySet().iterator();
    while (iterator.hasNext()) {
      Map.Entry<String, Instant> entry = iterator.next();
      if (entry.getValue().isBefore(cutoff)) {
        iterator.remove();
        purged++;
      }
    }

    return purged;
  }
}
