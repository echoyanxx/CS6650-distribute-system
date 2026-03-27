package com.chatflow.chatconsumer.messaging;

import com.chatflow.chatconsumer.config.ConsumerProperties;
import java.time.Instant;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.springframework.stereotype.Component;

@Component
public class MessageDeliveryTracker {

  private final ConsumerProperties consumerProperties;
  private final ConcurrentMap<String, Instant> broadcastedMessages = new ConcurrentHashMap<>();
  private final ConcurrentMap<String, Instant> completedMessages = new ConcurrentHashMap<>();

  public MessageDeliveryTracker(ConsumerProperties consumerProperties) {
    this.consumerProperties = consumerProperties;
  }

  public boolean isBroadcasted(String messageId) {
    Instant broadcastedAt = broadcastedMessages.get(messageId);
    if (broadcastedAt == null) {
      return false;
    }

    if (broadcastedAt.plusMillis(consumerProperties.getDedupTtlMs()).isBefore(Instant.now())) {
      broadcastedMessages.remove(messageId, broadcastedAt);
      return false;
    }

    return true;
  }

  public boolean isCompleted(String messageId) {
    Instant completedAt = completedMessages.get(messageId);
    if (completedAt == null) {
      return false;
    }

    if (completedAt.plusMillis(consumerProperties.getDedupTtlMs()).isBefore(Instant.now())) {
      completedMessages.remove(messageId, completedAt);
      return false;
    }

    return true;
  }

  public void markBroadcasted(String messageId) {
    broadcastedMessages.put(messageId, Instant.now());
  }

  public void markCompleted(String messageId) {
    completedMessages.put(messageId, Instant.now());
    broadcastedMessages.remove(messageId);
  }

  public int purgeExpired() {
    Instant cutoff = Instant.now().minusMillis(consumerProperties.getDedupTtlMs());
    int purged = 0;

    Iterator<Map.Entry<String, Instant>> broadcastedIterator = broadcastedMessages.entrySet().iterator();
    while (broadcastedIterator.hasNext()) {
      Map.Entry<String, Instant> entry = broadcastedIterator.next();
      if (entry.getValue().isBefore(cutoff)) {
        broadcastedIterator.remove();
        purged++;
      }
    }

    Iterator<Map.Entry<String, Instant>> completedIterator = completedMessages.entrySet().iterator();
    while (completedIterator.hasNext()) {
      Map.Entry<String, Instant> entry = completedIterator.next();
      if (entry.getValue().isBefore(cutoff)) {
        completedIterator.remove();
        purged++;
      }
    }

    return purged;
  }
}
