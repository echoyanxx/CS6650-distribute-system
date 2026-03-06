package com.chatflow.chatserver.messaging;

import com.chatflow.chatserver.config.RabbitMqProperties;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.stereotype.Component;

@Component
public class QueueCircuitBreaker {

  private final RabbitMqProperties rabbitMqProperties;
  private final AtomicInteger consecutiveFailures = new AtomicInteger();
  private final AtomicLong openUntilEpochMillis = new AtomicLong();

  public QueueCircuitBreaker(RabbitMqProperties rabbitMqProperties) {
    this.rabbitMqProperties = rabbitMqProperties;
  }

  public boolean allowRequest() {
    return !isOpen();
  }

  public boolean isOpen() {
    return System.currentTimeMillis() < openUntilEpochMillis.get();
  }

  public void recordSuccess() {
    consecutiveFailures.set(0);
    openUntilEpochMillis.set(0);
  }

  public void recordFailure() {
    int failures = consecutiveFailures.incrementAndGet();
    if (failures >= rabbitMqProperties.getCircuitBreakerThreshold()) {
      openUntilEpochMillis.set(
          System.currentTimeMillis() + rabbitMqProperties.getCircuitBreakerOpenMs()
      );
      consecutiveFailures.set(0);
    }
  }
}
