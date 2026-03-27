package com.chatflow.chatconsumer.messaging;

import com.chatflow.chatconsumer.config.ConsumerProperties;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.stereotype.Component;

@Component
public class DatabaseCircuitBreaker {

  private final ConsumerProperties consumerProperties;
  private final AtomicInteger consecutiveFailures = new AtomicInteger();
  private final AtomicLong openUntilEpochMs = new AtomicLong();

  public DatabaseCircuitBreaker(ConsumerProperties consumerProperties) {
    this.consumerProperties = consumerProperties;
  }

  public boolean allowRequest() {
    long openUntil = openUntilEpochMs.get();
    return openUntil <= 0 || System.currentTimeMillis() >= openUntil;
  }

  public boolean isOpen() {
    return !allowRequest();
  }

  public void recordSuccess() {
    consecutiveFailures.set(0);
    openUntilEpochMs.set(0L);
  }

  public void recordFailure() {
    int failures = consecutiveFailures.incrementAndGet();
    if (failures >= consumerProperties.getDbCircuitBreakerThreshold()) {
      openUntilEpochMs.set(System.currentTimeMillis() + consumerProperties.getDbCircuitBreakerOpenMs());
      consecutiveFailures.set(0);
    }
  }
}
