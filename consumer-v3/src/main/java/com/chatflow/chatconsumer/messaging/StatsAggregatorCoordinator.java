package com.chatflow.chatconsumer.messaging;

import com.chatflow.chatconsumer.config.ConsumerProperties;
import com.chatflow.chatconsumer.config.RabbitMqProperties;
import com.chatflow.chatconsumer.database.ChatMessageJdbcRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.stereotype.Component;

@Component
public class StatsAggregatorCoordinator {

  private final ConsumerProperties consumerProperties;
  private final RabbitMqProperties rabbitMqProperties;
  private final RabbitMqConnectionManager connectionManager;
  private final ChatMessageJdbcRepository repository;
  private final ConsumerMetrics consumerMetrics;
  private final DatabaseCircuitBreaker circuitBreaker;
  private final ObjectMapper objectMapper;
  private final List<StatsAggregatorWorker> workers = new ArrayList<>();
  private final List<Thread> threads = new ArrayList<>();
  private final AtomicBoolean running = new AtomicBoolean(false);

  public StatsAggregatorCoordinator(
      ConsumerProperties consumerProperties,
      RabbitMqProperties rabbitMqProperties,
      RabbitMqConnectionManager connectionManager,
      ChatMessageJdbcRepository repository,
      ConsumerMetrics consumerMetrics,
      DatabaseCircuitBreaker circuitBreaker,
      ObjectMapper objectMapper
  ) {
    this.consumerProperties = consumerProperties;
    this.rabbitMqProperties = rabbitMqProperties;
    this.connectionManager = connectionManager;
    this.repository = repository;
    this.consumerMetrics = consumerMetrics;
    this.circuitBreaker = circuitBreaker;
    this.objectMapper = objectMapper;
  }

  @PostConstruct
  public void start() {
    if (!consumerProperties.isEnabled() || running.getAndSet(true)) {
      return;
    }

    for (int i = 0; i < Math.max(1, consumerProperties.getStatsWorkerThreads()); i++) {
      StatsAggregatorWorker worker = new StatsAggregatorWorker(
          i,
          consumerProperties,
          rabbitMqProperties,
          connectionManager,
          repository,
          consumerMetrics,
          circuitBreaker,
          objectMapper
      );
      Thread thread = new Thread(worker, "stats-worker-" + i);
      thread.setDaemon(true);
      workers.add(worker);
      threads.add(thread);
      thread.start();
    }
  }

  @PreDestroy
  public void stop() {
    for (StatsAggregatorWorker worker : workers) {
      worker.stop();
    }
    for (Thread thread : threads) {
      try {
        thread.join(consumerProperties.getWorkerStopTimeoutMs());
      } catch (InterruptedException exception) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
