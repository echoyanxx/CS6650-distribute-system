package com.chatflow.chatconsumer.controller;

import com.chatflow.chatconsumer.config.ConsumerProperties;
import com.chatflow.chatconsumer.messaging.ConsumerCoordinator;
import com.chatflow.chatconsumer.messaging.ConsumerMetrics;
import com.chatflow.chatconsumer.messaging.RabbitMqConnectionManager;
import com.chatflow.chatconsumer.messaging.BroadcastClient;
import com.chatflow.chatconsumer.messaging.DatabaseCircuitBreaker;
import com.zaxxer.hikari.HikariDataSource;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/health")
public class HealthController {

  private final RabbitMqConnectionManager connectionManager;
  private final ConsumerCoordinator consumerCoordinator;
  private final ConsumerMetrics consumerMetrics;
  private final BroadcastClient broadcastClient;
  private final ConsumerProperties consumerProperties;
  private final DatabaseCircuitBreaker databaseCircuitBreaker;
  private final HikariDataSource hikariDataSource;
  private final String consumerId;

  public HealthController(
      RabbitMqConnectionManager connectionManager,
      ConsumerCoordinator consumerCoordinator,
      ConsumerMetrics consumerMetrics,
      BroadcastClient broadcastClient,
      ConsumerProperties consumerProperties,
      DatabaseCircuitBreaker databaseCircuitBreaker,
      HikariDataSource hikariDataSource,
      @Value("${chat.consumer.id:${spring.application.name}}") String consumerId
  ) {
    this.connectionManager = connectionManager;
    this.consumerCoordinator = consumerCoordinator;
    this.consumerMetrics = consumerMetrics;
    this.broadcastClient = broadcastClient;
    this.consumerProperties = consumerProperties;
    this.databaseCircuitBreaker = databaseCircuitBreaker;
    this.hikariDataSource = hikariDataSource;
    this.consumerId = consumerId;
  }

  @GetMapping
  public Map<String, Object> health() {
    Map<String, Object> response = new LinkedHashMap<>();
    response.put("status", "UP");
    response.put("timestamp", Instant.now().toString());
    response.put("consumerId", consumerId);
    response.put("messageBroker", "RabbitMQ");
    response.put("rabbitMqConnected", connectionManager.isConnected());
    response.put("activeWorkers", consumerMetrics.activeWorkers());
    response.put("deliveryWorkers", consumerCoordinator.currentWorkerCount());
    response.put("deliveryMessagesProcessed", consumerMetrics.messagesProcessed());
    response.put("duplicateMessages", consumerMetrics.duplicateMessages());
    response.put("retryCount", consumerMetrics.retryCount());
    response.put("broadcastFailures", consumerMetrics.broadcastFailures());
    response.put("discardedMessages", consumerMetrics.discardedMessages());
    response.put("scaleEvents", consumerMetrics.scaleEvents());
    response.put("queuedBacklog", consumerMetrics.queuedBacklog());
    response.put("deliveryQueueDepth", consumerMetrics.deliveryQueueDepth());
    response.put("persistenceQueueDepth", consumerMetrics.persistenceQueueDepth());
    response.put("statsQueueDepth", consumerMetrics.statsQueueDepth());
    response.put("dlqDepth", consumerMetrics.dlqDepth());
    response.put("pendingDbWrites", consumerMetrics.pendingDbWrites());
    response.put("pendingStatsFlushes", consumerMetrics.pendingStatsFlushes() + consumerMetrics.statsQueueDepth());
    response.put("persistedMessages", consumerMetrics.persistedMessages());
    response.put("duplicatePersistedMessages", consumerMetrics.duplicatePersistedMessages());
    response.put("dbWriteFailures", consumerMetrics.dbWriteFailures());
    response.put("statsMessagesProcessed", consumerMetrics.statsMessagesProcessed());
    response.put("statsFailures", consumerMetrics.statsFailures());
    response.put("dbBatchesProcessed", consumerMetrics.dbBatchesProcessed());
    response.put("dbCircuitOpen", databaseCircuitBreaker.isOpen());
    response.put("dbBatchSize", consumerProperties.getDbBatchSize());
    response.put("dbFlushIntervalMs", consumerProperties.getDbFlushIntervalMs());
    response.put("dbWriteLatencyP50Ms", consumerMetrics.dbWriteLatencyP50Ms());
    response.put("dbWriteLatencyP95Ms", consumerMetrics.dbWriteLatencyP95Ms());
    response.put("dbWriteLatencyP99Ms", consumerMetrics.dbWriteLatencyP99Ms());
    response.put("lagSamples", consumerMetrics.lagSamples());
    response.put("lastMessageLagMs", consumerMetrics.lastMessageLagMs());
    response.put("averageMessageLagMs", consumerMetrics.averageMessageLagMs());
    response.put("maxMessageLagMs", consumerMetrics.maxMessageLagMs());
    response.put("broadcastTargets", broadcastClient.broadcastTargets());
    response.put("prefetchCount", consumerProperties.getPrefetchCount());
    response.put("batchAckSize", consumerProperties.getBatchAckSize());
    response.put("maxMessagesPerQueuePerCycle", consumerProperties.getMaxMessagesPerQueuePerCycle());
    response.put("lastProcessedAt", consumerMetrics.lastProcessedAt() == null ? "never" : consumerMetrics.lastProcessedAt());
    response.put("hikariActiveConnections", hikariDataSource.getHikariPoolMXBean().getActiveConnections());
    response.put("hikariIdleConnections", hikariDataSource.getHikariPoolMXBean().getIdleConnections());
    response.put("hikariTotalConnections", hikariDataSource.getHikariPoolMXBean().getTotalConnections());
    response.put("workerStatuses", consumerMetrics.workerStatuses());
    return response;
  }
}
