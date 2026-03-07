package com.chatflow.chatconsumer.controller;

import com.chatflow.chatconsumer.messaging.ConsumerCoordinator;
import com.chatflow.chatconsumer.messaging.ConsumerMetrics;
import com.chatflow.chatconsumer.messaging.BroadcastClient;
import com.chatflow.chatconsumer.messaging.RabbitMqConnectionManager;
import com.chatflow.chatconsumer.config.ConsumerProperties;
import java.time.Instant;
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
  private final String consumerId;

  public HealthController(
      RabbitMqConnectionManager connectionManager,
      ConsumerCoordinator consumerCoordinator,
      ConsumerMetrics consumerMetrics,
      BroadcastClient broadcastClient,
      ConsumerProperties consumerProperties,
      @Value("${chat.consumer.id:${spring.application.name}}") String consumerId
  ) {
    this.connectionManager = connectionManager;
    this.consumerCoordinator = consumerCoordinator;
    this.consumerMetrics = consumerMetrics;
    this.broadcastClient = broadcastClient;
    this.consumerProperties = consumerProperties;
    this.consumerId = consumerId;
  }

  @GetMapping
  public Map<String, Object> health() {
    return Map.ofEntries(
        Map.entry("status", "UP"),
        Map.entry("timestamp", Instant.now().toString()),
        Map.entry("consumerId", consumerId),
        Map.entry("messageBroker", "RabbitMQ"),
        Map.entry("rabbitMqConnected", connectionManager.isConnected()),
        Map.entry("activeWorkers", consumerCoordinator.currentWorkerCount()),
        Map.entry("messagesProcessed", consumerMetrics.messagesProcessed()),
        Map.entry("duplicateMessages", consumerMetrics.duplicateMessages()),
        Map.entry("retryCount", consumerMetrics.retryCount()),
        Map.entry("broadcastFailures", consumerMetrics.broadcastFailures()),
        Map.entry("discardedMessages", consumerMetrics.discardedMessages()),
        Map.entry("scaleEvents", consumerMetrics.scaleEvents()),
        Map.entry("queuedBacklog", consumerMetrics.queuedBacklog()),
        Map.entry("lagSamples", consumerMetrics.lagSamples()),
        Map.entry("lastMessageLagMs", consumerMetrics.lastMessageLagMs()),
        Map.entry("averageMessageLagMs", consumerMetrics.averageMessageLagMs()),
        Map.entry("maxMessageLagMs", consumerMetrics.maxMessageLagMs()),
        Map.entry("broadcastTargets", broadcastClient.broadcastTargets()),
        Map.entry("prefetchCount", consumerProperties.getPrefetchCount()),
        Map.entry("batchAckSize", consumerProperties.getBatchAckSize()),
        Map.entry("maxMessagesPerQueuePerCycle", consumerProperties.getMaxMessagesPerQueuePerCycle()),
        Map.entry("lastProcessedAt", consumerMetrics.lastProcessedAt() == null ? "never" : consumerMetrics.lastProcessedAt()),
        Map.entry("workerStatuses", consumerMetrics.workerStatuses())
    );
  }
}
