package com.chatflow.chatconsumer.messaging;

import com.chatflow.chatconsumer.config.ConsumerProperties;
import com.chatflow.chatconsumer.config.RabbitMqProperties;
import com.chatflow.chatconsumer.database.ChatMessageJdbcRepository;
import com.chatflow.chatconsumer.database.ChatMessageJdbcRepository.DatabaseWriteResult;
import com.chatflow.chatconsumer.model.QueuedChatMessage;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.GetResponse;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DatabaseWriterWorker implements Runnable {

  private static final Logger log = LoggerFactory.getLogger(DatabaseWriterWorker.class);
  private static final String WORKER_TYPE = "DB";

  private final int workerId;
  private final ConsumerProperties consumerProperties;
  private final RabbitMqProperties rabbitMqProperties;
  private final RabbitMqConnectionManager connectionManager;
  private final ChatMessageJdbcRepository repository;
  private final ConsumerMetrics consumerMetrics;
  private final DatabaseCircuitBreaker circuitBreaker;
  private final ObjectMapper objectMapper;
  private final AtomicBoolean running = new AtomicBoolean(true);

  private volatile Channel channel;
  private volatile AcknowledgementBatcher acknowledgementBatcher;

  public DatabaseWriterWorker(
      int workerId,
      ConsumerProperties consumerProperties,
      RabbitMqProperties rabbitMqProperties,
      RabbitMqConnectionManager connectionManager,
      ChatMessageJdbcRepository repository,
      ConsumerMetrics consumerMetrics,
      DatabaseCircuitBreaker circuitBreaker,
      ObjectMapper objectMapper
  ) {
    this.workerId = workerId;
    this.consumerProperties = consumerProperties;
    this.rabbitMqProperties = rabbitMqProperties;
    this.connectionManager = connectionManager;
    this.repository = repository;
    this.consumerMetrics = consumerMetrics;
    this.circuitBreaker = circuitBreaker;
    this.objectMapper = objectMapper;
  }

  @Override
  public void run() {
    consumerMetrics.registerWorker(WORKER_TYPE, workerId, List.of(rabbitMqProperties.getPersistenceQueue()));

    while (running.get()) {
      try {
        ensureChannel();
        List<ConsumedMessage> batch = pollBatch();
        consumerMetrics.updatePendingDbWrites(batch.size());
        if (batch.isEmpty()) {
          consumerMetrics.updateWorker(WORKER_TYPE, workerId, "IDLE", rabbitMqProperties.getPersistenceQueue());
          sleep(consumerProperties.getIdleSleepMs());
          continue;
        }

        consumerMetrics.updateWorker(WORKER_TYPE, workerId, "WRITING", rabbitMqProperties.getPersistenceQueue());
        flushBatch(batch);
      } catch (InterruptedException exception) {
        Thread.currentThread().interrupt();
        stop();
      } catch (Exception exception) {
        log.warn("DB writer {} failed: {}", workerId, exception.getMessage());
        closeChannel();
        sleep(consumerProperties.getRetryBackoffMs());
      }
    }

    consumerMetrics.updatePendingDbWrites(0);
    closeChannel();
    consumerMetrics.unregisterWorker(WORKER_TYPE, workerId);
  }

  public void stop() {
    running.set(false);
    closeChannel();
  }

  private List<ConsumedMessage> pollBatch() throws IOException, InterruptedException, java.util.concurrent.TimeoutException {
    List<ConsumedMessage> batch = new ArrayList<>(consumerProperties.getDbBatchSize());
    long batchStart = System.currentTimeMillis();

    while (running.get() && batch.size() < consumerProperties.getDbBatchSize()) {
      GetResponse response = channel.basicGet(rabbitMqProperties.getPersistenceQueue(), false);
      if (response != null) {
        QueuedChatMessage message;
        try {
          message = objectMapper.readValue(response.getBody(), QueuedChatMessage.class);
        } catch (IOException exception) {
          channel.basicReject(response.getEnvelope().getDeliveryTag(), false);
          consumerMetrics.recordDiscarded();
          continue;
        }
        if (message.messageId() == null || message.messageId().isBlank()) {
          channel.basicReject(response.getEnvelope().getDeliveryTag(), false);
          consumerMetrics.recordDiscarded();
          continue;
        }
        batch.add(new ConsumedMessage(response.getEnvelope().getDeliveryTag(), response.getBody(), message));
        continue;
      }

      if (batch.isEmpty()) {
        break;
      }

      long elapsed = System.currentTimeMillis() - batchStart;
      if (elapsed >= consumerProperties.getDbFlushIntervalMs()) {
        break;
      }

      sleep(Math.min(25L, consumerProperties.getDbFlushIntervalMs() - elapsed));
    }

    return batch;
  }

  private void flushBatch(List<ConsumedMessage> batch) throws Exception {
    int attempts = 0;
    while (running.get() && attempts < consumerProperties.getDbMaxRetries()) {
      attempts++;
      if (!circuitBreaker.allowRequest()) {
        consumerMetrics.updateWorker(WORKER_TYPE, workerId, "CIRCUIT_OPEN", rabbitMqProperties.getPersistenceQueue());
        sleep(consumerProperties.getDbBaseBackoffMs());
        continue;
      }

      long startedAt = System.nanoTime();
      try {
        DatabaseWriteResult result = repository.insertMessages(batch.stream().map(ConsumedMessage::message).toList());
        publishStatsBatch(batch);
        ackBatch(batch);
        long latencyMs = (System.nanoTime() - startedAt) / 1_000_000L;
        consumerMetrics.recordDbBatch(result.insertedMessages(), result.duplicateMessages(), latencyMs);
        consumerMetrics.updatePendingDbWrites(0);
        circuitBreaker.recordSuccess();
        return;
      } catch (Exception exception) {
        circuitBreaker.recordFailure();
        consumerMetrics.recordDbWriteFailure();
        if (attempts >= consumerProperties.getDbMaxRetries()) {
          if (publishDlq(batch, exception, "persistence")) {
            ackBatch(batch);
            consumerMetrics.updatePendingDbWrites(0);
            return;
          }
          nackBatch(batch, true);
          consumerMetrics.updatePendingDbWrites(0);
          throw exception;
        }
        sleep(backoffDelayMs(attempts));
      }
    }
  }

  private void publishStatsBatch(List<ConsumedMessage> batch) throws IOException {
    for (ConsumedMessage envelope : batch) {
      AMQP.BasicProperties properties = new AMQP.BasicProperties.Builder()
          .contentType("application/json")
          .deliveryMode(2)
          .messageId(envelope.message().messageId())
          .type("STATS")
          .build();
      channel.basicPublish("", rabbitMqProperties.getStatsQueue(), properties, envelope.body());
    }
  }

  private boolean publishDlq(List<ConsumedMessage> batch, Exception exception, String stage) {
    try {
      for (ConsumedMessage envelope : batch) {
        AMQP.BasicProperties properties = new AMQP.BasicProperties.Builder()
            .contentType("application/json")
            .deliveryMode(2)
            .messageId(envelope.message().messageId())
            .type("DLQ")
            .headers(java.util.Map.of(
                "failedStage", stage,
                "failedAt", Instant.now().toString(),
                "error", exception.getClass().getSimpleName(),
                "message", exception.getMessage() == null ? "" : exception.getMessage()
            ))
            .build();
        channel.basicPublish("", rabbitMqProperties.getDlqQueue(), properties, envelope.body());
      }
      return true;
    } catch (IOException publishException) {
      log.warn("Failed to publish persistence batch to DLQ: {}", publishException.getMessage());
      return false;
    }
  }

  private void ackBatch(List<ConsumedMessage> batch) throws IOException {
    for (ConsumedMessage envelope : batch) {
      acknowledgementBatcher.ack(envelope.deliveryTag());
    }
    acknowledgementBatcher.flush();
  }

  private void nackBatch(List<ConsumedMessage> batch, boolean requeue) throws IOException {
    acknowledgementBatcher.flush();
    for (ConsumedMessage envelope : batch) {
      channel.basicNack(envelope.deliveryTag(), false, requeue);
    }
  }

  private long backoffDelayMs(int attempt) {
    long base = consumerProperties.getDbBaseBackoffMs();
    long delay = base * (1L << Math.min(attempt - 1, 10));
    return Math.min(delay, consumerProperties.getDbMaxBackoffMs());
  }

  private void ensureChannel() throws IOException, java.util.concurrent.TimeoutException {
    if (channel != null && channel.isOpen()) {
      return;
    }
    channel = connectionManager.createChannel();
    acknowledgementBatcher = new AcknowledgementBatcher(channel, consumerProperties.getBatchAckSize());
    consumerMetrics.updateWorker(WORKER_TYPE, workerId, "CONNECTED", rabbitMqProperties.getPersistenceQueue());
  }

  private void closeChannel() {
    try {
      if (acknowledgementBatcher != null) {
        acknowledgementBatcher.flush();
      }
    } catch (IOException ignored) {
    }
    connectionManager.closeChannel(channel);
    channel = null;
    acknowledgementBatcher = null;
  }

  private void sleep(long delayMs) {
    try {
      Thread.sleep(Math.max(1L, delayMs));
    } catch (InterruptedException exception) {
      Thread.currentThread().interrupt();
      stop();
    }
  }

  private record ConsumedMessage(long deliveryTag, byte[] body, QueuedChatMessage message) {
  }
}
