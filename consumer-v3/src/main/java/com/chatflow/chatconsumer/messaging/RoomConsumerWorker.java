package com.chatflow.chatconsumer.messaging;

import com.chatflow.chatconsumer.config.ConsumerProperties;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.GetResponse;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RoomConsumerWorker implements Runnable {

  private static final Logger log = LoggerFactory.getLogger(RoomConsumerWorker.class);
  private static final String WORKER_TYPE = "DELIVERY";

  private final int workerId;
  private final List<String> assignedQueues;
  private final RabbitMqConnectionManager connectionManager;
  private final QueueMessageProcessor queueMessageProcessor;
  private final ConsumerProperties consumerProperties;
  private final ConsumerMetrics consumerMetrics;
  private final AtomicBoolean running = new AtomicBoolean(true);

  private volatile Channel channel;
  private volatile AcknowledgementBatcher acknowledgementBatcher;

  public RoomConsumerWorker(
      int workerId,
      List<String> assignedQueues,
      RabbitMqConnectionManager connectionManager,
      QueueMessageProcessor queueMessageProcessor,
      ConsumerProperties consumerProperties,
      ConsumerMetrics consumerMetrics
  ) {
    this.workerId = workerId;
    this.assignedQueues = List.copyOf(assignedQueues);
    this.connectionManager = connectionManager;
    this.queueMessageProcessor = queueMessageProcessor;
    this.consumerProperties = consumerProperties;
    this.consumerMetrics = consumerMetrics;
  }

  @Override
  public void run() {
    consumerMetrics.registerWorker(WORKER_TYPE, workerId, assignedQueues);

    while (running.get()) {
      try {
        ensureChannel();

        boolean processedMessage = false;
        for (String queueName : assignedQueues) {
          if (!running.get()) {
            break;
          }

          consumerMetrics.updateWorker(WORKER_TYPE, workerId, "POLLING", queueName);
          int maxMessagesPerQueue = Math.max(1, consumerProperties.getMaxMessagesPerQueuePerCycle());
          for (int i = 0; i < maxMessagesPerQueue; i++) {
            GetResponse response = channel.basicGet(queueName, false);
            if (response == null) {
              break;
            }

            processedMessage = true;
            consumerMetrics.updateWorker(WORKER_TYPE, workerId, "PROCESSING", queueName);
            queueMessageProcessor.process(queueName, response, channel, acknowledgementBatcher);
          }
        }

        if (!processedMessage) {
          flushAcknowledgements();
          consumerMetrics.updateWorker(WORKER_TYPE, workerId, "IDLE", null);
          sleep(consumerProperties.getIdleSleepMs());
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        stop();
      } catch (Exception e) {
        consumerMetrics.updateWorker(WORKER_TYPE, workerId, "RETRYING", null);
        log.warn("Worker {} hit an error: {}", workerId, e.getMessage());
        closeChannel();
        sleep(consumerProperties.getRetryBackoffMs());
      }
    }

    closeChannel();
    consumerMetrics.unregisterWorker(WORKER_TYPE, workerId);
  }

  public void stop() {
    running.set(false);
    closeChannel();
  }

  private void ensureChannel() throws IOException, java.util.concurrent.TimeoutException {
    if (channel != null && channel.isOpen()) {
      return;
    }

    channel = connectionManager.createChannel();
    acknowledgementBatcher = new AcknowledgementBatcher(channel, consumerProperties.getBatchAckSize());
    consumerMetrics.updateWorker(WORKER_TYPE, workerId, "CONNECTED", null);
  }

  private void closeChannel() {
    flushAcknowledgements();
    connectionManager.closeChannel(channel);
    channel = null;
    acknowledgementBatcher = null;
  }

  private void sleep(long delayMs) {
    try {
      Thread.sleep(delayMs);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      stop();
    }
  }

  private void flushAcknowledgements() {
    if (acknowledgementBatcher == null) {
      return;
    }

    try {
      acknowledgementBatcher.flush();
    } catch (IOException e) {
      log.warn("Worker {} failed to flush batched acknowledgements: {}", workerId, e.getMessage());
    }
  }
}
