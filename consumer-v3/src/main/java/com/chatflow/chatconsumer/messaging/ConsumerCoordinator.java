package com.chatflow.chatconsumer.messaging;

import com.chatflow.chatconsumer.config.ConsumerProperties;
import com.chatflow.chatconsumer.config.RabbitMqProperties;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class ConsumerCoordinator {

  private static final Logger log = LoggerFactory.getLogger(ConsumerCoordinator.class);

  private final RabbitMqProperties rabbitMqProperties;
  private final ConsumerProperties consumerProperties;
  private final RabbitMqConnectionManager connectionManager;
  private final QueueMessageProcessor queueMessageProcessor;
  private final ConsumerMetrics consumerMetrics;
  private final MessageDeliveryTracker deliveryTracker;
  private final ScheduledExecutorService monitorExecutor;
  private final AtomicInteger currentWorkerCount = new AtomicInteger();
  private final Map<Integer, WorkerHandle> workerHandles = new HashMap<>();

  public ConsumerCoordinator(
      RabbitMqProperties rabbitMqProperties,
      ConsumerProperties consumerProperties,
      RabbitMqConnectionManager connectionManager,
      QueueMessageProcessor queueMessageProcessor,
      ConsumerMetrics consumerMetrics,
      MessageDeliveryTracker deliveryTracker
  ) {
    this.rabbitMqProperties = rabbitMqProperties;
    this.consumerProperties = consumerProperties;
    this.connectionManager = connectionManager;
    this.queueMessageProcessor = queueMessageProcessor;
    this.consumerMetrics = consumerMetrics;
    this.deliveryTracker = deliveryTracker;
    this.monitorExecutor = Executors.newSingleThreadScheduledExecutor(new ConsumerThreadFactory("consumer-monitor"));
  }

  @PostConstruct
  public void start() {
    if (!consumerProperties.isEnabled()) {
      return;
    }

    rebalanceWorkers(determineWorkerCount(0));
    monitorExecutor.scheduleWithFixedDelay(
        this::monitorQueues,
        consumerProperties.getMonitorIntervalMs(),
        consumerProperties.getMonitorIntervalMs(),
        TimeUnit.MILLISECONDS
    );
  }

  @PreDestroy
  public void stop() {
    monitorExecutor.shutdownNow();
    stopWorkers();
    connectionManager.closeConnection();
  }

  public int currentWorkerCount() {
    return currentWorkerCount.get();
  }

  private void monitorQueues() {
    try {
      long backlog = connectionManager.totalReadyMessages(allQueues());
      consumerMetrics.updateBacklog(backlog);
      consumerMetrics.updateQueueDepths(
          backlog,
          connectionManager.queueReadyMessages(rabbitMqProperties.getPersistenceQueue()),
          connectionManager.queueReadyMessages(rabbitMqProperties.getStatsQueue()),
          connectionManager.queueReadyMessages(rabbitMqProperties.getDlqQueue())
      );
      deliveryTracker.purgeExpired();

      int desiredWorkerCount = determineWorkerCount(backlog);
      if (desiredWorkerCount != currentWorkerCount.get()) {
        rebalanceWorkers(desiredWorkerCount);
      }
    } catch (Exception e) {
      log.warn("Consumer monitor failed: {}", e.getMessage());
    }
  }

  private int determineWorkerCount(long backlog) {
    int cappedMinWorkers = Math.max(1, Math.min(consumerProperties.getMinWorkers(), rabbitMqProperties.getRoomCount()));
    int cappedMaxWorkers = Math.max(cappedMinWorkers, Math.min(consumerProperties.getMaxWorkers(), rabbitMqProperties.getRoomCount()));
    long effectiveBacklog = Math.max(1, backlog);
    int backlogDrivenWorkers = (int) Math.ceil((double) effectiveBacklog / consumerProperties.getBacklogPerWorker());
    return Math.max(cappedMinWorkers, Math.min(cappedMaxWorkers, backlogDrivenWorkers));
  }

  private synchronized void rebalanceWorkers(int workerCount) {
    stopWorkers();

    List<List<String>> assignments = partitionQueues(workerCount);
    for (int i = 0; i < assignments.size(); i++) {
      RoomConsumerWorker worker = new RoomConsumerWorker(
          i,
          assignments.get(i),
          connectionManager,
          queueMessageProcessor,
          consumerProperties,
          consumerMetrics
      );

      Thread thread = new ConsumerThreadFactory("room-consumer").newThread(worker);
      thread.start();
      workerHandles.put(i, new WorkerHandle(worker, thread));
    }

    currentWorkerCount.set(workerCount);
    consumerMetrics.recordScale(consumerMetrics.queuedBacklog());
  }

  private void stopWorkers() {
    List<WorkerHandle> handles = new ArrayList<>(workerHandles.values());
    workerHandles.clear();

    for (WorkerHandle handle : handles) {
      handle.worker().stop();
    }

    for (WorkerHandle handle : handles) {
      try {
        handle.thread().join(consumerProperties.getWorkerStopTimeoutMs());
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private List<String> allQueues() {
    List<String> queueNames = new ArrayList<>(rabbitMqProperties.getRoomCount());
    for (int roomNumber = 1; roomNumber <= rabbitMqProperties.getRoomCount(); roomNumber++) {
      queueNames.add(rabbitMqProperties.queueNameForRoom(Integer.toString(roomNumber)));
    }
    return queueNames;
  }

  private List<List<String>> partitionQueues(int workerCount) {
    List<List<String>> partitions = new ArrayList<>(workerCount);
    for (int i = 0; i < workerCount; i++) {
      partitions.add(new ArrayList<>());
    }

    List<String> queueNames = allQueues();
    for (int i = 0; i < queueNames.size(); i++) {
      partitions.get(i % workerCount).add(queueNames.get(i));
    }

    return partitions;
  }

  private record WorkerHandle(RoomConsumerWorker worker, Thread thread) {
  }

  private static final class ConsumerThreadFactory implements ThreadFactory {

    private final AtomicInteger threadCounter = new AtomicInteger();
    private final String prefix;

    private ConsumerThreadFactory(String prefix) {
      this.prefix = prefix;
    }

    @Override
    public Thread newThread(Runnable runnable) {
      Thread thread = new Thread(runnable, prefix + "-" + threadCounter.incrementAndGet());
      thread.setDaemon(true);
      return thread;
    }
  }
}
