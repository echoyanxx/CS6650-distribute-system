package com.chatflow.chatserver.client;

import com.chatflow.chatserver.model.MessageType;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public final class ChatLoadTestClient {
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
  private static final List<String> PREDEFINED_MESSAGES = List.of(
      "Hello everyone!",
      "Can someone help me with this?",
      "Great work on the release.",
      "I just pushed a new commit.",
      "Let's sync in 10 minutes.",
      "Good morning team.",
      "Please review my PR.",
      "Deploy completed successfully.",
      "I am investigating the bug now.",
      "Thanks for the update.",
      "Can we schedule a quick call?",
      "I will share logs shortly.",
      "This issue is now resolved.",
      "Let's move this to backlog.",
      "Reminder: standup starts soon.",
      "I need access to production metrics.",
      "The pipeline is green again.",
      "Can we prioritize this ticket?",
      "I updated the documentation.",
      "Customer reported intermittent errors.",
      "Please confirm receipt.",
      "I am testing the fix now.",
      "Let's rollback this deployment.",
      "Server latency looks high.",
      "Can you verify in staging?",
      "I will monitor for 30 minutes.",
      "Everything looks stable so far.",
      "Let's create a postmortem doc.",
      "I need another reviewer.",
      "Meeting notes are posted.",
      "Can we close this incident?",
      "I am re-running the job.",
      "The cache has been cleared.",
      "Please check the dashboard.",
      "Load test has started.",
      "Load test has completed.",
      "Error rate is dropping now.",
      "CPU utilization is within limits.",
      "Disk usage is normal.",
      "Memory pressure is low.",
      "Let's shard this service.",
      "Please rotate credentials.",
      "Security scan finished clean.",
      "I merged the feature branch.",
      "Can someone validate analytics?",
      "We should optimize this query.",
      "Alert acknowledged.",
      "Incident bridge is open.",
      "Root cause identified.",
      "Final report will be shared today."
  );

  private ChatLoadTestClient() {
  }

  public static void main(String[] args) throws Exception {
    ClientConfig config = ClientConfig.fromArgs(args);
    printConfig(config);

    ClientMetrics metrics = new ClientMetrics();
    BlockingQueue<GeneratedChatMessage> queue = new ArrayBlockingQueue<>(config.queueCapacity());
    CountDownLatch prefillLatch = new CountDownLatch(1);

    MessageGenerator generator = new MessageGenerator(
        config.totalMessages(),
        config.roomCount(),
        PREDEFINED_MESSAGES,
        queue,
        prefillLatch,
        config.prefillTarget()
    );

    Thread generatorThread = new Thread(generator, "message-generator");
    generatorThread.start();

    boolean prefilled = prefillLatch.await(config.prefillWaitSeconds(), TimeUnit.SECONDS);
    if (!prefilled) {
      System.out.printf("Prefill timeout after %d seconds; continuing anyway.%n", config.prefillWaitSeconds());
    }

    PhaseResult warmupResult;
    PhaseResult mainResult;
    long totalStart = System.nanoTime();

    try (MetricsCsvWriter csvWriter = new MetricsCsvWriter(config.metricsCsvPath())) {
      warmupResult = runWarmupPhase(config, queue, metrics, csvWriter);
      mainResult = runMainPhase(config, queue, metrics, csvWriter);
      generatorThread.join();
    } catch (IOException e) {
      throw new RuntimeException("Failed to initialize CSV writer", e);
    }

    long totalDurationNanos = System.nanoTime() - totalStart;
    printFinalReport(config, metrics, warmupResult, mainResult, totalDurationNanos);
  }

  private static PhaseResult runWarmupPhase(
      ClientConfig config,
      BlockingQueue<GeneratedChatMessage> queue,
      ClientMetrics metrics,
      MetricsCsvWriter csvWriter
  ) throws InterruptedException, ExecutionException {
    int plannedMessages = config.warmupMessageCount();
    ExecutorService executor = Executors.newFixedThreadPool(config.warmupThreads());
    List<Future<WorkerResult>> futures = new ArrayList<>();
    long start = System.nanoTime();

    for (int i = 0; i < config.warmupThreads(); i++) {
      int workerIndex = i;
      futures.add(executor.submit(() -> warmupWorker(config, queue, metrics, workerIndex, csvWriter)));
    }

    long success = 0;
    long failed = 0;
    for (Future<WorkerResult> future : futures) {
      WorkerResult result = future.get();
      success += result.successfulMessages();
      failed += result.failedMessages();
    }

    executor.shutdown();
    executor.awaitTermination(1, TimeUnit.MINUTES);
    long duration = System.nanoTime() - start;
    return new PhaseResult("warmup", plannedMessages, success, failed, duration);
  }

  private static WorkerResult warmupWorker(
      ClientConfig config,
      BlockingQueue<GeneratedChatMessage> queue,
      ClientMetrics metrics,
      int workerIndex,
      MetricsCsvWriter csvWriter
  ) {
    int roomId = (workerIndex % config.roomCount()) + 1;
    ChatWebSocketConnection connection = new ChatWebSocketConnection(config, roomId, OBJECT_MAPPER, metrics);
    connection.connect();

    long success = 0;
    long failed = 0;
    try {
      for (int i = 0; i < config.warmupMessagesPerThread(); i++) {
        GeneratedChatMessage message = queue.take();
        SendResult result = connection.sendWithRetry(message);
        csvWriter.write(MessageMetric.from(message, result));
        metrics.recordMessage(message, result);
        if (result.success()) {
          success++;
        } else {
          failed++;
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      connection.close();
    }
    return new WorkerResult(success, failed);
  }

  private static PhaseResult runMainPhase(
      ClientConfig config,
      BlockingQueue<GeneratedChatMessage> queue,
      ClientMetrics metrics,
      MetricsCsvWriter csvWriter
  ) throws InterruptedException, ExecutionException {
    int plannedMessages = config.mainMessageCount();
    if (plannedMessages <= 0) {
      return new PhaseResult("main", 0, 0, 0, 0);
    }

    ExecutorService executor = Executors.newFixedThreadPool(config.mainWorkerThreads());
    AtomicInteger issuedMessages = new AtomicInteger(0);
    List<Future<WorkerResult>> futures = new ArrayList<>();
    long start = System.nanoTime();

    try (ConnectionPool pool = new ConnectionPool(config, OBJECT_MAPPER, metrics)) {
      pool.primeConnections();
      for (int i = 0; i < config.mainWorkerThreads(); i++) {
        futures.add(executor.submit(mainWorker(config, queue, metrics, pool, issuedMessages, plannedMessages, csvWriter)));
      }

      long success = 0;
      long failed = 0;
      for (Future<WorkerResult> future : futures) {
        WorkerResult result = future.get();
        success += result.successfulMessages();
        failed += result.failedMessages();
      }
      long duration = System.nanoTime() - start;
      return new PhaseResult("main", plannedMessages, success, failed, duration);
    } finally {
      executor.shutdown();
      executor.awaitTermination(1, TimeUnit.MINUTES);
    }
  }

  private static Callable<WorkerResult> mainWorker(
      ClientConfig config,
      BlockingQueue<GeneratedChatMessage> queue,
      ClientMetrics metrics,
      ConnectionPool pool,
      AtomicInteger issuedMessages,
      int plannedMessages,
      MetricsCsvWriter csvWriter
  ) {
    return () -> {
      long success = 0;
      long failed = 0;
      while (true) {
        int index = issuedMessages.getAndIncrement();
        if (index >= plannedMessages) {
          break;
        }

        GeneratedChatMessage message = queue.take();
        ChatWebSocketConnection connection = pool.borrow(message.roomId());
        try {
          SendResult result = connection.sendWithRetry(message);
          csvWriter.write(MessageMetric.from(message, result));
          metrics.recordMessage(message, result);
          if (result.success()) {
            success++;
          } else {
            failed++;
          }
        } finally {
          pool.release(connection);
        }
      }
      return new WorkerResult(success, failed);
    };
  }

  private static void printConfig(ClientConfig config) {
    System.out.println("=== ChatFlow Part 3 Metrics Client ===");
    System.out.printf("Target: %s%n", config.websocketBaseUrl());
    System.out.printf("Messages: total=%d, warmup=%d, main=%d%n",
        config.totalMessages(), config.warmupMessageCount(), config.mainMessageCount());
    System.out.printf("Warmup: threads=%d, messages/thread=%d%n",
        config.warmupThreads(), config.warmupMessagesPerThread());
    System.out.printf("Main: workerThreads=%d, rooms=%d, connectionsPerRoom=%d%n",
        config.mainWorkerThreads(), config.roomCount(), config.connectionsPerRoom());
    System.out.printf("Retry: maxRetries=%d, baseBackoffMs=%d%n", config.maxRetries(), config.baseBackoffMs());
    System.out.printf("CSV Output: %s%n", config.metricsCsvPath());
    System.out.println();
  }

  private static void printFinalReport(
      ClientConfig config,
      ClientMetrics metrics,
      PhaseResult warmup,
      PhaseResult main,
      long totalDurationNanos
  ) {
    double totalSeconds = toSeconds(totalDurationNanos);
    double overallThroughput = totalSeconds > 0 ? metrics.successfulMessages() / totalSeconds : 0.0;

    System.out.println("=== Execution Results ===");
    printPhase(warmup);
    printPhase(main);
    System.out.println();
    System.out.printf("Successful messages: %d%n", metrics.successfulMessages());
    System.out.printf("Failed messages: %d%n", metrics.failedMessages());
    System.out.printf("Total retries: %d%n", metrics.retries());
    System.out.printf("Total runtime: %.3f sec%n", totalSeconds);
    System.out.printf("Overall throughput: %.2f messages/sec%n", overallThroughput);
    System.out.printf("Connections created: %d%n", metrics.totalConnections());
    System.out.printf("Reconnections: %d%n", metrics.reconnections());
    System.out.printf("CSV file: %s%n", config.metricsCsvPath());

    printLatencyStatistics(metrics);
    printThroughputPerRoom(metrics, totalSeconds);
    printMessageTypeDistribution(metrics);
  }

  private static void printLatencyStatistics(ClientMetrics metrics) {
    long[] successfulLatencies = metrics.successfulLatenciesNanosSnapshot();
    LatencyStats stats = LatencyStats.fromNanos(successfulLatencies);

    System.out.println();
    System.out.println("=== Latency Statistics (successful messages) ===");
    System.out.printf("Samples: %d%n", stats.sampleCount());
    System.out.printf("Mean response time: %.3f ms%n", stats.meanMs());
    System.out.printf("Median response time: %.3f ms%n", stats.medianMs());
    System.out.printf("95th percentile: %.3f ms%n", stats.p95Ms());
    System.out.printf("99th percentile: %.3f ms%n", stats.p99Ms());
    System.out.printf("Min response time: %.3f ms%n", stats.minMs());
    System.out.printf("Max response time: %.3f ms%n", stats.maxMs());
  }

  private static void printThroughputPerRoom(ClientMetrics metrics, double totalSeconds) {
    Map<Integer, Long> counts = new TreeMap<>(metrics.successByRoomSnapshot());

    System.out.println();
    System.out.println("=== Throughput Per Room ===");
    for (Map.Entry<Integer, Long> entry : counts.entrySet()) {
      double throughput = totalSeconds > 0 ? entry.getValue() / totalSeconds : 0.0;
      System.out.printf("room-%d: %.2f msg/sec (%d successful messages)%n",
          entry.getKey(), throughput, entry.getValue());
    }
  }

  private static void printMessageTypeDistribution(ClientMetrics metrics) {
    Map<MessageType, Long> distribution = metrics.messageTypeCountsSnapshot();
    long total = metrics.totalProcessed();

    System.out.println();
    System.out.println("=== Message Type Distribution ===");
    for (MessageType type : MessageType.values()) {
      long count = distribution.getOrDefault(type, 0L);
      double pct = total > 0 ? (count * 100.0) / total : 0.0;
      System.out.printf("%s: %d (%.2f%%)%n", type.name(), count, pct);
    }
  }

  private static void printPhase(PhaseResult phase) {
    System.out.printf("[%s] planned=%d success=%d failed=%d duration=%.3fs throughput=%.2f msg/sec%n",
        phase.name(),
        phase.plannedMessages(),
        phase.successfulMessages(),
        phase.failedMessages(),
        toSeconds(phase.durationNanos()),
        phase.throughput());
  }

  private static double toSeconds(long nanos) {
    return nanos / 1_000_000_000.0;
  }

  private record WorkerResult(long successfulMessages, long failedMessages) {
  }

  private record PhaseResult(
      String name,
      int plannedMessages,
      long successfulMessages,
      long failedMessages,
      long durationNanos
  ) {
    private double throughput() {
      double seconds = toSeconds(durationNanos);
      return seconds > 0 ? successfulMessages / seconds : 0.0;
    }
  }
}
