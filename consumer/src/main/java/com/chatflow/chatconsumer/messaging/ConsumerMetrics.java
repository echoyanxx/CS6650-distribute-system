package com.chatflow.chatconsumer.messaging;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.stereotype.Component;

@Component
public class ConsumerMetrics {

  private final AtomicLong messagesProcessed = new AtomicLong();
  private final AtomicLong duplicateMessages = new AtomicLong();
  private final AtomicLong retryCount = new AtomicLong();
  private final AtomicLong broadcastFailures = new AtomicLong();
  private final AtomicLong discardedMessages = new AtomicLong();
  private final AtomicLong scaleEvents = new AtomicLong();
  private final AtomicLong queuedBacklog = new AtomicLong();
  private final AtomicLong lagSamples = new AtomicLong();
  private final AtomicLong lastMessageLagMs = new AtomicLong();
  private final AtomicLong totalMessageLagMs = new AtomicLong();
  private final AtomicLong maxMessageLagMs = new AtomicLong();
  private final ConcurrentMap<Integer, WorkerStatus> workerStatuses = new ConcurrentHashMap<>();

  private volatile Instant lastProcessedAt;

  public void registerWorker(int workerId, List<String> queues) {
    workerStatuses.put(workerId, new WorkerStatus(workerId, List.copyOf(queues), "STARTING", null, Instant.now()));
  }

  public void updateWorker(int workerId, String state, String currentQueue) {
    workerStatuses.computeIfPresent(
        workerId,
        (ignored, status) -> new WorkerStatus(
            status.workerId(),
            status.queues(),
            state,
            currentQueue,
            Instant.now()
        )
    );
  }

  public void unregisterWorker(int workerId) {
    workerStatuses.remove(workerId);
  }

  public void recordProcessed(long messageLagMs) {
    messagesProcessed.incrementAndGet();
    lastProcessedAt = Instant.now();
    if (messageLagMs >= 0) {
      lagSamples.incrementAndGet();
      lastMessageLagMs.set(messageLagMs);
      totalMessageLagMs.addAndGet(messageLagMs);
      maxMessageLagMs.accumulateAndGet(messageLagMs, Math::max);
    }
  }

  public void recordDuplicate() {
    duplicateMessages.incrementAndGet();
  }

  public void recordRetry() {
    retryCount.incrementAndGet();
  }

  public void recordBroadcastFailure() {
    broadcastFailures.incrementAndGet();
  }

  public void recordDiscarded() {
    discardedMessages.incrementAndGet();
  }

  public void recordScale(long backlog) {
    scaleEvents.incrementAndGet();
    queuedBacklog.set(backlog);
  }

  public void updateBacklog(long backlog) {
    queuedBacklog.set(backlog);
  }

  public long messagesProcessed() {
    return messagesProcessed.get();
  }

  public long duplicateMessages() {
    return duplicateMessages.get();
  }

  public long retryCount() {
    return retryCount.get();
  }

  public long broadcastFailures() {
    return broadcastFailures.get();
  }

  public long discardedMessages() {
    return discardedMessages.get();
  }

  public long scaleEvents() {
    return scaleEvents.get();
  }

  public long queuedBacklog() {
    return queuedBacklog.get();
  }

  public long lagSamples() {
    return lagSamples.get();
  }

  public long lastMessageLagMs() {
    return lastMessageLagMs.get();
  }

  public double averageMessageLagMs() {
    long samples = lagSamples.get();
    if (samples == 0) {
      return 0.0d;
    }
    return (double) totalMessageLagMs.get() / samples;
  }

  public long maxMessageLagMs() {
    return maxMessageLagMs.get();
  }

  public int activeWorkers() {
    return workerStatuses.size();
  }

  public String lastProcessedAt() {
    return lastProcessedAt == null ? null : lastProcessedAt.toString();
  }

  public List<WorkerStatus> workerStatuses() {
    List<WorkerStatus> snapshots = new ArrayList<>(workerStatuses.values());
    snapshots.sort(Comparator.comparingInt(WorkerStatus::workerId));
    return snapshots;
  }

  public record WorkerStatus(
      int workerId,
      List<String> queues,
      String state,
      String currentQueue,
      Instant lastHeartbeat
  ) {
  }
}
