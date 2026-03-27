package com.chatflow.chatconsumer.messaging;

import com.chatflow.chatconsumer.util.RollingLatencyTracker;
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
  private final AtomicLong deliveryQueueDepth = new AtomicLong();
  private final AtomicLong persistenceQueueDepth = new AtomicLong();
  private final AtomicLong statsQueueDepth = new AtomicLong();
  private final AtomicLong dlqDepth = new AtomicLong();
  private final AtomicLong pendingDbWrites = new AtomicLong();
  private final AtomicLong pendingStatsFlushes = new AtomicLong();
  private final AtomicLong persistedMessages = new AtomicLong();
  private final AtomicLong duplicatePersistedMessages = new AtomicLong();
  private final AtomicLong dbWriteFailures = new AtomicLong();
  private final AtomicLong dbBatchesProcessed = new AtomicLong();
  private final AtomicLong statsMessagesProcessed = new AtomicLong();
  private final AtomicLong statsFailures = new AtomicLong();
  private final AtomicLong lagSamples = new AtomicLong();
  private final AtomicLong lastMessageLagMs = new AtomicLong();
  private final AtomicLong totalMessageLagMs = new AtomicLong();
  private final AtomicLong maxMessageLagMs = new AtomicLong();
  private final RollingLatencyTracker dbLatencyTracker = new RollingLatencyTracker(2048);
  private final ConcurrentMap<String, WorkerStatus> workerStatuses = new ConcurrentHashMap<>();

  private volatile Instant lastProcessedAt;

  public void registerWorker(String workerType, int workerId, List<String> queues) {
    workerStatuses.put(workerKey(workerType, workerId), new WorkerStatus(workerType, workerId, List.copyOf(queues), "STARTING", null, Instant.now()));
  }

  public void updateWorker(String workerType, int workerId, String state, String currentQueue) {
    workerStatuses.computeIfPresent(
        workerKey(workerType, workerId),
        (ignored, status) -> new WorkerStatus(
            status.workerType(),
            status.workerId(),
            status.queues(),
            state,
            currentQueue,
            Instant.now()
        )
    );
  }

  public void unregisterWorker(String workerType, int workerId) {
    workerStatuses.remove(workerKey(workerType, workerId));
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

  public void updateQueueDepths(long deliveryDepth, long persistenceDepth, long statsDepth, long dlq) {
    deliveryQueueDepth.set(deliveryDepth);
    persistenceQueueDepth.set(persistenceDepth);
    statsQueueDepth.set(statsDepth);
    dlqDepth.set(dlq);
  }

  public void updatePendingDbWrites(long pending) {
    pendingDbWrites.set(pending);
  }

  public void updatePendingStatsFlushes(long pending) {
    pendingStatsFlushes.set(pending);
  }

  public void recordDbBatch(int insertedMessages, int duplicateMessages, long batchLatencyMs) {
    persistedMessages.addAndGet(insertedMessages);
    duplicatePersistedMessages.addAndGet(duplicateMessages);
    dbBatchesProcessed.incrementAndGet();
    dbLatencyTracker.record(batchLatencyMs);
  }

  public void recordDbWriteFailure() {
    dbWriteFailures.incrementAndGet();
  }

  public void recordStatsProcessed(int count) {
    statsMessagesProcessed.addAndGet(count);
  }

  public void recordStatsFailure() {
    statsFailures.incrementAndGet();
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

  public long deliveryQueueDepth() {
    return deliveryQueueDepth.get();
  }

  public long persistenceQueueDepth() {
    return persistenceQueueDepth.get();
  }

  public long statsQueueDepth() {
    return statsQueueDepth.get();
  }

  public long dlqDepth() {
    return dlqDepth.get();
  }

  public long pendingDbWrites() {
    return pendingDbWrites.get();
  }

  public long pendingStatsFlushes() {
    return pendingStatsFlushes.get();
  }

  public long persistedMessages() {
    return persistedMessages.get();
  }

  public long duplicatePersistedMessages() {
    return duplicatePersistedMessages.get();
  }

  public long dbWriteFailures() {
    return dbWriteFailures.get();
  }

  public long dbBatchesProcessed() {
    return dbBatchesProcessed.get();
  }

  public long statsMessagesProcessed() {
    return statsMessagesProcessed.get();
  }

  public long statsFailures() {
    return statsFailures.get();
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

  public double dbWriteLatencyP50Ms() {
    return dbLatencyTracker.percentile(50);
  }

  public double dbWriteLatencyP95Ms() {
    return dbLatencyTracker.percentile(95);
  }

  public double dbWriteLatencyP99Ms() {
    return dbLatencyTracker.percentile(99);
  }

  public String lastProcessedAt() {
    return lastProcessedAt == null ? null : lastProcessedAt.toString();
  }

  public List<WorkerStatus> workerStatuses() {
    List<WorkerStatus> snapshots = new ArrayList<>(workerStatuses.values());
    snapshots.sort(Comparator.comparing(WorkerStatus::workerType).thenComparingInt(WorkerStatus::workerId));
    return snapshots;
  }

  private String workerKey(String workerType, int workerId) {
    return workerType + ":" + workerId;
  }

  public record WorkerStatus(
      String workerType,
      int workerId,
      List<String> queues,
      String state,
      String currentQueue,
      Instant lastHeartbeat
  ) {
  }
}
