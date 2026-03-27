package com.chatflow.chatconsumer.config;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "chat.consumer")
public class ConsumerProperties {

  private boolean enabled = true;
  private int minWorkers = 2;
  private int maxWorkers = 8;
  private int backlogPerWorker = 25;
  private int prefetchCount = 1;
  private int batchAckSize = 1;
  private int maxMessagesPerQueuePerCycle = 1;
  private long monitorIntervalMs = 5000;
  private long idleSleepMs = 250;
  private long retryBackoffMs = 1000;
  private long workerStopTimeoutMs = 3000;
  private long dedupTtlMs = 600000;
  private String broadcastBaseUrl = "http://localhost:8080";
  private List<String> broadcastTargets = new ArrayList<>();
  private int broadcastConnectTimeoutMs = 2000;
  private int broadcastReadTimeoutMs = 3000;
  private int dbWriterThreads = 2;
  private int statsWorkerThreads = 2;
  private int dbBatchSize = 500;
  private long dbFlushIntervalMs = 500;
  private int dbMaxRetries = 5;
  private long dbBaseBackoffMs = 100;
  private long dbMaxBackoffMs = 5000;
  private int dbCircuitBreakerThreshold = 5;
  private long dbCircuitBreakerOpenMs = 15000;
  private long queryCacheTtlMs = 10000;
  private int reportMessageLimit = 1000;

  public boolean isEnabled() {
    return enabled;
  }

  public void setEnabled(boolean enabled) {
    this.enabled = enabled;
  }

  public int getMinWorkers() {
    return minWorkers;
  }

  public void setMinWorkers(int minWorkers) {
    this.minWorkers = minWorkers;
  }

  public int getMaxWorkers() {
    return maxWorkers;
  }

  public void setMaxWorkers(int maxWorkers) {
    this.maxWorkers = maxWorkers;
  }

  public int getBacklogPerWorker() {
    return backlogPerWorker;
  }

  public void setBacklogPerWorker(int backlogPerWorker) {
    this.backlogPerWorker = backlogPerWorker;
  }

  public int getPrefetchCount() {
    return prefetchCount;
  }

  public void setPrefetchCount(int prefetchCount) {
    this.prefetchCount = prefetchCount;
  }

  public int getBatchAckSize() {
    return batchAckSize;
  }

  public void setBatchAckSize(int batchAckSize) {
    this.batchAckSize = batchAckSize;
  }

  public int getMaxMessagesPerQueuePerCycle() {
    return maxMessagesPerQueuePerCycle;
  }

  public void setMaxMessagesPerQueuePerCycle(int maxMessagesPerQueuePerCycle) {
    this.maxMessagesPerQueuePerCycle = maxMessagesPerQueuePerCycle;
  }

  public long getMonitorIntervalMs() {
    return monitorIntervalMs;
  }

  public void setMonitorIntervalMs(long monitorIntervalMs) {
    this.monitorIntervalMs = monitorIntervalMs;
  }

  public long getIdleSleepMs() {
    return idleSleepMs;
  }

  public void setIdleSleepMs(long idleSleepMs) {
    this.idleSleepMs = idleSleepMs;
  }

  public long getRetryBackoffMs() {
    return retryBackoffMs;
  }

  public void setRetryBackoffMs(long retryBackoffMs) {
    this.retryBackoffMs = retryBackoffMs;
  }

  public long getWorkerStopTimeoutMs() {
    return workerStopTimeoutMs;
  }

  public void setWorkerStopTimeoutMs(long workerStopTimeoutMs) {
    this.workerStopTimeoutMs = workerStopTimeoutMs;
  }

  public long getDedupTtlMs() {
    return dedupTtlMs;
  }

  public void setDedupTtlMs(long dedupTtlMs) {
    this.dedupTtlMs = dedupTtlMs;
  }

  public String getBroadcastBaseUrl() {
    return broadcastBaseUrl;
  }

  public void setBroadcastBaseUrl(String broadcastBaseUrl) {
    this.broadcastBaseUrl = broadcastBaseUrl;
  }

  public int getBroadcastConnectTimeoutMs() {
    return broadcastConnectTimeoutMs;
  }

  public void setBroadcastConnectTimeoutMs(int broadcastConnectTimeoutMs) {
    this.broadcastConnectTimeoutMs = broadcastConnectTimeoutMs;
  }

  public int getBroadcastReadTimeoutMs() {
    return broadcastReadTimeoutMs;
  }

  public void setBroadcastReadTimeoutMs(int broadcastReadTimeoutMs) {
    this.broadcastReadTimeoutMs = broadcastReadTimeoutMs;
  }

  public int getDbWriterThreads() {
    return dbWriterThreads;
  }

  public void setDbWriterThreads(int dbWriterThreads) {
    this.dbWriterThreads = dbWriterThreads;
  }

  public int getStatsWorkerThreads() {
    return statsWorkerThreads;
  }

  public void setStatsWorkerThreads(int statsWorkerThreads) {
    this.statsWorkerThreads = statsWorkerThreads;
  }

  public int getDbBatchSize() {
    return dbBatchSize;
  }

  public void setDbBatchSize(int dbBatchSize) {
    this.dbBatchSize = dbBatchSize;
  }

  public long getDbFlushIntervalMs() {
    return dbFlushIntervalMs;
  }

  public void setDbFlushIntervalMs(long dbFlushIntervalMs) {
    this.dbFlushIntervalMs = dbFlushIntervalMs;
  }

  public int getDbMaxRetries() {
    return dbMaxRetries;
  }

  public void setDbMaxRetries(int dbMaxRetries) {
    this.dbMaxRetries = dbMaxRetries;
  }

  public long getDbBaseBackoffMs() {
    return dbBaseBackoffMs;
  }

  public void setDbBaseBackoffMs(long dbBaseBackoffMs) {
    this.dbBaseBackoffMs = dbBaseBackoffMs;
  }

  public long getDbMaxBackoffMs() {
    return dbMaxBackoffMs;
  }

  public void setDbMaxBackoffMs(long dbMaxBackoffMs) {
    this.dbMaxBackoffMs = dbMaxBackoffMs;
  }

  public int getDbCircuitBreakerThreshold() {
    return dbCircuitBreakerThreshold;
  }

  public void setDbCircuitBreakerThreshold(int dbCircuitBreakerThreshold) {
    this.dbCircuitBreakerThreshold = dbCircuitBreakerThreshold;
  }

  public long getDbCircuitBreakerOpenMs() {
    return dbCircuitBreakerOpenMs;
  }

  public void setDbCircuitBreakerOpenMs(long dbCircuitBreakerOpenMs) {
    this.dbCircuitBreakerOpenMs = dbCircuitBreakerOpenMs;
  }

  public long getQueryCacheTtlMs() {
    return queryCacheTtlMs;
  }

  public void setQueryCacheTtlMs(long queryCacheTtlMs) {
    this.queryCacheTtlMs = queryCacheTtlMs;
  }

  public int getReportMessageLimit() {
    return reportMessageLimit;
  }

  public void setReportMessageLimit(int reportMessageLimit) {
    this.reportMessageLimit = reportMessageLimit;
  }

  public List<String> getBroadcastTargets() {
    return broadcastTargets;
  }

  public void setBroadcastTargets(List<String> broadcastTargets) {
    this.broadcastTargets = broadcastTargets == null ? new ArrayList<>() : new ArrayList<>(broadcastTargets);
  }

  public List<String> resolvedBroadcastTargets() {
    List<String> configuredTargets = broadcastTargets.stream()
        .map(String::trim)
        .filter(value -> !value.isBlank())
        .collect(Collectors.toCollection(ArrayList::new));
    if (!configuredTargets.isEmpty()) {
      return configuredTargets;
    }

    if (broadcastBaseUrl == null || broadcastBaseUrl.isBlank()) {
      return List.of();
    }

    return List.of(broadcastBaseUrl.trim());
  }
}
