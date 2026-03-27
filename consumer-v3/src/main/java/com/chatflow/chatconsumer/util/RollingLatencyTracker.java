package com.chatflow.chatconsumer.util;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;

public class RollingLatencyTracker {

  private final int maxSamples;
  private final Deque<Long> samples = new ArrayDeque<>();

  public RollingLatencyTracker(int maxSamples) {
    this.maxSamples = Math.max(10, maxSamples);
  }

  public synchronized void record(long latencyMs) {
    if (latencyMs < 0) {
      return;
    }
    if (samples.size() >= maxSamples) {
      samples.removeFirst();
    }
    samples.addLast(latencyMs);
  }

  public synchronized double percentile(double percentile) {
    if (samples.isEmpty()) {
      return 0.0d;
    }
    List<Long> snapshot = new ArrayList<>(samples);
    Collections.sort(snapshot);
    double clamped = Math.max(0.0d, Math.min(100.0d, percentile));
    int index = (int) Math.ceil((clamped / 100.0d) * snapshot.size()) - 1;
    index = Math.max(0, Math.min(snapshot.size() - 1, index));
    return snapshot.get(index);
  }
}
