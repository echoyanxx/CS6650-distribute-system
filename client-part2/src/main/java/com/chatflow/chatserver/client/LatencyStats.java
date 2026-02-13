package com.chatflow.chatserver.client;

import java.util.Arrays;

public record LatencyStats(
    int sampleCount,
    double meanMs,
    double medianMs,
    double p95Ms,
    double p99Ms,
    double minMs,
    double maxMs
) {
  public static LatencyStats fromNanos(long[] latenciesNanos) {
    if (latenciesNanos.length == 0) {
      return new LatencyStats(0, 0, 0, 0, 0, 0, 0);
    }

    long[] sorted = Arrays.copyOf(latenciesNanos, latenciesNanos.length);
    Arrays.sort(sorted);

    double sum = 0;
    for (long value : sorted) {
      sum += nanosToMs(value);
    }

    return new LatencyStats(
        sorted.length,
        sum / sorted.length,
        percentile(sorted, 50),
        percentile(sorted, 95),
        percentile(sorted, 99),
        nanosToMs(sorted[0]),
        nanosToMs(sorted[sorted.length - 1])
    );
  }

  private static double percentile(long[] sorted, int percentile) {
    int index = (int) Math.ceil((percentile / 100.0) * sorted.length) - 1;
    int bounded = Math.max(0, Math.min(index, sorted.length - 1));
    return nanosToMs(sorted[bounded]);
  }

  private static double nanosToMs(long nanos) {
    return nanos / 1_000_000.0;
  }
}
