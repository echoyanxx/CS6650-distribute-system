package com.chatflow.chatserver.client;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

public class MetricsCsvWriter implements AutoCloseable {
  private static final String POISON_PILL = "__POISON_PILL__";

  private final BlockingQueue<String> queue = new LinkedBlockingQueue<>(200_000);
  private final BufferedWriter writer;
  private final Thread writerThread;

  public MetricsCsvWriter(String csvPath) throws IOException {
    Path path = Paths.get(csvPath).toAbsolutePath();
    Path parent = path.getParent();
    if (parent != null) {
      Files.createDirectories(parent);
    }
    writer = Files.newBufferedWriter(path,
        StandardOpenOption.CREATE,
        StandardOpenOption.TRUNCATE_EXISTING,
        StandardOpenOption.WRITE);
    writer.write("timestamp,messageType,latency,statusCode,roomId");
    writer.newLine();

    writerThread = new Thread(this::drainQueue, "metrics-csv-writer");
    writerThread.start();
  }

  public void write(MessageMetric metric) {
    try {
      queue.put(metric.toCsvRow());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  @Override
  public void close() {
    try {
      queue.put(POISON_PILL);
      writerThread.join();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      try {
        writer.flush();
        writer.close();
      } catch (IOException ignored) {
      }
    }
  }

  private void drainQueue() {
    try {
      while (true) {
        String line = queue.take();
        if (POISON_PILL.equals(line)) {
          break;
        }
        writer.write(line);
        writer.newLine();
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } catch (IOException e) {
      throw new RuntimeException("Failed to write metrics CSV", e);
    }
  }
}
