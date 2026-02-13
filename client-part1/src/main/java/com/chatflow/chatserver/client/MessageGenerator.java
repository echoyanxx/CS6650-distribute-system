package com.chatflow.chatserver.client;

import com.chatflow.chatserver.model.MessageType;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;

public class MessageGenerator implements Runnable {
  private final int totalMessages;
  private final int roomCount;
  private final List<String> messagePool;
  private final BlockingQueue<GeneratedChatMessage> queue;
  private final CountDownLatch prefillLatch;
  private final int prefillTarget;
  private final AtomicBoolean completed = new AtomicBoolean(false);

  public MessageGenerator(
      int totalMessages,
      int roomCount,
      List<String> messagePool,
      BlockingQueue<GeneratedChatMessage> queue,
      CountDownLatch prefillLatch,
      int prefillTarget
  ) {
    this.totalMessages = totalMessages;
    this.roomCount = roomCount;
    this.messagePool = messagePool;
    this.queue = queue;
    this.prefillLatch = prefillLatch;
    this.prefillTarget = prefillTarget;
  }

  public boolean completed() {
    return completed.get();
  }

  @Override
  public void run() {
    try {
      for (int i = 1; i <= totalMessages; i++) {
        GeneratedChatMessage message = generate(i);
        queue.put(message);
        if (i == prefillTarget) {
          prefillLatch.countDown();
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      completed.set(true);
      prefillLatch.countDown();
    }
  }

  private GeneratedChatMessage generate(long sequenceNumber) {
    ThreadLocalRandom random = ThreadLocalRandom.current();
    int userId = random.nextInt(1, 100_001);
    int roomId = random.nextInt(1, roomCount + 1);
    String message = messagePool.get(random.nextInt(messagePool.size()));
    MessageType messageType = randomMessageType(random.nextInt(100));
    String timestamp = Instant.now().plusNanos(sequenceNumber).toString();
    return new GeneratedChatMessage(
        sequenceNumber,
        roomId,
        userId,
        "user" + userId,
        message,
        timestamp,
        messageType
    );
  }

  private MessageType randomMessageType(int randomBucket) {
    if (randomBucket < 90) {
      return MessageType.TEXT;
    }
    if (randomBucket < 95) {
      return MessageType.JOIN;
    }
    return MessageType.LEAVE;
  }
}
