package com.chatflow.chatserver.messaging;

public class QueuePublishException extends RuntimeException {

  public QueuePublishException(String message) {
    super(message);
  }

  public QueuePublishException(String message, Throwable cause) {
    super(message, cause);
  }
}
