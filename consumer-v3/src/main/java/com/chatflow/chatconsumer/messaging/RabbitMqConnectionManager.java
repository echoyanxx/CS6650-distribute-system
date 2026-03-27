package com.chatflow.chatconsumer.messaging;

import com.chatflow.chatconsumer.config.RabbitMqProperties;
import com.chatflow.chatconsumer.config.ConsumerProperties;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import java.io.IOException;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class RabbitMqConnectionManager {

  private static final Logger log = LoggerFactory.getLogger(RabbitMqConnectionManager.class);

  private final RabbitMqProperties rabbitMqProperties;
  private final ConsumerProperties consumerProperties;
  private final ReentrantLock lifecycleLock = new ReentrantLock();

  private volatile Connection connection;

  public RabbitMqConnectionManager(
      RabbitMqProperties rabbitMqProperties,
      ConsumerProperties consumerProperties
  ) {
    this.rabbitMqProperties = rabbitMqProperties;
    this.consumerProperties = consumerProperties;
  }

  public Channel createChannel() throws IOException, TimeoutException {
    Connection activeConnection = ensureConnection();
    Channel channel = activeConnection.createChannel();
    channel.basicQos(Math.max(1, consumerProperties.getPrefetchCount()));
    return channel;
  }

  public long totalReadyMessages(Collection<String> queueNames) {
    Channel channel = null;
    try {
      channel = createChannel();
      long total = 0;
      for (String queueName : queueNames) {
        total += channel.queueDeclarePassive(queueName).getMessageCount();
      }
      return total;
    } catch (IOException | TimeoutException e) {
      log.warn("Failed to inspect RabbitMQ backlog: {}", e.getMessage());
      return 0;
    } finally {
      closeChannel(channel);
    }
  }

  public boolean isConnected() {
    return connection != null && connection.isOpen();
  }

  public void declareDurableQueue(String queueName) {
    declareDurableQueue(queueName, Map.of());
  }

  public void declareDurableQueue(String queueName, Map<String, Object> arguments) {
    Channel channel = null;
    try {
      channel = createChannel();
      channel.queueDeclare(queueName, true, false, false, arguments);
    } catch (IOException | TimeoutException exception) {
      log.warn("Failed to declare RabbitMQ queue {}: {}", queueName, exception.getMessage());
    } finally {
      closeChannel(channel);
    }
  }

  public long queueReadyMessages(String queueName) {
    Channel channel = null;
    try {
      channel = createChannel();
      return channel.queueDeclarePassive(queueName).getMessageCount();
    } catch (IOException | TimeoutException exception) {
      log.warn("Failed to inspect RabbitMQ queue {}: {}", queueName, exception.getMessage());
      return 0L;
    } finally {
      closeChannel(channel);
    }
  }

  public void closeChannel(Channel channel) {
    if (channel == null) {
      return;
    }

    try {
      if (channel.isOpen()) {
        channel.close();
      }
    } catch (IOException | TimeoutException ignored) {
    }
  }

  private Connection ensureConnection() throws IOException, TimeoutException {
    if (!rabbitMqProperties.isEnabled()) {
      throw new IOException("RabbitMQ consumption is disabled");
    }

    if (isConnected()) {
      return connection;
    }

    lifecycleLock.lock();
    try {
      if (isConnected()) {
        return connection;
      }

      closeConnection();

      ConnectionFactory connectionFactory = new ConnectionFactory();
      connectionFactory.setHost(rabbitMqProperties.getHost());
      connectionFactory.setPort(rabbitMqProperties.getPort());
      connectionFactory.setUsername(rabbitMqProperties.getUsername());
      connectionFactory.setPassword(rabbitMqProperties.getPassword());
      connectionFactory.setVirtualHost(rabbitMqProperties.getVirtualHost());
      connectionFactory.setConnectionTimeout(rabbitMqProperties.getConnectionTimeoutMs());
      connectionFactory.setHandshakeTimeout(rabbitMqProperties.getHandshakeTimeoutMs());
      connectionFactory.setAutomaticRecoveryEnabled(true);
      connectionFactory.setNetworkRecoveryInterval(rabbitMqProperties.getNetworkRecoveryIntervalMs());
      connectionFactory.setRequestedHeartbeat(rabbitMqProperties.getRequestedHeartbeatSeconds());
      connection = connectionFactory.newConnection("chatflow-consumer");
      return connection;
    } finally {
      lifecycleLock.unlock();
    }
  }

  public void closeConnection() {
    if (connection == null) {
      return;
    }

    try {
      if (connection.isOpen()) {
        connection.close();
      }
    } catch (IOException ignored) {
    } finally {
      connection = null;
    }
  }
}
