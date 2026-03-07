package com.chatflow.chatserver.messaging;

import com.chatflow.chatserver.config.RabbitMqProperties;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class ChannelPool {

  private static final Logger log = LoggerFactory.getLogger(ChannelPool.class);
  private static final long CHANNEL_BORROW_TIMEOUT_MS = 2000;

  private final RabbitMqProperties rabbitMqProperties;
  private final BlockingQueue<Channel> pool;
  private final ReentrantLock lifecycleLock = new ReentrantLock();

  private volatile Connection connection;

  public ChannelPool(RabbitMqProperties rabbitMqProperties) {
    this.rabbitMqProperties = rabbitMqProperties;
    this.pool = new ArrayBlockingQueue<>(rabbitMqProperties.getChannelPoolSize());
  }

  @PostConstruct
  public void init() {
    try {
      initializeIfNeeded();
    } catch (QueuePublishException e) {
      log.warn("RabbitMQ unavailable during startup: {}", e.getMessage());
    }
  }

  public Channel borrowChannel() {
    initializeIfNeeded();

    try {
      Channel channel = pool.poll(CHANNEL_BORROW_TIMEOUT_MS, TimeUnit.MILLISECONDS);
      if (channel == null) {
        throw new QueuePublishException("No RabbitMQ channel available for publishing");
      }

      if (!channel.isOpen()) {
        invalidateChannel(channel);
        return borrowChannel();
      }

      return channel;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new QueuePublishException("Interrupted while waiting for RabbitMQ channel", e);
    }
  }

  public void returnChannel(Channel channel) {
    if (channel == null) {
      return;
    }

    if (!channel.isOpen()) {
      replaceChannel(channel);
      return;
    }

    if (!pool.offer(channel)) {
      closeChannel(channel);
    }
  }

  public void invalidateChannel(Channel channel) {
    replaceChannel(channel);
  }

  public boolean isConnected() {
    return connection != null && connection.isOpen();
  }

  public int availableChannels() {
    return pool.size();
  }

  private void initializeIfNeeded() {
    if (!rabbitMqProperties.isEnabled()) {
      throw new QueuePublishException("RabbitMQ publishing is disabled");
    }

    if (isConnected() && !pool.isEmpty()) {
      return;
    }

    lifecycleLock.lock();
    try {
      if (isConnected() && !pool.isEmpty()) {
        return;
      }

      closeConnection();
      resetPool();
      connection = createConnection();
      declareTopology(connection);

      for (int i = 0; i < rabbitMqProperties.getChannelPoolSize(); i++) {
        pool.offer(createChannel(connection));
      }

      log.info(
          "RabbitMQ channel pool initialized against {}:{} with {} channels",
          rabbitMqProperties.getHost(),
          rabbitMqProperties.getPort(),
          rabbitMqProperties.getChannelPoolSize()
      );
    } catch (IOException | TimeoutException e) {
      closeConnection();
      throw new QueuePublishException("Unable to connect to RabbitMQ broker", e);
    } finally {
      lifecycleLock.unlock();
    }
  }

  private Connection createConnection() throws IOException, TimeoutException {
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
    return connectionFactory.newConnection("chatflow-producer");
  }

  private void declareTopology(Connection activeConnection) throws IOException, TimeoutException {
    try (Channel setupChannel = activeConnection.createChannel()) {
      setupChannel.exchangeDeclare(rabbitMqProperties.getExchange(), "topic", true);
      for (int roomNumber = 1; roomNumber <= rabbitMqProperties.getRoomCount(); roomNumber++) {
        String roomId = Integer.toString(roomNumber);
        String queueName = rabbitMqProperties.queueNameForRoom(roomId);
        String routingKey = rabbitMqProperties.routingKeyForRoom(roomId);

        Map<String, Object> queueArguments = new HashMap<>();
        queueArguments.put("x-message-ttl", rabbitMqProperties.getMessageTtlMs());
        queueArguments.put("x-max-length", rabbitMqProperties.getMaxQueueLength());

        setupChannel.queueDeclare(queueName, true, false, false, queueArguments);
        setupChannel.queueBind(queueName, rabbitMqProperties.getExchange(), routingKey);
      }
    }
  }

  private Channel createChannel(Connection activeConnection) throws IOException {
    Channel channel = activeConnection.createChannel();
    channel.confirmSelect();
    return channel;
  }

  private void replaceChannel(Channel channel) {
    closeChannel(channel);

    lifecycleLock.lock();
    try {
      if (!isConnected()) {
        return;
      }

      if (pool.remainingCapacity() > 0) {
        pool.offer(createChannel(connection));
      }
    } catch (IOException e) {
      log.warn("Failed to replace RabbitMQ channel: {}", e.getMessage());
    } finally {
      lifecycleLock.unlock();
    }
  }

  private void resetPool() {
    Channel channel;
    while ((channel = pool.poll()) != null) {
      closeChannel(channel);
    }
  }

  private void closeChannel(Channel channel) {
    if (channel == null) {
      return;
    }

    try {
      if (channel.isOpen()) {
        channel.close();
      }
    } catch (IOException | TimeoutException e) {
      log.debug("Ignoring RabbitMQ channel close failure: {}", e.getMessage());
    }
  }

  private void closeConnection() {
    if (connection == null) {
      return;
    }

    try {
      if (connection.isOpen()) {
        connection.close();
      }
    } catch (IOException e) {
      log.debug("Ignoring RabbitMQ connection close failure: {}", e.getMessage());
    } finally {
      connection = null;
    }
  }

  @PreDestroy
  public void destroy() {
    resetPool();
    closeConnection();
  }
}
