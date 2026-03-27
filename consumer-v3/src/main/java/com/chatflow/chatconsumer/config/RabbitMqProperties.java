package com.chatflow.chatconsumer.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "chat.rabbitmq")
public class RabbitMqProperties {

  private boolean enabled = true;
  private String host = "localhost";
  private int port = 5672;
  private String username = "guest";
  private String password = "guest";
  private String virtualHost = "/";
  private String queuePrefix = "room";
  private int roomCount = 20;
  private String persistenceQueue = "chat.persistence.queue";
  private String statsQueue = "chat.persistence.stats";
  private String dlqQueue = "chat.persistence.dlq";
  private int connectionTimeoutMs = 3000;
  private int handshakeTimeoutMs = 3000;
  private int networkRecoveryIntervalMs = 5000;
  private int requestedHeartbeatSeconds = 30;

  public boolean isEnabled() {
    return enabled;
  }

  public void setEnabled(boolean enabled) {
    this.enabled = enabled;
  }

  public String getHost() {
    return host;
  }

  public void setHost(String host) {
    this.host = host;
  }

  public int getPort() {
    return port;
  }

  public void setPort(int port) {
    this.port = port;
  }

  public String getUsername() {
    return username;
  }

  public void setUsername(String username) {
    this.username = username;
  }

  public String getPassword() {
    return password;
  }

  public void setPassword(String password) {
    this.password = password;
  }

  public String getVirtualHost() {
    return virtualHost;
  }

  public void setVirtualHost(String virtualHost) {
    this.virtualHost = virtualHost;
  }

  public String getQueuePrefix() {
    return queuePrefix;
  }

  public void setQueuePrefix(String queuePrefix) {
    this.queuePrefix = queuePrefix;
  }

  public int getRoomCount() {
    return roomCount;
  }

  public void setRoomCount(int roomCount) {
    this.roomCount = roomCount;
  }

  public String getPersistenceQueue() {
    return persistenceQueue;
  }

  public void setPersistenceQueue(String persistenceQueue) {
    this.persistenceQueue = persistenceQueue;
  }

  public String getStatsQueue() {
    return statsQueue;
  }

  public void setStatsQueue(String statsQueue) {
    this.statsQueue = statsQueue;
  }

  public String getDlqQueue() {
    return dlqQueue;
  }

  public void setDlqQueue(String dlqQueue) {
    this.dlqQueue = dlqQueue;
  }

  public int getConnectionTimeoutMs() {
    return connectionTimeoutMs;
  }

  public void setConnectionTimeoutMs(int connectionTimeoutMs) {
    this.connectionTimeoutMs = connectionTimeoutMs;
  }

  public int getHandshakeTimeoutMs() {
    return handshakeTimeoutMs;
  }

  public void setHandshakeTimeoutMs(int handshakeTimeoutMs) {
    this.handshakeTimeoutMs = handshakeTimeoutMs;
  }

  public int getNetworkRecoveryIntervalMs() {
    return networkRecoveryIntervalMs;
  }

  public void setNetworkRecoveryIntervalMs(int networkRecoveryIntervalMs) {
    this.networkRecoveryIntervalMs = networkRecoveryIntervalMs;
  }

  public int getRequestedHeartbeatSeconds() {
    return requestedHeartbeatSeconds;
  }

  public void setRequestedHeartbeatSeconds(int requestedHeartbeatSeconds) {
    this.requestedHeartbeatSeconds = requestedHeartbeatSeconds;
  }

  public String queueNameForRoom(String roomId) {
    return queuePrefix + "." + roomId;
  }
}
