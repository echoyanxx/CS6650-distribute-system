package com.chatflow.chatserver.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "chat.rabbitmq")
public class RabbitMqProperties {

  private boolean enabled = true;
  private String host = "localhost";
  private int port = 5672;
  private String username = "guest";
  private String password = "guest";
  private String virtualHost = "/";
  private String exchange = "chat.exchange";
  private String queuePrefix = "room";
  private String routingKeyPrefix = "room";
  private int roomCount = 20;
  private int channelPoolSize = 8;
  private long messageTtlMs = 60000;
  private int maxQueueLength = 5000;
  private int connectionTimeoutMs = 3000;
  private int handshakeTimeoutMs = 3000;
  private int networkRecoveryIntervalMs = 5000;
  private int requestedHeartbeatSeconds = 30;
  private long publishConfirmTimeoutMs = 3000;
  private int circuitBreakerThreshold = 3;
  private long circuitBreakerOpenMs = 15000;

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

  public String getExchange() {
    return exchange;
  }

  public void setExchange(String exchange) {
    this.exchange = exchange;
  }

  public String getQueuePrefix() {
    return queuePrefix;
  }

  public void setQueuePrefix(String queuePrefix) {
    this.queuePrefix = queuePrefix;
  }

  public String getRoutingKeyPrefix() {
    return routingKeyPrefix;
  }

  public void setRoutingKeyPrefix(String routingKeyPrefix) {
    this.routingKeyPrefix = routingKeyPrefix;
  }

  public int getRoomCount() {
    return roomCount;
  }

  public void setRoomCount(int roomCount) {
    this.roomCount = roomCount;
  }

  public int getChannelPoolSize() {
    return channelPoolSize;
  }

  public void setChannelPoolSize(int channelPoolSize) {
    this.channelPoolSize = channelPoolSize;
  }

  public long getMessageTtlMs() {
    return messageTtlMs;
  }

  public void setMessageTtlMs(long messageTtlMs) {
    this.messageTtlMs = messageTtlMs;
  }

  public int getMaxQueueLength() {
    return maxQueueLength;
  }

  public void setMaxQueueLength(int maxQueueLength) {
    this.maxQueueLength = maxQueueLength;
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

  public long getPublishConfirmTimeoutMs() {
    return publishConfirmTimeoutMs;
  }

  public void setPublishConfirmTimeoutMs(long publishConfirmTimeoutMs) {
    this.publishConfirmTimeoutMs = publishConfirmTimeoutMs;
  }

  public int getCircuitBreakerThreshold() {
    return circuitBreakerThreshold;
  }

  public void setCircuitBreakerThreshold(int circuitBreakerThreshold) {
    this.circuitBreakerThreshold = circuitBreakerThreshold;
  }

  public long getCircuitBreakerOpenMs() {
    return circuitBreakerOpenMs;
  }

  public void setCircuitBreakerOpenMs(long circuitBreakerOpenMs) {
    this.circuitBreakerOpenMs = circuitBreakerOpenMs;
  }

  public String queueNameForRoom(String roomId) {
    return queuePrefix + "." + roomId;
  }

  public String routingKeyForRoom(String roomId) {
    return routingKeyPrefix + "." + roomId;
  }
}
