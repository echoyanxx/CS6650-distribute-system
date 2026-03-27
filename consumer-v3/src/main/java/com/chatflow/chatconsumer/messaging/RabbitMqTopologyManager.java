package com.chatflow.chatconsumer.messaging;

import com.chatflow.chatconsumer.config.RabbitMqProperties;
import jakarta.annotation.PostConstruct;
import org.springframework.stereotype.Component;

@Component
public class RabbitMqTopologyManager {

  private final RabbitMqConnectionManager connectionManager;
  private final RabbitMqProperties rabbitMqProperties;

  public RabbitMqTopologyManager(RabbitMqConnectionManager connectionManager, RabbitMqProperties rabbitMqProperties) {
    this.connectionManager = connectionManager;
    this.rabbitMqProperties = rabbitMqProperties;
  }

  @PostConstruct
  public void initializeTopology() {
    connectionManager.declareDurableQueue(rabbitMqProperties.getPersistenceQueue());
    connectionManager.declareDurableQueue(rabbitMqProperties.getStatsQueue());
    connectionManager.declareDurableQueue(rabbitMqProperties.getDlqQueue());
  }
}
