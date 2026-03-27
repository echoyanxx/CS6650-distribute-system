package com.chatflow.chatconsumer;

import com.chatflow.chatconsumer.config.ConsumerProperties;
import com.chatflow.chatconsumer.config.DatabaseProperties;
import com.chatflow.chatconsumer.config.RabbitMqProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties({RabbitMqProperties.class, ConsumerProperties.class, DatabaseProperties.class})
public class ChatConsumerApplication {

  public static void main(String[] args) {
    SpringApplication.run(ChatConsumerApplication.class, args);
  }
}
