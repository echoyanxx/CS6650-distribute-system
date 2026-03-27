package com.chatflow.chatconsumer;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = "chat.consumer.enabled=false")
class ChatConsumerApplicationTests {

  @Test
  void contextLoads() {
  }
}
