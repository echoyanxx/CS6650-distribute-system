package com.chatflow.chatserver.websocket;

import com.chatflow.chatserver.config.RabbitMqProperties;
import com.chatflow.chatserver.model.IncomingChatMessage;
import com.chatflow.chatserver.model.MessageType;
import com.chatflow.chatserver.messaging.QueuePublishException;
import com.chatflow.chatserver.messaging.RabbitMqMessageProducer;
import com.chatflow.chatserver.room.RoomSessionManager;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

@Component
public class ChatWebSocketHandler extends TextWebSocketHandler {

  private static final Pattern USERNAME_PATTERN = Pattern.compile("^[a-zA-Z0-9]{3,20}$");
  private static final int MIN_USER_ID = 1;
  private static final int MAX_USER_ID = 100000;
  private static final int MIN_MESSAGE_LENGTH = 1;
  private static final int MAX_MESSAGE_LENGTH = 500;

  private final ObjectMapper objectMapper;
  private final RabbitMqMessageProducer messageProducer;
  private final RabbitMqProperties rabbitMqProperties;
  private final RoomSessionManager roomSessionManager;

  public ChatWebSocketHandler(
      ObjectMapper objectMapper,
      RabbitMqMessageProducer messageProducer,
      RabbitMqProperties rabbitMqProperties,
      RoomSessionManager roomSessionManager
  ) {
    this.objectMapper = objectMapper;
    this.messageProducer = messageProducer;
    this.rabbitMqProperties = rabbitMqProperties;
    this.roomSessionManager = roomSessionManager;
  }

  @Override
  public void afterConnectionEstablished(WebSocketSession session) throws IOException {
    String roomId = extractRoomId(session.getUri());
    if (!isValidRoomId(roomId)) {
      session.close(CloseStatus.BAD_DATA.withReason("Invalid roomId"));
      return;
    }

    roomSessionManager.registerSession(roomId, session);
  }

  @Override
  public void handleTextMessage(WebSocketSession session, TextMessage textMessage) throws IOException {
    String roomId = extractRoomId(session.getUri());
    if (!isValidRoomId(roomId)) {
      sendError(session, List.of("Invalid roomId"));
      return;
    }

    IncomingChatMessage incomingMessage;
    try {
      incomingMessage = objectMapper.readValue(textMessage.getPayload(), IncomingChatMessage.class);
    } catch (JsonProcessingException e) {
      sendError(session, List.of("Invalid JSON payload"));
      return;
    }

    List<String> validationErrors = validate(incomingMessage);
    if (!validationErrors.isEmpty()) {
      sendError(session, validationErrors);
      return;
    }

    roomSessionManager.touchUser(roomId, session, incomingMessage.userId(), incomingMessage.username());

    String messageId;
    try {
      messageId = messageProducer.publish(roomId, incomingMessage, extractClientIp(session));
    } catch (QueuePublishException e) {
      sendError(session, List.of(e.getMessage()));
      return;
    }

    Map<String, Object> response = new LinkedHashMap<>();
    response.put("status", "SUCCESS");
    response.put("roomId", roomId);
    response.put("serverTimestamp", Instant.now().toString());
    response.put("messageId", messageId);
    response.put("brokerExchange", rabbitMqProperties.getExchange());
    response.put("routingKey", rabbitMqProperties.routingKeyForRoom(roomId));

    sendJson(session, response);
  }

  @Override
  public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
    String roomId = extractRoomId(session.getUri());
    if (roomId == null || roomId.isBlank()) {
      return;
    }

    roomSessionManager.unregisterSession(roomId, session);
  }

  private List<String> validate(IncomingChatMessage message) {
    List<String> errors = new ArrayList<>();

    if (message == null) {
      errors.add("Payload is required");
      return errors;
    }

    if (message.userId() == null || message.userId().isBlank()) {
      errors.add("userId is required");
    } else {
      try {
        int userId = Integer.parseInt(message.userId());
        if (userId < MIN_USER_ID || userId > MAX_USER_ID) {
          errors.add("userId must be between 1 and 100000");
        }
      } catch (NumberFormatException e) {
        errors.add("userId must be an integer between 1 and 100000");
      }
    }

    if (message.username() == null || message.username().isBlank()) {
      errors.add("username is required");
    } else if (!USERNAME_PATTERN.matcher(message.username()).matches()) {
      errors.add("username must be 3-20 alphanumeric characters");
    }

    if (message.message() == null) {
      errors.add("message is required");
    } else {
      int messageLength = message.message().length();
      if (messageLength < MIN_MESSAGE_LENGTH || messageLength > MAX_MESSAGE_LENGTH) {
        errors.add("message must be 1-500 characters");
      }
    }

    if (message.timestamp() == null || message.timestamp().isBlank()) {
      errors.add("timestamp is required");
    } else if (!isIso8601(message.timestamp())) {
      errors.add("timestamp must be a valid ISO-8601 value");
    }

    if (message.messageType() == null || message.messageType().isBlank()) {
      errors.add("messageType is required");
    } else {
      try {
        MessageType.valueOf(message.messageType());
      } catch (IllegalArgumentException e) {
        errors.add("messageType must be one of: TEXT, JOIN, LEAVE");
      }
    }

    return errors;
  }

  private boolean isIso8601(String timestamp) {
    try {
      OffsetDateTime.parse(timestamp, DateTimeFormatter.ISO_DATE_TIME);
      return true;
    } catch (DateTimeParseException ignored) {
      return false;
    }
  }

  private String extractRoomId(URI uri) {
    if (uri == null) {
      return null;
    }

    String path = uri.getPath();
    if (path == null) {
      return null;
    }

    String[] parts = path.split("/");
    if (parts.length < 3) {
      return null;
    }

    return parts[2];
  }

  private boolean isValidRoomId(String roomId) {
    if (roomId == null || roomId.isBlank()) {
      return false;
    }

    try {
      int roomNumber = Integer.parseInt(roomId);
      return roomNumber >= 1 && roomNumber <= rabbitMqProperties.getRoomCount();
    } catch (NumberFormatException e) {
      return false;
    }
  }

  private String extractClientIp(WebSocketSession session) {
    String forwardedFor = session.getHandshakeHeaders().getFirst("X-Forwarded-For");
    if (forwardedFor != null && !forwardedFor.isBlank()) {
      return forwardedFor.split(",")[0].trim();
    }

    if (session.getRemoteAddress() == null) {
      return "unknown";
    }

    if (session.getRemoteAddress().getAddress() != null) {
      return session.getRemoteAddress().getAddress().getHostAddress();
    }

    return session.getRemoteAddress().getHostString();
  }

  private void sendError(WebSocketSession session, List<String> errors) throws IOException {
    Map<String, Object> response = new LinkedHashMap<>();
    response.put("status", "ERROR");
    response.put("serverTimestamp", Instant.now().toString());
    response.put("errors", errors);
    sendJson(session, response);
  }

  private void sendJson(WebSocketSession session, Map<String, Object> payload) throws IOException {
    if (!session.isOpen()) {
      return;
    }

    String json = objectMapper.writeValueAsString(payload);
    synchronized (session) {
      if (session.isOpen()) {
        session.sendMessage(new TextMessage(json));
      }
    }
  }
}
