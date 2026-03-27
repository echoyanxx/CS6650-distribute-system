package com.chatflow.chatconsumer.controller;

import com.chatflow.chatconsumer.service.MetricsReportService;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/metrics")
public class MetricsReportController {

  private final MetricsReportService metricsReportService;

  public MetricsReportController(MetricsReportService metricsReportService) {
    this.metricsReportService = metricsReportService;
  }

  @GetMapping("/report")
  public Map<String, Object> report(
      @RequestParam String startTime,
      @RequestParam String endTime,
      @RequestParam(required = false) Integer roomId,
      @RequestParam(required = false) Integer userId,
      @RequestParam(defaultValue = "10") int topN
  ) {
    try {
      Instant start = Instant.parse(startTime);
      Instant end = Instant.parse(endTime);
      if (end.isBefore(start)) {
        throw new BadRequestException("endTime must be greater than or equal to startTime");
      }
      return metricsReportService.buildReport(start, end, roomId, userId, topN);
    } catch (DateTimeParseException exception) {
      throw new BadRequestException("startTime and endTime must be valid ISO-8601 instants");
    }
  }

  @ResponseStatus(HttpStatus.BAD_REQUEST)
  private static final class BadRequestException extends RuntimeException {

    private BadRequestException(String message) {
      super(message);
    }
  }
}
