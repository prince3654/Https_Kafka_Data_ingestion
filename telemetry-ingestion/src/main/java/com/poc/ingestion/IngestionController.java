package com.poc.ingestion;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

@RestController
@RequestMapping("/api/v1/telemetry")
public class IngestionController {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final String topic;
    private final long sendTimeoutSeconds;

    public IngestionController(
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            @Value("${app.kafka.topic}") String topic,
            @Value("${app.kafka.send-timeout-seconds:3}") long sendTimeoutSeconds
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.topic = topic;
        this.sendTimeoutSeconds = sendTimeoutSeconds;
    }

    @PostMapping
    public ResponseEntity<?> publishAnyJson(@RequestBody JsonNode rawPayload)
            throws Exception {
        if (rawPayload == null || rawPayload.isNull() || rawPayload.isEmpty()) {
            return ResponseEntity.badRequest().body(Map.of(
                    "status", "REJECTED",
                    "reason", "JSON body cannot be null or empty"
            ));
        }

        String deviceId = extractText(rawPayload, "deviceId", "device_id", "unknown-device");

        if (rawPayload.isObject()) {
            ObjectNode obj = (ObjectNode) rawPayload;
            if (!obj.hasNonNull("recordedAt") && !obj.hasNonNull("recorded_at")) {
                obj.put("recordedAt", Instant.now().toString());
            }
            if (!obj.hasNonNull("messageId") && !obj.hasNonNull("message_id")) {
                obj.put("messageId", UUID.randomUUID().toString());
            }
        }

        String jsonString = objectMapper.writeValueAsString(rawPayload);
        String partitionKey = "unknown-device".equals(deviceId)
                ? UUID.randomUUID().toString()
                : deviceId;

        kafkaTemplate.send(topic, partitionKey, jsonString).get(sendTimeoutSeconds, TimeUnit.SECONDS);

        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of(
                "status", "PUBLISHED_TO_KAFKA",
                "topic", topic,
                "deviceId", deviceId,
                "partitionKey", partitionKey
        ));
    }

    private String extractText(JsonNode node, String primary, String secondary, String fallback) {
        if (node.hasNonNull(primary) && !node.get(primary).asText().isBlank()) {
            return node.get(primary).asText();
        }
        if (node.hasNonNull(secondary) && !node.get(secondary).asText().isBlank()) {
            return node.get(secondary).asText();
        }
        return fallback;
    }
}