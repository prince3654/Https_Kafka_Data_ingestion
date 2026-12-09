package com.poc.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

@Component
public class TelemetryPostgresListener {

    private static final Logger log = LoggerFactory.getLogger(TelemetryPostgresListener.class);

    private static final String INSERT_SQL = """
            INSERT INTO telemetry_poc (device_id, recorded_at, payload)
            VALUES (?, ?, ?::jsonb)
            ON CONFLICT (device_id, recorded_at) DO NOTHING
            """;

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;
    private final String fallbackDeviceId;

    public TelemetryPostgresListener(
            JdbcTemplate jdbcTemplate,
            ObjectMapper objectMapper,
            @Value("${app.consumer.fallback-device-id:unknown-device}") String fallbackDeviceId) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
        this.fallbackDeviceId = fallbackDeviceId;
    }

    @KafkaListener(
            topics = "${app.kafka.topic}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onBatch(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        if (records.isEmpty()) {
            ack.acknowledge();
            return;
        }

        List<Object[]> batchArgs = new ArrayList<>(records.size());
        for (ConsumerRecord<String, String> record : records) {
            try {
                JsonNode root = objectMapper.readTree(record.value());
                String deviceId = firstNonBlank(
                        root.path("deviceId").asString(null),
                        root.path("device_id").asString(null),
                        record.key() != null && !record.key().isBlank() ? record.key() : fallbackDeviceId
                );

                Instant recordedAt = parseInstantOrNow(
                        firstNonBlank(
                                root.path("recordedAt").asString(null),
                                root.path("recorded_at").asString(null),
                                null
                        )
                );

                String fullJson = objectMapper.writeValueAsString(root);
                batchArgs.add(new Object[]{deviceId, Timestamp.from(recordedAt), fullJson});
            } catch (Exception ex) {
                log.error("Skipping unparseable JSON at offset {}: {}", record.offset(), ex.getMessage());
            }
        }

        if (!batchArgs.isEmpty()) {
            jdbcTemplate.batchUpdate(INSERT_SQL, batchArgs);
            log.info("Persisted batch of {} JSON records to PostgreSQL", batchArgs.size());
        }

        ack.acknowledge();
    }

    private String firstNonBlank(String a, String b, String fallback) {
        if (a != null && !a.isBlank()) return a;
        if (b != null && !b.isBlank()) return b;
        return fallback;
    }

    private Instant parseInstantOrNow(String raw) {
        if (raw == null) return Instant.now();
        try {
            return Instant.parse(raw);
        } catch (Exception ignored) {
            return Instant.now();
        }
    }
}