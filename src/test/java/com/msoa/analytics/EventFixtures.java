package com.msoa.analytics;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import tools.jackson.databind.json.JsonMapper;
import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

public final class EventFixtures {
    public static final String ID = "0ecfa217-99cc-4e12-8c18-1a8c449391c6";
    public static String event(String type, String id, String price) {
        Map<String, Object> before = type.equals("ProductCreated") ? null : product("49.90");
        Map<String, Object> after = type.equals("ProductDeleted") ? null : product(price);
        Map<String, Object> data = new LinkedHashMap<>(); data.put("before", before); data.put("after", after);
        return new JsonMapper().writeValueAsString(Map.of("schemaVersion", 1, "eventId", id,
                "eventType", type, "occurredAt", "2026-11-25T14:30:00Z", "source", "catalog-service",
                "aggregateType", "Product", "aggregateId", "42", "data", data));
    }
    public static String created() { return event("ProductCreated", ID, "49.90"); }
    public static String id() { return UUID.randomUUID().toString(); }
    public static Map<String, Object> product(String price) {
        return Map.of("id", 42, "name", "Clavier", "category", "Accessories", "price", new BigDecimal(price),
                "image", "", "description", "");
    }
    public static ConsumerRecord<String, String> record(long offset, String value) {
        return new ConsumerRecord<>("isolated-unit-topic", 0, offset, "42", value);
    }
}
