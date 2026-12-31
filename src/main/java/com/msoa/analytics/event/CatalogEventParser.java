package com.msoa.analytics.event;

import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.core.StreamReadFeature;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;

@Component
public class CatalogEventParser {
    private static final Set<String> TYPES = Set.of("ProductCreated", "ProductUpdated", "ProductDeleted");
    private static final Set<String> LEGACY_IDS = Set.of("evt-001", "evt-002", "evt-003", "evt-004", "evt-005");
    private final JsonMapper mapper;

    public CatalogEventParser(JsonMapper mapper) {
        this.mapper = mapper.rebuild().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build();
    }

    public JsonNode read(String raw) {
        if (raw == null) throw new EventValidationException("NULL_PAYLOAD");
        try {
            JsonNode node = mapper.readTree(raw);
            if (node == null || !node.isObject()) throw new EventValidationException("OBJECT_REQUIRED");
            return node;
        } catch (EventValidationException exception) { throw exception; }
        catch (RuntimeException exception) { throw new EventValidationException("INVALID_JSON"); }
    }

    public boolean isLegacyDemo(JsonNode node) {
        return !node.has("schemaVersion") && node.path("eventId").isString()
                && LEGACY_IDS.contains(node.get("eventId").asString())
                && node.path("type").isString() && TYPES.contains(node.get("type").asString())
                && node.path("productId").isIntegralNumber();
    }

    public CatalogEvent parse(JsonNode node, String key) {
        try {
            require(node.path("schemaVersion").isIntegralNumber()
                    && node.get("schemaVersion").canConvertToInt()
                    && node.get("schemaVersion").asInt() == 1, "UNSUPPORTED_SCHEMA_VERSION");
            String eventId = string(node, "eventId");
            UUID uuid;
            try { uuid = UUID.fromString(eventId); }
            catch (IllegalArgumentException e) { throw new EventValidationException("INVALID_EVENT_ID"); }
            require(uuid.toString().equalsIgnoreCase(eventId), "INVALID_EVENT_ID");
            String type = string(node, "eventType");
            require(TYPES.contains(type), "UNSUPPORTED_EVENT_TYPE");
            Instant occurred;
            try { occurred = Instant.parse(string(node, "occurredAt")); }
            catch (java.time.DateTimeException e) { throw new EventValidationException("INVALID_OCCURRED_AT"); }
            require("catalog-service".equals(string(node, "source")), "INVALID_SOURCE");
            require("Product".equals(string(node, "aggregateType")), "INVALID_AGGREGATE_TYPE");
            String id = string(node, "aggregateId");
            require(id.equals(key), "KEY_AGGREGATE_MISMATCH");
            JsonNode data = node.path("data");
            require(data.isObject() && data.has("before") && data.has("after"), "INVALID_DATA");
            CatalogEvent.Snapshot before = snapshot(data.get("before"), id);
            CatalogEvent.Snapshot after = snapshot(data.get("after"), id);
            require(switch (type) {
                case "ProductCreated" -> before == null && after != null;
                case "ProductUpdated" -> before != null && after != null;
                case "ProductDeleted" -> before != null && after == null;
                default -> false;
            }, "INVALID_SNAPSHOT_COMBINATION");
            return new CatalogEvent(1, uuid, type, occurred, "catalog-service", "Product", id,
                    new CatalogEvent.Data(before, after));
        } catch (EventValidationException e) { throw e; }
        catch (RuntimeException e) { throw new EventValidationException("INVALID_CONTRACT"); }
    }

    private CatalogEvent.Snapshot snapshot(JsonNode node, String id) {
        if (node.isNull()) return null;
        require(node.isObject(), "INVALID_SNAPSHOT");
        JsonNode identifier = node.path("id");
        require(identifier.isIntegralNumber() && identifier.canConvertToLong()
                && Long.toString(identifier.asLong()).equals(id), "SNAPSHOT_ID_MISMATCH");
        String name = string(node, "name");
        String category = string(node, "category");
        require(!name.isBlank() && !category.isBlank(), "BLANK_PRODUCT_FIELDS");
        JsonNode price = node.path("price");
        require(price.isNumber() && price.decimalValue().signum() >= 0, "INVALID_PRICE");
        return new CatalogEvent.Snapshot(identifier.asLong(), name, category, price.decimalValue().stripTrailingZeros(),
                string(node, "image"), string(node, "description"));
    }

    private String string(JsonNode node, String field) {
        require(node.path(field).isString(), "STRING_REQUIRED:" + field);
        return node.get(field).asString();
    }

    private void require(boolean condition, String reason) {
        if (!condition) throw new EventValidationException(reason);
    }
}
