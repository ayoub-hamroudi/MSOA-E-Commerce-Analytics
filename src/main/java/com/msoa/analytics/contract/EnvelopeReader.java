package com.msoa.analytics.contract;

import com.msoa.analytics.event.CatalogEventParser;
import com.msoa.analytics.event.EventValidationException;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.UUID;

@Component
public class EnvelopeReader {
    private final CatalogEventParser json;
    public EnvelopeReader(CatalogEventParser json) { this.json = json; }
    // Reuse the historical strict JSON reader, including duplicate-field detection.
    public JsonNode read(String raw) { return json.read(raw); }
    public EventEnvelope envelope(JsonNode node, String key) {
        require(node.path("schemaVersion").isIntegralNumber() && node.get("schemaVersion").canConvertToInt()
                && node.get("schemaVersion").asInt() == 1, "UNSUPPORTED_SCHEMA_VERSION");
        String text = string(node, "eventId");
        UUID id;
        try { id = UUID.fromString(text); }
        catch (IllegalArgumentException e) { throw new EventValidationException("INVALID_EVENT_ID"); }
        require(id.toString().equalsIgnoreCase(text), "INVALID_EVENT_ID");
        Instant occurred;
        try { occurred = Instant.parse(string(node, "occurredAt")); }
        catch (java.time.DateTimeException e) { throw new EventValidationException("INVALID_OCCURRED_AT"); }
        String aggregate = string(node, "aggregateId");
        require(!aggregate.isBlank(), "BLANK_AGGREGATE_ID");
        require(aggregate.equals(key), "KEY_AGGREGATE_MISMATCH");
        String source = string(node, "source"), type = string(node, "eventType"), aggregateType = string(node, "aggregateType");
        require(!source.isBlank() && !type.isBlank() && !aggregateType.isBlank(), "BLANK_ENVELOPE_FIELD");
        JsonNode data = node.path("data");
        boolean payment = source.equals("payments-service") && aggregateType.equals("Payment")
                && java.util.Set.of("PaymentCompleted", "PaymentRefunded").contains(type);
        require(data.isObject() && data.has("after") && (payment || data.has("before")), "INVALID_DATA");
        return new EventEnvelope(1, id, type, occurred, source, aggregateType, aggregate, data);
    }
    private String string(JsonNode n, String field) {
        require(n.path(field).isString(), "STRING_REQUIRED:" + field); return n.get(field).asString();
    }
    private void require(boolean condition, String reason) {
        if (!condition) throw new EventValidationException(reason);
    }
}
