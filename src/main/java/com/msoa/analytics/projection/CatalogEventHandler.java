package com.msoa.analytics.projection;

import com.msoa.analytics.contract.EventEnvelope;
import com.msoa.analytics.event.CatalogEvent;
import com.msoa.analytics.event.CatalogEventParser;
import com.msoa.analytics.ingestion.EventDomainHandler;
import com.msoa.analytics.ingestion.ValidatedDomainEvent;
import com.msoa.analytics.persistence.EventFingerprints;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import java.util.Set;

@Component
public class CatalogEventHandler implements EventDomainHandler {
    private final CatalogEventParser parser;
    private final JsonMapper mapper;
    private final JdbcTemplate jdbc;
    private final String topic;
    public CatalogEventHandler(CatalogEventParser parser, JsonMapper mapper, JdbcTemplate jdbc,
            @Value("${analytics.topic:catalog-events}") String topic) {
        this.parser = parser; this.mapper = mapper; this.jdbc = jdbc; this.topic = topic;
    }
    public String source() { return "catalog-service"; }
    public String topic() { return topic; }
    public String aggregateType() { return "Product"; }
    public Set<String> eventTypes() { return Set.of("ProductCreated", "ProductUpdated", "ProductDeleted"); }
    public record ValidatedCatalogEvent(EventEnvelope envelope, CatalogEvent event, String canonicalPayload)
            implements ValidatedDomainEvent {
        public String fingerprintVersion() { return "catalog-v1"; }
    }
    public ValidatedDomainEvent validate(EventEnvelope envelope, JsonNode node, String key) {
        CatalogEvent event = parser.parse(node, key); // Historical parser, unchanged.
        return new ValidatedCatalogEvent(envelope, event, mapper.writeValueAsString(event));
    }
    public void project(ValidatedDomainEvent validated, long receivedId) {
        if (!(validated instanceof ValidatedCatalogEvent catalog)) throw new IllegalArgumentException("Catalog projection requires validated Catalog data");
        CatalogEvent event = catalog.event();
        String id = event.eventId().toString();
        jdbc.update("INSERT INTO business_events(event_id,fingerprint,event_type,occurred_at,aggregate_id,payload_json,received_record_id) VALUES(?,?,?,?,?,?,?)",
                id, EventFingerprints.sha256(catalog.canonicalPayload()), event.eventType(), event.occurredAt().toString(),
                event.aggregateId(), catalog.canonicalPayload(), receivedId);
        var before = event.data().before(); var after = event.data().after();
        if (before == null || after == null || before.price().compareTo(after.price()) != 0) {
            jdbc.update("INSERT INTO price_history(event_id,product_id,occurred_at,old_price,new_price) VALUES(?,?,?,?,?)",
                    id, event.aggregateId(), event.occurredAt().toString(),
                    before == null ? null : before.price().toPlainString(), after == null ? null : after.price().toPlainString());
        }
    }
}
