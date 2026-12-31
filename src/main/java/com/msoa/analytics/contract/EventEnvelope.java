package com.msoa.analytics.contract;

import tools.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.UUID;

public record EventEnvelope(int schemaVersion, UUID eventId, String eventType,
        Instant occurredAt, String source, String aggregateType, String aggregateId, JsonNode data) {
    public AggregateIdentity identity() { return new AggregateIdentity(source, aggregateType, aggregateId); }
}
