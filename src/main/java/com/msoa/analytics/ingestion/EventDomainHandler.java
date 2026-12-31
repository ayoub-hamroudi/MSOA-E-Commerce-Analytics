package com.msoa.analytics.ingestion;

import com.msoa.analytics.contract.EventEnvelope;
import tools.jackson.databind.JsonNode;
import java.util.Set;

/** Explicit opt-in contract + projection. No reflection on an untrusted Java type name. */
public interface EventDomainHandler {
    String source();
    String topic();
    String aggregateType();
    Set<String> eventTypes();
    ValidatedDomainEvent validate(EventEnvelope envelope, JsonNode original, String key);
    void project(ValidatedDomainEvent event, long receivedRecordId);
}
