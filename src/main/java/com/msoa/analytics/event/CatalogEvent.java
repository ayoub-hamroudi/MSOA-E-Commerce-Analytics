package com.msoa.analytics.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Independent wire-contract model; no dependency on Catalog Java classes. */
public record CatalogEvent(int schemaVersion, UUID eventId, String eventType,
                           Instant occurredAt, String source, String aggregateType,
                           String aggregateId, Data data) {
    public record Data(Snapshot before, Snapshot after) {}
    public record Snapshot(Long id, String name, String category, BigDecimal price,
                           String image, String description) {}
}
