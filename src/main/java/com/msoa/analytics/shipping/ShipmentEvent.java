package com.msoa.analytics.shipping;
import java.time.Instant;
import java.util.UUID;
public record ShipmentEvent(int schemaVersion,UUID eventId,String eventType,Instant occurredAt,
        String source,String aggregateType,String aggregateId,Data data) {
    public record Data(Snapshot before,Snapshot after,String changeOrigin) {}
    public record Snapshot(String id,String orderId,String status,Instant createdAt,Instant updatedAt) {}
}
