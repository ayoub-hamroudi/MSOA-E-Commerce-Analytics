package com.msoa.analytics.orders;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
public record OrderEvent(int schemaVersion,UUID eventId,String eventType,Instant occurredAt,
        String source,String aggregateType,String aggregateId,Data data) {
    public record Data(Snapshot before,Snapshot after,String changeOrigin) {}
    public record Snapshot(String id,String status,BigDecimal total,boolean standalone) {}
}
