package com.msoa.analytics.repository;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import tools.jackson.databind.json.JsonMapper;
import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Repository
public class AnalyticsRepository {
    private final JdbcTemplate jdbc;
    private final JsonMapper mapper;
    public AnalyticsRepository(JdbcTemplate jdbc, JsonMapper mapper) { this.jdbc = jdbc; this.mapper = mapper; }

    public List<Map<String, Object>> events(int limit, int offset) {
        return jdbc.query("""
                SELECT e.payload_json,r.topic,r.partition_number,r.record_offset,r.received_at
                FROM business_events e JOIN received_records r ON e.received_record_id=r.id
                ORDER BY r.id DESC LIMIT ? OFFSET ?
                """, (rs, row) -> {
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("event", mapper.readTree(rs.getString(1)));
            result.put("topic", rs.getString(2)); result.put("partition", rs.getInt(3));
            result.put("offset", rs.getLong(4)); result.put("receivedAt", rs.getString(5));
            return result;
        }, limit, offset);
    }

    public Map<String, Long> distribution() {
        Map<String, Long> result = new LinkedHashMap<>();
        for (String type : List.of("ProductCreated", "ProductUpdated", "ProductDeleted")) result.put(type, 0L);
        jdbc.query("SELECT event_type,event_count FROM event_type_counts", (org.springframework.jdbc.core.RowCallbackHandler)
                rs -> result.put(rs.getString(1), rs.getLong(2)));
        return result;
    }

    @org.springframework.transaction.annotation.Transactional(readOnly = true)
    public Map<String, Object> statistics() {
        var counts = distribution();
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("acceptedEvents", counts.values().stream().mapToLong(Long::longValue).sum());
        result.put("created", counts.get("ProductCreated")); result.put("updated", counts.get("ProductUpdated"));
        result.put("deleted", counts.get("ProductDeleted"));
        Map<String, Long> receipts = new LinkedHashMap<>();
        for (String state : List.of("ACCEPTED", "DUPLICATE", "LEGACY_DEMO", "REJECTED")) receipts.put(state, 0L);
        jdbc.query("SELECT r.status,count(*) FROM received_records r JOIN receipt_domains d ON d.received_record_id=r.id WHERE d.source='catalog-service' GROUP BY r.status", (org.springframework.jdbc.core.RowCallbackHandler)
                rs -> receipts.put(rs.getString(1), rs.getLong(2)));
        result.put("receivedRecords", receipts);
        result.put("scope", "Observed Catalog events only; not current catalog size, stock or revenue");
        return result;
    }

    public List<Map<String, Object>> prices(String productId, int limit, int offset) {
        return jdbc.query("""
                SELECT p.event_id,p.occurred_at,p.old_price,p.new_price
                FROM price_history p JOIN business_events e ON p.event_id=e.event_id
                WHERE p.product_id=? ORDER BY e.received_record_id ASC LIMIT ? OFFSET ?
                """, (rs, row) -> {
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("eventId", rs.getString(1)); result.put("occurredAt", rs.getString(2));
            result.put("oldPrice", rs.getString(3) == null ? null : new BigDecimal(rs.getString(3)));
            result.put("newPrice", rs.getString(4) == null ? null : new BigDecimal(rs.getString(4)));
            return result;
        }, productId, limit, offset);
    }

    public List<Map<String, Object>> invalid(int limit, int offset) {
        return jdbc.query("""
                SELECT topic,partition_number,record_offset,received_at,status,reason,raw_payload
                FROM received_records r JOIN receipt_domains d ON d.received_record_id=r.id WHERE d.source='catalog-service' AND status IN ('LEGACY_DEMO','REJECTED') ORDER BY r.id DESC LIMIT ? OFFSET ?
                """, (rs, row) -> {
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("topic", rs.getString(1)); result.put("partition", rs.getInt(2)); result.put("offset", rs.getLong(3));
            result.put("receivedAt", rs.getString(4)); result.put("status", rs.getString(5));
            result.put("reason", rs.getString(6)); result.put("rawPayload", rs.getString(7));
            return result;
        }, limit, offset);
    }
}
