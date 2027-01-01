package com.msoa.analytics.persistence;

import com.msoa.analytics.event.CatalogEventParser;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Pattern;

/** Atomic, additive migration. Legacy databases require explicit operator opt-in. */
public class SqliteSchemaMigrator {
    private static final String BASE = "schema.sql";
    private static final String GLOBAL = "db/migration/V1__global_event_journal.sql";
    private static final String AUTH = "db/migration/V2__auth_observations.sql";
    private static final String ORDERS = "db/migration/V3__order_observations.sql";
    private static final String SHIPPING = "db/migration/V4__shipping_observations.sql";
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;
    private final CatalogEventParser parser;
    public SqliteSchemaMigrator(JdbcTemplate jdbc, PlatformTransactionManager transactions, CatalogEventParser parser) {
        this.jdbc = jdbc; this.transaction = new TransactionTemplate(transactions); this.parser = parser;
    }
    public String expectedChecksum() { return EventFingerprints.sha256(resource(BASE) + "\n" + resource(GLOBAL)); }
    public String authChecksum() { return EventFingerprints.sha256(resource(AUTH)); }
    /** V1 remains available for baseline compatibility and migration tests. */
    public void migrate(boolean allowLegacy) { migrate(allowLegacy,1); }
    public void migrateToLatest(boolean allowLegacy) { migrate(allowLegacy,4); }
    public void migrateToVersion(boolean allowLegacy,int version) {
        if(version<1 || version>4)throw new IllegalArgumentException("Unsupported target version");
        migrate(allowLegacy,version);
    }
    public String ordersChecksum() { return EventFingerprints.sha256(resource(ORDERS)); }
    private void migrate(boolean allowLegacy,int targetVersion) {
        transaction.executeWithoutResult(status -> {
            var objects = objects();
            Map<String,String> baseline = definitions(resource(BASE));
            Map<String,String> current = new LinkedHashMap<>(baseline); current.putAll(definitions(resource(GLOBAL)));
            if (objects.containsKey("analytics_schema_history")) {
                var versions = jdbc.queryForList("SELECT version,checksum FROM analytics_schema_history ORDER BY version");
                if (versions.isEmpty() || versions.size()>4) throw new IllegalStateException("Unsupported schema history");
                for (int i=0;i<versions.size();i++) {
                    int version=i+1;
                    String expected=version==1 ? expectedChecksum() : version==2 ? authChecksum() : version==3 ? ordersChecksum() : shippingChecksum();
                    if (((Number)versions.get(i).get("version")).intValue()!=version || !expected.equals(versions.get(i).get("checksum")))
                        throw new IllegalStateException("Unsupported schema version or changed migration checksum");
                }
                if (versions.size()>=2) current.putAll(definitions(resource(AUTH)));
                if (versions.size()>=3) current.putAll(definitions(resource(ORDERS)));
                if (versions.size()==4) current.putAll(definitions(resource(SHIPPING)));
                validate(objects,current);
                if (targetVersion>=2 && versions.size()==1) migrateAuth();
                if (targetVersion>=3 && versions.size()<3) migrateOrders();
                if (targetVersion>=4 && versions.size()<4) migrateShipping();
                integrity(); return;
            }
            if (!objects.isEmpty()) {
                validate(objects, baseline);
                if (!allowLegacy) throw new IllegalStateException("Legacy Analytics database: migrate an isolated copy with ANALYTICS_MIGRATION_ALLOW_LEGACY=true first");
            } else { execute(BASE); }
            integrity();
            execute(GLOBAL);
            // The legacy consumer received Catalog only, including its rejects/legacy fixtures.
            jdbc.update("INSERT INTO receipt_domains(received_record_id,source) SELECT id,'catalog-service' FROM received_records");
            var rows = jdbc.queryForList("SELECT * FROM business_events ORDER BY received_record_id");
            for (var row : rows) {
                String payload = (String) row.get("payload_json"), fingerprint = (String) row.get("fingerprint");
                var event = parser.parse(parser.read(payload), (String) row.get("aggregate_id"));
                if (!EventFingerprints.sha256(payload).equals(fingerprint)
                        || !event.eventId().toString().equals(row.get("event_id"))
                        || !event.eventType().equals(row.get("event_type"))
                        || !event.occurredAt().toString().equals(row.get("occurred_at")))
                    throw new IllegalStateException("Legacy event metadata or fingerprint is inconsistent");
                jdbc.update("INSERT INTO domain_events(event_id,schema_version,source,event_type,aggregate_type,aggregate_id,occurred_at,payload_json,fingerprint,fingerprint_version,received_record_id) VALUES(?,1,'catalog-service',?,'Product',?,?,?,?, 'catalog-v1',?)",
                        row.get("event_id"),row.get("event_type"),row.get("aggregate_id"),row.get("occurred_at"),payload,fingerprint,row.get("received_record_id"));
            }
            jdbc.update("INSERT INTO analytics_schema_history(version,checksum,applied_at) VALUES(1,?,?)", expectedChecksum(), Instant.now().toString());
            if (targetVersion>=2) migrateAuth();
            if (targetVersion>=3) migrateOrders();
            if (targetVersion>=4) migrateShipping();
            integrity();
        });
    }
    private void migrateAuth() {
        execute(AUTH);
        var reader=new com.msoa.analytics.contract.EnvelopeReader(parser);
        var validator=new com.msoa.analytics.auth.AuthEventValidator(new tools.jackson.databind.json.JsonMapper());
        var projection=new com.msoa.analytics.auth.AuthProjectionRepository(jdbc);
        for (var row:jdbc.queryForList("SELECT * FROM domain_events WHERE source='auth-service' ORDER BY received_record_id")) {
            String payload=(String)row.get("payload_json");
            var node=reader.read(payload);
            var envelope=reader.envelope(node,(String)row.get("aggregate_id"));
            var validated=validator.validate(envelope,node);
            if (!envelope.eventId().toString().equals(row.get("event_id"))
                    || !envelope.eventType().equals(row.get("event_type"))
                    || !envelope.aggregateType().equals(row.get("aggregate_type"))
                    || !envelope.occurredAt().toString().equals(row.get("occurred_at"))
                    || ((Number)row.get("schema_version")).intValue()!=1
                    || !EventFingerprints.sha256(payload).equals(row.get("fingerprint"))
                    || !validated.fingerprintVersion().equals(row.get("fingerprint_version")))
                throw new IllegalStateException("Inconsistent existing Auth event: migration refused");
            projection.project(validated.event());
        }
        jdbc.update("INSERT INTO analytics_schema_history(version,checksum,applied_at) VALUES(2,?,?)",authChecksum(),Instant.now().toString());
    }
    private void migrateOrders() {
        execute(ORDERS);
        var reader=new com.msoa.analytics.contract.EnvelopeReader(parser);
        var validator=new com.msoa.analytics.orders.OrderEventValidator(new tools.jackson.databind.json.JsonMapper());
        var projection=new com.msoa.analytics.orders.OrderProjectionRepository(jdbc);
        for(var row:jdbc.queryForList("SELECT * FROM domain_events WHERE source='orders-service' ORDER BY received_record_id")) {
            String payload=(String)row.get("payload_json");var node=reader.read(payload);
            var e=reader.envelope(node,(String)row.get("aggregate_id"));var validated=validator.validate(e,node);
            if(!e.eventId().toString().equals(row.get("event_id")) || !e.eventType().equals(row.get("event_type"))
                || !e.aggregateType().equals(row.get("aggregate_type")) || !e.occurredAt().toString().equals(row.get("occurred_at"))
                || ((Number)row.get("schema_version")).intValue()!=1
                || !EventFingerprints.sha256(payload).equals(row.get("fingerprint"))
                || !validated.fingerprintVersion().equals(row.get("fingerprint_version")))
                throw new IllegalStateException("Inconsistent existing Orders event: migration refused");
            projection.project(validated.event(),((Number)row.get("received_record_id")).longValue());
        }
        jdbc.update("INSERT INTO analytics_schema_history(version,checksum,applied_at) VALUES(3,?,?)",ordersChecksum(),Instant.now().toString());
    }
    public String shippingChecksum(){return EventFingerprints.sha256(resource(SHIPPING));}
    private void migrateShipping(){
        execute(SHIPPING);
        var reader=new com.msoa.analytics.contract.EnvelopeReader(parser);
        var validator=new com.msoa.analytics.shipping.ShipmentEventValidator(new tools.jackson.databind.json.JsonMapper());
        var projection=new com.msoa.analytics.shipping.ShippingProjectionRepository(jdbc);
        for(var row:jdbc.queryForList("SELECT * FROM domain_events WHERE source='shipping-service' ORDER BY received_record_id")){
            String payload=(String)row.get("payload_json");var node=reader.read(payload);var e=reader.envelope(node,(String)row.get("aggregate_id"));
            var valid=validator.validate(e,node);
            if(!e.eventId().toString().equals(row.get("event_id")) || !e.eventType().equals(row.get("event_type"))
                || !e.aggregateType().equals(row.get("aggregate_type")) || !e.occurredAt().toString().equals(row.get("occurred_at"))
                || ((Number)row.get("schema_version")).intValue()!=1
                || !EventFingerprints.sha256(payload).equals(row.get("fingerprint"))
                || !valid.fingerprintVersion().equals(row.get("fingerprint_version")))
                throw new IllegalStateException("Inconsistent existing Shipping event: migration refused");
            projection.project(valid.event(),((Number)row.get("received_record_id")).longValue());
        }
        jdbc.update("INSERT INTO analytics_schema_history(version,checksum,applied_at) VALUES(4,?,?)",shippingChecksum(),Instant.now().toString());
    }
    private Map<String,String> objects() {
        Map<String,String> result = new LinkedHashMap<>();
        jdbc.query("SELECT name,sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' AND type IN ('table','view','index')",
                (org.springframework.jdbc.core.RowCallbackHandler) rs -> result.put(rs.getString(1), normalize(rs.getString(2))));
        return result;
    }
    private void validate(Map<String,String> actual, Map<String,String> expected) {
        if (!actual.equals(expected)) throw new IllegalStateException("Unexpected SQLite schema: refusing to modify database");
    }
    private Map<String,String> definitions(String sql) {
        Map<String,String> result = new LinkedHashMap<>();
        var pattern = Pattern.compile("(?is)CREATE\\s+(?:TABLE|VIEW|INDEX)\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?([a-z_]+).*?");
        for (String statement : sql.split(";")) {
            if (statement.isBlank()) continue;
            var match = pattern.matcher(statement.strip());
            if (!match.matches()) throw new IllegalStateException("Unsupported migration statement");
            result.put(match.group(1), normalize(statement));
        }
        return result;
    }
    private String normalize(String sql) {
        return sql.replaceAll("(?i)IF\\s+NOT\\s+EXISTS\\s+", "").replaceAll("\\s+", " ").strip();
    }
    private String resource(String name) {
        try (var input = new ClassPathResource(name).getInputStream()) {
            return new String(input.readAllBytes(), StandardCharsets.UTF_8).replace("\r\n", "\n");
        } catch (java.io.IOException e) { throw new IllegalStateException("Missing schema resource", e); }
    }
    private void execute(String name) {
        jdbc.execute((org.springframework.jdbc.core.ConnectionCallback<Void>) connection -> {
            ScriptUtils.executeSqlScript(connection, new ClassPathResource(name)); return null;
        });
    }
    private void integrity() {
        if (!jdbc.queryForList("PRAGMA foreign_key_check").isEmpty()
                || !jdbc.queryForList("PRAGMA integrity_check", String.class).equals(java.util.List.of("ok")))
            throw new IllegalStateException("SQLite integrity verification failed");
    }
}
