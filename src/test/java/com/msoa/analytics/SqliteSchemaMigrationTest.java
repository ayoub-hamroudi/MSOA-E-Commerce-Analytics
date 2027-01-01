package com.msoa.analytics;

import com.msoa.analytics.event.CatalogEventParser;
import com.msoa.analytics.persistence.EventFingerprints;
import com.msoa.analytics.persistence.SqliteSchemaMigrator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.jdbc.support.JdbcTransactionManager;
import tools.jackson.databind.json.JsonMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class SqliteSchemaMigrationTest {
    @TempDir Path temporary;
    static final class Database {
        final DriverManagerDataSource source;
        final JdbcTemplate jdbc;
        final SqliteSchemaMigrator migrator;
        Database(Path file) {
            source=new DriverManagerDataSource("jdbc:sqlite:"+file.toAbsolutePath()+"?foreign_keys=on");
            jdbc=new JdbcTemplate(source);
            migrator=new SqliteSchemaMigrator(jdbc,new JdbcTransactionManager(source),new CatalogEventParser(new JsonMapper()));
        }
        void legacy() { new ResourceDatabasePopulator(new ClassPathResource("schema.sql")).execute(source); }
        void product(long offset,String id) {
            var mapper=new JsonMapper();var parser=new CatalogEventParser(mapper);
            var event=parser.parse(parser.read(EventFixtures.event("ProductCreated",id,"49.90")),"42");
            String json=mapper.writeValueAsString(event);
            long receipt=jdbc.queryForObject("INSERT INTO received_records(topic,partition_number,record_offset,message_key,raw_payload,received_at,status,reason,event_id) VALUES('legacy-topic',0,?,'42',?,'2026-11-25T14:30:00Z','ACCEPTED','',?) RETURNING id",Long.class,offset,json,id);
            jdbc.update("INSERT INTO business_events VALUES(?,?,?,'2026-11-25T14:30:00Z','42',?,?)",id,EventFingerprints.sha256(json),"ProductCreated",json,receipt);
            jdbc.update("INSERT INTO price_history VALUES(?,'42','2026-11-25T14:30:00Z',null,'49.9')",id);
        }
        Map<String,List<Map<String,Object>>> snapshot() {
            Map<String,List<Map<String,Object>>> result=new LinkedHashMap<>();
            for(String table:List.of("received_records","business_events","price_history"))
                result.put(table,jdbc.queryForList("SELECT * FROM "+table+" ORDER BY 1"));
            return result;
        }
        long table(String name) { return jdbc.queryForObject("SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?",Long.class,name); }
    }
    @Test void initializesFreshDatabaseBeforeProcessing() {
        var db=new Database(temporary.resolve("fresh.db"));db.migrator.migrate(false);
        assertEquals(1,db.table("domain_events"));assertEquals(1,db.table("receipt_domains"));
        assertEquals(db.migrator.expectedChecksum(),db.jdbc.queryForObject("SELECT checksum FROM analytics_schema_history",String.class));
        assertEquals(List.of("ok"),db.jdbc.queryForList("PRAGMA integrity_check",String.class));
    }
    @Test void migratesLegacyWithoutChangingAnyHistoricalRowOrFingerprint() {
        var db=new Database(temporary.resolve("legacy.db"));db.legacy();db.product(0,EventFixtures.ID);
        var before=db.snapshot();db.migrator.migrate(true);
        assertEquals(before,db.snapshot());
        assertEquals(db.jdbc.queryForList("SELECT event_id,fingerprint,payload_json,received_record_id FROM business_events"),
                db.jdbc.queryForList("SELECT event_id,fingerprint,payload_json,received_record_id FROM domain_events"));
        assertEquals("catalog-service",db.jdbc.queryForObject("SELECT source FROM receipt_domains",String.class));
    }
    @Test void explicitOptInIsRequiredForUnversionedLegacyDatabase() {
        var db=new Database(temporary.resolve("no-opt-in.db"));db.legacy();db.product(0,EventFixtures.ID);
        var before=db.snapshot();assertThrows(IllegalStateException.class,()->db.migrator.migrate(false));
        assertEquals(before,db.snapshot());assertEquals(0,db.table("analytics_schema_history"));assertEquals(0,db.table("domain_events"));
    }
    @Test void secondExecutionDoesNotBackfillTwiceOrModifyLedger() {
        var db=new Database(temporary.resolve("idempotent.db"));db.legacy();db.product(0,EventFixtures.ID);db.migrator.migrate(true);
        var ledger=db.jdbc.queryForList("SELECT * FROM analytics_schema_history");var events=db.jdbc.queryForList("SELECT * FROM domain_events");
        db.migrator.migrate(false);assertEquals(ledger,db.jdbc.queryForList("SELECT * FROM analytics_schema_history"));
        assertEquals(events,db.jdbc.queryForList("SELECT * FROM domain_events"));
    }
    @Test void failureAfterFirstBackfillRowRollsBackDdlAndDataThenCanResume() {
        var db=new Database(temporary.resolve("interruption.db"));db.legacy();db.product(0,EventFixtures.ID);
        String second=EventFixtures.id();db.product(1,second);
        db.jdbc.update("UPDATE business_events SET fingerprint='broken' WHERE event_id=?",second);
        var before=db.snapshot();assertThrows(IllegalStateException.class,()->db.migrator.migrate(true));
        assertEquals(before,db.snapshot());assertEquals(0,db.table("domain_events"));assertEquals(0,db.table("analytics_schema_history"));
        String payload=db.jdbc.queryForObject("SELECT payload_json FROM business_events WHERE event_id=?",String.class,second);
        db.jdbc.update("UPDATE business_events SET fingerprint=? WHERE event_id=?",EventFingerprints.sha256(payload),second);
        db.migrator.migrate(true);assertEquals(2L,db.jdbc.queryForObject("SELECT count(*) FROM domain_events",Long.class));
        assertTrue(db.jdbc.queryForList("PRAGMA foreign_key_check").isEmpty());
    }
    @Test void refusesUnknownDatabaseAndLegacySchemaDriftWithoutTouchingIt() {
        var wrong=new Database(temporary.resolve("wrong.db"));wrong.jdbc.execute("CREATE TABLE products(id INTEGER PRIMARY KEY)");
        assertThrows(IllegalStateException.class,()->wrong.migrator.migrate(true));assertEquals(0,wrong.table("received_records"));
        var drift=new Database(temporary.resolve("drift.db"));drift.legacy();drift.jdbc.execute("ALTER TABLE price_history ADD COLUMN unexpected TEXT");
        assertThrows(IllegalStateException.class,()->drift.migrator.migrate(true));assertEquals(0,drift.table("analytics_schema_history"));
    }
    @Test void refusesChangedChecksumAndFutureVersion() {
        var db=new Database(temporary.resolve("checksum.db"));db.migrator.migrate(false);
        db.jdbc.update("UPDATE analytics_schema_history SET checksum='modified'");
        assertThrows(IllegalStateException.class,()->db.migrator.migrate(false));
        db.jdbc.update("UPDATE analytics_schema_history SET checksum=?,version=99",db.migrator.expectedChecksum());
        assertThrows(IllegalStateException.class,()->db.migrator.migrate(false));
    }
    @Test @EnabledIfEnvironmentVariable(named="ANALYTICS_LEGACY_TEST_COPY",matches=".+")
    void migratesAuthorizedHistoricalBackupCopyAndPreservesEveryRow() throws Exception {
        Path copy=temporary.resolve("authorized-historical-copy.db");
        Files.copy(Path.of(System.getenv("ANALYTICS_LEGACY_TEST_COPY")),copy);
        var db=new Database(copy);var before=db.snapshot();
        var allBefore=new java.util.TreeMap<String,Object>();
        for(String name:db.jdbc.queryForList("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name",String.class)){
            if(!name.matches("[a-z_]+"))throw new IllegalStateException("Unexpected archival table name");
            allBefore.put(name,db.jdbc.queryForList("SELECT * FROM "+name+" ORDER BY rowid"));
        }
        assertFalse(before.get("business_events").isEmpty(),"Use an isolated populated historical backup");
        db.migrator.migrate(true);assertEquals(before,db.snapshot());db.migrator.migrate(false);assertEquals(before,db.snapshot());
        for(var entry:allBefore.entrySet())assertEquals(entry.getValue(),db.jdbc.queryForList("SELECT * FROM "+entry.getKey()+" ORDER BY rowid"),"All V4 domains and ledger must remain unchanged");
        assertTrue(db.jdbc.queryForObject("SELECT count(*) FROM domain_events",Integer.class)>=before.get("business_events").size(),"V4 may additionally contain Auth/Orders/Shipping; never drop those domains");
        assertEquals(List.of("ok"),db.jdbc.queryForList("PRAGMA integrity_check",String.class));
        assertTrue(db.jdbc.queryForList("PRAGMA foreign_key_check").isEmpty());
    }
}
