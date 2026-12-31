package com.msoa.analytics;

import com.msoa.analytics.auth.*;
import com.msoa.analytics.contract.EnvelopeReader;
import com.msoa.analytics.event.CatalogEventParser;
import com.msoa.analytics.persistence.EventFingerprints;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;
import java.nio.file.Path;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class AuthMigrationTest {
    @TempDir Path temporary;
    void authRow(SqliteSchemaMigrationTest.Database db,long offset,String type,String id) {
        var mapper=new JsonMapper();var reader=new EnvelopeReader(new CatalogEventParser(mapper));
        var node=reader.read(AuthFixtures.event(type,id));String key=type.equals("LoginFailed")?AuthFixtures.ATTEMPT:AuthFixtures.USER;
        var validated=new AuthEventValidator(mapper).validate(reader.envelope(node,key),node);String payload=validated.canonicalPayload();var e=validated.envelope();
        long receipt=db.jdbc.queryForObject("INSERT INTO received_records(topic,partition_number,record_offset,message_key,raw_payload,received_at,status,event_id) VALUES(?,0,?,?,?,'2026-12-09T12:00:00Z','ACCEPTED',?) RETURNING id",Long.class,AuthFixtures.AUTH_TOPIC,offset,key,payload,id);
        db.jdbc.update("INSERT INTO receipt_domains VALUES(?,'auth-service')",receipt);
        db.jdbc.update("INSERT INTO domain_events VALUES(?,1,'auth-service',?,?,?,?,?,?, 'auth-v1',?)",id,type,e.aggregateType(),key,e.occurredAt().toString(),payload,EventFingerprints.sha256(payload),receipt);
    }
    @Test void initializesLatestAndCanValidateItWithoutDowngradingThroughV1Api() {
        var db=new SqliteSchemaMigrationTest.Database(temporary.resolve("new.db"));db.migrator.migrateToVersion(false,2);
        assertEquals(List.of(1,2),db.jdbc.queryForList("SELECT version FROM analytics_schema_history ORDER BY version",Integer.class));
        assertEquals(db.migrator.expectedChecksum(),db.jdbc.queryForObject("SELECT checksum FROM analytics_schema_history WHERE version=1",String.class));
        assertEquals(db.migrator.authChecksum(),db.jdbc.queryForObject("SELECT checksum FROM analytics_schema_history WHERE version=2",String.class));
        db.migrator.migrate(false);assertEquals(1,db.table("auth_observations"));
    }
    @Test void migratesPopulatedV1WithoutChangingCatalogRowsGlobalJournalOrFingerprints() {
        var db=new SqliteSchemaMigrationTest.Database(temporary.resolve("v1.db"));db.legacy();db.product(0,EventFixtures.ID);db.migrator.migrate(true);
        var old=db.snapshot();var events=db.jdbc.queryForList("SELECT * FROM domain_events");var domains=db.jdbc.queryForList("SELECT * FROM receipt_domains");
        var v1=db.jdbc.queryForList("SELECT * FROM analytics_schema_history");db.migrator.migrateToVersion(false,2);
        assertEquals(old,db.snapshot());assertEquals(events,db.jdbc.queryForList("SELECT * FROM domain_events"));assertEquals(domains,db.jdbc.queryForList("SELECT * FROM receipt_domains"));
        assertEquals(v1,db.jdbc.queryForList("SELECT * FROM analytics_schema_history WHERE version=1"));assertEquals(0L,db.jdbc.queryForObject("SELECT count(*) FROM auth_observations",Long.class));
    }
    @Test void backfillsPreviouslyAcceptedValidAuthAndReexecutionIsIdempotent() {
        var db=new SqliteSchemaMigrationTest.Database(temporary.resolve("backfill.db"));db.migrator.migrate(false);long offset=0;
        for(String type:List.of("UserRegistered","LoginSucceeded","LoginFailed"))authRow(db,offset++,type,EventFixtures.id());
        var events=db.jdbc.queryForList("SELECT * FROM domain_events ORDER BY received_record_id");db.migrator.migrateToVersion(false,2);
        var before=db.jdbc.queryForList("SELECT * FROM auth_observations ORDER BY event_id");db.migrator.migrateToVersion(false,2);
        assertEquals(before,db.jdbc.queryForList("SELECT * FROM auth_observations ORDER BY event_id"));assertEquals(events,db.jdbc.queryForList("SELECT * FROM domain_events ORDER BY received_record_id"));
        assertEquals(1L,new AuthProjectionRepository(db.jdbc).statistics().get("registeredUsersObserved"));
        assertEquals(List.of("ok"),db.jdbc.queryForList("PRAGMA integrity_check",String.class));assertTrue(db.jdbc.queryForList("PRAGMA foreign_key_check").isEmpty());
    }
    @Test void interruptionAfterOneAuthBackfillRollsBackV2AndResumesWithoutDuplication() {
        var db=new SqliteSchemaMigrationTest.Database(temporary.resolve("rollback-v2.db"));db.migrator.migrate(false);
        authRow(db,0,"UserRegistered",EventFixtures.id());String second=EventFixtures.id();authRow(db,1,"LoginSucceeded",second);
        db.jdbc.update("UPDATE domain_events SET fingerprint='broken' WHERE event_id=?",second);
        var rows=db.jdbc.queryForList("SELECT * FROM domain_events ORDER BY received_record_id");
        assertThrows(IllegalStateException.class,()->db.migrator.migrateToVersion(false,2));
        assertEquals(0,db.table("auth_observations"));assertEquals(rows,db.jdbc.queryForList("SELECT * FROM domain_events ORDER BY received_record_id"));
        assertEquals(List.of(1),db.jdbc.queryForList("SELECT version FROM analytics_schema_history",Integer.class));
        String raw=db.jdbc.queryForObject("SELECT payload_json FROM domain_events WHERE event_id=?",String.class,second);
        db.jdbc.update("UPDATE domain_events SET fingerprint=? WHERE event_id=?",EventFingerprints.sha256(raw),second);
        db.migrator.migrateToVersion(false,2);assertEquals(2L,db.jdbc.queryForObject("SELECT count(*) FROM auth_observations",Long.class));
    }
    @Test void rejectsV2ChecksumDriftAndFutureVersionWithoutRepairingHistory() {
        var db=new SqliteSchemaMigrationTest.Database(temporary.resolve("checksum-v2.db"));db.migrator.migrateToVersion(false,2);
        db.jdbc.update("UPDATE analytics_schema_history SET checksum='changed' WHERE version=2");
        assertThrows(IllegalStateException.class,()->db.migrator.migrateToVersion(false,2));
        db.jdbc.update("UPDATE analytics_schema_history SET checksum=?,version=3 WHERE version=2",db.migrator.authChecksum());
        assertThrows(IllegalStateException.class,()->db.migrator.migrateToVersion(false,2));
    }
}
