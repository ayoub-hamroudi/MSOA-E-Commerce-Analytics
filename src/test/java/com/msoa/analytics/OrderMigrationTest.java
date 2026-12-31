package com.msoa.analytics;
import com.msoa.analytics.orders.*;
import com.msoa.analytics.contract.EnvelopeReader;
import com.msoa.analytics.event.CatalogEventParser;
import com.msoa.analytics.persistence.EventFingerprints;
import tools.jackson.databind.json.JsonMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
class OrderMigrationTest {
    @TempDir Path temporary;
    void row(SqliteSchemaMigrationTest.Database db,long offset,String type,String id) {
        var mapper=new JsonMapper();var reader=new EnvelopeReader(new CatalogEventParser(mapper));var n=reader.read(OrderFixtures.event(type,id));
        var v=new OrderEventValidator(mapper).validate(reader.envelope(n,OrderFixtures.ORDER),n);var e=v.envelope();String payload=v.canonicalPayload();
        long receipt=db.jdbc.queryForObject("INSERT INTO received_records(topic,partition_number,record_offset,message_key,raw_payload,received_at,status,event_id) VALUES(?,0,?,?,?,'2026-12-09T12:00:00Z','ACCEPTED',?) RETURNING id",Long.class,OrderFixtures.TOPIC,offset,OrderFixtures.ORDER,payload,id);
        db.jdbc.update("INSERT INTO receipt_domains VALUES(?,'orders-service')",receipt);
        db.jdbc.update("INSERT INTO domain_events VALUES(?,1,'orders-service',?,?,?,?,?,?,'orders-v1',?)",id,type,"Order",OrderFixtures.ORDER,e.occurredAt().toString(),payload,EventFingerprints.sha256(payload),receipt);
    }
    @Test void freshV3ValidatesIntegrityAndOlderApisNeverDowngrade() {
        var db=new SqliteSchemaMigrationTest.Database(temporary.resolve("new.db"));db.migrator.migrateToVersion(false,3);
        assertEquals(List.of(1,2,3),db.jdbc.queryForList("SELECT version FROM analytics_schema_history ORDER BY version",Integer.class));
        assertEquals(db.migrator.ordersChecksum(),db.jdbc.queryForObject("SELECT checksum FROM analytics_schema_history WHERE version=3",String.class));
        db.migrator.migrate(false);db.migrator.migrateToVersion(false,2);assertEquals(1,db.table("order_observations"));
        assertEquals(List.of("ok"),db.jdbc.queryForList("PRAGMA integrity_check",String.class));assertTrue(db.jdbc.queryForList("PRAGMA foreign_key_check").isEmpty());
    }
    @Test void populatedV2KeepsAllCatalogAuthJournalsReceiptsAndFingerprints() {
        var db=new SqliteSchemaMigrationTest.Database(temporary.resolve("v2.db"));db.legacy();db.product(0,EventFixtures.ID);db.migrator.migrate(true);
        new AuthMigrationTest().authRow(db,1,"UserRegistered",EventFixtures.id());db.migrator.migrateToVersion(false,2);
        Map<String,List<Map<String,Object>>> before=new LinkedHashMap<>();
        for(String table:List.of("received_records","receipt_domains","domain_events","business_events","price_history","auth_observations","analytics_schema_history"))before.put(table,db.jdbc.queryForList("SELECT * FROM "+table+" ORDER BY 1"));
        db.migrator.migrateToVersion(false,3);
        for(var entry:before.entrySet())assertEquals(entry.getValue(),db.jdbc.queryForList("SELECT * FROM "+entry.getKey()+(entry.getKey().equals("analytics_schema_history")?" WHERE version<=2":"")+" ORDER BY 1"));
        assertEquals(0L,db.jdbc.queryForObject("SELECT count(*) FROM order_observations",Long.class));
    }
    @Test void backfillsOrdersAndReexecutionDoesNotChangeExistingRowsOrLedger() {
        var db=new SqliteSchemaMigrationTest.Database(temporary.resolve("backfill.db"));db.migrator.migrateToVersion(false,2);
        row(db,0,"OrderCreated",EventFixtures.id());row(db,1,"OrderCancelled",EventFixtures.id());var events=db.jdbc.queryForList("SELECT * FROM domain_events ORDER BY received_record_id");
        db.migrator.migrateToVersion(false,3);var rows=db.jdbc.queryForList("SELECT * FROM order_observations ORDER BY received_record_id");var history=db.jdbc.queryForList("SELECT * FROM analytics_schema_history");
        db.migrator.migrateToVersion(false,3);assertEquals(rows,db.jdbc.queryForList("SELECT * FROM order_observations ORDER BY received_record_id"));
        assertEquals(events,db.jdbc.queryForList("SELECT * FROM domain_events ORDER BY received_record_id"));assertEquals(history,db.jdbc.queryForList("SELECT * FROM analytics_schema_history"));
        assertEquals(1L,new OrderProjectionRepository(db.jdbc).statistics().get("cancelledOrdersObserved"));
    }
    @Test void inconsistentSecondBackfillRollsBackV3ThenRecoversWithoutLoss() {
        var db=new SqliteSchemaMigrationTest.Database(temporary.resolve("rollback.db"));db.migrator.migrateToVersion(false,2);
        row(db,0,"OrderCreated",EventFixtures.id());String second=EventFixtures.id();row(db,1,"OrderCancelled",second);
        db.jdbc.update("UPDATE domain_events SET fingerprint='broken' WHERE event_id=?",second);var events=db.jdbc.queryForList("SELECT * FROM domain_events ORDER BY received_record_id");
        assertThrows(IllegalStateException.class,()->db.migrator.migrateToVersion(false,3));assertEquals(0,db.table("order_observations"));
        assertEquals(List.of(1,2),db.jdbc.queryForList("SELECT version FROM analytics_schema_history ORDER BY version",Integer.class));assertEquals(events,db.jdbc.queryForList("SELECT * FROM domain_events ORDER BY received_record_id"));
        String payload=db.jdbc.queryForObject("SELECT payload_json FROM domain_events WHERE event_id=?",String.class,second);
        db.jdbc.update("UPDATE domain_events SET fingerprint=? WHERE event_id=?",EventFingerprints.sha256(payload),second);db.migrator.migrateToVersion(false,3);
        assertEquals(2L,db.jdbc.queryForObject("SELECT count(*) FROM order_observations",Long.class));
    }
    @Test void rejectsV3ChecksumAndUnknownVersionWithoutRepairOrDeletion() {
        var db=new SqliteSchemaMigrationTest.Database(temporary.resolve("checksum.db"));db.migrator.migrateToVersion(false,3);
        db.jdbc.update("UPDATE analytics_schema_history SET checksum='changed' WHERE version=3");assertThrows(IllegalStateException.class,()->db.migrator.migrateToVersion(false,3));
        db.jdbc.update("UPDATE analytics_schema_history SET version=4,checksum=? WHERE version=3",db.migrator.ordersChecksum());assertThrows(IllegalStateException.class,()->db.migrator.migrateToVersion(false,3));
    }
    @Test void migratingV1DirectlyToV3InstallsAuthThenOrders() {
        var db=new SqliteSchemaMigrationTest.Database(temporary.resolve("v1.db"));db.migrator.migrate(false);var ledger=db.jdbc.queryForList("SELECT * FROM analytics_schema_history");
        db.migrator.migrateToVersion(false,3);assertEquals(ledger,db.jdbc.queryForList("SELECT * FROM analytics_schema_history WHERE version=1"));assertEquals(1,db.table("auth_observations"));assertEquals(1,db.table("order_observations"));
    }
}
