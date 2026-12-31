package com.msoa.analytics;
import com.msoa.analytics.shipping.*;
import com.msoa.analytics.contract.EnvelopeReader;
import com.msoa.analytics.event.CatalogEventParser;
import com.msoa.analytics.persistence.EventFingerprints;
import tools.jackson.databind.json.JsonMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
class ShippingMigrationTest {
    @TempDir Path temporary;
    void row(SqliteSchemaMigrationTest.Database db,long offset,String type,String id){
        var mapper=new JsonMapper();var reader=new EnvelopeReader(new CatalogEventParser(mapper));var n=reader.read(ShippingFixtures.event(type,id));var v=new ShipmentEventValidator(mapper).validate(reader.envelope(n,ShippingFixtures.SHIPMENT),n);var e=v.envelope();String payload=v.canonicalPayload();
        long receipt=db.jdbc.queryForObject("INSERT INTO received_records(topic,partition_number,record_offset,message_key,raw_payload,received_at,status,event_id) VALUES(?,0,?,?,?,'2026-12-09T12:00:00Z','ACCEPTED',?) RETURNING id",Long.class,ShippingFixtures.TOPIC,offset,ShippingFixtures.SHIPMENT,payload,id);
        db.jdbc.update("INSERT INTO receipt_domains VALUES(?,'shipping-service')",receipt);
        db.jdbc.update("INSERT INTO domain_events VALUES(?,1,'shipping-service',?,?,?,?,?,?,'shipping-v1',?)",id,type,"Shipment",ShippingFixtures.SHIPMENT,e.occurredAt().toString(),payload,EventFingerprints.sha256(payload),receipt);
    }
    @Test void freshV4ChecksIntegrityAndOldVersionApisNeverDowngrade(){
        var db=new SqliteSchemaMigrationTest.Database(temporary.resolve("new.db"));db.migrator.migrateToLatest(false);assertEquals(List.of(1,2,3,4),db.jdbc.queryForList("SELECT version FROM analytics_schema_history ORDER BY version",Integer.class));
        assertEquals(db.migrator.shippingChecksum(),db.jdbc.queryForObject("SELECT checksum FROM analytics_schema_history WHERE version=4",String.class));
        db.migrator.migrate(false);db.migrator.migrateToVersion(false,3);assertEquals(1,db.table("shipping_observations"));assertEquals(List.of("ok"),db.jdbc.queryForList("PRAGMA integrity_check",String.class));assertTrue(db.jdbc.queryForList("PRAGMA foreign_key_check").isEmpty());
    }
    @Test void populatedV3PreservesAllThreeDomainProjectionsJournalsReceiptsAndFingerprints(){
        var db=new SqliteSchemaMigrationTest.Database(temporary.resolve("v3.db"));db.legacy();db.product(0,EventFixtures.ID);db.migrator.migrate(true);
        new AuthMigrationTest().authRow(db,1,"UserRegistered",EventFixtures.id());new OrderMigrationTest().row(db,2,"OrderCreated",EventFixtures.id());db.migrator.migrateToVersion(false,3);
        var before=new LinkedHashMap<String,List<Map<String,Object>>>();
        for(String table:List.of("received_records","receipt_domains","domain_events","business_events","price_history","auth_observations","order_observations","analytics_schema_history"))before.put(table,db.jdbc.queryForList("SELECT * FROM "+table+" ORDER BY 1"));
        db.migrator.migrateToLatest(false);
        for(var entry:before.entrySet())assertEquals(entry.getValue(),db.jdbc.queryForList("SELECT * FROM "+entry.getKey()+(entry.getKey().equals("analytics_schema_history")?" WHERE version<=3":"")+" ORDER BY 1"));
        assertEquals(0L,db.jdbc.queryForObject("SELECT count(*) FROM shipping_observations",Long.class));
    }
    @Test void backfillsShippingAndReexecutionPreservesRowsLedgerAndFingerprints(){
        var db=new SqliteSchemaMigrationTest.Database(temporary.resolve("backfill.db"));db.migrator.migrateToVersion(false,3);row(db,0,"ShipmentCreated",EventFixtures.id());row(db,1,"ShipmentStatusChanged",EventFixtures.id());
        var events=db.jdbc.queryForList("SELECT * FROM domain_events ORDER BY received_record_id");db.migrator.migrateToLatest(false);var rows=db.jdbc.queryForList("SELECT * FROM shipping_observations ORDER BY received_record_id");var ledger=db.jdbc.queryForList("SELECT * FROM analytics_schema_history");
        db.migrator.migrateToLatest(false);assertEquals(rows,db.jdbc.queryForList("SELECT * FROM shipping_observations ORDER BY received_record_id"));assertEquals(events,db.jdbc.queryForList("SELECT * FROM domain_events ORDER BY received_record_id"));assertEquals(ledger,db.jdbc.queryForList("SELECT * FROM analytics_schema_history"));
        assertEquals(1L,new ShippingProjectionRepository(db.jdbc).statistics().get("createdShipmentsObserved"));
    }
    @Test void secondBackfillFailureRollsBackV4AndCanRecoverOnIsolatedCopy(){
        var db=new SqliteSchemaMigrationTest.Database(temporary.resolve("rollback.db"));db.migrator.migrateToVersion(false,3);row(db,0,"ShipmentCreated",EventFixtures.id());String second=EventFixtures.id();row(db,1,"ShipmentStatusChanged",second);
        db.jdbc.update("UPDATE domain_events SET fingerprint='broken' WHERE event_id=?",second);var events=db.jdbc.queryForList("SELECT * FROM domain_events ORDER BY received_record_id");
        assertThrows(IllegalStateException.class,()->db.migrator.migrateToLatest(false));assertEquals(0,db.table("shipping_observations"));assertEquals(List.of(1,2,3),db.jdbc.queryForList("SELECT version FROM analytics_schema_history ORDER BY version",Integer.class));assertEquals(events,db.jdbc.queryForList("SELECT * FROM domain_events ORDER BY received_record_id"));
        String payload=db.jdbc.queryForObject("SELECT payload_json FROM domain_events WHERE event_id=?",String.class,second);db.jdbc.update("UPDATE domain_events SET fingerprint=? WHERE event_id=?",EventFingerprints.sha256(payload),second);db.migrator.migrateToLatest(false);assertEquals(2L,db.jdbc.queryForObject("SELECT count(*) FROM shipping_observations",Long.class));
    }
    @Test void refusesChangedV4ChecksumUnknownVersionAndUnexpectedSchema(){
        var db=new SqliteSchemaMigrationTest.Database(temporary.resolve("drift.db"));db.migrator.migrateToLatest(false);db.jdbc.update("UPDATE analytics_schema_history SET checksum='changed' WHERE version=4");assertThrows(IllegalStateException.class,()->db.migrator.migrateToLatest(false));
        db.jdbc.update("UPDATE analytics_schema_history SET checksum=?,version=5 WHERE version=4",db.migrator.shippingChecksum());assertThrows(IllegalStateException.class,()->db.migrator.migrateToLatest(false));
        var other=new SqliteSchemaMigrationTest.Database(temporary.resolve("unknown.db"));other.jdbc.execute("CREATE TABLE unrelated(id INTEGER)");assertThrows(IllegalStateException.class,()->other.migrator.migrateToLatest(true));assertEquals(0,other.table("shipping_observations"));
    }
    @Test void migratesV1V2AndV3ToV4WithoutRewritingEarlierLedger(){
        for(int version:List.of(1,2,3)){
            var db=new SqliteSchemaMigrationTest.Database(temporary.resolve("from-"+version+".db"));db.migrator.migrateToVersion(false,version);var ledger=db.jdbc.queryForList("SELECT * FROM analytics_schema_history ORDER BY version");db.migrator.migrateToLatest(false);
            assertEquals(ledger,db.jdbc.queryForList("SELECT * FROM analytics_schema_history WHERE version<=? ORDER BY version",version));assertEquals(1,db.table("auth_observations"));assertEquals(1,db.table("order_observations"));assertEquals(1,db.table("shipping_observations"));
        }
    }
}
