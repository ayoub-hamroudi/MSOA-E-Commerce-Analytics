package com.msoa.analytics;
import com.msoa.analytics.shipping.*;
import com.msoa.analytics.auth.AuthStatsController;
import com.msoa.analytics.orders.OrdersReportsController;
import com.msoa.analytics.controller.AnalyticsController;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import java.nio.file.Path;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
class ShippingPipelineTest {
    @TempDir Path temporary;
    void accept(ShippingTestContext t,long offset,String type){assertEquals("ACCEPTED",t.service.process(ShippingFixtures.record(offset,ShippingFixtures.event(type,EventFixtures.id()))));}
    @Test void persistsShippingAndIsolatesAllFourDomainNamespaces(){
        try(var t=new ShippingTestContext(temporary.resolve("domains.db"))){
            accept(t,0,"ShipmentCreated");accept(t,1,"ShipmentStatusChanged");
            assertEquals("ACCEPTED",t.service.process(OrderFixtures.record(0,OrderFixtures.event("OrderCreated",EventFixtures.id()))));
            assertEquals("ACCEPTED",t.service.process(AuthFixtures.record(0,"UserRegistered",EventFixtures.id())));assertEquals("ACCEPTED",t.service.process(EventFixtures.record(0,EventFixtures.created())));
            assertEquals(1L,t.shipping.statistics().get("createdShipmentsObserved"));assertEquals(1L,t.shipping.statistics().get("statusChangesObserved"));
            assertEquals(1L,t.orders.statistics().get("createdOrdersObserved"));assertEquals(1L,t.auth.statistics().get("registeredUsersObserved"));assertEquals(1L,t.catalog.statistics().get("acceptedEvents"));assertEquals(5,t.count("domain_events"));
        }
    }
    @Test void deduplicatesCoordinatesAndUuidAndKeepsCrossDomainUuidConflictRejected(){
        try(var t=new ShippingTestContext(temporary.resolve("dedup.db"))){
            String id=EventFixtures.id(),raw=ShippingFixtures.event("ShipmentCreated",id);var record=ShippingFixtures.record(0,raw);
            assertEquals("ACCEPTED",t.service.process(record));assertEquals("ACCEPTED",t.service.process(record));
            assertEquals("DUPLICATE",t.service.process(ShippingFixtures.record(1,raw)));
            assertEquals("REJECTED",t.service.process(ShippingFixtures.record(2,ShippingFixtures.mutate(raw,"data.changeOrigin","RABBITMQ_PAYMENT"))));
            assertEquals("REJECTED",t.service.process(OrderFixtures.record(0,OrderFixtures.event("OrderCreated",id))));
            assertEquals(1,t.count("shipping_observations"));assertEquals(1,t.count("domain_events"));assertEquals(4,t.count("received_records"));
        }
    }
    @Test void repeatedCreationDoesNotInflateDistinctShipmentsButSignalsExtraOccurrence(){
        try(var t=new ShippingTestContext(temporary.resolve("repeat.db"))){
            accept(t,0,"ShipmentCreated");String second=ShippingFixtures.mutate(ShippingFixtures.event("ShipmentCreated",EventFixtures.id()),"data.changeOrigin","RABBITMQ_PAYMENT");
            assertEquals("ACCEPTED",t.service.process(ShippingFixtures.record(1,second)));var stats=t.shipping.statistics();
            assertEquals(1L,stats.get("createdShipmentsObserved"));assertEquals(1L,stats.get("distinctShipmentsObserved"));assertEquals(2L,stats.get("createdEventsObserved"));
            assertEquals(1L,stats.get("shipmentsWithQualityWarnings"));assertEquals(Map.of("REST_CREATE",1L,"RABBITMQ_PAYMENT",1L),stats.get("creationEventsByDeclaredOrigin"));
        }
    }
    @Test void refusesSameStatusAndWrongTopicSourceAggregateKeyAndUnknownType(){
        try(var t=new ShippingTestContext(temporary.resolve("routing.db"))){
            String raw=ShippingFixtures.event("ShipmentCreated",EventFixtures.id());
            var records=List.of(ShippingFixtures.record(0,raw.replace("shipping-service","unknown")),new ConsumerRecord<>("isolated-unit-topic",0,0,ShippingFixtures.SHIPMENT,raw),
                ShippingFixtures.record(1,raw.replace("ShipmentCreated","UnknownEvent")),ShippingFixtures.record(2,ShippingFixtures.mutate(raw,"aggregateType","Order")),
                new ConsumerRecord<>(ShippingFixtures.TOPIC,0,3,"wrong",raw),ShippingFixtures.record(4,ShippingFixtures.mutate(ShippingFixtures.event("ShipmentStatusChanged",EventFixtures.id()),"data.after.status","PREPARING")));
            for(var r:records)assertEquals("REJECTED",t.service.process(r));assertEquals(0,t.count("shipping_observations"));
        }
    }
    @Test void expurgesSensitiveRejectedRawEvenOnWrongCatalogTopicAndMalformedShipping(){
        try(var t=new ShippingTestContext(temporary.resolve("privacy.db"))){
            String raw=ShippingFixtures.mutate(ShippingFixtures.event("ShipmentCreated",EventFixtures.id()),"data.after.address","FORBIDDEN_TEST_MARKER");
            for(var r:List.of(ShippingFixtures.record(0,raw),new ConsumerRecord<>("isolated-unit-topic",0,0,ShippingFixtures.SHIPMENT,raw),ShippingFixtures.record(1,"{bad")))assertEquals("REJECTED",t.service.process(r));
            assertEquals(List.of(ShippingReceiptPayloadPolicy.REDACTED,ShippingReceiptPayloadPolicy.REDACTED,ShippingReceiptPayloadPolicy.REDACTED),t.jdbc.queryForList("SELECT raw_payload FROM received_records ORDER BY id",String.class));
        }
    }
    @Test void incompleteAndLateHistoryUsesReceiptOrderAndKeepsQualityWarnings(){
        try(var t=new ShippingTestContext(temporary.resolve("late.db"))){
            accept(t,0,"ShipmentStatusChanged");accept(t,1,"ShipmentCreated");var stats=t.shipping.statistics();
            assertEquals(1L,stats.get("createdShipmentsObserved"));assertEquals(Map.of("PREPARING",1L),stats.get("shipmentsByLastObservedStatus"));
            var flags=t.jdbc.queryForList("SELECT quality_issues FROM shipping_observations ORDER BY received_record_id",String.class);
            assertEquals("MISSING_CREATION",flags.get(0));assertTrue(flags.get(1).contains("CREATION_AFTER_OBSERVATIONS"));assertTrue(flags.get(1).contains("OCCURRED_AT_REGRESSION"));assertEquals(1L,stats.get("shipmentsWithQualityWarnings"));
        }
    }
    @Test void detectsContradictionsAndTemporalAnomaliesWithoutInventingABusinessRevision(){
        try(var t=new ShippingTestContext(temporary.resolve("quality.db"))){
            accept(t,0,"ShipmentCreated");accept(t,1,"ShipmentStatusChanged");
            String raw=ShippingFixtures.event("ShipmentStatusChanged",EventFixtures.id(),ShippingFixtures.SHIPMENT,"changed-order","PREPARING","CANCELLED","REST_STATUS","2026-12-09T12:01:00Z",ShippingFixtures.CREATED,ShippingFixtures.CREATED);
            raw=ShippingFixtures.mutate(ShippingFixtures.mutate(raw,"data.before.createdAt","2026-12-09T13:00:00Z"),"data.after.createdAt","2026-12-09T13:00:00Z");
            assertEquals("ACCEPTED",t.service.process(new ConsumerRecord<>(ShippingFixtures.TOPIC,1,0,ShippingFixtures.SHIPMENT,raw)));
            String flags=t.jdbc.queryForObject("SELECT quality_issues FROM shipping_observations ORDER BY received_record_id DESC LIMIT 1",String.class);
            for(String flag:List.of("STATUS_CHAIN_MISMATCH","ORDER_ID_CHANGED","CREATED_AT_CHANGED","SAME_OCCURRED_AT","UPDATED_AT_REGRESSION","SAME_UPDATED_AT","UPDATED_BEFORE_CREATED","STREAM_COORDINATES_CHANGED"))assertTrue(flags.contains(flag),flag);
            assertEquals(2L,t.shipping.statistics().get("statusChangesObserved"));
        }
    }
    @Test void conflictingOrderLinkIsVisibleRatherThanEnforcingForeignBusinessUniqueness(){
        try(var t=new ShippingTestContext(temporary.resolve("links.db"))){
            accept(t,0,"ShipmentCreated");String other=EventFixtures.id(),raw=ShippingFixtures.event("ShipmentCreated",EventFixtures.id(),other,ShippingFixtures.ORDER,null,"PREPARING","REST_CREATE",ShippingFixtures.CREATED,ShippingFixtures.CREATED,ShippingFixtures.CREATED);
            assertEquals("ACCEPTED",t.service.process(new ConsumerRecord<>(ShippingFixtures.TOPIC,0,1,other,raw)));
            assertEquals(2L,t.shipping.statistics().get("distinctShipmentsObserved"));assertEquals(1L,t.shipping.statistics().get("ordersWithMultipleShipmentsObserved"));
            assertTrue(t.jdbc.queryForObject("SELECT quality_issues FROM shipping_observations WHERE shipment_id=?",String.class,other).contains("ORDER_LINK_CONFLICT"));
        }
    }
    @Test void storageErrorRollsBackReceiptJournalAndProjectionThenResumes(){
        try(var t=new ShippingTestContext(temporary.resolve("rollback.db"))){
            t.jdbc.execute("CREATE TRIGGER refuse_shipping BEFORE INSERT ON shipping_observations FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='isolated storage interruption'");var r=ShippingFixtures.record(0,ShippingFixtures.event("ShipmentCreated",EventFixtures.id()));
            assertThrows(org.springframework.dao.DataAccessException.class,()->t.service.process(r));for(String table:List.of("received_records","receipt_domains","domain_events","shipping_observations"))assertEquals(0,t.count(table));
            t.jdbc.execute("DROP TRIGGER refuse_shipping");assertEquals("ACCEPTED",t.service.process(r));
        }
    }
    @Test void replayAcrossRestartAndFreshDatabaseKeepsIdenticalCounters(){
        Path first=temporary.resolve("first.db");var records=List.of(ShippingFixtures.record(0,ShippingFixtures.event("ShipmentCreated",EventFixtures.id())),ShippingFixtures.record(1,ShippingFixtures.event("ShipmentStatusChanged",EventFixtures.id())));Map<String,Object> expected;
        try(var t=new ShippingTestContext(first)){records.forEach(t.service::process);expected=t.shipping.statistics();}
        for(Path db:List.of(first,temporary.resolve("fresh.db")))try(var t=new ShippingTestContext(db)){records.forEach(t.service::process);assertEquals(expected,t.shipping.statistics());assertEquals(2,t.count("shipping_observations"));}
    }
    @Test void safeBoundedShippingReportsPreserveCatalogAuthAndOrdersEndpoints()throws Exception{
        try(var t=new ShippingTestContext(temporary.resolve("api.db"))){
            accept(t,0,"ShipmentCreated");accept(t,1,"ShipmentStatusChanged");
            var mvc=MockMvcBuilders.standaloneSetup(new ShippingReportsController(t.shipping),new OrdersReportsController(t.orders),new AuthStatsController(t.auth),new AnalyticsController(t.catalog,mock(KafkaListenerEndpointRegistry.class))).build();
            mvc.perform(get("/analytics/shipping/stats")).andExpect(status().isOk()).andExpect(jsonPath("$.createdShipmentsObserved").value(1));
            mvc.perform(get("/analytics/shipping/events?limit=1")).andExpect(jsonPath("$.items.length()").value(1)).andExpect(jsonPath("$.items[0].raw_payload").doesNotExist()).andExpect(jsonPath("$.items[0].address").doesNotExist());
            mvc.perform(get("/analytics/shipping/events?beforeReceiptId=2")).andExpect(jsonPath("$.items[0].event_type").value("ShipmentCreated"));
            mvc.perform(get("/analytics/shipping/"+ShippingFixtures.SHIPMENT+"/history")).andExpect(jsonPath("$.items.length()").value(2));
            mvc.perform(get("/analytics/shipping/"+EventFixtures.id()+"/history")).andExpect(jsonPath("$.items.length()").value(0));
            for(String path:List.of("events?limit=0","events?limit=101","events?beforeReceiptId=-1","events?limit=x","invalid-id/history"))mvc.perform(get("/analytics/shipping/"+path)).andExpect(status().isBadRequest());
            mvc.perform(get("/analytics/auth/stats")).andExpect(jsonPath("$.registeredUsersObserved").value(0));
            mvc.perform(get("/analytics/orders/stats")).andExpect(jsonPath("$.createdOrdersObserved").value(0));
            mvc.perform(get("/analytics/orders/events")).andExpect(status().isOk());mvc.perform(get("/analytics/orders/"+OrderFixtures.ORDER+"/history")).andExpect(status().isOk());
            for(String path:List.of("events","stats","event-types","products/42/prices","invalid-events","status"))mvc.perform(get("/analytics/"+path)).andExpect(status().isOk());
            mvc.perform(get("/analytics/stats")).andExpect(jsonPath("$.acceptedEvents").value(0));
        }
    }
}
