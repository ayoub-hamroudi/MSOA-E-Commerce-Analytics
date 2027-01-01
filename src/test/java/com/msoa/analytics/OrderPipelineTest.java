package com.msoa.analytics;
import com.msoa.analytics.orders.*;
import com.msoa.analytics.auth.AuthStatsController;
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
class OrderPipelineTest {
    @TempDir Path temporary;
    void accept(OrderTestContext t,long offset,String type){assertEquals("ACCEPTED",t.service.process(OrderFixtures.record(offset,OrderFixtures.event(type,EventFixtures.id()))));}
    @Test void projectsThreeEventsAndKeepsCatalogAuthAndIdentityNamespacesSeparate() {
        try(var t=new OrderTestContext(temporary.resolve("namespaces.db"))) {
            accept(t,0,"OrderCreated");accept(t,1,"OrderStatusChanged");accept(t,2,"OrderCancelled");
            assertEquals("ACCEPTED",t.service.process(AuthFixtures.record(0,"UserRegistered",EventFixtures.id())));
            assertEquals("ACCEPTED",t.service.process(EventFixtures.record(0,EventFixtures.created())));
            var stats=t.orders.statistics();assertEquals(1L,stats.get("createdOrdersObserved"));assertEquals(1L,stats.get("cancelledOrdersObserved"));
            assertEquals(1L,stats.get("statusChangesObserved"));assertEquals(1L,stats.get("distinctOrdersObserved"));
            assertEquals(Map.of("CANCELLED",1L),stats.get("ordersByLastObservedStatus"));assertEquals(1L,t.auth.statistics().get("registeredUsersObserved"));
            assertEquals(1L,t.catalog.statistics().get("acceptedEvents"));assertEquals(5,t.count("domain_events"));
        }
    }
    @Test void deduplicatesCoordinatesAndUuidAndRejectsConflictsIncludingOtherDomain() {
        try(var t=new OrderTestContext(temporary.resolve("dedup.db"))) {
            String id=EventFixtures.id(),raw=OrderFixtures.event("OrderCreated",id);var record=OrderFixtures.record(0,raw);
            assertEquals("ACCEPTED",t.service.process(record));assertEquals("ACCEPTED",t.service.process(record));
            assertEquals("DUPLICATE",t.service.process(OrderFixtures.record(1,raw)));
            assertEquals("REJECTED",t.service.process(OrderFixtures.record(2,OrderFixtures.mutate(raw,"data.after.total",123))));
            assertEquals("REJECTED",t.service.process(AuthFixtures.record(0,"UserRegistered",id)));
            assertEquals(1,t.count("order_observations"));assertEquals(1,t.count("domain_events"));assertEquals(4,t.count("received_records"));
        }
    }
    @Test void rejectsWrongSourceTopicTypeKeyAndAggregateWithoutProjection() {
        try(var t=new OrderTestContext(temporary.resolve("routing.db"))) {
            String raw=OrderFixtures.event("OrderCreated",EventFixtures.id());
            List<ConsumerRecord<String,String>> records=List.of(OrderFixtures.record(0,raw.replace("orders-service","unknown")),
                new ConsumerRecord<>("isolated-unit-topic",0,0,OrderFixtures.ORDER,raw),OrderFixtures.record(1,raw.replace("OrderCreated","UnknownEvent")),
                new ConsumerRecord<>(OrderFixtures.TOPIC,0,2,"wrong-key",raw),OrderFixtures.record(3,OrderFixtures.mutate(raw,"aggregateType","User")));
            for(var r:records)assertEquals("REJECTED",t.service.process(r));assertEquals(0,t.count("order_observations"));assertEquals(0,t.count("domain_events"));
        }
    }
    @Test void redactsRejectedSensitivePayloadOnOrdersAndWrongCatalogTopicAndMalformedOrders() {
        try(var t=new OrderTestContext(temporary.resolve("privacy.db"))) {
            String raw=OrderFixtures.mutate(OrderFixtures.event("OrderCreated",EventFixtures.id()),"data.after.address","FORBIDDEN_TEST_MARKER");
            var records=List.of(OrderFixtures.record(0,raw),new ConsumerRecord<String,String>("isolated-unit-topic",0,0,OrderFixtures.ORDER,raw),OrderFixtures.record(1,"{bad"));
            for(var record:records)assertEquals("REJECTED",t.service.process(record));
            assertEquals(List.of(OrderReceiptPayloadPolicy.REDACTED,OrderReceiptPayloadPolicy.REDACTED,OrderReceiptPayloadPolicy.REDACTED),t.jdbc.queryForList("SELECT raw_payload FROM received_records ORDER BY id",String.class));
        }
    }
    @Test void oneCancellationCannotAlsoCountAsStatusChangeAndDistinctOrdersDoNotCountOccurrences() {
        try(var t=new OrderTestContext(temporary.resolve("cancel.db"))) {
            accept(t,0,"OrderCreated");accept(t,1,"OrderCreated");String raw=OrderFixtures.event("OrderCancelled",EventFixtures.id());
            assertEquals("ACCEPTED",t.service.process(OrderFixtures.record(2,raw)));
            assertEquals("REJECTED",t.service.process(OrderFixtures.record(3,OrderFixtures.mutate(OrderFixtures.mutate(raw,"eventType","OrderStatusChanged"),"eventId",EventFixtures.id()))));
            assertEquals(1L,t.orders.statistics().get("createdOrdersObserved"));assertEquals(2L,t.orders.statistics().get("createdEventsObserved"));
            assertEquals(1L,t.orders.statistics().get("cancelledOrdersObserved"));assertEquals(0L,t.orders.statistics().get("statusChangesObserved"));
        }
    }
    @Test void lateEventsAreFlaggedAndLastStatusUsesReceiptOrderNotTimestampOrBusinessTruth() {
        try(var t=new OrderTestContext(temporary.resolve("late.db"))) {
            accept(t,0,"OrderCancelled");accept(t,1,"OrderCreated");
            var stats=t.orders.statistics();assertEquals(Map.of("PENDING_PAYMENT",1L),stats.get("ordersByLastObservedStatus"));assertEquals(1L,stats.get("ordersWithQualityWarnings"));
            var flags=t.jdbc.queryForList("SELECT quality_issues FROM order_observations ORDER BY received_record_id",String.class);
            assertEquals("MISSING_CREATION",flags.get(0));assertTrue(flags.get(1).contains("CREATION_AFTER_OBSERVATIONS"));assertTrue(flags.get(1).contains("OCCURRED_AT_REGRESSION"));
        }
    }
    @Test void flagsContradictoryChainEqualTimestampsModeAndPartitionChangesWithoutDiscardingOccurrences() {
        try(var t=new OrderTestContext(temporary.resolve("quality.db"))) {
            accept(t,0,"OrderCreated");accept(t,1,"OrderStatusChanged");
            String raw=OrderFixtures.event("OrderStatusChanged",EventFixtures.id(),OrderFixtures.ORDER,"PENDING_PAYMENT","PAID",false,"STATUS_PATCH","2026-12-09T12:01:00Z");
            assertEquals("ACCEPTED",t.service.process(new ConsumerRecord<>(OrderFixtures.TOPIC,1,0,OrderFixtures.ORDER,raw)));
            String flags=t.jdbc.queryForObject("SELECT quality_issues FROM order_observations ORDER BY received_record_id DESC LIMIT 1",String.class);
            for(String flag:List.of("STATUS_CHAIN_MISMATCH","SAME_OCCURRED_AT","MODE_CHANGED","STREAM_COORDINATES_CHANGED"))assertTrue(flags.contains(flag));
            assertEquals(2L,t.orders.statistics().get("statusChangesObserved"));assertEquals(2L,t.orders.statistics().get("standaloneEventsObserved"));assertEquals(1L,t.orders.statistics().get("nonStandaloneEventsObserved"));
        }
    }
    @Test void sqlFailureRollsBackReceiptDomainJournalAndProjectionThenAllowsRetry() {
        try(var t=new OrderTestContext(temporary.resolve("rollback.db"))) {
            t.jdbc.execute("CREATE TRIGGER refuse_orders BEFORE INSERT ON order_observations FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='isolated storage interruption'");
            var r=OrderFixtures.record(0,OrderFixtures.event("OrderCreated",EventFixtures.id()));
            assertThrows(org.springframework.dao.DataAccessException.class,()->t.service.process(r));
            for(String table:List.of("received_records","receipt_domains","domain_events","order_observations"))assertEquals(0,t.count(table));
            t.jdbc.execute("DROP TRIGGER refuse_orders");assertEquals("ACCEPTED",t.service.process(r));
        }
    }
    @Test void replayAcrossRestartAndFreshDatabaseIsIdempotent() {
        var records=List.of(OrderFixtures.record(0,OrderFixtures.event("OrderCreated",EventFixtures.id())),OrderFixtures.record(1,OrderFixtures.event("OrderCancelled",EventFixtures.id())));
        Path first=temporary.resolve("first.db");Map<String,Object> expected;
        try(var t=new OrderTestContext(first)){records.forEach(t.service::process);expected=t.orders.statistics();}
        for(Path db:List.of(first,temporary.resolve("fresh.db")))try(var t=new OrderTestContext(db)) {
            records.forEach(t.service::process);assertEquals(expected,t.orders.statistics());assertEquals(2,t.count("domain_events"));
        }
    }
    @Test void servesSafeBoundedReportsAndKeepsAuthAndSixCatalogEndpoints() throws Exception {
        try(var t=new OrderTestContext(temporary.resolve("api.db"))) {
            accept(t,0,"OrderCreated");accept(t,1,"OrderCancelled");
            var mvc=MockMvcBuilders.standaloneSetup(new OrdersReportsController(t.orders),new AuthStatsController(t.auth),new AnalyticsController(t.catalog,mock(KafkaListenerEndpointRegistry.class))).build();
            mvc.perform(get("/analytics/orders/stats")).andExpect(status().isOk()).andExpect(jsonPath("$.cancelledOrdersObserved").value(1));
            mvc.perform(get("/analytics/orders/events?limit=1")).andExpect(status().isOk()).andExpect(jsonPath("$.items.length()").value(1)).andExpect(jsonPath("$.items[0].raw_payload").doesNotExist());
            mvc.perform(get("/analytics/orders/events?beforeReceiptId=2")).andExpect(jsonPath("$.items[0].event_type").value("OrderCreated"));
            mvc.perform(get("/analytics/orders/"+OrderFixtures.ORDER+"/history")).andExpect(jsonPath("$.items.length()").value(2));
            mvc.perform(get("/analytics/orders/"+EventFixtures.id()+"/history")).andExpect(jsonPath("$.items.length()").value(0));
            for(String path:List.of("events?limit=0","events?limit=101","events?beforeReceiptId=-1","not-a-uuid/history","events?limit=x"))mvc.perform(get("/analytics/orders/"+path)).andExpect(status().isBadRequest());
            mvc.perform(get("/analytics/auth/stats")).andExpect(status().isOk()).andExpect(jsonPath("$.registeredUsersObserved").value(0));
            for(String path:List.of("events","stats","event-types","products/42/prices","invalid-events","status"))mvc.perform(get("/analytics/"+path)).andExpect(status().isOk());
            mvc.perform(get("/analytics/stats")).andExpect(jsonPath("$.acceptedEvents").value(0));
        }
    }
}
