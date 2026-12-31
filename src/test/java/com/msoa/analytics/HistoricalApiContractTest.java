package com.msoa.analytics;

import com.msoa.analytics.controller.AnalyticsController;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.json.JsonMapper;
import java.nio.file.Path;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class HistoricalApiContractTest {
    @TempDir Path temporary;
    Map<?,?> response(MockMvc mvc,String path) throws Exception {
        var text=mvc.perform(get(path)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
        return new JsonMapper().readValue(text,Map.class);
    }
    Map<?,?> first(Map<?,?> page) { return (Map<?,?>)((List<?>)page.get("items")).get(0); }
    @Test void freezesAllSixGetShapesAndCatalogMeaning() throws Exception {
        try(var test=new ProcessingTestContext(temporary.resolve("contract.db"))) {
            test.service.process(EventFixtures.record(0,EventFixtures.created()));test.service.process(EventFixtures.record(1,"bad"));
            var mvc=MockMvcBuilders.standaloneSetup(new AnalyticsController(test.repository,mock(KafkaListenerEndpointRegistry.class))).build();
            var events=response(mvc,"/analytics/events");assertEquals(Set.of("items","limit","offset"),events.keySet());
            assertEquals(50,events.get("limit"));assertEquals(0,events.get("offset"));
            var receipt=first(events);assertEquals(Set.of("event","topic","partition","offset","receivedAt"),receipt.keySet());
            assertEquals(Set.of("schemaVersion","eventId","eventType","occurredAt","source","aggregateType","aggregateId","data"),((Map<?,?>)receipt.get("event")).keySet());
            java.time.Instant.parse((String)receipt.get("receivedAt"));
            var stats=response(mvc,"/analytics/stats");
            assertEquals(Set.of("acceptedEvents","created","updated","deleted","receivedRecords","scope"),stats.keySet());
            assertEquals(1,stats.get("acceptedEvents"));assertEquals(1,stats.get("created"));assertEquals(0,stats.get("updated"));assertEquals(0,stats.get("deleted"));
            assertEquals(Map.of("ACCEPTED",1,"DUPLICATE",0,"REJECTED",1,"LEGACY_DEMO",0),stats.get("receivedRecords"));
            assertEquals("Observed Catalog events only; not current catalog size, stock or revenue",stats.get("scope"));
            assertEquals(Map.of("ProductCreated",1,"ProductUpdated",0,"ProductDeleted",0),response(mvc,"/analytics/event-types"));
            var prices=response(mvc,"/analytics/products/42/prices");assertEquals(Set.of("productId","items","limit","offset"),prices.keySet());
            assertEquals("42",prices.get("productId"));assertEquals(Set.of("eventId","occurredAt","oldPrice","newPrice"),first(prices).keySet());
            assertNull(first(prices).get("oldPrice"));assertEquals(49.9,((Number)first(prices).get("newPrice")).doubleValue());
            var invalid=response(mvc,"/analytics/invalid-events");assertEquals(Set.of("items","limit","offset"),invalid.keySet());
            assertEquals(Set.of("topic","partition","offset","receivedAt","status","reason","rawPayload"),first(invalid).keySet());
            assertEquals("INVALID_JSON",first(invalid).get("reason"));assertEquals("bad",first(invalid).get("rawPayload"));
            var state=response(mvc,"/analytics/status");assertEquals(Set.of("consumerRunning","meaning"),state.keySet());
            assertEquals(false,state.get("consumerRunning"));
            assertEquals("Container lifecycle only; not a guarantee of broker reachability or zero lag",state.get("meaning"));
        }
    }
}
