package com.msoa.analytics;

import com.msoa.analytics.auth.*;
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

class AuthPipelineTest {
    @TempDir Path temporary;
    @Test void projectsAllThreeTypesAndLeavesCatalogCountersUnchanged() {
        try(var t=new AuthTestContext(temporary.resolve("types.db"))) {
            t.service.process(EventFixtures.record(0,EventFixtures.created()));
            long offset=0;
            for(String type:List.of("UserRegistered","LoginSucceeded","LoginFailed"))assertEquals("ACCEPTED",t.service.process(AuthFixtures.record(offset++,type,EventFixtures.id())));
            assertEquals(3,t.count("auth_observations"));assertEquals(4,t.count("domain_events"));assertEquals(1,t.count("business_events"));
            assertEquals(1L,t.auth.statistics().get("registeredUsersObserved"));assertEquals(1L,t.auth.statistics().get("successfulLogins"));assertEquals(1L,t.auth.statistics().get("failedLogins"));
            assertEquals(1L,t.catalog.statistics().get("acceptedEvents"));
            assertEquals(1L,((Map<?,?>)t.catalog.statistics().get("receivedRecords")).get("ACCEPTED"));
            assertNull(t.jdbc.queryForObject("SELECT user_id FROM auth_observations WHERE event_type='LoginFailed'",String.class));
            assertEquals(AuthFixtures.ATTEMPT,t.jdbc.queryForObject("SELECT attempt_id FROM auth_observations WHERE event_type='LoginFailed'",String.class));
        }
    }
    @Test void deduplicatesReplaysAndRejectsUuidConflictsGlobally() {
        try(var t=new AuthTestContext(temporary.resolve("duplicates.db"))) {
            String id=EventFixtures.id();var first=AuthFixtures.record(0,"UserRegistered",id);
            assertEquals("ACCEPTED",t.service.process(first));assertEquals("ACCEPTED",t.service.process(first));
            assertEquals("DUPLICATE",t.service.process(AuthFixtures.record(1,"UserRegistered",id)));
            assertEquals("REJECTED",t.service.process(AuthFixtures.record(2,"LoginSucceeded",id)));
            assertEquals(1,t.count("auth_observations"));assertEquals(1,t.count("domain_events"));
            assertEquals("EVENT_ID_CONFLICT",t.jdbc.queryForObject("SELECT reason FROM received_records WHERE status='REJECTED'",String.class));
            assertEquals(AuthReceiptPayloadPolicy.REDACTED,t.jdbc.queryForObject("SELECT raw_payload FROM received_records WHERE status='REJECTED'",String.class));
        }
    }
    @Test void countsRegisteredUserIdsRatherThanRepeatedRegistrationOccurrencesOrLoginUsers() {
        try(var t=new AuthTestContext(temporary.resolve("meaning.db"))) {
            t.service.process(AuthFixtures.record(0,"UserRegistered",EventFixtures.id()));t.service.process(AuthFixtures.record(1,"UserRegistered",EventFixtures.id()));
            String other=AuthFixtures.event("LoginSucceeded",EventFixtures.id(),AuthFixtures.ATTEMPT);
            t.service.process(new ConsumerRecord<>(AuthFixtures.AUTH_TOPIC,0,2,AuthFixtures.ATTEMPT,other));
            assertEquals(3,t.count("auth_observations"));assertEquals(1L,t.auth.statistics().get("registeredUsersObserved"));assertEquals(1L,t.auth.statistics().get("successfulLogins"));
        }
    }
    @Test void invalidSourceTopicAndTypeAreTraceableWithoutPersistingAuthRawData() {
        try(var t=new AuthTestContext(temporary.resolve("routing.db"))) {
            String valid=AuthFixtures.event("UserRegistered",EventFixtures.id());
            List<ConsumerRecord<String,String>> invalid=List.of(
                    new ConsumerRecord<>(AuthFixtures.AUTH_TOPIC,0,0,AuthFixtures.USER,valid.replace("auth-service","unknown-service")),
                    new ConsumerRecord<>("wrong-topic",0,0,AuthFixtures.USER,valid),
                    new ConsumerRecord<>(AuthFixtures.AUTH_TOPIC,0,1,AuthFixtures.USER,valid.replace("UserRegistered","UnknownType")));
            for(var record:invalid)assertEquals("REJECTED",t.service.process(record));
            assertEquals(0,t.count("auth_observations"));assertEquals(0,t.count("domain_events"));
            assertEquals(List.of("UNSUPPORTED_SOURCE","TOPIC_SOURCE_MISMATCH","UNSUPPORTED_EVENT_TYPE"),t.jdbc.queryForList("SELECT reason FROM received_records ORDER BY id",String.class));
            assertEquals(List.of(AuthReceiptPayloadPolicy.REDACTED,AuthReceiptPayloadPolicy.REDACTED,AuthReceiptPayloadPolicy.REDACTED),t.jdbc.queryForList("SELECT raw_payload FROM received_records ORDER BY id",String.class));
        }
    }
    @Test void sensitiveRejectedFieldsAreRedactedEvenWhenPlacedOnCatalogTopic() {
        try(var t=new AuthTestContext(temporary.resolve("privacy.db"))) {
            String raw=AuthFixtures.event("UserRegistered",EventFixtures.id()).replace("\"role\":\"CUSTOMER\"","\"role\":\"CUSTOMER\",\"password\":\"FORBIDDEN_TEST_MARKER\"");
            assertEquals("REJECTED",t.service.process(new ConsumerRecord<>("isolated-unit-topic",0,0,AuthFixtures.USER,raw)));
            String persisted=t.jdbc.queryForObject("SELECT raw_payload FROM received_records",String.class);
            assertEquals(AuthReceiptPayloadPolicy.REDACTED,persisted);assertFalse(persisted.contains("FORBIDDEN_TEST_MARKER"));
            assertEquals(0,t.count("domain_events"));
        }
    }
    @Test void malformedAuthIsRedactedButCatalogInvalidJsonStillPreservesItsHistoricalRawPayload() {
        try(var t=new AuthTestContext(temporary.resolve("malformed.db"))) {
            assertEquals("REJECTED",t.service.process(new ConsumerRecord<>(AuthFixtures.AUTH_TOPIC,0,0,AuthFixtures.USER,"{bad")));
            assertEquals("REJECTED",t.service.process(EventFixtures.record(0,"{bad")));
            assertEquals(List.of(AuthReceiptPayloadPolicy.REDACTED,"{bad"),t.jdbc.queryForList("SELECT raw_payload FROM received_records ORDER BY id",String.class));
        }
    }
    @Test void projectionFailureRollsBackAllEffectsAndAllowsSameRecordToResume() {
        try(var t=new AuthTestContext(temporary.resolve("rollback.db"))) {
            t.jdbc.execute("CREATE TRIGGER refuse_auth BEFORE INSERT ON auth_observations FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='isolated storage interruption'");
            var record=AuthFixtures.record(0,"UserRegistered",EventFixtures.id());
            assertThrows(org.springframework.dao.DataAccessException.class,()->t.service.process(record));
            for(String table:List.of("received_records","receipt_domains","domain_events","auth_observations"))assertEquals(0,t.count(table));
            t.jdbc.execute("DROP TRIGGER refuse_auth");assertEquals("ACCEPTED",t.service.process(record));assertEquals(1,t.count("auth_observations"));
        }
    }
    @Test void replayAcrossRestartAndFreshProjectionKeepsCountersIdempotent() {
        var record=AuthFixtures.record(0,"LoginFailed",EventFixtures.id());Path file=temporary.resolve("existing.db");
        try(var t=new AuthTestContext(file)){t.service.process(record);}
        try(var t=new AuthTestContext(file)){t.service.process(record);assertEquals(1L,t.auth.statistics().get("failedLogins"));assertEquals(1,t.count("received_records"));}
        try(var t=new AuthTestContext(temporary.resolve("new.db"))){t.service.process(record);assertEquals(1L,t.auth.statistics().get("failedLogins"));}
    }
    @Test void servesExplicitObservedStatsAndPreservesSixCatalogContracts() throws Exception {
        try(var t=new AuthTestContext(temporary.resolve("api.db"))) {
            for(String type:List.of("UserRegistered","LoginSucceeded","LoginFailed"))t.service.process(AuthFixtures.record(t.count("received_records"),type,EventFixtures.id()));
            var mvc=MockMvcBuilders.standaloneSetup(new AuthStatsController(t.auth),
                    new com.msoa.analytics.controller.AnalyticsController(t.catalog,mock(KafkaListenerEndpointRegistry.class))).build();
            mvc.perform(get("/analytics/auth/stats")).andExpect(status().isOk()).andExpect(jsonPath("$.registeredUsersObserved").value(1))
                    .andExpect(jsonPath("$.successfulLogins").value(1)).andExpect(jsonPath("$.failedLogins").value(1));
            for(String path:List.of("events","stats","event-types","products/42/prices","invalid-events","status"))mvc.perform(get("/analytics/"+path)).andExpect(status().isOk());
            mvc.perform(get("/analytics/stats")).andExpect(jsonPath("$.acceptedEvents").value(0));
        }
    }
}
