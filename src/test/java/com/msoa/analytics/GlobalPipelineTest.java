package com.msoa.analytics;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import static org.junit.jupiter.api.Assertions.*;
import static com.msoa.analytics.GlobalTestContext.*;

class GlobalPipelineTest {
    @TempDir Path temporary;
    ConsumerRecord<String,String> record(String topic,long offset,String json) { return new ConsumerRecord<>(topic,0,offset,"1",json); }
    @Test void sameAggregateIdInThreeDomainsNeverCollidesOrPollutesCatalog() {
        try(var test=new GlobalTestContext(temporary.resolve("domains.db"),false)) {
            String catalog=EventFixtures.created().replace("\"aggregateId\":\"42\"","\"aggregateId\":\"1\"").replace("\"id\":42","\"id\":1");
            assertEquals("ACCEPTED",test.service.process(record(CAT,0,catalog)));
            assertEquals("ACCEPTED",test.service.process(record("fixture-orders-topic",0,fixture("fixture-orders",EventFixtures.id(),"order"))));
            assertEquals("ACCEPTED",test.service.process(record("fixture-shipping-topic",0,fixture("fixture-shipping",EventFixtures.id(),"shipment"))));
            assertEquals(3,test.count("domain_events"));assertEquals(2,test.count("fixture_projection"));
            assertEquals(1,test.count("business_events"));assertEquals(1,test.count("price_history"));
            assertEquals(1L,test.repository.statistics().get("acceptedEvents"));
            assertEquals(1L,((java.util.Map<?,?>)test.repository.statistics().get("receivedRecords")).get("ACCEPTED"));
        }
    }
    @Test void genericDuplicatesConflictsAndCoordinateReplayAreIdempotent() {
        try(var test=new GlobalTestContext(temporary.resolve("duplicates.db"),false)) {
            String id=EventFixtures.id(),raw=fixture("fixture-orders",id,"first");
            var first=record("fixture-orders-topic",0,raw);
            assertEquals("ACCEPTED",test.service.process(first));assertEquals("ACCEPTED",test.service.process(first));
            assertEquals("DUPLICATE",test.service.process(record("fixture-orders-topic",1,raw)));
            assertEquals("REJECTED",test.service.process(record("fixture-orders-topic",2,fixture("fixture-orders",id,"different"))));
            assertEquals("REJECTED",test.service.process(record("fixture-shipping-topic",0,fixture("fixture-shipping",id,"first"))));
            assertEquals(1,test.count("domain_events"));assertEquals(4,test.count("received_records"));
            assertEquals(1L,test.jdbc.queryForObject("SELECT applied_events FROM fixture_projection",Long.class));
            assertEquals(2L,test.jdbc.queryForObject("SELECT count(*) FROM received_records WHERE reason='EVENT_ID_CONFLICT'",Long.class));
            assertEquals(0L,test.repository.statistics().get("acceptedEvents"));
        }
    }
    @Test void sameSourceAndIdWithDifferentAggregateTypesStaySeparate() {
        try(var test=new GlobalTestContext(temporary.resolve("aggregate-types.db"),false)) {
            String first=fixture("fixture-orders",EventFixtures.id(),"one");
            String second=fixture("fixture-orders",EventFixtures.id(),"two")
                    .replace("FixtureEntity","FixtureDifferentType").replace("FixtureObserved","FixtureSecondObserved");
            assertEquals("ACCEPTED",test.service.process(record("fixture-orders-topic",0,first)));
            assertEquals("ACCEPTED",test.service.process(record("fixture-orders-topic",1,second)));
            assertEquals(2,test.count("fixture_projection"));assertEquals(2,test.count("domain_events"));
        }
    }
    @Test void validEnvelopeForUnknownDomainIsQuarantinedNotAccepted() {
        try(var test=new GlobalTestContext(temporary.resolve("unknown.db"),false)) {
            String raw=fixture("unapproved-service",EventFixtures.id(),"ignored");
            assertEquals("REJECTED",test.service.process(record("unapproved-topic",0,raw)));
            assertEquals("UNSUPPORTED_SOURCE",test.jdbc.queryForObject("SELECT reason FROM received_records",String.class));
            assertEquals(raw,test.jdbc.queryForObject("SELECT raw_payload FROM received_records",String.class));
            assertEquals(0,test.count("domain_events"));assertEquals(0,test.count("fixture_projection"));
            assertTrue(test.repository.invalid(50,0).isEmpty());
        }
    }
    @Test void checksTopicTypeAggregateAndSpecificDataBeforeAnyProjection() {
        try(var test=new GlobalTestContext(temporary.resolve("invalid.db"),false)) {
            String raw=fixture("fixture-orders",EventFixtures.id(),"ok");
            for(var r:java.util.List.of(record("wrong-topic",0,raw),record("fixture-orders-topic",0,raw.replace("FixtureObserved","UnknownType")),
                    record("fixture-orders-topic",1,raw.replace("FixtureEntity","Product")),
                    record("fixture-orders-topic",2,raw.replace("\"marker\":\"ok\"","\"other\":\"ok\"")))) assertEquals("REJECTED",test.service.process(r));
            assertEquals(java.util.List.of("TOPIC_SOURCE_MISMATCH","UNSUPPORTED_EVENT_TYPE","INVALID_AGGREGATE_TYPE","INVALID_FIXTURE_DATA"),
                    test.jdbc.queryForList("SELECT reason FROM received_records ORDER BY id",String.class));
            assertEquals(0,test.count("domain_events"));assertEquals(0,test.count("fixture_projection"));
        }
    }
    @Test void legacyRecognitionIsRestrictedToConfiguredCatalogTopic() {
        try(var test=new GlobalTestContext(temporary.resolve("legacy.db"),false)) {
            String raw="{\"eventId\":\"evt-001\",\"type\":\"ProductCreated\",\"productId\":1}";
            assertEquals("LEGACY_DEMO",test.service.process(record(CAT,0,raw)));
            assertEquals("REJECTED",test.service.process(record("fixture-orders-topic",0,raw)));
            assertEquals(0,test.count("domain_events"));
        }
    }
    @Test void projectionFailureRollsBackReceiptIdentityAndItsOwnEffects() {
        try(var test=new GlobalTestContext(temporary.resolve("rollback.db"),true)) {
            assertThrows(IllegalStateException.class,()->test.service.process(record("fixture-orders-topic",0,fixture("fixture-orders",EventFixtures.id(),"fail"))));
            for(String table:java.util.List.of("received_records","receipt_domains","domain_events","fixture_projection"))assertEquals(0,test.count(table));
        }
    }
    @Test void replayToNewAndExistingProjectionDoesNotDoubleCount() {
        String raw=fixture("fixture-orders",EventFixtures.id(),"replay");
        for(String name:java.util.List.of("first.db","replay.db"))try(var test=new GlobalTestContext(temporary.resolve(name),false)) {
            var r=record("fixture-orders-topic",0,raw);test.service.process(r);test.service.process(r);
            test.service.process(record("fixture-orders-topic",1,raw));
            assertEquals(1,test.count("domain_events"));assertEquals(2,test.count("received_records"));
            assertEquals(1L,test.jdbc.queryForObject("SELECT applied_events FROM fixture_projection",Long.class));
        }
    }
    @Test void impossibleCoordinatesAreNotAcknowledgableOrPersisted() {
        try(var test=new GlobalTestContext(temporary.resolve("metadata.db"),false)) {
            assertThrows(IllegalArgumentException.class,()->test.service.process(null));
            assertThrows(IllegalArgumentException.class,()->test.service.process(record(CAT,-1,EventFixtures.created())));
            assertEquals(0,test.count("received_records"));
        }
    }
}
