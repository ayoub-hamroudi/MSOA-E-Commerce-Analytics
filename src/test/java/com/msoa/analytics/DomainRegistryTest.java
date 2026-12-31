package com.msoa.analytics;

import com.msoa.analytics.contract.EventEnvelope;
import com.msoa.analytics.event.EventValidationException;
import com.msoa.analytics.ingestion.EventDomainHandler;
import com.msoa.analytics.ingestion.EventDomainRegistry;
import org.junit.jupiter.api.Test;
import java.util.*;
import java.time.Instant;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DomainRegistryTest {
    EventDomainHandler handler(String source,String topic,String aggregate,String type) {
        var h=mock(EventDomainHandler.class);when(h.source()).thenReturn(source);when(h.topic()).thenReturn(topic);
        when(h.aggregateType()).thenReturn(aggregate);when(h.eventTypes()).thenReturn(Set.of(type));return h;
    }
    @Test void supportsSeveralAggregateTypesInsideOneDomainWithoutAmbiguity() {
        var first=handler("fixture-source","fixture-topic","FixtureUser","FixtureRegistered");
        var second=handler("fixture-source","fixture-topic","FixtureAttempt","FixtureRefused");
        var registry=new EventDomainRegistry(List.of(first,second));
        var envelope=new EventEnvelope(1,UUID.randomUUID(),"FixtureRefused",Instant.now(),"fixture-source","FixtureAttempt","1",null);
        assertSame(second,registry.resolve("fixture-topic",envelope));assertEquals("fixture-source",registry.sourceForTopic("fixture-topic"));
        assertThrows(EventValidationException.class,()->registry.resolve("fixture-topic",new EventEnvelope(1,envelope.eventId(),"FixtureRegistered",envelope.occurredAt(),"fixture-source","FixtureAttempt","1",null)));
    }
    @Test void rejectsConflictingRegistrationOfSameType() {
        assertThrows(IllegalArgumentException.class,()->new EventDomainRegistry(List.of(
                handler("s","t","A","SameType"),handler("s","t","B","SameType"))));
    }
    @Test void refusesTopicSourceAliasingInEitherDirection() {
        assertThrows(IllegalArgumentException.class,()->new EventDomainRegistry(List.of(handler("a","t","A","T1"),handler("b","t","B","T2"))));
        assertThrows(IllegalArgumentException.class,()->new EventDomainRegistry(List.of(handler("a","t1","A","T1"),handler("a","t2","B","T2"))));
    }
}
