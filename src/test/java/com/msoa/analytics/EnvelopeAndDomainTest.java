package com.msoa.analytics;

import com.msoa.analytics.contract.*;
import com.msoa.analytics.config.DomainActivationConfiguration;
import com.msoa.analytics.event.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.databind.json.JsonMapper;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

class EnvelopeAndDomainTest {
    final EnvelopeReader reader=new EnvelopeReader(new CatalogEventParser(new JsonMapper()));
    @Test void readsAllEnvelopeFieldsWithoutMakingTheDomainValid() {
        var e=reader.envelope(reader.read(EventFixtures.created()),"42");
        assertEquals(1,e.schemaVersion());assertEquals(EventFixtures.ID,e.eventId().toString());
        assertEquals("ProductCreated",e.eventType());assertEquals("catalog-service",e.source());
        assertEquals("Product",e.aggregateType());assertEquals("2026-11-25T14:30:00Z",e.occurredAt().toString());
        assertEquals(new AggregateIdentity("catalog-service","Product","42"),e.identity());assertTrue(e.data().get("before").isNull());
    }
    static Stream<String> badEnvelopes() {
        String raw=EventFixtures.created();
        return Stream.of(null,"{","[]","null","{}",raw.replace("\"schemaVersion\":1","\"schemaVersion\":2"),
                raw.replace("\"schemaVersion\":1","\"schemaVersion\":1.1"),raw.replace(EventFixtures.ID,"invalid-id"),
                raw.replace("2026-11-25T14:30:00Z","yesterday"),raw.replace("\"source\":\"catalog-service\"","\"source\":7"),
                raw.replace("\"aggregateId\":\"42\"","\"aggregateId\":42"),raw.replace("\"aggregateId\":\"42\"","\"aggregateId\":\" \""),
                raw.replace("\"eventType\":\"ProductCreated\"","\"eventType\":\"\""),
                raw.replace("\"before\":null","\"missingBefore\":null"),"{\"schemaVersion\":1,\"schemaVersion\":1}");
    }
    @ParameterizedTest @MethodSource("badEnvelopes") void rejectsMalformedCommonContract(String raw) {
        assertThrows(EventValidationException.class,()->reader.envelope(reader.read(raw),"42"));
    }
    @Test void rejectsKeyMismatch() { assertThrows(EventValidationException.class,()->reader.envelope(reader.read(EventFixtures.created()),"1")); }
    @Test void namespacesSameIdentifierAcrossTypesAndSources() {
        assertNotEquals(new AggregateIdentity("catalog-service","Product","1"),new AggregateIdentity("fixture-orders","FixtureEntity","1"));
        assertNotEquals(new AggregateIdentity("a","Product","1"),new AggregateIdentity("a","Order","1"));
    }
    @Test void onlyCatalogCanBeActivatedNormally() {
        var config=new DomainActivationConfiguration();assertEquals(java.util.Set.of("catalog"),config.enabledAnalyticsDomains("catalog"));
        for(String value:new String[]{"auth","catalog,auth","catalog,orders","catalog,shipping","inventory","payments",""})
            assertThrows(IllegalStateException.class,()->config.enabledAnalyticsDomains(value));
    }
}
