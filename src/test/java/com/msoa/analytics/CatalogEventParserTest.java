package com.msoa.analytics;

import com.msoa.analytics.event.CatalogEventParser;
import com.msoa.analytics.event.EventValidationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;
import static com.msoa.analytics.EventFixtures.*;

class CatalogEventParserTest {
    final CatalogEventParser parser = new CatalogEventParser(new JsonMapper());
    @ParameterizedTest
    @ValueSource(strings = {"ProductCreated", "ProductUpdated", "ProductDeleted"})
    void acceptsCurrentCatalogContract(String type) {
        var event = parser.parse(parser.read(event(type, ID, "59.9")), "42");
        assertEquals(type, event.eventType()); assertEquals("42", event.aggregateId());
        assertEquals(type.equals("ProductCreated"), event.data().before() == null);
        assertEquals(type.equals("ProductDeleted"), event.data().after() == null);
    }
    static Stream<String> invalidContracts() {
        return Stream.of(null, "", "{", "[]", "null", "{}",
                created().replace("\"schemaVersion\":1", "\"schemaVersion\":2"),
                created().replace("ProductCreated", "Unknown"),
                created().replace(ID, "not-a-uuid"),
                created().replace("2026-11-25T14:30:00Z", "yesterday"),
                created().replace("catalog-service", "other-service"),
                created().replace("\"aggregateType\":\"Product\"", "\"aggregateType\":\"Stock\""),
                created().replace("49.90", "-1"),
                created().replace("\"name\":\"Clavier\"", "\"name\":\" \""),
                created().replace("\"before\":null", "\"before\":{}"),
                "{\"schemaVersion\":1,\"schemaVersion\":2}");
    }
    @ParameterizedTest @MethodSource("invalidContracts")
    void rejectsInvalidContracts(String raw) {
        assertThrows(EventValidationException.class, () -> parser.parse(parser.read(raw), "42"));
    }
    @Test void rejectsMismatchingKafkaKey() {
        assertThrows(EventValidationException.class, () -> parser.parse(parser.read(created()), "99"));
    }
    @Test void identifiesOnlyKnownLegacyDemonstrationIds() {
        for (int i=1;i<=5;i++) assertTrue(parser.isLegacyDemo(parser.read(
                "{\"eventId\":\"evt-00"+i+"\",\"type\":\"ProductCreated\",\"productId\":101}")));
        assertFalse(parser.isLegacyDemo(parser.read("{\"eventId\":\"other\",\"type\":\"ProductCreated\",\"productId\":101}")));
        assertFalse(parser.isLegacyDemo(parser.read(created())));
    }
    @Test void keepsExactDecimalValue() {
        String price = "1234567890.1234567890123456789";
        assertEquals(0, new java.math.BigDecimal(price).compareTo(parser.parse(
                parser.read(event("ProductCreated", ID, price)), "42").data().after().price()));
    }
}
