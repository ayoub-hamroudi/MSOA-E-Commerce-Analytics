package com.msoa.analytics;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import java.math.BigDecimal;
import static com.msoa.analytics.EventFixtures.*;
import static org.junit.jupiter.api.Assertions.*;

class EventProcessingTest {
    @TempDir Path temporary;
    @Test void persistsThreeTypesAndPriceHistoryAtomically() {
        try (var test = new ProcessingTestContext(temporary.resolve("history.db"))) {
            assertEquals("ACCEPTED", test.service.process(record(0, created())));
            test.service.process(record(1, event("ProductUpdated", id(), "59.90")));
            test.service.process(record(2, event("ProductDeleted", id(), "49.90")));
            assertEquals(3, test.count("business_events")); assertEquals(3, test.count("received_records"));
            assertEquals(3, test.count("price_history"));
            assertEquals(1L, test.repository.distribution().get("ProductUpdated"));
            assertEquals(3L, test.repository.statistics().get("acceptedEvents"));
            var history = test.repository.prices("42", 50, 0);
            assertNull(history.get(0).get("oldPrice")); assertNull(history.get(2).get("newPrice"));
            assertEquals(0, new BigDecimal("59.9").compareTo((BigDecimal) history.get(1).get("newPrice")));
            var receipts = test.jdbc.queryForMap("SELECT * FROM received_records WHERE record_offset=0");
            assertEquals("isolated-unit-topic", receipts.get("topic")); assertNotNull(receipts.get("received_at"));
            assertEquals(created(), receipts.get("raw_payload"));
        }
    }
    @Test void deduplicatesByEventIdAndByKafkaCoordinates() {
        try (var test = new ProcessingTestContext(temporary.resolve("duplicates.db"))) {
            test.service.process(record(0, created()));
            assertEquals("ACCEPTED", test.service.process(record(0, created())));
            assertEquals("DUPLICATE", test.service.process(record(1, created())));
            assertEquals(1, test.count("business_events")); assertEquals(1, test.count("price_history"));
            assertEquals(2, test.count("received_records"));
        }
    }
    @Test void conflictingEventIdIsQuarantinedWithoutChangingIndicators() {
        try (var test = new ProcessingTestContext(temporary.resolve("conflict.db"))) {
            test.service.process(record(0, created()));
            assertEquals("REJECTED", test.service.process(record(1, event("ProductCreated", ID, "99"))));
            assertEquals("EVENT_ID_CONFLICT", test.repository.invalid(50, 0).get(0).get("reason"));
            assertEquals(1, test.count("business_events"));
        }
    }
    @Test void invalidMessagesAndFiveLegacyRecordsAreDurablySeparated() {
        try (var test = new ProcessingTestContext(temporary.resolve("invalid.db"))) {
            for(int i=1;i<=5;i++) assertEquals("LEGACY_DEMO", test.service.process(record(i,
                    "{\"eventId\":\"evt-00"+i+"\",\"type\":\"ProductCreated\",\"productId\":101}")));
            assertEquals("REJECTED", test.service.process(record(6, "{bad json")));
            assertEquals("REJECTED", test.service.process(record(7, null)));
            assertEquals(0, test.count("business_events")); assertEquals(7, test.count("received_records"));
            assertEquals(7, test.repository.invalid(50, 0).size());
        }
    }
    @Test void databaseFailureRollsBackReceiptAndBusinessEffects() {
        try (var test = new ProcessingTestContext(temporary.resolve("rollback.db"))) {
            test.jdbc.execute("DROP TABLE price_history");
            assertThrows(org.springframework.dao.DataAccessException.class, () -> test.service.process(record(0, created())));
            assertEquals(0, test.count("received_records")); assertEquals(0, test.count("business_events"));
            test.jdbc.execute("CREATE TABLE price_history(event_id TEXT,product_id TEXT,occurred_at TEXT,old_price TEXT,new_price TEXT)");
            assertEquals("ACCEPTED", test.service.process(record(0, created())));
        }
    }
    @Test void restartingAgainstSameProjectionDoesNotDoubleCountReplay() {
        Path database = temporary.resolve("restart.db");
        try (var first = new ProcessingTestContext(database)) { first.service.process(record(0, created())); }
        try (var resumed = new ProcessingTestContext(database)) {
            assertEquals("ACCEPTED", resumed.service.process(record(0, created())));
            assertEquals("DUPLICATE", resumed.service.process(record(1, created())));
            assertEquals(1L, resumed.repository.statistics().get("acceptedEvents"));
        }
    }
    @Test void nameOnlyUpdateDoesNotInventAPriceChange() {
        try (var test = new ProcessingTestContext(temporary.resolve("unchanged-price.db"))) {
            test.service.process(record(0, created()));
            test.service.process(record(1, event("ProductUpdated", id(), "49.900")));
            assertEquals(2, test.count("business_events")); assertEquals(1, test.count("price_history"));
        }
    }
}
