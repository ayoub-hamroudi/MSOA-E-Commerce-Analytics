package com.msoa.analytics;

import com.msoa.analytics.controller.AnalyticsController;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import java.nio.file.Path;
import static com.msoa.analytics.EventFixtures.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class AnalyticsApiTest {
    @TempDir Path temporary;
    @Test void readEndpointsReturnDocumentedStructures() throws Exception {
        try (var test = new ProcessingTestContext(temporary.resolve("api.db"))) {
            test.service.process(record(0, created())); test.service.process(record(1, "bad"));
            var mvc = MockMvcBuilders.standaloneSetup(new AnalyticsController(test.repository,
                    mock(KafkaListenerEndpointRegistry.class))).build();
            mvc.perform(get("/analytics/events")).andExpect(status().isOk())
                    .andExpect(jsonPath("$.items[0].event.eventId").value(ID))
                    .andExpect(jsonPath("$.items[0].offset").value(0));
            mvc.perform(get("/analytics/stats")).andExpect(status().isOk())
                    .andExpect(jsonPath("$.acceptedEvents").value(1)).andExpect(jsonPath("$.receivedRecords.REJECTED").value(1));
            mvc.perform(get("/analytics/event-types")).andExpect(status().isOk())
                    .andExpect(jsonPath("$.ProductCreated").value(1)).andExpect(jsonPath("$.ProductDeleted").value(0));
            mvc.perform(get("/analytics/products/42/prices")).andExpect(status().isOk())
                    .andExpect(jsonPath("$.items[0].newPrice").value(49.9));
            mvc.perform(get("/analytics/products/999/prices")).andExpect(status().isOk())
                    .andExpect(jsonPath("$.items.length()").value(0));
            mvc.perform(get("/analytics/invalid-events")).andExpect(status().isOk())
                    .andExpect(jsonPath("$.items[0].reason").value("INVALID_JSON"));
            mvc.perform(get("/analytics/status")).andExpect(status().isOk()).andExpect(jsonPath("$.consumerRunning").value(false));
        }
    }
    @Test void invalidQueriesAndWriteMethodsAreRefused() throws Exception {
        try (var test = new ProcessingTestContext(temporary.resolve("bad-api.db"))) {
            var mvc = MockMvcBuilders.standaloneSetup(new AnalyticsController(test.repository,
                    mock(KafkaListenerEndpointRegistry.class))).build();
            for (String query : new String[]{"limit=0", "limit=201", "offset=-1", "limit=abc"})
                mvc.perform(get("/analytics/events?" + query)).andExpect(status().isBadRequest());
            mvc.perform(get("/analytics/products/abc/prices")).andExpect(status().isBadRequest());
            mvc.perform(post("/analytics/events")).andExpect(status().isMethodNotAllowed());
        }
    }
}
