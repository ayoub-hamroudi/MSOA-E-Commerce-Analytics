package com.msoa.analytics;
import com.msoa.analytics.ingestion.RecordProcessor;
import com.msoa.analytics.service.EventProcessingService;
import org.junit.jupiter.api.Test;
import org.springframework.dao.*;
import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.*;
class IngestionRetryTest {
    @Test void retriesOnlyTransientFailuresAndRethrowsAfterThreeAttempts(){
        var service=mock(EventProcessingService.class);var record=EventFixtures.record(0,EventFixtures.created());
        when(service.process(record)).thenThrow(new CannotAcquireLockException("synthetic")).thenReturn("ACCEPTED");
        assertEquals("ACCEPTED",RecordProcessor.process(service,record));verify(service,times(2)).process(record);
        reset(service);when(service.process(record)).thenThrow(new CannotAcquireLockException("synthetic"));
        assertThrows(CannotAcquireLockException.class,()->RecordProcessor.process(service,record));verify(service,times(3)).process(record);
        reset(service);when(service.process(record)).thenThrow(new DataIntegrityViolationException("synthetic"));
        assertThrows(DataIntegrityViolationException.class,()->RecordProcessor.process(service,record));verify(service).process(record);
    }
}
