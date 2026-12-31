package com.msoa.analytics.ingestion;

import com.msoa.analytics.contract.EventEnvelope;

public interface ValidatedDomainEvent {
    EventEnvelope envelope();
    String canonicalPayload();
    String fingerprintVersion();
}
