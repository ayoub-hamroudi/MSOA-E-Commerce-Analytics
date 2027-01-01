package com.msoa.analytics.auth;

import java.time.Instant;
import java.util.UUID;

/** Development wire contract. No login identifiers, credentials or personal profile. */
public record AuthEvent(int schemaVersion, UUID eventId, String eventType, Instant occurredAt,
        String source, String aggregateType, String aggregateId, Data data) {
    public record Data(After before, After after) {}
    public sealed interface After permits Registered, Created, Succeeded, Failed {}
    public record Created(String id, String role, Instant createdAt) implements After {}
    public record Registered(String id, String role) implements After {}
    public record Succeeded(String outcome) implements After {}
    public record Failed(String outcome, String reasonCode) implements After {}
}
