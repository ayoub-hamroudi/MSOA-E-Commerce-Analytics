package com.msoa.analytics.auth;

import com.msoa.analytics.contract.EventEnvelope;
import com.msoa.analytics.event.EventValidationException;
import com.msoa.analytics.ingestion.ValidatedDomainEvent;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import java.util.Set;
import java.util.UUID;

public class AuthEventValidator {
    private final JsonMapper mapper;
    public AuthEventValidator(JsonMapper mapper) { this.mapper = mapper; }
    public record ValidatedAuthEvent(EventEnvelope envelope, AuthEvent event, String canonicalPayload)
            implements ValidatedDomainEvent {
        public String fingerprintVersion() { return event.eventType().equals("UserCreated") ? "auth-producer-v1" : "auth-v1"; }
    }
    public ValidatedAuthEvent validate(EventEnvelope e, JsonNode original) {
        exact(original, Set.of("schemaVersion","eventId","eventType","occurredAt","source","aggregateType","aggregateId","data"));
        require(e.schemaVersion() == 1 && e.source().equals("auth-service"), "INVALID_AUTH_ENVELOPE");
        try { require(UUID.fromString(e.aggregateId()).toString().equals(e.aggregateId()), "INVALID_AUTH_AGGREGATE_ID"); }
        catch (IllegalArgumentException exception) { throw new EventValidationException("INVALID_AUTH_AGGREGATE_ID"); }
        exact(e.data(), Set.of("before","after"));
        require(e.data().get("before").isNull(), "AUTH_BEFORE_MUST_BE_NULL");
        JsonNode after = e.data().get("after");
        AuthEvent.After details;
        switch (e.eventType()) {
            case "UserCreated" -> {
                require(e.aggregateType().equals("User"), "INVALID_AGGREGATE_TYPE");
                exact(after, Set.of("id","role","createdAt"));
                require(string(after,"id").equals(e.aggregateId()), "AUTH_USER_ID_MISMATCH");
                String role = string(after,"role");
                require(Set.of("CUSTOMER","ADMIN").contains(role), "UNSUPPORTED_REGISTRATION_ROLE");
                java.time.Instant created;
                try { created = java.time.Instant.parse(string(after,"createdAt")); }
                catch (java.time.DateTimeException ex) { throw new EventValidationException("INVALID_AUTH_CREATED_AT"); }
                details = new AuthEvent.Created(e.aggregateId(),role,created);
            }
            case "UserRegistered" -> {
                require(e.aggregateType().equals("User"), "INVALID_AGGREGATE_TYPE");
                exact(after, Set.of("id","role"));
                require(string(after,"id").equals(e.aggregateId()), "AUTH_USER_ID_MISMATCH");
                // The actual RegisterSerializer.create forces CUSTOMER. No new role grant.
                require(string(after,"role").equals("CUSTOMER"), "UNSUPPORTED_REGISTRATION_ROLE");
                details = new AuthEvent.Registered(e.aggregateId(),"CUSTOMER");
            }
            case "LoginSucceeded" -> {
                require(e.aggregateType().equals("User"), "INVALID_AGGREGATE_TYPE");
                exact(after, Set.of("outcome"));
                require(string(after,"outcome").equals("SUCCEEDED"), "INVALID_AUTH_OUTCOME");
                details = new AuthEvent.Succeeded("SUCCEEDED");
            }
            case "LoginFailed" -> {
                require(e.aggregateType().equals("AuthenticationAttempt"), "INVALID_AGGREGATE_TYPE");
                exact(after, Set.of("outcome","reasonCode"));
                require(string(after,"outcome").equals("FAILED") && string(after,"reasonCode").equals("INVALID_CREDENTIALS"), "INVALID_AUTH_FAILURE");
                details = new AuthEvent.Failed("FAILED","INVALID_CREDENTIALS");
            }
            default -> throw new EventValidationException("UNSUPPORTED_EVENT_TYPE");
        }
        var model = new AuthEvent(1,e.eventId(),e.eventType(),e.occurredAt(),e.source(),e.aggregateType(),e.aggregateId(),new AuthEvent.Data(null,details));
        return new ValidatedAuthEvent(e,model,mapper.writeValueAsString(model));
    }
    private void exact(JsonNode node, Set<String> fields) {
        require(node != null && node.isObject() && node.size() == fields.size() && fields.stream().allMatch(node::has), "AUTH_UNEXPECTED_OR_MISSING_FIELDS");
    }
    private String string(JsonNode node, String field) {
        require(node.path(field).isString(), "AUTH_STRING_REQUIRED"); return node.get(field).asString();
    }
    private void require(boolean condition, String reason) {
        if (!condition) throw new EventValidationException(reason);
    }
}
