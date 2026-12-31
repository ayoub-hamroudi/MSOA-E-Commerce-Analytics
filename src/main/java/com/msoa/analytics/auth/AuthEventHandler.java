package com.msoa.analytics.auth;

import com.msoa.analytics.contract.EventEnvelope;
import com.msoa.analytics.ingestion.EventDomainHandler;
import com.msoa.analytics.ingestion.ValidatedDomainEvent;
import tools.jackson.databind.JsonNode;
import java.util.Set;

/** Two explicit bindings use this handler: User and anonymous AuthenticationAttempt. */
public class AuthEventHandler implements EventDomainHandler {
    private final String topic, aggregateType;
    private final Set<String> types;
    private final AuthEventValidator validator;
    private final AuthProjectionRepository projection;
    public AuthEventHandler(String topic,String aggregateType,Set<String> types,AuthEventValidator validator,AuthProjectionRepository projection) {
        this.topic=topic;this.aggregateType=aggregateType;this.types=Set.copyOf(types);this.validator=validator;this.projection=projection;
    }
    public String source() { return "auth-service"; }
    public String topic() { return topic; }
    public String aggregateType() { return aggregateType; }
    public Set<String> eventTypes() { return types; }
    public ValidatedDomainEvent validate(EventEnvelope envelope,JsonNode original,String key) { return validator.validate(envelope,original); }
    public void project(ValidatedDomainEvent event,long receiptId) {
        if (!(event instanceof AuthEventValidator.ValidatedAuthEvent auth)) throw new IllegalArgumentException("Validated Auth data required");
        projection.project(auth.event());
    }
}
