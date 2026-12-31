package com.msoa.analytics.ingestion;

import com.msoa.analytics.contract.EventEnvelope;
import com.msoa.analytics.event.EventValidationException;
import org.springframework.stereotype.Component;
import java.util.List;

@Component
public class EventDomainRegistry {
    private final List<EventDomainHandler> handlers;
    public EventDomainRegistry(List<EventDomainHandler> handlers) {
        this.handlers = List.copyOf(handlers);
        var sourceTopics = new java.util.HashMap<String,String>();
        var topicSources = new java.util.HashMap<String,String>();
        var types = new java.util.HashSet<java.util.List<String>>();
        for (var handler : handlers) {
            if (handler.source().isBlank() || handler.topic().isBlank() || handler.aggregateType().isBlank()
                    || handler.eventTypes().isEmpty()) throw new IllegalArgumentException("Empty domain binding");
            String oldTopic = sourceTopics.putIfAbsent(handler.source(), handler.topic());
            String oldSource = topicSources.putIfAbsent(handler.topic(), handler.source());
            if ((oldTopic != null && !oldTopic.equals(handler.topic())) || (oldSource != null && !oldSource.equals(handler.source())))
                throw new IllegalArgumentException("Ambiguous source/topic binding");
            for (String type : handler.eventTypes())
                if (type.isBlank() || !types.add(java.util.List.of(handler.source(), type)))
                    throw new IllegalArgumentException("Ambiguous event type/aggregate binding");
        }
    }
    public String sourceForTopic(String topic) {
        return handlers.stream().filter(h -> h.topic().equals(topic)).map(EventDomainHandler::source)
                .findFirst().orElse("UNSUPPORTED");
    }
    public EventDomainHandler resolve(String topic, EventEnvelope event) {
        var sourceHandlers = handlers.stream().filter(h -> h.source().equals(event.source())).toList();
        if (sourceHandlers.isEmpty()) throw new EventValidationException("UNSUPPORTED_SOURCE");
        if (!sourceHandlers.get(0).topic().equals(topic)) throw new EventValidationException("TOPIC_SOURCE_MISMATCH");
        var handler = sourceHandlers.stream().filter(h -> h.eventTypes().contains(event.eventType())).findFirst()
                .orElseThrow(() -> new EventValidationException("UNSUPPORTED_EVENT_TYPE"));
        if (!handler.aggregateType().equals(event.aggregateType())) throw new EventValidationException("INVALID_AGGREGATE_TYPE");
        return handler;
    }
}
