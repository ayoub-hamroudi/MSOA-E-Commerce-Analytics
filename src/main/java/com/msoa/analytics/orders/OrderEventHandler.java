package com.msoa.analytics.orders;
import com.msoa.analytics.contract.EventEnvelope;
import com.msoa.analytics.ingestion.*;
import tools.jackson.databind.JsonNode;
import java.util.Set;
public record OrderEventHandler(String topic,OrderEventValidator validator,OrderProjectionRepository repository) implements EventDomainHandler {
    public String source(){return "orders-service";}
    public String aggregateType(){return "Order";}
    public Set<String> eventTypes(){return Set.of("OrderCreated","OrderCancelled","OrderStatusChanged");}
    public ValidatedDomainEvent validate(EventEnvelope e,JsonNode node,String key){return validator.validate(e,node);}
    public void project(ValidatedDomainEvent event,long receipt){
        if(!(event instanceof OrderEventValidator.ValidatedOrderEvent order))throw new IllegalArgumentException("Validated Order data required");
        repository.project(order.event(),receipt);
    }
}
