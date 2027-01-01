package com.msoa.analytics.shipping;
import com.msoa.analytics.contract.EventEnvelope;
import com.msoa.analytics.ingestion.*;
import tools.jackson.databind.JsonNode;
import java.util.Set;
public record ShippingEventHandler(String topic,ShipmentEventValidator validator,ShippingProjectionRepository repository) implements EventDomainHandler {
    public String source(){return "shipping-service";}
    public String aggregateType(){return "Shipment";}
    public Set<String> eventTypes(){return Set.of("ShipmentCreated","ShipmentStatusChanged","ShipmentUpdated");}
    public ValidatedDomainEvent validate(EventEnvelope e,JsonNode node,String key){return validator.validate(e,node);}
    public void project(ValidatedDomainEvent event,long receipt){
        if(!(event instanceof ShipmentEventValidator.ValidatedShipmentEvent shipment))throw new IllegalArgumentException("Validated Shipping data required");
        repository.project(shipment.event(),receipt);
    }
}
