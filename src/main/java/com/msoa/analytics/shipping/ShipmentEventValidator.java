package com.msoa.analytics.shipping;
import com.msoa.analytics.contract.EventEnvelope;
import com.msoa.analytics.event.EventValidationException;
import com.msoa.analytics.ingestion.ValidatedDomainEvent;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import java.time.Instant;
import java.util.*;
public class ShipmentEventValidator {
    private final JsonMapper mapper;
    public ShipmentEventValidator(JsonMapper mapper){this.mapper=mapper;}
    public record ValidatedShipmentEvent(EventEnvelope envelope,ShipmentEvent event,String canonicalPayload) implements ValidatedDomainEvent {
        public String fingerprintVersion(){return event.data().changeOrigin()==null ? "shipping-producer-v1" : "shipping-v1";}
    }
    public static final Map<String,Set<String>> TRANSITIONS=Map.of(
        "PREPARING",Set.of("SHIPPED","CANCELLED"),"SHIPPED",Set.of("IN_TRANSIT"),
        "IN_TRANSIT",Set.of("DELIVERED"),"DELIVERED",Set.of(),"CANCELLED",Set.of());
    public ValidatedShipmentEvent validate(EventEnvelope e,JsonNode node){
        exact(node,Set.of("schemaVersion","eventId","eventType","occurredAt","source","aggregateType","aggregateId","data"));
        require(e.schemaVersion()==1 && e.source().equals("shipping-service") && e.aggregateType().equals("Shipment"),"INVALID_SHIPPING_ENVELOPE");
        try{require(UUID.fromString(e.aggregateId()).toString().equals(e.aggregateId()),"INVALID_SHIPMENT_ID");}
        catch(IllegalArgumentException ex){throw new EventValidationException("INVALID_SHIPMENT_ID");}
        boolean observedOrigin = e.data().has("changeOrigin");
        exact(e.data(),observedOrigin ? Set.of("before","after","changeOrigin") : Set.of("before","after"));
        require(observedOrigin || Set.of("ShipmentCreated","ShipmentUpdated").contains(e.eventType()),"SHIPMENT_ORIGIN_REQUIRED_FOR_LEGACY");
        var before=snapshot(e.data().get("before"),e.aggregateId());var after=snapshot(e.data().get("after"),e.aggregateId());
        require(after!=null,"SHIPMENT_AFTER_REQUIRED");String origin=observedOrigin ? string(e.data(),"changeOrigin") : null;
        switch(e.eventType()){
            case "ShipmentCreated" -> require(before==null && after.status().equals("PREPARING") && (!observedOrigin || Set.of("REST_CREATE","RABBITMQ_PAYMENT").contains(origin)),"INVALID_SHIPMENT_CREATION");
            case "ShipmentStatusChanged", "ShipmentUpdated" -> {
                require(before!=null && TRANSITIONS.get(before.status()).contains(after.status()),"INVALID_SHIPMENT_TRANSITION");
                require(before.orderId().equals(after.orderId()) && before.createdAt().equals(after.createdAt()),"SHIPMENT_IMMUTABLE_FIELDS_CHANGED");
                require(!observedOrigin || origin.equals("REST_STATUS"),"INVALID_SHIPMENT_CHANGE_ORIGIN");
            }
            default -> throw new EventValidationException("UNSUPPORTED_EVENT_TYPE");
        }
        var event=new ShipmentEvent(1,e.eventId(),e.eventType(),e.occurredAt(),e.source(),e.aggregateType(),e.aggregateId(),new ShipmentEvent.Data(before,after,origin));
        String canonical=mapper.writeValueAsString(event);
        if(!observedOrigin) {
            var root=(tools.jackson.databind.node.ObjectNode)mapper.readTree(canonical);
            ((tools.jackson.databind.node.ObjectNode)root.get("data")).remove("changeOrigin");
            canonical=mapper.writeValueAsString(root);
        }
        return new ValidatedShipmentEvent(e,event,canonical);
    }
    private ShipmentEvent.Snapshot snapshot(JsonNode n,String id){
        if(n.isNull())return null;
        exact(n,Set.of("id","orderId","status","createdAt","updatedAt"));
        require(string(n,"id").equals(id),"SHIPMENT_SNAPSHOT_ID_MISMATCH");
        String order=string(n,"orderId"),status=string(n,"status");
        require(!order.isBlank() && order.length()<=128,"INVALID_SHIPMENT_ORDER_ID");
        require(TRANSITIONS.containsKey(status),"INVALID_SHIPMENT_STATUS");
        return new ShipmentEvent.Snapshot(id,order,status,time(n,"createdAt"),time(n,"updatedAt"));
    }
    private Instant time(JsonNode n,String f){
        String text=string(n,f);
        try{return Instant.parse(text);}catch(java.time.DateTimeException ex){throw new EventValidationException("INVALID_SHIPMENT_TIMESTAMP");}
    }
    private String string(JsonNode n,String f){require(n.path(f).isString(),"SHIPMENT_STRING_REQUIRED");return n.get(f).asString();}
    private void exact(JsonNode n,Set<String> fields){require(n!=null && n.isObject() && n.size()==fields.size() && fields.stream().allMatch(n::has),"SHIPMENT_UNEXPECTED_OR_MISSING_FIELDS");}
    private void require(boolean ok,String reason){if(!ok)throw new EventValidationException(reason);}
}
