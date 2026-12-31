package com.msoa.analytics.orders;
import com.msoa.analytics.contract.EventEnvelope;
import com.msoa.analytics.event.EventValidationException;
import com.msoa.analytics.ingestion.ValidatedDomainEvent;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import java.util.*;
public class OrderEventValidator {
    private final JsonMapper mapper;
    public OrderEventValidator(JsonMapper mapper) { this.mapper=mapper; }
    public record ValidatedOrderEvent(EventEnvelope envelope,OrderEvent event,String canonicalPayload) implements ValidatedDomainEvent {
        public String fingerprintVersion() { return "orders-v1"; }
    }
    public static final Map<String,Set<String>> TRANSITIONS=Map.of(
        "PENDING_PAYMENT",Set.of("PAID","CANCELLED"),"PAID",Set.of("SHIPPED","CANCELLED"),
        "SHIPPED",Set.of("DELIVERED"),"DELIVERED",Set.of(),"CANCELLED",Set.of());
    public ValidatedOrderEvent validate(EventEnvelope e,JsonNode node) {
        exact(node,Set.of("schemaVersion","eventId","eventType","occurredAt","source","aggregateType","aggregateId","data"));
        require(e.schemaVersion()==1 && e.source().equals("orders-service") && e.aggregateType().equals("Order"),"INVALID_ORDERS_ENVELOPE");
        try { require(UUID.fromString(e.aggregateId()).toString().equals(e.aggregateId()),"INVALID_ORDER_ID"); }
        catch(IllegalArgumentException ex) { throw new EventValidationException("INVALID_ORDER_ID"); }
        exact(e.data(),Set.of("before","after","changeOrigin"));
        var before=snapshot(e.data().get("before"),e.aggregateId());
        var after=snapshot(e.data().get("after"),e.aggregateId());
        require(after!=null,"ORDER_AFTER_REQUIRED");
        String origin=string(e.data(),"changeOrigin");
        if (e.eventType().equals("OrderCreated")) {
            require(before==null && after.status().equals("PENDING_PAYMENT") && origin.equals("CREATE"),"INVALID_ORDER_CREATION");
        } else {
            require(before!=null && TRANSITIONS.get(before.status()).contains(after.status()),"INVALID_ORDER_TRANSITION");
            require(before.total().compareTo(after.total())==0 && before.standalone()==after.standalone(),"ORDER_IMMUTABLE_FIELDS_CHANGED");
            if(e.eventType().equals("OrderCancelled"))
                require(after.status().equals("CANCELLED") && Set.of("STATUS_PATCH","CANCEL_ROUTE").contains(origin),"INVALID_ORDER_CANCELLATION");
            else if(e.eventType().equals("OrderStatusChanged"))
                require(!after.status().equals("CANCELLED") && origin.equals("STATUS_PATCH"),"CANCELLATION_REQUIRES_EXCLUSIVE_EVENT");
            else throw new EventValidationException("UNSUPPORTED_EVENT_TYPE");
        }
        var event=new OrderEvent(1,e.eventId(),e.eventType(),e.occurredAt(),e.source(),e.aggregateType(),e.aggregateId(),new OrderEvent.Data(before,after,origin));
        return new ValidatedOrderEvent(e,event,mapper.writeValueAsString(event));
    }
    private OrderEvent.Snapshot snapshot(JsonNode n,String id) {
        if(n.isNull())return null;
        exact(n,Set.of("id","status","total","standalone"));
        require(string(n,"id").equals(id),"ORDER_SNAPSHOT_ID_MISMATCH");
        String status=string(n,"status");require(TRANSITIONS.containsKey(status),"INVALID_ORDER_STATUS");
        require(n.path("total").isNumber() && n.get("total").decimalValue().signum()>=0,"INVALID_ORDER_TOTAL");
        require(n.path("standalone").isBoolean(),"ORDER_STANDALONE_BOOLEAN_REQUIRED");
        return new OrderEvent.Snapshot(id,status,n.get("total").decimalValue().stripTrailingZeros(),n.get("standalone").asBoolean());
    }
    private String string(JsonNode n,String f) { require(n.path(f).isString(),"ORDER_STRING_REQUIRED");return n.get(f).asString(); }
    private void exact(JsonNode n,Set<String> fields) { require(n!=null && n.isObject() && n.size()==fields.size() && fields.stream().allMatch(n::has),"ORDER_UNEXPECTED_OR_MISSING_FIELDS"); }
    private void require(boolean ok,String reason) { if(!ok)throw new EventValidationException(reason); }
}
