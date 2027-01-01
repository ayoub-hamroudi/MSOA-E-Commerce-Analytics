package com.msoa.analytics.payments;
import com.msoa.analytics.contract.EventEnvelope;
import com.msoa.analytics.event.EventValidationException;
import com.msoa.analytics.ingestion.ValidatedDomainEvent;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import java.util.Set;

public final class PaymentEventValidator {
    private final JsonMapper mapper;
    public PaymentEventValidator(JsonMapper mapper){this.mapper=mapper;}
    public record ValidatedPayment(EventEnvelope envelope,PaymentEvent event,String canonicalPayload) implements ValidatedDomainEvent {
        public String fingerprintVersion(){return "payments-producer-v1";}
    }
    public ValidatedPayment validate(EventEnvelope e,JsonNode original){
        exact(original,Set.of("schemaVersion","eventId","eventType","occurredAt","source","aggregateType","aggregateId","data"));
        check(e.schemaVersion()==1 && e.source().equals("payments-service") && e.aggregateType().equals("Payment"),"INVALID_PAYMENT_ENVELOPE");
        check(Set.of("PaymentCompleted","PaymentRefunded").contains(e.eventType()),"UNSUPPORTED_PAYMENT_TYPE");
        check(!e.aggregateId().isBlank() && e.aggregateId().length()<=128,"INVALID_PAYMENT_ORDER_ID");
        exact(e.data(),Set.of("after"));var after=e.data().get("after");exact(after,Set.of("orderId","amount","status"));
        check(after.path("orderId").isString() && after.get("orderId").asString().equals(e.aggregateId()),"PAYMENT_ORDER_ID_MISMATCH");
        check(after.path("amount").isNumber() && after.get("amount").decimalValue().signum()>0,"INVALID_PAYMENT_AMOUNT");
        String status=e.eventType().equals("PaymentCompleted") ? "SUCCESS" : "REFUNDED";
        check(after.path("status").isString() && status.equals(after.get("status").asString()),"INVALID_PAYMENT_STATUS");
        var event=new PaymentEvent(1,e.eventId(),e.eventType(),e.occurredAt(),e.source(),e.aggregateType(),e.aggregateId(),
            new PaymentEvent.Data(new PaymentEvent.After(e.aggregateId(),after.get("amount").decimalValue().stripTrailingZeros(),status)));
        return new ValidatedPayment(e,event,mapper.writeValueAsString(event));
    }
    private void exact(JsonNode n,Set<String> fields){check(n!=null && n.isObject() && n.size()==fields.size() && fields.stream().allMatch(n::has),"PAYMENT_UNEXPECTED_OR_MISSING_FIELDS");}
    private void check(boolean ok,String reason){if(!ok)throw new EventValidationException(reason);}
}
